//! Stage a compaction plan without changing the table snapshot.

use std::{
    collections::{HashMap, HashSet},
    num::NonZeroU64,
    path::Path,
};

use arrow::datatypes::SchemaRef;
use futures::TryStreamExt;
use parquet::arrow::{ArrowWriter, async_reader::ParquetRecordBatchStreamBuilder};
use uuid::Uuid;

use super::{CompactError, CompactionGroup, split_threshold_bytes};
use crate::TableLocation;
use crate::{
    batch_schema::{BatchSchemaAlignment, MissingColumnPolicy},
    coverage::{
        EntityCoverage, EntityIdentity,
        io::{
            CoverageSidecarError, read_entity_coverage_sidecar, write_coverage_sidecar_new_bytes,
        },
        layout::{
            coverage_file_id_for_attempt, segment_coverage_key, segment_entity_coverage_id_v1,
        },
        serde::entity_coverage_to_bytes,
    },
    formats::parquet::{
        INSPECTION_BATCH_SIZE, compute_segment_entity_coverage,
        segment_meta::segment_meta_from_parquet,
    },
    metadata::{
        schema_compat::{SchemaCompatibilityError, require_table_schema, validate_file_metadata},
        segments::{SegmentEntityLayout, SegmentMeta},
    },
    storage::{self, FileCleanupGuard, layout::ENTITY_REWRITE_DATA_DIR},
    table::{AppendWriterOptions, TimeSeriesTable},
};

/// Files owned by this attempt, including outputs still being written or verified.
#[derive(Default)]
pub(crate) struct CompactionFiles(Vec<FileCleanupGuard>);

impl CompactionFiles {
    pub(crate) fn preserve(&mut self) {
        for guard in &mut self.0 {
            guard.disarm();
        }
    }

    pub(crate) fn cleanup(&mut self) -> Vec<storage::StorageError> {
        self.0
            .iter_mut()
            .rev()
            .filter_map(|guard| guard.remove_staged_file().err())
            .collect()
    }
}

fn invalid(reason: &'static str) -> CompactError {
    CompactError::Invalid { reason }
}

/// One group's inputs and verified replacements awaiting publication.
/// Inputs can be live segments or files staged by the split phase of `optimize`.
pub(crate) struct StagedCompactionGroup<'a> {
    pub(crate) inputs: &'a [&'a SegmentMeta],
    pub(crate) outputs: Vec<SegmentMeta>,
}

pub(crate) struct StagedCompaction<'a> {
    pub(crate) groups: Vec<StagedCompactionGroup<'a>>,
    pub(crate) files: CompactionFiles,
}

pub(crate) async fn stage_plan<'a>(
    table: &TimeSeriesTable,
    plan: &'a [CompactionGroup<'a>],
    target: Option<NonZeroU64>,
) -> Result<StagedCompaction<'a>, CompactError> {
    stage_plan_with_split_outputs(table, plan, &HashMap::new(), target).await
}

pub(crate) async fn stage_plan_with_split_outputs<'a>(
    table: &TimeSeriesTable,
    plan: &'a [CompactionGroup<'a>],
    split_outputs: &HashMap<&str, &SegmentMeta>,
    target: Option<NonZeroU64>,
) -> Result<StagedCompaction<'a>, CompactError> {
    table.ensure_write_compatible()?;
    let mut files = CompactionFiles::default();
    match stage_groups(
        table,
        plan,
        split_outputs,
        split_threshold_bytes(target),
        &mut files,
    )
    .await
    {
        Ok(groups) => Ok(StagedCompaction { groups, files }),
        Err(source) => {
            let failures = files.cleanup();
            Err(source.with_cleanup_failures(failures))
        }
    }
}

async fn stage_groups<'a>(
    table: &TimeSeriesTable,
    plan: &'a [CompactionGroup<'a>],
    split_outputs: &HashMap<&str, &SegmentMeta>,
    split_above_bytes: u128,
    files: &mut CompactionFiles,
) -> Result<Vec<StagedCompactionGroup<'a>>, CompactError> {
    let mut paths = HashSet::new();
    let mut staged = Vec::new();
    for group in plan {
        let Some(first) = group.inputs.first() else {
            return Err(invalid("empty input group"));
        };
        let SegmentEntityLayout::Single(identity) = &first.entity_layout else {
            return Err(invalid("expected a single entity"));
        };
        if group.planned_output_count == 0
            || group.inputs.len() == 1 && group.planned_output_count == 1
        {
            return Err(invalid("expected a merge or split"));
        }
        for &source in &group.inputs {
            let expected = table
                .state()
                .segments
                .get(&source.path)
                .or_else(|| split_outputs.get(source.path.as_str()).copied());
            if expected != Some(source)
                || source.entity_layout != first.entity_layout
                || !paths.insert(&source.path)
            {
                return Err(invalid(
                    "inputs must be distinct snapshot or staged split segments of the group's entity",
                ));
            }
        }
        let first_file = files.0.len();
        let outputs = stage_group(table, group, identity, files).await?;
        // Re-encoding can make a merge large enough to be split back into its inputs.
        // Splits subdivide a finite set of rows; merges must never create new split candidates.
        if group.inputs.len() > 1
            && outputs.iter().any(|output| {
                output
                    .file_size
                    .is_some_and(|size| u128::from(size) > split_above_bytes)
            })
        {
            let mut discarded = CompactionFiles(files.0.split_off(first_file));
            let failures = discarded.cleanup();
            if !failures.is_empty() {
                return Err(invalid("failed to discard oversized merge outputs")
                    .with_cleanup_failures(failures));
            }
            continue;
        }
        if !outputs.is_empty() {
            staged.push(StagedCompactionGroup {
                inputs: &group.inputs,
                outputs,
            });
        }
    }
    Ok(staged)
}

async fn input_totals(
    table: &TimeSeriesTable,
    group: &CompactionGroup<'_>,
    identity: &EntityIdentity,
) -> Result<(EntityCoverage, u64, u64), CompactError> {
    let location = table.location();
    let mut expected = EntityCoverage::empty();
    let mut rows = 0u64;
    let mut total_bytes = 0u64;
    for &source in &group.inputs {
        let sidecar = source
            .coverage_path
            .as_deref()
            .ok_or(invalid("source has no coverage sidecar"))?;
        storage::ensure_canonical_relative_storage_path(sidecar)?;
        let coverage = read_entity_coverage_sidecar(location, Path::new(sidecar)).await?;
        if coverage.identity_count() != 1
            || coverage.get(identity).is_none_or(|c| c.is_empty())
            || expected.intersection_cardinality(&coverage) != 0
        {
            return Err(invalid("unexpected or overlapping source coverage"));
        }
        expected.union_inplace(&coverage);
        rows = rows
            .checked_add(source.row_count)
            .ok_or(invalid("input row count overflow"))?;
        let size = source
            .file_size
            .filter(|&size| size > 0)
            .ok_or(invalid("missing input size"))?;
        total_bytes = total_bytes
            .checked_add(size)
            .ok_or(invalid("input byte count overflow"))?;
    }
    if group.planned_output_count > rows {
        return Err(invalid("more planned outputs than input rows"));
    }
    Ok((expected, rows, total_bytes))
}

// Cumulative (compressed bytes, rows) at row-group boundaries in physical order.
fn row_group_offsets(
    metadata: &parquet::file::metadata::ParquetMetaData,
) -> Result<Vec<(u64, u64)>, CompactError> {
    let mut offsets = vec![(0, 0)];
    let (mut bytes, mut rows) = (0u64, 0u64);
    for group in metadata.row_groups() {
        let weight = u64::try_from(group.compressed_size())
            .map_err(|_| invalid("negative row group size"))?;
        let length =
            u64::try_from(group.num_rows()).map_err(|_| invalid("negative row group row count"))?;
        bytes = bytes
            .checked_add(weight)
            .ok_or(invalid("row group size overflow"))?;
        rows = rows
            .checked_add(length)
            .ok_or(invalid("row group row count overflow"))?;
        offsets.push((bytes, rows));
    }
    Ok(offsets)
}

// Scale the file offset to compressed column bytes, then interpolate within one row group.
fn row_at_byte(offsets: &[(u64, u64)], local: u128, file_bytes: u64, rows: u64) -> u128 {
    if local > u128::from(file_bytes) {
        return u128::MAX;
    }
    if local == 0 {
        return 0;
    }
    let data_bytes = offsets.last().map_or(0, |&(bytes, _)| bytes);
    if data_bytes == 0 {
        return (local * u128::from(rows)).div_ceil(u128::from(file_bytes));
    }
    let byte = (local * u128::from(data_bytes)).div_ceil(u128::from(file_bytes)) as u64;
    let end = offsets.partition_point(|&(bytes, _)| bytes < byte);
    let (lo, start) = offsets[end - 1];
    let (hi, finish) = offsets[end];
    u128::from(start)
        + (u128::from(byte - lo) * u128::from(finish - start)).div_ceil(u128::from(hi - lo))
}

fn validate_source_metadata(
    expected: &SegmentMeta,
    found: &SegmentMeta,
) -> Result<(), CompactError> {
    let (field, expected_value, found_value) = if expected.row_count != found.row_count {
        (
            "row_count",
            expected.row_count.to_string(),
            found.row_count.to_string(),
        )
    } else if expected.index_min != found.index_min {
        (
            "index_min",
            expected.index_min.to_string(),
            found.index_min.to_string(),
        )
    } else if expected.index_max != found.index_max {
        (
            "index_max",
            expected.index_max.to_string(),
            found.index_max.to_string(),
        )
    } else if expected.file_size != found.file_size {
        let display_size =
            |size: Option<u64>| size.map_or_else(|| "unknown".to_owned(), |n| n.to_string());
        (
            "file_size",
            display_size(expected.file_size),
            display_size(found.file_size),
        )
    } else {
        return Ok(());
    };
    Err(CompactError::SourceMetadataMismatch {
        path: expected.path.clone(),
        field,
        expected: expected_value,
        found: found_value,
    })
}

async fn stage_group(
    table: &TimeSeriesTable,
    group: &CompactionGroup<'_>,
    identity: &EntityIdentity,
    files: &mut CompactionFiles,
) -> Result<Vec<SegmentMeta>, CompactError> {
    let location = table.location();
    let index = table.index_spec();
    let (expected, rows, total_bytes) = input_totals(table, group, identity).await?;
    // Every segment needs index bounds. Null index rows cannot anchor an output.
    let mut keys_left = expected
        .get(identity)
        .ok_or(invalid("missing entity coverage"))?
        .cardinality();
    let count = group.planned_output_count.min(keys_left);
    if count == 1 && group.inputs.len() == 1 {
        return Ok(Vec::new());
    }
    let logical = require_table_schema(&table.state().table_meta)?;
    let schema = logical.to_arrow_schema_ref().map_err(|source| {
        SchemaCompatibilityError::RegisteredSchemaConversion {
            source: Box::new(source),
        }
    })?;
    let policy = MissingColumnPolicy::from_table_requirements(&table.state().table_meta);
    let index_position = schema.index_of(&index.column)?;
    let attempt = Uuid::new_v4();
    let mut outputs = Vec::new();
    let mut observed = EntityCoverage::empty();
    let mut pending = PendingOutput::open(location, &schema, attempt, 0, files).await?;
    let mut ordinal = 1;
    let mut has_key = false;
    let mut bytes_before = 0;
    for &source in &group.inputs {
        let source_path = Path::new(&source.path);
        storage::ensure_canonical_relative_storage_path(&source.path)?;
        let (actual, _) = segment_meta_from_parquet(location, source_path, index).await?;
        validate_source_metadata(source, &actual)?;
        let reader = storage::open_parquet_reader(location.as_ref(), source_path).await?;
        let builder = ParquetRecordBatchStreamBuilder::new(reader).await?;
        validate_file_metadata(&schema, builder.schema())?;
        let size = actual.file_size.ok_or(invalid("missing input size"))?;
        let spans = if count > 1 {
            row_group_offsets(builder.metadata())?
        } else {
            Vec::new()
        };
        let cut_row = |ordinal: u64| {
            let boundary =
                (u128::from(total_bytes) * u128::from(ordinal)).div_ceil(u128::from(count));
            row_at_byte(
                &spans,
                boundary.saturating_sub(u128::from(bytes_before)),
                size,
                actual.row_count,
            )
        };
        let mut stream = builder.with_batch_size(INSPECTION_BATCH_SIZE).build()?;
        let alignment = BatchSchemaAlignment::for_historical_segment(
            stream.schema().clone(),
            logical,
            index,
            policy,
        )?;
        let mut cut = cut_row(ordinal);
        let mut source_row = 0u64;
        while let Some(batch) = stream.try_next().await? {
            let batch = alignment.align_batch(&batch)?;
            let keys = batch.column(index_position);
            let mut start = 0;
            for row in 0..batch.num_rows() {
                if ordinal == count {
                    break;
                }
                if keys.is_null(row) {
                    continue;
                }
                let at_cut = u128::from(source_row) + row as u128 >= cut;
                if has_key && (at_cut || keys_left == count - ordinal) {
                    if row > start {
                        pending.writer.write(&batch.slice(start, row - start))?;
                    }
                    outputs.push(
                        pending
                            .finish(table, identity, &mut observed, attempt, files)
                            .await?,
                    );
                    pending =
                        PendingOutput::open(location, &schema, attempt, ordinal, files).await?;
                    ordinal += 1;
                    cut = cut_row(ordinal);
                    start = row;
                }
                has_key = true;
                keys_left = keys_left
                    .checked_sub(1)
                    .ok_or(invalid("more index keys than committed coverage"))?;
            }
            pending
                .writer
                .write(&batch.slice(start, batch.num_rows() - start))?;
            source_row += batch.num_rows() as u64;
        }
        if source_row != source.row_count {
            return Err(invalid("decoded row count differs from input"));
        }
        bytes_before += size;
    }
    outputs.push(
        pending
            .finish(table, identity, &mut observed, attempt, files)
            .await?,
    );
    if ordinal != count
        || observed != expected
        || outputs
            .iter()
            .map(|out| u128::from(out.row_count))
            .sum::<u128>()
            != u128::from(rows)
    {
        return Err(invalid(
            "replacement count, rows or coverage differ from the plan",
        ));
    }
    Ok(outputs)
}

struct PendingOutput {
    path: String,
    writer: ArrowWriter<storage::OutputSink>,
}

impl PendingOutput {
    async fn open(
        location: &TableLocation,
        schema: &SchemaRef,
        attempt: Uuid,
        ordinal: u64,
        files: &mut CompactionFiles,
    ) -> Result<Self, CompactError> {
        let path = format!("{ENTITY_REWRITE_DATA_DIR}/{attempt}/{ordinal:010}.parquet");
        let (sink, guard) =
            storage::open_new_rewrite_output(location.as_ref(), Path::new(&path), ordinal == 0)
                .await?;
        files.0.push(guard);
        let writer = ArrowWriter::try_new(
            sink,
            schema.clone(),
            Some(AppendWriterOptions::default().writer_properties()),
        )?;
        Ok(Self { path, writer })
    }

    async fn finish(
        self,
        table: &TimeSeriesTable,
        identity: &EntityIdentity,
        observed: &mut EntityCoverage,
        attempt: Uuid,
        files: &mut CompactionFiles,
    ) -> Result<SegmentMeta, CompactError> {
        let Self { writer, path } = self;
        let location = table.location();
        let index = table.index_spec();
        writer.into_inner()?.finish().await?;
        let (mut replacement, _) =
            segment_meta_from_parquet(location, Path::new(&path), index).await?;
        let coverage = compute_segment_entity_coverage(location, Path::new(&path), index).await?;
        if coverage.identity_count() != 1
            || coverage.get(identity).is_none_or(|c| c.is_empty())
            || observed.intersection_cardinality(&coverage) != 0
        {
            return Err(invalid("unexpected or overlapping replacement coverage"));
        }
        observed.union_inplace(&coverage);
        let bytes = entity_coverage_to_bytes(&coverage).map_err(CoverageSidecarError::from)?;
        let id =
            coverage_file_id_for_attempt(&segment_entity_coverage_id_v1(index, &bytes), &attempt);
        let sidecar = segment_coverage_key(&id).map_err(CoverageSidecarError::from)?;
        let mut sidecar_guard =
            FileCleanupGuard::new_disarmed(location.as_ref(), Path::new(&sidecar))?;
        if let Err(error) =
            write_coverage_sidecar_new_bytes(location, Path::new(&sidecar), &bytes).await
        {
            if error.storage_cleanup_failed() {
                sidecar_guard.arm();
                files.0.push(sidecar_guard);
            }
            return Err(error.into());
        }
        sidecar_guard.arm();
        files.0.push(sidecar_guard);
        if read_entity_coverage_sidecar(location, Path::new(&sidecar)).await? != coverage {
            return Err(CompactError::Invalid {
                reason: "staged sidecar differs from replacement coverage",
            });
        }
        replacement.entity_layout = SegmentEntityLayout::Single(identity.clone());
        replacement.coverage_path = Some(sidecar);
        Ok(replacement)
    }
}

#[cfg(test)]
mod tests;
