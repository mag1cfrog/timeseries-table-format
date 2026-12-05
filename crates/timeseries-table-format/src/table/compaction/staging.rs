//! Stage a compaction plan without changing the table snapshot.

use std::{
    collections::{HashMap, HashSet},
    path::Path,
};

use futures::TryStreamExt;
use parquet::arrow::{ArrowWriter, async_reader::ParquetRecordBatchStreamBuilder};
use uuid::Uuid;

use super::{CompactError, CompactionGroup};
use crate::{
    batch_schema::{BatchSchemaAlignment, MissingColumnPolicy},
    coverage::{
        Coverage, EntityIdentity,
        io::{
            CoverageSidecarError, read_coverage_sidecar, read_entity_coverage_sidecar,
            write_coverage_sidecar_new_bytes,
        },
        layout::{
            coverage_file_id_for_attempt, segment_coverage_id_v2, segment_coverage_key,
            segment_entity_coverage_id_v1,
        },
        serde::{coverage_to_bytes, entity_coverage_to_bytes},
    },
    formats::parquet::{
        INSPECTION_BATCH_SIZE, compute_segment_coverage, compute_segment_entity_coverage,
        deletion_vector::with_visible_rows, segment_meta::inspect_segment,
    },
    metadata::{
        schema_compat::{SchemaCompatibilityError, require_table_schema, validate_file_metadata},
        segments::{SegmentEntityLayout, SegmentMeta},
    },
    storage::{self, FileCleanupGuard, layout::ENTITY_REWRITE_DATA_DIR},
    table::{AppendWriterOptions, TimeSeriesTable},
    transaction_log::CommitError,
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

/// One group's inputs and verified replacement awaiting publication.
/// Inputs can be live segments or files staged by the split phase of `optimize`.
pub(crate) struct StagedCompactionGroup<'a> {
    pub(crate) inputs: &'a [&'a SegmentMeta],
    pub(crate) output: SegmentMeta,
}

pub(crate) struct StagedCompaction<'a> {
    pub(crate) groups: Vec<StagedCompactionGroup<'a>>,
    pub(crate) files: CompactionFiles,
}

pub(crate) async fn stage_plan<'a>(
    table: &TimeSeriesTable,
    plan: &'a [CompactionGroup<'a>],
) -> Result<StagedCompaction<'a>, CompactError> {
    stage_plan_with_split_outputs(table, plan, &HashMap::new()).await
}

pub(crate) async fn stage_plan_with_split_outputs<'a>(
    table: &TimeSeriesTable,
    plan: &'a [CompactionGroup<'a>],
    split_outputs: &HashMap<&str, &SegmentMeta>,
) -> Result<StagedCompaction<'a>, CompactError> {
    table.ensure_write_compatible()?;
    let mut files = CompactionFiles::default();
    match stage_groups(table, plan, split_outputs, &mut files).await {
        Ok(groups) => Ok(StagedCompaction { groups, files }),
        Err(source) => {
            let source = table
                .expired_rewrite_conflict(&source)
                .await
                .map(CompactError::from)
                .unwrap_or(source);
            let failures = files.cleanup();
            Err(source.with_cleanup_failures(failures))
        }
    }
}

impl TimeSeriesTable {
    /// Only missing files referenced by this snapshot can turn a staging error into a conflict.
    pub(crate) async fn expired_rewrite_conflict(
        &self,
        error: &(dyn std::error::Error + Sync + 'static),
    ) -> Option<CommitError> {
        let storage::StorageError::NotFound { path, .. } = snafu::ChainCompat::new(error)
            .find_map(|cause| cause.downcast_ref::<storage::StorageError>())?
        else {
            return None;
        };
        let missing = Path::new(path);
        let input = self.state().segments.values().any(|segment| {
            Path::new(&segment.path) == missing
                || segment.coverage_path.as_deref().map(Path::new) == Some(missing)
                || segment
                    .deletion_vector
                    .as_ref()
                    .is_some_and(|v| Path::new(&v.path) == missing)
        });
        if input
            && let Err(conflict @ CommitError::Conflict { .. }) = self
                .log
                .check_writer_snapshot_retained(self.state().version)
                .await
        {
            return Some(conflict);
        }
        None
    }
}

async fn stage_groups<'a>(
    table: &TimeSeriesTable,
    plan: &'a [CompactionGroup<'a>],
    split_outputs: &HashMap<&str, &SegmentMeta>,
    files: &mut CompactionFiles,
) -> Result<Vec<StagedCompactionGroup<'a>>, CompactError> {
    let mut paths = HashSet::new();
    let mut staged = Vec::new();
    for group in plan {
        let Some(first) = group.inputs.first() else {
            return Err(invalid("empty input group"));
        };
        let identity = match &first.entity_layout {
            SegmentEntityLayout::Single(identity) => Some(identity),
            SegmentEntityLayout::NotApplicable => None,
            SegmentEntityLayout::Mixed => return Err(invalid("cannot compact a mixed segment")),
        };
        if group.inputs.len() < 2 {
            return Err(invalid("a merge needs at least two inputs"));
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
        let output = stage_group(table, group, identity, files).await?;
        staged.push(StagedCompactionGroup {
            inputs: &group.inputs,
            output,
        });
    }
    Ok(staged)
}

async fn read_input_coverage_and_row_count(
    table: &TimeSeriesTable,
    group: &CompactionGroup<'_>,
    identity: Option<&EntityIdentity>,
) -> Result<(Coverage, u64), CompactError> {
    let location = table.location();
    let mut expected = Coverage::empty();
    let mut rows = 0u64;
    for &source in &group.inputs {
        let sidecar = source
            .coverage_path
            .as_deref()
            .ok_or(invalid("source has no coverage sidecar"))?;
        storage::ensure_canonical_relative_storage_path(sidecar)?;
        if let Some(identity) = identity {
            let coverage = read_entity_coverage_sidecar(location, Path::new(sidecar)).await?;
            let intervals = coverage
                .get(identity)
                .filter(|_| coverage.identity_count() == 1)
                .ok_or(invalid("unexpected source entity"))?;
            add_source_coverage(&mut expected, intervals)?;
        } else {
            let coverage = read_coverage_sidecar(location, Path::new(sidecar)).await?;
            add_source_coverage(&mut expected, &coverage)?;
        }
        rows = rows
            .checked_add(source.row_count)
            .ok_or(invalid("input row count overflow"))?;
    }
    Ok((expected, rows))
}

fn add_source_coverage(expected: &mut Coverage, source: &Coverage) -> Result<(), CompactError> {
    if expected.intersection_cardinality(source) != 0 {
        return Err(invalid("overlapping source coverage"));
    }
    expected.union_inplace(source);
    Ok(())
}

fn validate_source_metadata(
    expected: &SegmentMeta,
    found: &SegmentMeta,
) -> Result<(), CompactError> {
    let physical_rows = expected
        .deletion_vector
        .as_ref()
        .map_or(expected.row_count, |vector| vector.physical_row_count);
    let (field, expected_value, found_value) = if physical_rows != found.row_count {
        (
            "row_count",
            physical_rows.to_string(),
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
    identity: Option<&EntityIdentity>,
    files: &mut CompactionFiles,
) -> Result<SegmentMeta, CompactError> {
    let location = table.location();
    let index = table.index_spec();
    let (expected, rows) = read_input_coverage_and_row_count(table, group, identity).await?;
    let logical = require_table_schema(&table.state().table_meta)?;
    let schema = logical.to_arrow_schema_ref().map_err(|source| {
        SchemaCompatibilityError::RegisteredSchemaConversion {
            source: Box::new(source),
        }
    })?;
    let policy = MissingColumnPolicy::from_table_requirements(&table.state().table_meta);
    let attempt = Uuid::new_v4();
    let path = format!("{ENTITY_REWRITE_DATA_DIR}/{attempt}/0000000000.parquet");
    let (sink, guard) =
        storage::open_new_rewrite_output(location.as_ref(), Path::new(&path), true).await?;
    files.0.push(guard);
    let mut writer = ArrowWriter::try_new(
        sink,
        schema.clone(),
        Some(AppendWriterOptions::default().writer_properties()),
    )?;
    for &source in &group.inputs {
        let source_path = Path::new(&source.path);
        storage::ensure_canonical_relative_storage_path(&source.path)?;
        let (actual, _) = inspect_segment(location, source_path, index, Some(source)).await?;
        validate_source_metadata(source, &actual)?;
        let reader = storage::open_parquet_reader(location.as_ref(), source_path).await?;
        let builder = ParquetRecordBatchStreamBuilder::new(reader).await?;
        validate_file_metadata(&schema, builder.schema())?;
        let selection = source.visible_row_selection(location).await?;
        let mut stream =
            with_visible_rows(builder.with_batch_size(INSPECTION_BATCH_SIZE), selection)?
                .build()?;
        let alignment = BatchSchemaAlignment::for_historical_segment(
            stream.schema().clone(),
            logical,
            index,
            policy,
        )?;
        let mut source_row = 0u64;
        while let Some(batch) = stream.try_next().await? {
            let batch = alignment.align_batch(&batch)?;
            writer.write(&batch)?;
            source_row += batch.num_rows() as u64;
        }
        if source_row != source.row_count {
            return Err(invalid("decoded row count differs from input"));
        }
    }
    writer.into_inner()?.finish().await?;
    let (mut replacement, _) = inspect_segment(
        location,
        Path::new(&path),
        index,
        group.inputs.first().copied(),
    )
    .await?;
    if replacement.row_count != rows {
        return Err(invalid("merged row count differs from the inputs"));
    }
    let (bytes, content_id) = if let Some(identity) = identity {
        let coverage = compute_segment_entity_coverage(location, Path::new(&path), index).await?;
        if coverage.identity_count() != 1 || coverage.get(identity) != Some(&expected) {
            return Err(invalid("merged entity coverage differs from the inputs"));
        }
        let bytes = entity_coverage_to_bytes(&coverage).map_err(CoverageSidecarError::from)?;
        let id = segment_entity_coverage_id_v1(index, &bytes);
        replacement.entity_layout = SegmentEntityLayout::Single(identity.clone());
        (bytes, id)
    } else {
        let coverage = compute_segment_coverage(location, Path::new(&path), index).await?;
        if coverage != expected {
            return Err(invalid("merged global coverage differs from the inputs"));
        }
        let bytes = coverage_to_bytes(&coverage).map_err(CoverageSidecarError::from)?;
        let id = segment_coverage_id_v2(index, &bytes);
        replacement.entity_layout = SegmentEntityLayout::NotApplicable;
        (bytes, id)
    };
    let id = coverage_file_id_for_attempt(&content_id, &attempt);
    let sidecar = segment_coverage_key(&id).map_err(CoverageSidecarError::from)?;
    let mut sidecar_guard = FileCleanupGuard::new_disarmed(location.as_ref(), Path::new(&sidecar))?;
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
    if storage::read_all_bytes(location.as_ref(), Path::new(&sidecar)).await? != bytes {
        return Err(CompactError::Invalid {
            reason: "staged sidecar differs from replacement coverage",
        });
    }
    replacement.coverage_path = Some(sidecar);
    Ok(replacement)
}

#[cfg(test)]
mod tests;
