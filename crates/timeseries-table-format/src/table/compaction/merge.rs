//! Stage a many-to-one compaction group without changing the table snapshot.

use std::{collections::HashSet, path::Path};

use futures::TryStreamExt;
use parquet::arrow::{ArrowWriter, async_reader::ParquetRecordBatchStreamBuilder};
use snafu::Snafu;
use uuid::Uuid;

use super::CompactionGroup;
use crate::{
    batch_schema::{BatchSchemaAlignment, MissingColumnPolicy},
    coverage::{
        EntityCoverage,
        io::{
            CoverageSidecarError, read_entity_coverage_sidecar, write_coverage_sidecar_new_bytes,
        },
        layout::{
            coverage_file_id_for_attempt, segment_coverage_key, segment_entity_coverage_id_v1,
        },
        serde::entity_coverage_to_bytes,
    },
    formats::parquet::{
        INSPECTION_BATCH_SIZE, SegmentCoverageError, compute_segment_entity_coverage,
        segment_meta::segment_meta_from_parquet,
    },
    metadata::{
        schema_compat::{SchemaCompatibilityError, require_table_schema, validate_file_metadata},
        segments::{SegmentEntityLayout, SegmentMeta},
    },
    storage::{self, FileCleanupGuard, layout::ENTITY_REWRITE_DATA_DIR},
    table::{AppendWriterOptions, TimeSeriesTable},
};

#[derive(Debug, Snafu)]
#[snafu(module)]
pub(crate) enum MergeError {
    #[snafu(display("Invalid compaction merge: {reason}"))]
    Invalid { reason: &'static str },
    #[snafu(context(false))]
    Protocol { source: crate::TableProtocolError },
    #[snafu(context(false))]
    Schema {
        #[snafu(source(from(SchemaCompatibilityError, Box::new)))]
        source: Box<SchemaCompatibilityError>,
    },
    #[snafu(context(false))]
    Storage { source: storage::StorageError },
    #[snafu(context(false))]
    Parquet {
        source: parquet::errors::ParquetError,
    },
    #[snafu(context(false))]
    Arrow { source: arrow::error::ArrowError },
    #[snafu(context(false))]
    Inspection {
        source: crate::transaction_log::SegmentError,
    },
    #[snafu(context(false))]
    Coverage { source: SegmentCoverageError },
    #[snafu(context(false))]
    Sidecar { source: CoverageSidecarError },
}

/// Dropping the result removes both private objects. Source files stay live.
pub(crate) struct StagedMerge {
    pub(crate) replacement: SegmentMeta,
    _data: FileCleanupGuard,
    _sidecar: FileCleanupGuard,
}

pub(crate) async fn stage_merge(
    table: &TimeSeriesTable,
    group: &CompactionGroup<'_>,
) -> Result<StagedMerge, MergeError> {
    table.ensure_write_compatible()?;
    if group.output_files != 1 || group.inputs.len() < 2 {
        return Err(MergeError::Invalid {
            reason: "expected multiple inputs and one output",
        });
    }
    let SegmentEntityLayout::Single(identity) = &group.inputs[0].entity_layout else {
        return Err(MergeError::Invalid {
            reason: "expected a single entity",
        });
    };
    let state = table.state();
    let mut paths = HashSet::new();
    for &source in &group.inputs {
        if state.segments.get(&source.path) != Some(source)
            || source.entity_layout != group.inputs[0].entity_layout
            || !paths.insert(&source.path)
        {
            return Err(MergeError::Invalid {
                reason: "inputs must be distinct live segments of the same entity",
            });
        }
    }

    let logical = require_table_schema(&state.table_meta)?;
    let schema = logical.to_arrow_schema_ref().map_err(|source| {
        SchemaCompatibilityError::RegisteredSchemaConversion {
            source: Box::new(source),
        }
    })?;
    let policy = MissingColumnPolicy::from_table_requirements(&state.table_meta);
    let index = table.index_spec();
    let location = table.location();
    let attempt = Uuid::new_v4();
    let path = format!("{ENTITY_REWRITE_DATA_DIR}/{attempt}/0000000000.parquet");
    let mut data_guard = FileCleanupGuard::new_disarmed(location.as_ref(), Path::new(&path))?;
    let sink = storage::open_new_output_sink(location.as_ref(), Path::new(&path)).await?;
    let mut writer = ArrowWriter::try_new(
        sink,
        schema.clone(),
        Some(AppendWriterOptions::default().writer_properties()),
    )?;
    let mut expected = EntityCoverage::empty();
    let mut rows = 0u64;
    for &source in &group.inputs {
        let sidecar = source.coverage_path.as_deref().ok_or(MergeError::Invalid {
            reason: "source has no coverage sidecar",
        })?;
        storage::ensure_canonical_relative_storage_path(sidecar)?;
        let coverage = read_entity_coverage_sidecar(location, Path::new(sidecar)).await?;
        if coverage.identity_count() != 1
            || coverage.get(identity).is_none_or(|c| c.is_empty())
            || expected.intersection_cardinality(&coverage) != 0
        {
            return Err(MergeError::Invalid {
                reason: "unexpected or overlapping source coverage",
            });
        }
        expected.union_inplace(&coverage);
        let source_path = Path::new(&source.path);
        storage::ensure_canonical_relative_storage_path(&source.path)?;
        let (actual, _) = segment_meta_from_parquet(location, source_path, index).await?;
        if actual.row_count != source.row_count
            || actual.index_min != source.index_min
            || actual.index_max != source.index_max
            || actual.file_size != source.file_size
        {
            return Err(MergeError::Invalid {
                reason: "source Parquet metadata differs from snapshot",
            });
        }
        let reader = storage::open_parquet_reader(location.as_ref(), source_path).await?;
        let builder = ParquetRecordBatchStreamBuilder::new(reader).await?;
        validate_file_metadata(&schema, builder.schema())?;
        let mut stream = builder.with_batch_size(INSPECTION_BATCH_SIZE).build()?;
        let alignment = BatchSchemaAlignment::for_historical_segment(
            stream.schema().clone(),
            logical,
            index,
            policy,
        )?;
        while let Some(batch) = stream.try_next().await? {
            writer.write(&alignment.align_batch(&batch)?)?;
        }
        rows = rows
            .checked_add(source.row_count)
            .ok_or(MergeError::Invalid {
                reason: "input row count overflow",
            })?;
    }
    writer.into_inner()?.finish().await?;
    data_guard.arm();

    let (mut replacement, _) = segment_meta_from_parquet(location, Path::new(&path), index).await?;
    let coverage = compute_segment_entity_coverage(location, Path::new(&path), index).await?;
    if replacement.row_count != rows || coverage != expected {
        return Err(MergeError::Invalid {
            reason: "replacement row count or coverage differs from inputs",
        });
    }
    let bytes = entity_coverage_to_bytes(&coverage).map_err(CoverageSidecarError::from)?;
    let id = coverage_file_id_for_attempt(&segment_entity_coverage_id_v1(index, &bytes), &attempt);
    let sidecar = segment_coverage_key(&id).map_err(CoverageSidecarError::from)?;
    let mut sidecar_guard = FileCleanupGuard::new_disarmed(location.as_ref(), Path::new(&sidecar))?;
    if let Err(error) =
        write_coverage_sidecar_new_bytes(location, Path::new(&sidecar), &bytes).await
    {
        if error.storage_cleanup_failed() {
            sidecar_guard.arm();
        }
        return Err(error.into());
    }
    sidecar_guard.arm();
    if read_entity_coverage_sidecar(location, Path::new(&sidecar)).await? != coverage {
        return Err(MergeError::Invalid {
            reason: "staged sidecar differs from replacement coverage",
        });
    }
    replacement.entity_layout = SegmentEntityLayout::Single(identity.clone());
    replacement.coverage_path = Some(sidecar);
    Ok(StagedMerge {
        replacement,
        _data: data_guard,
        _sidecar: sidecar_guard,
    })
}

#[cfg(test)]
mod tests;
