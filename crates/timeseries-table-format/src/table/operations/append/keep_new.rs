//! Segment replacement and deletion-vector planning for a single append commit attempt.

use super::{AppendError, Coverage, EntityCoverage, SegmentMeta, TimeSeriesTable};
use crate::{
    coverage::index_interval::index_interval_id_for_value, metadata::segments::SegmentEntityLayout,
    table::operations::coverage::CoverageRecoveryError,
    table::operations::coverage::CoverageSource,
};
use crate::{
    coverage::{
        EntityIdentity,
        io::CoverageSidecarError,
        layout::{
            coverage_file_id_for_attempt, segment_coverage_id_v2, segment_coverage_key,
            segment_entity_coverage_id_v1,
        },
        serde::{coverage_to_bytes, entity_coverage_to_bytes},
    },
    formats::parquet::{
        deletion_vector,
        entity_coverage::{entity_arrays, entity_identity_at, ordered_index_array},
    },
    metadata::segments::DeletionVector,
    storage::open_parquet_reader,
};
use futures::TryStreamExt;
use parquet::arrow::{ProjectionMask, async_reader::ParquetRecordBatchStreamBuilder};
use roaring::RoaringTreemap;
use snafu::{IntoError, ResultExt};
use std::{collections::BTreeMap, path::Path};
use uuid::Uuid;

#[derive(Default)]
pub(super) struct ReplacementPlan {
    pub removed: Vec<String>,
    pub masked: Vec<SegmentMeta>,
    pub sidecars: Vec<(String, Vec<u8>)>,
}

pub(super) enum IncomingCoverage<'a> {
    Global(&'a Coverage),
    ByEntity(&'a EntityCoverage),
}

impl TimeSeriesTable {
    pub(super) async fn plan_segment_replacements(
        &self,
        incoming: &SegmentMeta,
        coverage: IncomingCoverage<'_>,
        snapshot_matches: u128,
    ) -> Result<ReplacementPlan, AppendError> {
        let incoming_keys = match coverage {
            IncomingCoverage::Global(keys) => u128::from(keys.cardinality()),
            IncomingCoverage::ByEntity(keys) => keys.cardinality(),
        };
        if incoming_keys != u128::from(incoming.row_count) {
            return Err(AppendError::NullKeepNewIndex {
                column: self.index.column.clone(),
            });
        }

        // Different raw timestamps or integers can still occupy the same interval.
        let interval_id = |value| index_interval_id_for_value(&self.index.kind, value);
        let first_interval = interval_id(&incoming.index_min)?;
        let last_interval = interval_id(&incoming.index_max)?;
        let mut plan = ReplacementPlan::default();
        let mut segment_matches = 0;
        for old in self.state.segments.values() {
            if interval_id(&old.index_max)? < first_interval
                || interval_id(&old.index_min)? > last_interval
            {
                continue;
            }
            if let (IncomingCoverage::ByEntity(keys), SegmentEntityLayout::Single(identity)) =
                (&coverage, &old.entity_layout)
                && keys.get(identity).is_none()
            {
                continue;
            }

            let path = old
                .coverage_path
                .as_deref()
                .ok_or_else(|| AppendError::missing_segment_coverage_path(old.path.clone()))?;
            let read_error = |source| {
                AppendError::segment_coverage_read_failed(old.path.clone(), path.to_owned(), source)
            };
            let (stored_keys, matched_rows) = match coverage {
                IncomingCoverage::Global(keys) => {
                    let old_keys = self
                        .read_global_coverage(Path::new(path), CoverageSource::Segment(old))
                        .await
                        .map_err(read_error)?;
                    (
                        u128::from(old_keys.cardinality()),
                        u128::from(keys.intersection_cardinality(&old_keys)),
                    )
                }
                IncomingCoverage::ByEntity(keys) => {
                    let old_keys = self
                        .read_entity_coverage(Path::new(path), CoverageSource::Segment(old))
                        .await
                        .map_err(read_error)?;
                    (
                        old_keys.cardinality(),
                        keys.intersection_cardinality(&old_keys),
                    )
                }
            };
            if stored_keys > u128::from(old.row_count) {
                return Err(AppendError::ReplacementKeysMismatch {
                    path: old.path.clone(),
                });
            }
            if matched_rows == 0 {
                continue;
            }
            if matched_rows == u128::from(old.row_count) {
                self.validate_full_replacement(old).await?;
                plan.removed.push(old.path.clone());
            } else {
                let count = self
                    .mask_rows(old, &mut plan, |identity, key| {
                        let Some((_, id)) = key else { return Ok(false) };
                        let keys = match &coverage {
                            IncomingCoverage::Global(keys) => Some(*keys),
                            IncomingCoverage::ByEntity(keys) => {
                                identity.and_then(|entity| keys.get(entity))
                            }
                        };
                        Ok(keys.is_some_and(|keys| keys.present().contains(id)))
                    })
                    .await?;
                if u128::from(count) != matched_rows {
                    return Err(AppendError::ReplacementKeysMismatch {
                        path: old.path.clone(),
                    });
                }
            }
            segment_matches += matched_rows;
        }
        if segment_matches != snapshot_matches {
            return Err(AppendError::ReplacementCoverageMismatch {
                snapshot_matches,
                segment_matches,
            });
        }
        Ok(plan)
    }

    pub(super) async fn validate_full_replacement(
        &self,
        segment: &SegmentMeta,
    ) -> Result<(), AppendError> {
        // Coverage omits null index values, so matching every key alone cannot prove
        // that every live physical row will be replaced.
        let mut file =
            open_parquet_reader(self.location().as_ref(), Path::new(&segment.path)).await?;
        let footer =
            file.get_metadata(None)
                .await
                .context(super::error::ReadReplacementKeysSnafu {
                    path: &segment.path,
                })?;
        let physical_rows = match &segment.deletion_vector {
            Some(vector) => {
                vector.read(self.location(), segment.row_count).await?;
                vector.physical_row_count
            }
            None => segment.row_count,
        };
        if u64::try_from(footer.file_metadata().num_rows()).ok() != Some(physical_rows) {
            return Err(AppendError::ReplacementKeysMismatch {
                path: segment.path.clone(),
            });
        }
        Ok(())
    }

    // Read only the keys. Positions in a deletion vector always refer to the
    // original physical file, even across repeated corrections.
    pub(super) async fn mask_rows(
        &self,
        old: &SegmentMeta,
        plan: &mut ReplacementPlan,
        mut remove: impl FnMut(
            Option<&EntityIdentity>,
            Option<(&crate::IndexValue, u64)>,
        ) -> Result<bool, AppendError>,
    ) -> Result<u64, AppendError> {
        let index = self.index_spec();
        let file = open_parquet_reader(self.location().as_ref(), Path::new(&old.path)).await?;
        let parquet_error = |source| {
            super::error::ReadReplacementKeysSnafu {
                path: old.path.clone(),
            }
            .into_error(source)
        };
        let builder = ParquetRecordBatchStreamBuilder::new(file)
            .await
            .map_err(parquet_error)?;
        let schema = builder.schema();
        let positions = index
            .entity_columns
            .iter()
            .chain(std::iter::once(&index.column))
            .map(|name| schema.index_of(name))
            .collect::<Result<Vec<_>, _>>()
            .context(super::ArrowInputSnafu)?;
        let projection = ProjectionMask::roots(builder.parquet_schema(), positions);
        let mut reader = builder
            .with_projection(projection)
            .build()
            .map_err(parquet_error)?;

        let (physical_rows, mut deleted) = match &old.deletion_vector {
            Some(vector) => (
                vector.physical_row_count,
                vector
                    .read(self.location(), old.row_count)
                    .await?
                    .into_treemap(),
            ),
            None => (old.row_count, RoaringTreemap::new()),
        };
        let mut live_global = RoaringTreemap::new();
        let mut live_entities = BTreeMap::<EntityIdentity, RoaringTreemap>::new();
        let mut position = 0;
        let mut matches = 0;
        while let Some(batch) = reader.try_next().await.map_err(parquet_error)? {
            let entities = entity_arrays(&batch, &old.path, &index.entity_columns)?;
            let ordered = ordered_index_array(&batch, &old.path, index)?;
            for row in 0..batch.num_rows() {
                let physical_row = position;
                position += 1;
                if deleted.contains(physical_row) {
                    continue;
                }
                let value = ordered.value(row, &old.path, index)?;
                let interval = value
                    .as_ref()
                    .map(|value| index_interval_id_for_value(&index.kind, value))
                    .transpose()?;
                let identity = if index.entity_columns.is_empty() {
                    None
                } else {
                    Some(entity_identity_at(&entities, row, &old.path)?)
                };
                if remove(identity.as_ref(), value.as_ref().zip(interval))? {
                    deleted.insert(physical_row);
                    matches += 1;
                    continue;
                }
                // An identity can retain rows even if its only remaining index values are null.
                let live = match identity {
                    Some(identity) => live_entities.entry(identity).or_default(),
                    None => &mut live_global,
                };
                if let Some(id) = interval {
                    live.insert(id);
                }
            }
        }
        if position != physical_rows {
            return Err(AppendError::ReplacementKeysMismatch {
                path: old.path.clone(),
            });
        }

        if matches == 0 {
            return Ok(0);
        }
        if matches == old.row_count {
            plan.removed.push(old.path.clone());
            return Ok(matches);
        }

        let mut masked = old.clone();
        masked.row_count = physical_rows - deleted.len();
        let deleted_bytes = coverage_to_bytes(&Coverage::from_treemap(deleted))
            .map_err(CoverageSidecarError::from)?;
        let attempt = Uuid::new_v4();
        let path = format!("{}/{attempt}.roar", deletion_vector::DIRECTORY);
        masked.deletion_vector = Some(DeletionVector {
            path: path.clone(),
            physical_row_count: physical_rows,
            checksum: blake3::hash(&deleted_bytes).to_hex().to_string(),
        });
        let (coverage_bytes, content_id) = if index.entity_columns.is_empty() {
            let bytes = coverage_to_bytes(&Coverage::from_treemap(live_global))
                .map_err(CoverageSidecarError::from)?;
            let id = segment_coverage_id_v2(index, &bytes);
            (bytes, id)
        } else {
            let mut coverage = EntityCoverage::empty();
            for (identity, keys) in live_entities {
                coverage.union_coverage(identity, Coverage::from_treemap(keys));
            }
            if coverage.identity_count() == 1
                && let Some((identity, _)) = coverage.iter().next()
            {
                masked.entity_layout = SegmentEntityLayout::Single(identity.clone());
            }
            let bytes = entity_coverage_to_bytes(&coverage).map_err(CoverageSidecarError::from)?;
            let id = segment_entity_coverage_id_v1(index, &bytes);
            (bytes, id)
        };
        let coverage_path =
            segment_coverage_key(&coverage_file_id_for_attempt(&content_id, &attempt))
                .map_err(CoverageSidecarError::from)?;
        masked.coverage_path = Some(coverage_path.clone());
        plan.sidecars.push((coverage_path, coverage_bytes));
        plan.sidecars.push((path, deleted_bytes));
        plan.masked.push(masked);
        Ok(matches)
    }
}
