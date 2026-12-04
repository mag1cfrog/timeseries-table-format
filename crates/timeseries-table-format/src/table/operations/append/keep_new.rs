//! Whole-segment replacement planning for a single append commit attempt.

use super::{AppendError, Coverage, EntityCoverage, SegmentMeta, TimeSeriesTable};
use crate::{
    coverage::{index_interval::index_interval_id_for_value, io::read_coverage_sidecar},
    metadata::segments::SegmentEntityLayout,
    table::operations::coverage::CoverageRecoveryError,
};
use std::path::Path;

pub(super) enum IncomingCoverage<'a> {
    Global(&'a Coverage),
    ByEntity(&'a EntityCoverage),
}

impl TimeSeriesTable {
    pub(super) async fn fully_replaced_segments(
        &self,
        incoming: &SegmentMeta,
        coverage: IncomingCoverage<'_>,
        snapshot_matches: u128,
    ) -> Result<Vec<String>, AppendError> {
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
        let mut replaced = Vec::new();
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
            let matched_rows = match coverage {
                IncomingCoverage::Global(keys) => {
                    let old_keys = read_coverage_sidecar(self.location(), Path::new(path))
                        .await
                        .map_err(read_error)?;
                    u128::from(keys.intersection_cardinality(&old_keys))
                }
                IncomingCoverage::ByEntity(keys) => {
                    let old_keys = self
                        .read_and_validate_entity_coverage_sidecar(Path::new(path))
                        .await
                        .map_err(read_error)?;
                    keys.intersection_cardinality(&old_keys)
                }
            };
            if matched_rows == 0 {
                continue;
            }
            // Physical row count also protects old rows with a null ordered index.
            if matched_rows != u128::from(old.row_count) {
                return Err(AppendError::PartialSegmentReplacement {
                    segment_path: old.path.clone(),
                    matched_rows,
                    segment_rows: old.row_count,
                });
            }
            replaced.push(old.path.clone());
            segment_matches += matched_rows;
        }
        if segment_matches != snapshot_matches {
            return Err(AppendError::ReplacementCoverageMismatch {
                snapshot_matches,
                segment_matches,
            });
        }
        Ok(replaced)
    }
}
