//! Strict, single-commit corrections to a half-open range of one identity.
use std::{collections::BTreeMap, path::Path};

use arrow::array::RecordBatchReader;
use snafu::{Backtrace, ResultExt, Snafu};

use super::{
    AppendError, AppendTelemetry, AppendWriter, AppendWriterOptions, Coverage,
    CoverageSidecarError, EntityCoverage, ExistingRowPolicy, IntoRecordBatchReader, SegmentChanges,
    SegmentEntityLayout, SegmentMeta, TableError, TimeSeriesTable, checked_next_version,
    coverage_to_bytes, ensure_existing_segments_have_coverage, entity_coverage_to_bytes,
    keep_new::ReplacementPlan,
};
use crate::{
    IndexValue, IndexValueError,
    coverage::{
        EntityIdentity, EntityValue, RoaringTreemap,
        index_interval::{IndexIntervalMappingError, index_interval_id_range},
    },
    metadata::index::validate_index_range,
    table::{
        CoverageQueryError,
        error::RangeChangeSnafu,
        operations::coverage::{CoverageRecoveryError, CoverageSource},
    },
    transaction_log::{CommitError, log_store::validate_commit_metadata_size},
};

/// Outcome of a deletion or replacement. Counts include unchanged values
/// supplied again as part of a complete replacement.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RangeChangeReport {
    /// Snapshot selected by the caller.
    pub starting_version: u64,
    /// New version, or the starting version for a deletion with no matches.
    pub committed_version: u64,
    /// Previously visible rows removed from this range.
    pub rows_removed: u64,
    /// New rows written to the range. Always zero for deletion.
    pub rows_written: u64,
    /// True when a deletion matched nothing and made no commit.
    pub no_op: bool,
}

/// Validation, staging and publication failures for range changes.
#[derive(Debug, Snafu)]
#[snafu(module)]
#[non_exhaustive]
pub enum RangeChangeError {
    /// Table versions start at one.
    #[snafu(display("Range expected_version must be greater than zero"))]
    ZeroVersion,

    /// Invalid or mismatched ordered-index bounds.
    #[snafu(context(false), display("Invalid correction range: {source}"))]
    Bounds {
        /// Range validation error.
        source: IndexValueError,
    },
    /// Missing, extra or mistyped entity components.
    #[snafu(context(false), display("Invalid range entity: {source}"))]
    Entity {
        /// Entity validation error.
        #[snafu(source(from(CoverageQueryError, Box::new)), backtrace)]
        source: Box<CoverageQueryError>,
    },
    /// A replacement requires at least one row to distinguish it from a deletion.
    #[snafu(display("Empty replacement input. Use delete_range to clear a range"))]
    EmptyReplacement,
    /// Failed to validate the expected version or commit metadata.
    #[snafu(context(false), display("Range transaction failed: {source}"))]
    Transaction {
        /// Underlying transaction log failure.
        #[snafu(backtrace)]
        source: CommitError,
    },
    /// A shared segment writer, coverage check or transaction failed.
    #[snafu(context(false), display("Range write failed: {source}"))]
    Write {
        /// Includes any errors during cleanup of unpublished artifacts.
        #[snafu(source(from(AppendError, Box::new)), backtrace)]
        source: Box<AppendError>,
    },
}

struct Scope {
    identity: Option<EntityIdentity>,
    start: IndexValue,
    end: IndexValue,
}

impl Scope {
    fn contains(&self, value: &IndexValue) -> Result<bool, AppendError> {
        let invalid = |source| IndexIntervalMappingError::IndexValue { source };
        Ok(!value.compare(&self.start).map_err(invalid)?.is_lt()
            && value.compare(&self.end).map_err(invalid)?.is_lt())
    }

    fn may_contain_entity(&self, layout: &SegmentEntityLayout) -> bool {
        match (layout, self.identity.as_ref()) {
            (SegmentEntityLayout::Single(stored), Some(wanted)) => stored == wanted,
            (
                SegmentEntityLayout::Sorted {
                    entity_min,
                    entity_max,
                },
                Some(wanted),
            ) => entity_min.as_ref() <= wanted && wanted <= entity_max.as_ref(),
            _ => true,
        }
    }

    async fn plan(self, table: &TimeSeriesTable) -> Result<Removal, AppendError> {
        ensure_existing_segments_have_coverage(&table.state)?;
        let mut plan = ReplacementPlan::default();
        let mut removed = RoaringTreemap::new();
        // A raw timestamp bound can extend beyond the representable bucket
        // domain. In that case keep the raw comparisons and skip this pruning.
        let buckets = index_interval_id_range(&table.index.kind, &self.start, &self.end).ok();
        for old in table.state.segments.values() {
            let invalid = |source| IndexIntervalMappingError::IndexValue { source };
            if old.index_max.compare(&self.start).map_err(invalid)?.is_lt()
                || !old.index_min.compare(&self.end).map_err(invalid)?.is_lt()
                || !self.may_contain_entity(&old.entity_layout)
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
            let keys = match &self.identity {
                None => table
                    .read_global_coverage(Path::new(path), CoverageSource::Segment(old))
                    .await
                    .map_err(read_error)?,
                Some(identity) => {
                    let coverage = table
                        .read_entity_coverage(Path::new(path), CoverageSource::Segment(old))
                        .await
                        .map_err(read_error)?;
                    let Some(keys) = coverage.into_identity(identity) else {
                        continue;
                    };
                    keys
                }
            };
            if keys.is_empty()
                || buckets
                    .as_ref()
                    .is_some_and(|range| keys.covered_cardinality(range) == 0)
            {
                continue;
            }
            let mismatch = || AppendError::ReplacementKeysMismatch {
                path: old.path.clone(),
            };
            if keys.cardinality() > old.row_count {
                return Err(mismatch());
            }
            // A complete file can be retired without decoding its rows. A
            // nullable index can leave unaddressed rows even in a single entity.
            if keys.cardinality() == old.row_count
                && self.contains(&old.index_min)?
                && self.contains(&old.index_max)?
            {
                table.validate_full_replacement(old).await?;
                if removed.intersection_len(keys.present()) != 0 {
                    return Err(mismatch());
                }
                removed |= keys.into_treemap();
                plan.removed.push(old.path.clone());
                continue;
            }
            // Boundaries may split an interval. Compare raw values and subtract
            // only the exact interval IDs of the visible rows that matched.
            table
                .mask_rows(old, &mut plan, |identity, value, id| {
                    if identity != self.identity.as_ref() || !self.contains(value)? {
                        return Ok(false);
                    }
                    if !keys.present().contains(id) || !removed.insert(id) {
                        return Err(mismatch());
                    }
                    Ok(true)
                })
                .await?;
        }
        Ok(Removal {
            scope: self,
            plan,
            removed: Coverage::from_treemap(removed),
        })
    }
}

pub(super) struct Removal {
    scope: Scope,
    pub(super) plan: ReplacementPlan,
    removed: Coverage,
}

impl Removal {
    pub(super) fn validate_input(
        &self,
        meta: &SegmentMeta,
        layout: &SegmentEntityLayout,
        keys: u128,
    ) -> Result<(), AppendError> {
        let matches = match layout {
            SegmentEntityLayout::NotApplicable => self.scope.identity.is_none(),
            SegmentEntityLayout::Single(id) => Some(id) == self.scope.identity.as_ref(),
            _ => false,
        };
        if !matches
            || keys != u128::from(meta.row_count)
            || !self.scope.contains(&meta.index_min)?
            || !self.scope.contains(&meta.index_max)?
        {
            return Err(AppendError::ReplacementOutsideRange);
        }
        Ok(())
    }

    fn check_snapshot(&self, keys: Option<&Coverage>) -> Result<(), AppendError> {
        let found = keys.map_or(0, |keys| keys.intersection_cardinality(&self.removed));
        if found != self.removed.cardinality() {
            return Err(AppendError::ReplacementCoverageMismatch {
                segment_matches: self.removed.cardinality().into(),
                snapshot_matches: found.into(),
            });
        }
        Ok(())
    }

    pub(super) fn subtract_entity(&self, coverage: &mut EntityCoverage) -> Result<(), AppendError> {
        let Some(id) = self.scope.identity.as_ref() else {
            return Err(AppendError::ReplacementOutsideRange);
        };
        self.check_snapshot(coverage.get(id))?;
        coverage.subtract(id, &self.removed);
        Ok(())
    }

    pub(super) fn subtract_global(&self, coverage: &mut Coverage) -> Result<(), AppendError> {
        self.check_snapshot(Some(coverage))?;
        coverage.subtract(&self.removed);
        Ok(())
    }

    async fn snapshot_after_delete(&self, table: &TimeSeriesTable) -> Result<Vec<u8>, AppendError> {
        let bytes = if self.scope.identity.is_some() {
            let mut keys = table
                .load_entity_coverage_with_recovery::<AppendError>()
                .await?;
            self.subtract_entity(&mut keys)?;
            entity_coverage_to_bytes(&keys)
        } else {
            let mut keys = table
                .load_global_coverage_with_recovery::<AppendError>()
                .await?;
            self.subtract_global(&mut keys)?;
            coverage_to_bytes(&keys)
        };
        Ok(bytes.map_err(CoverageSidecarError::from)?)
    }
}

impl TimeSeriesTable {
    async fn range_removal(
        &self,
        entity: &[(&str, EntityValue)],
        start: IndexValue,
        end: IndexValue,
        expected: u64,
    ) -> Result<Removal, RangeChangeError> {
        if expected == 0 {
            return Err(RangeChangeError::ZeroVersion);
        }
        self.check_append_support()?;
        if self.state.version != expected {
            return Err(CommitError::Conflict {
                expected,
                found: self.state.version,
                backtrace: Backtrace::capture(),
            }
            .into());
        }
        validate_index_range(&self.index.kind, &start, &end)?;
        let identity = if entity.is_empty() && self.index.entity_columns.is_empty() {
            None
        } else if self.state.table_meta.logical_schema.is_none() && self.state.segments.is_empty() {
            Some(self.ordered_entity_identity(entity)?)
        } else {
            Some(self.resolve_entity_identity(entity)?)
        };
        self.log.check_current_version(expected).await?;
        let scope = Scope {
            identity,
            start,
            end,
        };
        Ok(self.read_append_snapshot(scope.plan(self)).await?)
    }

    /// Delete visible rows with a raw index in `[start, end)` for one complete
    /// entity. Pass `&[]` for a table without entity columns. Null indexes stay.
    /// Both this handle and the published table must match `expected_version`.
    /// A deletion with no matches checks the version and creates no commit.
    pub async fn delete_range(
        &mut self,
        entity: &[(&str, EntityValue)],
        start: impl Into<IndexValue>,
        end: impl Into<IndexValue>,
        expected_version: u64,
    ) -> Result<RangeChangeReport, TableError> {
        let result: Result<_, RangeChangeError> = async {
            let removal = self
                .range_removal(entity, start.into(), end.into(), expected_version)
                .await?;
            let rows_removed = removal.removed.cardinality();
            let committed_version = if rows_removed == 0 {
                self.log.check_current_version(expected_version).await?;
                expected_version
            } else {
                let snapshot = self
                    .read_append_snapshot(removal.snapshot_after_delete(self))
                    .await?;
                self.publish_changes(
                    SegmentChanges {
                        next_version: checked_next_version(expected_version)?,
                        operation: "delete_range",
                        replacements: removal.plan,
                        addition: None,
                        updated_meta: None,
                        commit_metadata: BTreeMap::new(),
                        snapshot,
                    },
                    &mut AppendTelemetry::for_current_subscriber(),
                )
                .await?
            };
            Ok(RangeChangeReport {
                starting_version: expected_version,
                committed_version,
                rows_removed,
                rows_written: 0,
                no_op: rows_removed == 0,
            })
        }
        .await;
        result.context(RangeChangeSnafu)
    }

    /// Replace a complete entity's rows in `[start, end)` in one commit.
    /// Omitted rows disappear. All input rows must belong to the selected
    /// entity and range. Use `&[]` on a table without entity columns.
    /// Empty input is rejected. Use [`Self::delete_range`] for an explicit deletion.
    /// The version check is strict, including when the source is an append request.
    /// On an ambiguous commit, reopen and check history before retrying.
    pub async fn replace_range<S, K>(
        &mut self,
        mut source: S,
        entity: &[(&str, EntityValue)],
        start: impl Into<IndexValue>,
        end: impl Into<IndexValue>,
        expected_version: u64,
    ) -> Result<RangeChangeReport, TableError>
    where
        S: IntoRecordBatchReader<K>,
    {
        let result: Result<_, RangeChangeError> = async {
            let removal = self
                .range_removal(entity, start.into(), end.into(), expected_version)
                .await?;
            let rows_removed = removal.removed.cardinality();
            let next_version = checked_next_version(expected_version)?;
            let metadata = source.take_commit_metadata();
            validate_commit_metadata_size(&metadata)?;
            let options = AppendWriterOptions::from_source(&source).validate()?;
            let reader = source.into_record_batch_reader()?;
            let mut writer = AppendWriter::new(
                self,
                reader.schema(),
                options,
                ExistingRowPolicy::Reject,
                AppendTelemetry::for_current_subscriber(),
            )?;
            if let Err(error) = writer.write_reader(reader).await {
                return Err(writer.discard(error).await.into());
            }
            let (pending, mut telemetry) = writer
                .into_pending()
                .ok_or(RangeChangeError::EmptyReplacement)?;
            let mut finished = pending.finish(self, metadata, &mut telemetry).await?;
            let report = match self
                .publish_segment(
                    &mut finished,
                    next_version,
                    ExistingRowPolicy::Reject,
                    Some(removal),
                    &mut telemetry,
                )
                .await
            {
                Ok(report) => report,
                Err(error @ AppendError::CommitAmbiguous { .. }) => return Err(error.into()),
                Err(error) => {
                    return Err(finished.rollback(self, error, &mut telemetry).await.into());
                }
            };
            Ok(RangeChangeReport {
                starting_version: expected_version,
                committed_version: report.committed_version,
                rows_removed,
                rows_written: report.row_count,
                no_op: false,
            })
        }
        .await;
        result.context(RangeChangeSnafu)
    }
}
