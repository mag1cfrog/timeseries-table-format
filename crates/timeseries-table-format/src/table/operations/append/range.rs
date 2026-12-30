//! Strict, single-commit corrections to a half-open range of one identity.
use std::{collections::BTreeMap, path::Path};

use arrow::array::{RecordBatch, RecordBatchReader};
use snafu::{ResultExt, Snafu};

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

    /// The handle does not select the snapshot the caller intended to change.
    #[snafu(display("Range snapshot mismatch: expected version {expected}, handle is {found}"))]
    SnapshotMismatch {
        /// Version supplied by the caller.
        expected: u64,
        /// Version of this handle, independent of the published version.
        found: u64,
    },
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
    /// Publication may have succeeded. Reopen and check history before retrying.
    #[snafu(display(
        "Range commit outcome is ambiguous. Reopen and reconcile before retrying. {source}"
    ))]
    CommitAmbiguous {
        /// Preserved replacement file, or None for a deletion.
        segment_path: Option<String>,
        /// The transaction log could not establish the final outcome.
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

// Reject null keys before Parquet metadata inference. A file or entity
// with no observed index would otherwise report a different staging error.
fn validate_non_null_keys(
    index: &crate::IndexSpec,
    batch: &RecordBatch,
) -> Result<(), AppendError> {
    for name in std::iter::once(&index.column).chain(&index.entity_columns) {
        if batch
            .column_by_name(name)
            .is_some_and(|column| column.null_count() != 0)
        {
            return Err(AppendError::ReplacementOutsideRange);
        }
    }
    Ok(())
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

    fn overlaps(&self, old: &SegmentMeta) -> Result<bool, AppendError> {
        let invalid = |source| IndexIntervalMappingError::IndexValue { source };
        Ok(
            !old.index_max.compare(&self.start).map_err(invalid)?.is_lt()
                && old.index_min.compare(&self.end).map_err(invalid)?.is_lt(),
        )
    }

    async fn segment_keys(
        &self,
        table: &TimeSeriesTable,
        old: &SegmentMeta,
    ) -> Result<Option<Coverage>, AppendError> {
        let path = old
            .coverage_path
            .as_deref()
            .ok_or_else(|| AppendError::missing_segment_coverage_path(old.path.clone()))?;
        let read_error = |source| {
            AppendError::segment_coverage_read_failed(old.path.clone(), path.to_owned(), source)
        };
        let source = CoverageSource::Segment(old);
        let path = Path::new(path);
        match &self.identity {
            None => table
                .read_global_coverage(path, source)
                .await
                .map(Some)
                .map_err(read_error),
            Some(id) => Ok(table
                .read_entity_coverage(path, source)
                .await
                .map_err(read_error)?
                .into_identity(id)),
        }
    }

    async fn plan(self, table: &TimeSeriesTable) -> Result<Removal, AppendError> {
        ensure_existing_segments_have_coverage(&table.state)?;
        let mut plan = ReplacementPlan::default();
        let mut removed = RoaringTreemap::new();
        let mut matched_rows = 0_u128;
        // A raw timestamp bound can extend beyond the representable bucket
        // domain. In that case keep the raw comparisons and skip this pruning.
        let buckets = index_interval_id_range(&table.index.kind, &self.start, &self.end).ok();
        let mut null_index_survives = false;
        for old in table.state.segments.values() {
            if !self.may_contain_entity(&old.entity_layout) || !self.overlaps(old)? {
                continue;
            }
            let Some(keys) = self.segment_keys(table, old).await? else {
                continue;
            };
            if keys.is_empty() {
                null_index_survives = true;
                continue;
            }
            if buckets
                .as_ref()
                .is_some_and(|range| keys.covered_cardinality(range) == 0)
            {
                continue;
            }
            let mismatch = || AppendError::ReplacementKeysMismatch {
                path: old.path.clone(),
            };
            let key_count = keys.cardinality();
            if key_count > old.row_count {
                return Err(mismatch());
            }
            // A complete file can be retired without decoding its rows. A
            // nullable index can leave unaddressed rows even in a single entity.
            if key_count == old.row_count
                && self.contains(&old.index_min)?
                && self.contains(&old.index_max)?
            {
                table.validate_full_replacement(old).await?;
                // Borrow the right operand. The owned union and a per-file
                // intersection both rescan every accumulated partition.
                removed |= keys.present();
                matched_rows += u128::from(old.row_count);
                plan.removed.push(old.path.clone());
                continue;
            }
            // Boundaries may split an interval. Compare raw values and subtract
            // only the exact interval IDs of the visible rows that matched.
            let matches = table
                .mask_rows(old, &mut plan, |identity, key| {
                    if identity != self.identity.as_ref() {
                        return Ok(false);
                    }
                    let Some((value, id)) = key else {
                        null_index_survives = true;
                        return Ok(false);
                    };
                    if !self.contains(value)? {
                        return Ok(false);
                    }
                    if !keys.present().contains(id) {
                        return Err(mismatch());
                    }
                    removed.insert(id);
                    Ok(true)
                })
                .await?;
            matched_rows += u128::from(matches);
        }
        // Each selected row must contribute exactly one distinct interval.
        let distinct = removed.len();
        if matched_rows != u128::from(distinct) {
            return Err(AppendError::DuplicateRangeKeys {
                rows: matched_rows,
                keys: distinct,
            });
        }
        Ok(Removal {
            scope: self,
            plan,
            removed: Coverage::from_treemap(removed),
            null_index_survives,
        })
    }
}

pub(super) struct Removal {
    scope: Scope,
    pub(super) plan: ReplacementPlan,
    removed: Coverage,
    null_index_survives: bool,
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

    // Empty coverage and an absent identity are distinct on disk. Once the
    // last indexed row goes away, an earlier correction may have left only
    // nulls in a segment outside this range. Use its layout or verified keys.
    async fn has_unindexed_rows(&self, table: &TimeSeriesTable) -> Result<bool, AppendError> {
        if self.null_index_survives {
            return Ok(true);
        }
        if let Some(schema) = table.state.table_meta.logical_schema()
            && schema
                .columns()
                .iter()
                .any(|field| field.name == table.index.column && !field.nullable)
        {
            return Ok(false);
        }
        for old in table.state.segments.values() {
            if !self.scope.may_contain_entity(&old.entity_layout) || self.scope.overlaps(old)? {
                continue;
            }
            if matches!(old.entity_layout, SegmentEntityLayout::Single(_))
                || self.scope.segment_keys(table, old).await?.is_some()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn snapshot_after_delete(&self, table: &TimeSeriesTable) -> Result<Vec<u8>, AppendError> {
        let bytes = if let Some(id) = &self.scope.identity {
            let mut keys = table
                .load_entity_coverage_with_recovery::<AppendError>()
                .await?;
            self.subtract_entity(&mut keys)?;
            if keys.get(id).is_none() && self.has_unindexed_rows(table).await? {
                keys.union_coverage(id.clone(), Coverage::empty());
            }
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
            return Err(RangeChangeError::SnapshotMismatch {
                expected,
                found: self.state.version,
            });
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
    /// On [uncertain publication](RangeChangeError::CommitAmbiguous), reopen
    /// and check history before retrying.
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
                let mut telemetry = AppendTelemetry::for_operation("delete_range");
                telemetry.start_phase("sidecar_write");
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
                    &mut telemetry,
                    |source| RangeChangeError::CommitAmbiguous {
                        segment_path: None,
                        source,
                    },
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
            let reader = match source.into_record_batch_reader() {
                Err(AppendError::EmptyInput) => return Err(RangeChangeError::EmptyReplacement),
                other => other?,
            };
            let mut writer = AppendWriter::new(
                self,
                reader.schema(),
                options,
                ExistingRowPolicy::Reject,
                AppendTelemetry::for_operation("replace_range"),
            )?;
            if let Err(error) = writer.write_reader(reader, validate_non_null_keys).await {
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
                Err(AppendError::CommitAmbiguous {
                    segment_path,
                    source,
                }) => {
                    return Err(RangeChangeError::CommitAmbiguous {
                        segment_path: Some(segment_path),
                        source: *source,
                    });
                }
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
