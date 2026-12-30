//! Fixed-version views of a time-series table.

use std::ops::RangeInclusive;

use super::{TableError, TimeSeriesScan, TimeSeriesTable};
use crate::{
    IndexSpec, IndexValue, TableLocation,
    coverage::{EntityIdentity, EntityValue, IndexIntervalId},
    transaction_log::{CommitHistoryEntry, TableState},
};

/// A read-only handle returned by [`TimeSeriesTable::open_at_version`].
///
/// Scans and coverage queries use the schema, visible rows and coverage of
/// this version. They check retention on each call. Vacuum can still remove
/// files needed by an in-flight scan. History survives snapshot expiration.
///
/// ```compile_fail
/// # use timeseries_table_format::TableSnapshot;
/// # async fn example(mut snapshot: TableSnapshot) {
/// snapshot.refresh().await;
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct TableSnapshot(pub(crate) TimeSeriesTable);

impl TableSnapshot {
    /// Published version of this snapshot.
    pub fn version(&self) -> u64 {
        self.state().version
    }

    /// Table metadata and live segments at this version.
    pub fn state(&self) -> &TableState {
        self.0.state()
    }

    /// Ordered index at this version.
    pub fn index_spec(&self) -> &IndexSpec {
        self.0.index_spec()
    }

    /// Storage location shared by the table's versions.
    pub fn location(&self) -> &TableLocation {
        self.0.location()
    }

    /// Published commits through this version, newest first.
    pub async fn history(
        &self,
        limit: Option<usize>,
    ) -> Result<Vec<CommitHistoryEntry>, TableError> {
        self.0.history(limit).await
    }

    /// Scan visible rows in `[start, end)` as in [`TimeSeriesTable::scan_range`].
    pub async fn scan_range(
        &self,
        start: impl Into<IndexValue>,
        end: impl Into<IndexValue>,
    ) -> Result<TimeSeriesScan, TableError> {
        self.0.scan_range(start, end).await
    }

    /// Scan selected identities as in [`TimeSeriesTable::scan_entities`].
    pub async fn scan_entities(
        &self,
        entities: &[EntityIdentity],
        start: impl Into<IndexValue>,
        end: impl Into<IndexValue>,
    ) -> Result<TimeSeriesScan, TableError> {
        self.0.scan_entities(entities, start, end).await
    }

    /// Fraction of covered intervals for a table without entity columns.
    pub async fn coverage_ratio_for_range(
        &self,
        start: impl Into<IndexValue>,
        end: impl Into<IndexValue>,
    ) -> Result<f64, TableError> {
        self.0.coverage_ratio_for_range(start, end).await
    }

    /// Fraction of covered intervals for one identity.
    pub async fn coverage_ratio_for_entity_range(
        &self,
        entity: &[(&str, EntityValue)],
        start: impl Into<IndexValue>,
        end: impl Into<IndexValue>,
    ) -> Result<f64, TableError> {
        self.0
            .coverage_ratio_for_entity_range(entity, start, end)
            .await
    }

    /// Longest gap, in intervals, for a table without entity columns.
    pub async fn max_gap_len_for_range(
        &self,
        start: impl Into<IndexValue>,
        end: impl Into<IndexValue>,
    ) -> Result<u128, TableError> {
        self.0.max_gap_len_for_range(start, end).await
    }

    /// Longest gap, in intervals, for one identity.
    pub async fn max_gap_len_for_entity_range(
        &self,
        entity: &[(&str, EntityValue)],
        start: impl Into<IndexValue>,
        end: impl Into<IndexValue>,
    ) -> Result<u128, TableError> {
        self.0
            .max_gap_len_for_entity_range(entity, start, end)
            .await
    }

    /// Last fully covered window for a table without entity columns.
    pub async fn last_fully_covered_window(
        &self,
        end: impl Into<IndexValue>,
        window_len_intervals: u64,
    ) -> Result<Option<RangeInclusive<IndexIntervalId>>, TableError> {
        self.0
            .last_fully_covered_window(end, window_len_intervals)
            .await
    }

    /// Last fully covered window for one identity.
    pub async fn last_fully_covered_window_for_entity(
        &self,
        entity: &[(&str, EntityValue)],
        end: impl Into<IndexValue>,
        window_len_intervals: u64,
    ) -> Result<Option<RangeInclusive<IndexIntervalId>>, TableError> {
        self.0
            .last_fully_covered_window_for_entity(entity, end, window_len_intervals)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        OpenTableError, TableStateAccessError, VacuumMode,
        table::test_util::{TestResult, make_basic_table_meta, utc_datetime},
        transaction_log::CommitError,
    };
    use arrow::array::{Float64Array, RecordBatch, StringArray, TimestampMillisecondArray};
    use futures::TryStreamExt;
    use std::sync::Arc;
    use tempfile::TempDir;

    #[tokio::test]
    async fn snapshot_reads_at_the_requested_version_and_checks_retention() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        assert!(matches!(
            TimeSeriesTable::open_at_version(location.clone(), 0).await,
            Err(TableError::Open {source}) if matches!(*source, OpenTableError::InvalidVersion)
        ));
        assert!(matches!(
            TimeSeriesTable::open_at_version(location.clone(), u64::MAX).await,
            Err(TableError::Open {source}) if matches!(source.as_ref(),
                OpenTableError::Commit {source} if matches!(source.as_ref(), CommitError::VersionNotFound { current: 1, .. }))
        ));
        let mut states = vec![table.state().clone()];
        for i in 0..2 {
            table
                .append(RecordBatch::try_new(
                    table.state().table_meta.arrow_schema_ref()?,
                    vec![
                        Arc::new(TimestampMillisecondArray::from(vec![i * 60_000])),
                        Arc::new(StringArray::from(vec!["A"])),
                        Arc::new(Float64Array::from(vec![12.5])),
                    ],
                )?)
                .await?;
            states.push(table.state().clone());
        }
        table.write_checkpoint().await?;
        let old = TimeSeriesTable::open_at_version(location.clone(), 2).await?;
        assert!(!table.compact().await?.no_op);
        for expected in &states {
            let snap = TimeSeriesTable::open_at_version(location.clone(), expected.version).await?;
            assert_eq!(snap.state(), expected);
        }
        assert_eq!(old.version(), 2);
        assert_eq!(
            old.history(None)
                .await?
                .iter()
                .map(|c| c.version)
                .collect::<Vec<_>>(),
            [2, 1]
        );
        let start = utc_datetime(1970, 1, 1, 0, 0, 0);
        let end = utc_datetime(1970, 1, 1, 0, 2, 0);
        let entity = [("symbol", EntityValue::from("A"))];
        let ids = [EntityIdentity::try_new(vec!["A".into()])?];
        let batches: Vec<_> = old
            .scan_entities(&ids, start, end)
            .await?
            .try_collect()
            .await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(
            old.coverage_ratio_for_entity_range(&entity, start, end)
                .await?,
            0.5
        );
        assert_eq!(
            old.max_gap_len_for_entity_range(&entity, start, end)
                .await?,
            1
        );
        assert!(
            old.last_fully_covered_window_for_entity(&entity, end, 2)
                .await?
                .is_none()
        );
        assert_eq!(
            table
                .coverage_ratio_for_entity_range(&entity, start, end)
                .await?,
            1.0
        );
        table.vacuum(chrono::Utc::now(), VacuumMode::Apply).await?;
        fn expired<T>(result: Result<T, TableError>) -> bool {
            matches!(result, Err(TableError::StateAccess {source})
                if matches!(*source, TableStateAccessError::SnapshotExpired { version: 2, .. }))
        }
        assert!(expired(old.scan_range(start, end).await));
        assert!(expired(
            old.coverage_ratio_for_entity_range(&entity, start, end)
                .await
        ));
        assert!(expired(
            TimeSeriesTable::open_at_version(location.clone(), 2).await
        ));
        assert_eq!(old.history(Some(1)).await?[0].version, 2);
        let oldest = table.oldest_retained_version().await?;
        assert_eq!(
            TimeSeriesTable::open_at_version(location, oldest)
                .await?
                .version(),
            oldest
        );
        Ok(())
    }
}
