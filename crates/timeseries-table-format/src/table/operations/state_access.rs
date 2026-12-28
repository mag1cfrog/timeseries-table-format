//! Reading, checkpointing and refreshing a table handle's committed state.

use std::ops::RangeInclusive;

use chrono::{DateTime, Utc};
use snafu::{ResultExt, Snafu};

use crate::{
    table::{TableError, TimeSeriesTable},
    transaction_log::{
        CommitError, CommitHistoryEntry, IndexSpec, SnapshotRetention, TableKind, TableState,
        TransactionLogStore,
    },
};

/// Errors owned by table state reads and refreshes.
#[derive(Debug, Snafu)]
#[snafu(module, visibility(pub(crate)))]
#[non_exhaustive]
pub enum TableStateAccessError {
    /// Vacuum expired the snapshot held by this handle.
    #[snafu(display(
        "Snapshot version {version} has expired. The oldest retained version is {oldest}."
    ))]
    SnapshotExpired {
        /// Version held by this handle.
        version: u64,
        /// Earliest retained table version.
        oldest: u64,
    },

    /// Latest metadata no longer describes a time-series table.
    #[snafu(display("Latest table kind is {kind:?}, expected a time-series table"))]
    NotTimeSeries {
        /// Rejected table kind.
        kind: TableKind,
    },

    /// Reading or replaying the transaction log failed.
    #[snafu(context(false), display("Table state transaction-log error: {source}"))]
    Commit {
        /// Complete transaction-log failure.
        #[snafu(source, backtrace)]
        source: CommitError,
    },
}

fn time_series_index_from_state(state: &TableState) -> Result<IndexSpec, TableStateAccessError> {
    match &state.table_meta.kind {
        TableKind::TimeSeries(index) => Ok(index.clone()),
        kind => Err(TableStateAccessError::NotTimeSeries { kind: kind.clone() }),
    }
}

impl TimeSeriesTable {
    /// Return the oldest version still retained by applied vacuum, including on a stale handle.
    /// An existing table with no published retention boundary starts at version 1.
    pub async fn oldest_retained_version(&self) -> Result<u64, TableError> {
        Self::load_oldest_retained(&self.log).await
    }

    async fn load_oldest_retained(log: &TransactionLogStore) -> Result<u64, TableError> {
        log.load_oldest_retained_version()
            .await
            .map_err(TableStateAccessError::from)
            .context(crate::table::error::StateAccessSnafu)
    }

    /// Check this handle's version and return the oldest retained version.
    pub(crate) async fn ensure_snapshot_retained(&self) -> Result<u64, TableError> {
        Self::ensure_version_retained(&self.log, self.state.version).await
    }

    pub(super) async fn ensure_version_retained(
        log: &TransactionLogStore,
        version: u64,
    ) -> Result<u64, TableError> {
        let oldest = Self::load_oldest_retained(log).await?;
        if version < oldest {
            return Err(TableStateAccessError::SnapshotExpired { version, oldest })
                .context(crate::table::error::StateAccessSnafu);
        }
        Ok(oldest)
    }

    /// Preview the contiguous range of versions to retain for an inclusive UTC cutoff.
    ///
    /// A commit protects its predecessor and all later versions if either its preparation time
    /// or its observed publication time reaches the cutoff. A missing publication observation
    /// also protects the predecessor.
    /// The range ends at this handle's version. An expired handle returns a snapshot-expired error.
    /// Call [`Self::refresh`] to include newer commits.
    ///
    /// The preview respects the persisted retention boundary and does not expire any versions.
    ///
    /// # Errors
    /// Returns [`TableError::StateAccess`] if the handle has expired or a required retention
    /// boundary, commit, or publication record cannot be read or decoded.
    pub async fn versions_to_retain_since(
        &self,
        cutoff: DateTime<Utc>,
    ) -> Result<RangeInclusive<u64>, TableError> {
        let latest = self.state.version;
        let retained = self.ensure_snapshot_retained().await?;
        let result: Result<_, CommitError> = async {
            let mut window = SnapshotRetention::new(cutoff, retained, None);
            for version in 1..=latest {
                let commit = self.log.load_commit(version).await?;
                window.observe(&self.log, &commit).await?;
                if let Some(first) = window.first_retained {
                    return Ok(first..=latest);
                }
            }
            Ok(latest..=latest)
        }
        .await;
        result
            .map_err(TableStateAccessError::from)
            .context(crate::table::error::StateAccessSnafu)
    }

    /// Return published versions in this handle's snapshot, newest first.
    ///
    /// Read at most `limit` commit files, or all versions when `limit` is `None`.
    /// Reads the commit log without opening data or coverage files. Call [`Self::refresh`]
    /// to include newer commits from another handle.
    ///
    /// # Errors
    /// Returns [`TableError::StateAccess`] if a commit cannot be read or decoded.
    pub async fn history(
        &self,
        limit: Option<usize>,
    ) -> Result<Vec<CommitHistoryEntry>, TableError> {
        let mut entries = Vec::new();
        for version in (1..=self.state.version)
            .rev()
            .take(limit.unwrap_or(usize::MAX))
        {
            let commit = self
                .log
                .load_commit(version)
                .await
                .map_err(TableStateAccessError::from)
                .context(crate::table::error::StateAccessSnafu)?;
            entries.push(CommitHistoryEntry {
                version: commit.version,
                timestamp: commit.timestamp,
                operation: commit.operation,
                commit_metadata: commit.commit_metadata,
            });
        }
        Ok(entries)
    }

    /// Publish a Zstandard-compressed Parquet checkpoint and return its table version.
    ///
    /// Selects the latest committed state at the start of replay, including when
    /// this handle is stale. Later commits may proceed while the file is written.
    /// The checkpoint does not create a table version or refresh the handle.
    ///
    /// An interrupted publication can be retried. A complete file left before
    /// LATEST was published is checked against replay and reused.
    pub async fn write_checkpoint(&self) -> Result<u64, TableError> {
        self.log
            .write_checkpoint()
            .await
            .context(crate::table::error::CheckpointSnafu)
    }

    /// Load the current log version without mutating the in-memory state.
    pub async fn current_version(&self) -> Result<u64, TableError> {
        self.log
            .load_current_version()
            .await
            .map_err(TableStateAccessError::from)
            .context(crate::table::error::StateAccessSnafu)
    }

    /// Rebuild and return the latest time-series table state.
    pub async fn load_latest_state(&self) -> Result<TableState, TableError> {
        let result: Result<TableState, TableStateAccessError> = async {
            let state = self
                .log
                .rebuild_table_state()
                .await
                .map_err(TableStateAccessError::from)?;
            time_series_index_from_state(&state)?;
            Ok(state)
        }
        .await;
        result.context(crate::table::error::StateAccessSnafu)
    }

    /// Refresh in-memory state if the transaction log has advanced.
    #[tracing::instrument(
        name = "table.refresh",
        target = "timeseries_table_format::table",
        level = "debug",
        skip_all,
        fields(
            previous_version = tracing::field::Empty,
            observed_version = tracing::field::Empty,
            refreshed = tracing::field::Empty,
            new_version = tracing::field::Empty,
            outcome = tracing::field::Empty
        )
    )]
    pub async fn refresh(&mut self) -> Result<bool, TableError> {
        tracing::Span::current().record("previous_version", self.state.version);
        let result: Result<bool, TableStateAccessError> = async {
            let current = self
                .log
                .load_current_version()
                .await
                .map_err(TableStateAccessError::from)?;
            tracing::Span::current().record("observed_version", current);
            if current == self.state.version {
                return Ok(false);
            }

            let state = self
                .log
                .rebuild_table_state()
                .await
                .map_err(TableStateAccessError::from)?;
            let index = time_series_index_from_state(&state)?;
            self.state = state;
            self.index = index;
            Ok(true)
        }
        .await;

        let span = tracing::Span::current();
        match &result {
            Ok(refreshed) => {
                span.record("refreshed", *refreshed);
                if *refreshed {
                    span.record("new_version", self.state.version);
                    span.record("outcome", "succeeded");
                } else {
                    span.record("outcome", "no_change");
                }
            }
            Err(_) => {
                span.record("outcome", "failed");
            }
        }
        result.context(crate::table::error::StateAccessSnafu)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        coverage::EntityValue,
        storage::{TableLocation, layout},
        table::{
            OptimizeError,
            test_util::{
                TestResult, TraceCapture, assert_capture_excludes, assert_debug_span,
                assert_no_event, captured_span, make_basic_table_meta, set_commit_timestamp,
                utc_datetime,
            },
        },
        transaction_log::{
            CommitError, IndexKind, LogAction, TableProtocolError, TimeIndexGranularity,
            TransactionLogStore,
        },
    };
    use futures::StreamExt;
    use tempfile::TempDir;

    #[tokio::test]
    async fn retention_keeps_a_contiguous_range_when_commit_times_repeat_or_go_backwards()
    -> TestResult {
        let dir = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(dir.path()), make_basic_table_meta())
                .await?;
        let early = utc_datetime(2025, 1, 1, 0, 0, 0);
        let cutoff = utc_datetime(2025, 2, 1, 0, 0, 0);
        set_commit_timestamp(dir.path(), 1, early)?;
        for (base, timestamp) in [(1, early), (2, cutoff), (3, cutoff), (4, early)] {
            let version = table.log.commit_with_expected_version(base, vec![]).await?;
            set_commit_timestamp(dir.path(), version, timestamp)?;
        }

        assert_eq!(table.versions_to_retain_since(cutoff).await?, 1..=1);
        table.refresh().await?;
        assert_eq!(table.versions_to_retain_since(early).await?, 1..=5);
        assert_eq!(table.versions_to_retain_since(cutoff).await?, 2..=5);
        assert_eq!(
            table
                .versions_to_retain_since(cutoff + chrono::Duration::nanoseconds(1))
                .await?,
            5..=5
        );

        std::fs::write(dir.path().join(layout::commit_rel_path(2)), b"{}")?;
        assert!(
            matches!(table.versions_to_retain_since(cutoff).await, Err(TableError::StateAccess { source }) if matches!(source.as_ref(), TableStateAccessError::Commit {
                source: CommitError::CommitDeserialization { version: 2, .. }
            }))
        );
        Ok(())
    }

    #[tokio::test]
    async fn schema_add_columns_is_a_reader_feature_only() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let before = table.state().clone();
        let mut meta = before.table_meta.clone();
        meta.required_reader_features
            .insert("schema_add_columns".into());
        meta.required_writer_features
            .insert("schema_add_columns".into());
        assert!(matches!(
            meta.ensure_write_compatible(),
            Err(TableProtocolError::UnsupportedWriterFeatures { .. })
        ));
        TransactionLogStore::new(location.clone())
            .commit_with_expected_version(1, vec![LogAction::UpdateTableMeta(meta)])
            .await?;
        let opened = TimeSeriesTable::open(location).await?;
        assert!(table.refresh().await?);
        assert_eq!(table.state(), opened.state());
        let mut writer_only = before.table_meta;
        writer_only
            .required_writer_features
            .insert("schema_add_columns".into());
        assert!(
            matches!(writer_only.ensure_write_compatible(), Err(TableProtocolError::UnsupportedWriterFeatures { features }) if features == ["schema_add_columns"])
        );
        Ok(())
    }

    #[tokio::test]
    async fn refresh_reports_no_change_and_applies_new_metadata() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let meta = make_basic_table_meta();
        let mut table = TimeSeriesTable::create(location.clone(), meta.clone()).await?;
        let no_change_capture = TraceCapture::default();

        assert!(!no_change_capture.run(table.refresh()).await?);
        assert_debug_span(
            &no_change_capture,
            "table.refresh",
            &[
                ("previous_version", Some("1")),
                ("observed_version", Some("1")),
                ("refreshed", Some("false")),
                ("new_version", None),
                ("outcome", Some("no_change")),
            ],
        );
        assert_eq!(
            captured_span(&no_change_capture, "table.refresh").target,
            "timeseries_table_format::table"
        );

        let mut updated_meta = meta;
        updated_meta
            .required_writer_features
            .insert("future_writer".into());
        TransactionLogStore::new(location)
            .commit_with_expected_version(1, vec![LogAction::UpdateTableMeta(updated_meta)])
            .await?;
        let update_capture = TraceCapture::default();

        assert!(update_capture.run(table.refresh()).await?);
        assert_eq!(table.state().version, 2);
        assert!(matches!(
            table.index_spec().kind,
            IndexKind::Timestamp {
                index_granularity: TimeIndexGranularity::Minutes(1),
                ..
            }
        ));
        assert_debug_span(
            &update_capture,
            "table.refresh",
            &[
                ("previous_version", Some("1")),
                ("observed_version", Some("2")),
                ("refreshed", Some("true")),
                ("new_version", Some("2")),
                ("outcome", Some("succeeded")),
            ],
        );
        assert_no_event(&update_capture, "table.refresh");
        assert_capture_excludes(&update_capture, &[&tmp.path().display().to_string()]);
        Ok(())
    }

    #[tokio::test]
    async fn state_access_preserves_commit_failures_without_mutating_state() -> TestResult {
        let current_tmp = TempDir::new()?;
        let current_table = TimeSeriesTable::create(
            TableLocation::local(current_tmp.path()),
            make_basic_table_meta(),
        )
        .await?;
        let current_path = current_tmp.path().join(layout::current_rel_path());
        std::fs::remove_file(&current_path)?;
        std::fs::create_dir(&current_path)?;
        assert!(matches!(current_table
        .current_version()
        .await
        .expect_err("unreadable CURRENT must fail"), TableError::StateAccess { source } if matches!(source.as_ref(), TableStateAccessError::Commit {
            source: CommitError::Storage { .. }
        })));

        let refresh_tmp = TempDir::new()?;
        let mut table = TimeSeriesTable::create(
            TableLocation::local(refresh_tmp.path()),
            make_basic_table_meta(),
        )
        .await?;
        let state_before = table.state().clone();
        std::fs::write(
            refresh_tmp.path().join(layout::commit_rel_path(2)),
            b"not json",
        )?;
        std::fs::write(refresh_tmp.path().join(layout::current_rel_path()), b"2\n")?;
        assert!(matches!(table
        .load_latest_state()
        .await
        .expect_err("corrupt commit must fail"), TableError::StateAccess { source } if matches!(source.as_ref(), TableStateAccessError::Commit {
            source: CommitError::CommitDeserialization { .. }
        })));
        assert!(table.refresh().await.is_err());
        assert_eq!(table.state(), &state_before);
        Ok(())
    }

    #[tokio::test]
    async fn state_access_rejects_a_generic_update_without_mutating_state() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let state_before = table.state().clone();
        let mut generic_meta = make_basic_table_meta();
        generic_meta.kind = TableKind::Generic;
        TransactionLogStore::new(location)
            .commit_with_expected_version(1, vec![LogAction::UpdateTableMeta(generic_meta)])
            .await?;

        assert!(matches!(table
        .load_latest_state()
        .await
        .expect_err("generic update must fail"), TableError::StateAccess { source } if matches!(source.as_ref(), TableStateAccessError::Commit {
            source: CommitError::SchemaEvolution { .. }
        })));
        assert!(
            matches!(table.refresh().await.expect_err("generic update must fail"), TableError::StateAccess { source } if matches!(source.as_ref(), TableStateAccessError::Commit {
                source: CommitError::SchemaEvolution { .. }
            }))
        );
        assert_eq!(table.state(), &state_before);
        Ok(())
    }

    #[tokio::test]
    async fn refresh_applies_reader_and_writer_requirements_by_operation() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;

        let mut writer_meta = table.state().table_meta.clone();
        writer_meta
            .required_writer_features
            .insert("future_writer".to_string());
        TransactionLogStore::new(location.clone())
            .commit_with_expected_version(1, vec![LogAction::UpdateTableMeta(writer_meta.clone())])
            .await?;

        assert!(table.refresh().await?);
        assert_eq!(table.state().version, 2);

        let start = utc_datetime(2025, 1, 1, 0, 0, 0);
        let end = utc_datetime(2025, 1, 1, 1, 0, 0);
        let mut scan = table.scan_range(start, end).await?;
        assert!(scan.next().await.is_none());
        assert_eq!(
            table
                .coverage_ratio_for_entity_range(&[("symbol", EntityValue::from("A"))], start, end,)
                .await?,
            0.0
        );
        assert!(match table
            .optimize()
            .await
            .expect_err("unknown writer feature must reject optimize after refresh")
        {
            TableError::Optimize {
                source: boxed_source,
            } => matches!(*boxed_source, OptimizeError::Protocol {
                    source: TableProtocolError::UnsupportedWriterFeatures { features },
                    ..
                } if features == ["future_writer"]),
            _ => false,
        });

        let state_before_reader_upgrade = table.state().clone();
        let mut reader_meta = writer_meta;
        reader_meta
            .required_reader_features
            .insert("future_reader".to_string());
        TransactionLogStore::new(location)
            .commit_with_expected_version(2, vec![LogAction::UpdateTableMeta(reader_meta)])
            .await?;

        assert!(match table
            .refresh()
            .await
            .expect_err("unknown reader feature must reject refresh")
        {
            TableError::StateAccess {
                source: boxed_source,
            } => matches!(*boxed_source, TableStateAccessError::Commit {
                    source: CommitError::Protocol {
                        source: TableProtocolError::UnsupportedReaderFeatures { features },
                        ..
                    }
                } if features == ["future_reader"]),
            _ => false,
        });
        assert_eq!(table.state(), &state_before_reader_upgrade);
        Ok(())
    }
}
