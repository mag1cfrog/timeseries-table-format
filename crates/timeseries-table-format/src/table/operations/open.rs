//! Opening an existing time-series table.

use snafu::{ResultExt, Snafu};

use crate::{
    storage::TableLocation,
    table::{TableError, TableSnapshot, TimeSeriesTable, error::OpenSnafu},
    transaction_log::{CommitError, TableKind, TransactionLogStore},
};

/// Errors owned by a table open operation.
#[derive(Debug, Snafu)]
#[snafu(module, visibility(pub(crate)))]
#[non_exhaustive]
pub enum OpenTableError {
    /// Version zero denotes an uninitialized table.
    #[snafu(display("Snapshot version must be at least 1"))]
    InvalidVersion,

    /// The table location contains no commits.
    #[snafu(display("Cannot open table with no commits"))]
    EmptyTable,

    /// The loaded metadata does not describe a time-series table.
    #[snafu(display("Table kind is {kind:?}, expected a time-series table"))]
    NotTimeSeries {
        /// Loaded table kind.
        kind: TableKind,
    },

    /// Reading or replaying the transaction log failed.
    #[snafu(context(false), display("Table open transaction-log error: {source}"))]
    Commit {
        /// Complete transaction-log failure.
        #[snafu(source(from(CommitError, Box::new)), backtrace)]
        source: Box<CommitError>,
    },
}

impl TimeSeriesTable {
    /// Open an existing time-series table at the given location.
    /// Local handles keep the absolute directory resolved at open, including
    /// when a symlink used to open the table is later redirected.
    pub async fn open(location: TableLocation) -> Result<Self, TableError> {
        Self::open_selected(location, None).await
    }

    /// Open a read-only snapshot at a published version, starting at 1.
    ///
    /// Local roots resolve to their absolute directory at open, including symlinks.
    /// The version stays fixed even if it was the latest when opened. Opening a
    /// snapshot does not prevent vacuum from expiring it. An expired version
    /// returns [`crate::TableStateAccessError::SnapshotExpired`]. A version ahead
    /// of CURRENT returns [`CommitError::VersionNotFound`] through [`OpenTableError::Commit`].
    pub async fn open_at_version(
        location: TableLocation,
        version: u64,
    ) -> Result<TableSnapshot, TableError> {
        Self::open_selected(location, Some(version))
            .await
            .map(TableSnapshot)
    }

    #[tracing::instrument(
        name = "table.open",
        target = "timeseries_table_format::table",
        level = "debug",
        skip_all,
        fields(
            table_version = tracing::field::Empty,
            index_kind = tracing::field::Empty,
            outcome = tracing::field::Empty
        )
    )]
    async fn open_selected(
        location: TableLocation,
        requested: Option<u64>,
    ) -> Result<Self, TableError> {
        let result: Result<Self, TableError> = async {
            let span = tracing::Span::current();
            if let Some(version) = requested {
                span.record("table_version", version);
                if version == 0 {
                    return Err(OpenTableError::InvalidVersion).context(OpenSnafu);
                }
            }
            let location = location
                .resolve_root(false)
                .await
                .map_err(|source| {
                    if requested.is_none()
                        && matches!(source, crate::storage::StorageError::NotFound { .. })
                    {
                        span.record("table_version", 0_u64);
                        OpenTableError::EmptyTable
                    } else {
                        OpenTableError::from(CommitError::Storage { source })
                    }
                })
                .context(OpenSnafu)?;
            let log = TransactionLogStore::new(location);
            if let Some(version) = requested {
                Self::ensure_version_retained(&log, version).await?;
            } else {
                // Probe CURRENT before any checkpoint paths. The CLI distinguishes
                // an empty root from an inaccessible table using this read.
                let current = log
                    .load_current_version()
                    .await
                    .map_err(OpenTableError::from)
                    .context(OpenSnafu)?;
                span.record("table_version", current);
                if current == 0 {
                    return Err(OpenTableError::EmptyTable).context(OpenSnafu);
                }
            }

            // Replay reads CURRENT after the checkpoint pointer so a concurrent
            // publisher cannot make a valid checkpoint appear too new.
            let state = log
                .rebuild_through(requested)
                .await
                .map_err(|error| match error {
                    CommitError::UninitializedTableState { .. }
                    | CommitError::VersionNotFound { current: 0, .. } => {
                        span.record("table_version", 0_u64);
                        OpenTableError::EmptyTable
                    }
                    other => OpenTableError::from(other),
                })
                .context(OpenSnafu)?;
            span.record("table_version", state.version);
            let TableKind::TimeSeries(index) = &state.table_meta.kind else {
                return Err(OpenTableError::NotTimeSeries {
                    kind: state.table_meta.kind.clone(),
                })
                .context(OpenSnafu);
            };
            span.record("index_kind", index.kind.name());

            // Vacuum may have advanced during a long replay.
            if requested.is_some() {
                Self::ensure_version_retained(&log, state.version).await?;
            }
            Ok(Self {
                log,
                index: index.clone(),
                state,
            })
        }
        .await;
        tracing::Span::current().record(
            "outcome",
            if result.is_ok() {
                "succeeded"
            } else {
                "failed"
            },
        );
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        metadata::protocol::TABLE_PROTOCOL_VERSION,
        table::test_util::{
            TestResult, TraceCapture, assert_capture_excludes, assert_debug_span, assert_no_event,
            captured_span, make_basic_table_meta,
        },
        transaction_log::{LogAction, TableProtocolError, TransactionLogStore},
    };
    use tempfile::TempDir;

    #[test]
    fn open_error_leaves_room_for_callers_to_add_context() {
        assert!(size_of::<OpenTableError>() <= 96);
    }

    #[tokio::test]
    async fn open_round_trips_a_created_table() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let created = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let capture = TraceCapture::default();

        let reopened = capture.run(TimeSeriesTable::open(location)).await?;

        assert_eq!(created.state().version, reopened.state().version);
        assert_eq!(created.index_spec(), reopened.index_spec());
        assert_debug_span(
            &capture,
            "table.open",
            &[
                ("table_version", Some("1")),
                ("index_kind", Some("timestamp")),
                ("outcome", Some("succeeded")),
            ],
        );
        assert_eq!(
            captured_span(&capture, "table.open").target,
            "timeseries_table_format::table"
        );
        assert_no_event(&capture, "table.open");
        assert_capture_excludes(&capture, &[&tmp.path().display().to_string()]);
        Ok(())
    }

    #[tokio::test]
    async fn open_rejects_an_empty_location() -> TestResult {
        let tmp = TempDir::new()?;
        let capture = TraceCapture::default();

        let error = capture
            .run(TimeSeriesTable::open(TableLocation::local(tmp.path())))
            .await
            .expect_err("empty table must fail");

        assert!(
            matches!(error, TableError::Open { source } if matches!(source.as_ref(), OpenTableError::EmptyTable))
        );
        assert_debug_span(
            &capture,
            "table.open",
            &[
                ("table_version", Some("0")),
                ("index_kind", None),
                ("outcome", Some("failed")),
            ],
        );
        Ok(())
    }

    #[tokio::test]
    async fn open_preserves_protocol_and_table_kind_failures() -> TestResult {
        for found in [TABLE_PROTOCOL_VERSION - 1, TABLE_PROTOCOL_VERSION + 1] {
            let tmp = TempDir::new()?;
            let location = TableLocation::local(tmp.path());
            let mut meta = make_basic_table_meta();
            meta.protocol_version = found;
            TransactionLogStore::new(location.clone())
                .commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(meta)])
                .await?;

            let error = TimeSeriesTable::open(location)
                .await
                .expect_err("unsupported protocol must fail");
            let TableError::Open { source } = error else {
                panic!("expected a commit error, got {error}");
            };
            let OpenTableError::Commit { source } = *source else {
                panic!("unexpected open error: {source:?}");
            };
            assert!(matches!(
                *source,
                CommitError::Protocol {
                    source: TableProtocolError::UnsupportedVersion {
                        expected: TABLE_PROTOCOL_VERSION,
                        found: actual,
                    },
                    ..
                } if actual == u64::from(found)
            ));
        }

        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut meta = make_basic_table_meta();
        meta.kind = TableKind::Generic;
        TransactionLogStore::new(location.clone())
            .commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(meta)])
            .await?;

        assert!(matches!(TimeSeriesTable::open(location)
        .await
        .expect_err("generic table must fail"), TableError::Open { source } if matches!(source.as_ref(), OpenTableError::NotTimeSeries {
            kind: TableKind::Generic
        })));
        Ok(())
    }

    #[tokio::test]
    async fn open_applies_reader_requirements_without_requiring_writer_support() -> TestResult {
        let writer_tmp = TempDir::new()?;
        let writer_location = TableLocation::local(writer_tmp.path());
        let mut writer_meta = make_basic_table_meta();
        writer_meta
            .required_writer_features
            .insert("future_writer".to_string());
        TransactionLogStore::new(writer_location.clone())
            .commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(writer_meta)])
            .await?;

        let table = TimeSeriesTable::open(writer_location).await?;
        assert_eq!(
            table.state().table_meta.required_writer_features(),
            &["future_writer".to_string()].into_iter().collect()
        );

        let reader_tmp = TempDir::new()?;
        let reader_location = TableLocation::local(reader_tmp.path());
        let mut reader_meta = make_basic_table_meta();
        reader_meta
            .required_reader_features
            .insert("future_reader".to_string());
        TransactionLogStore::new(reader_location.clone())
            .commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(reader_meta)])
            .await?;

        let error = TimeSeriesTable::open(reader_location)
            .await
            .expect_err("unknown reader feature must reject open");
        let TableError::Open { source } = error else {
            panic!("expected a commit error, got {error}");
        };
        let OpenTableError::Commit { source } = *source else {
            panic!("unexpected open error: {source:?}");
        };
        assert!(matches!(
            *source,
            CommitError::Protocol {
                source: TableProtocolError::UnsupportedReaderFeatures { features },
                ..
            } if features == ["future_reader"]
        ));
        Ok(())
    }
}
