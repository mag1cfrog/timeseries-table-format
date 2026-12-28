//! Materialize a committed table state from a checkpoint and subsequent log actions.
use std::collections::HashMap;

#[cfg(feature = "test-counters")]
use std::cell::Cell;

#[cfg(feature = "test-counters")]
thread_local! {
    static REBUILD_TABLE_STATE_COUNT: Cell<usize> = const { Cell::new(0) };
}

#[cfg(feature = "test-counters")]
/// Return the number of rebuilds invoked on the current thread (test-only).
pub fn rebuild_table_state_count() -> usize {
    REBUILD_TABLE_STATE_COUNT.with(|c| c.get())
}

#[cfg(feature = "test-counters")]
/// Reset the rebuild counter to zero (test-only).
pub fn reset_rebuild_table_state_count() {
    REBUILD_TABLE_STATE_COUNT.with(|c| c.set(0));
}

use crate::{
    metadata::{
        protocol::SUBSECOND_TIME_GRANULARITY_FEATURE,
        schema_compat::{ensure_entity_identity_matches_schema, ensure_index_spec_matches_schema},
        segments::sort_segment_meta_by_index,
    },
    storage::ensure_canonical_relative_storage_path,
    transaction_log::*,
};

pub(super) fn validate_persisted_storage_path(
    path: &str,
    description: &str,
) -> Result<(), CommitError> {
    ensure_canonical_relative_storage_path(path).map_err(|source| {
        CommitError::InvalidPersistedPath {
            description: description.to_string(),
            path: path.to_string(),
            source: Box::new(source),
        }
    })
}

/// Pointer to table coverage metadata including index descriptor, path, and version.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TableCoveragePointer {
    /// Canonical ordered-index coverage descriptor.
    pub index_kind: IndexKind,
    /// Path to the coverage metadata file.
    pub coverage_path: String,
    /// Version number associated with this coverage pointer.
    pub version: u64,
}

/// In-memory view of table metadata and live segments, reconstructed from the log.
///
/// Invariant:
/// - `version` identifies the last commit included in this snapshot.
/// - `table_meta` and `segments` are the result of applying all commits from
///   version 1 through `version` in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableState {
    /// Published version selected for this snapshot.
    pub version: u64,
    /// Table-level metadata reconstructed from the log.
    pub table_meta: TableMeta,
    /// Current live segments keyed by canonical table-relative path.
    pub segments: HashMap<String, SegmentMeta>,

    /// Optional pointer to the latest table coverage metadata.
    pub table_coverage: Option<TableCoveragePointer>,
}

impl TableState {
    /// Return live segments sorted deterministically by ordered-index bounds.
    ///
    /// Ordering is by `index_min`, then `index_max`, and finally `path` as a
    /// stable tie-breaker.
    pub fn segments_sorted_by_index(
        &self,
    ) -> Result<Vec<&SegmentMeta>, crate::metadata::index::IndexValueError> {
        let mut v: Vec<&SegmentMeta> = self.segments.values().collect();
        sort_segment_meta_by_index(&mut v)?;
        Ok(v)
    }
}

impl TransactionLogStore {
    /// Restore the published checkpoint and apply subsequent commits through CURRENT.
    /// Without a checkpoint, replay starts at version 1. A broken published
    /// checkpoint or missing subsequent commit is reported as an error.
    pub async fn rebuild_table_state(&self) -> Result<TableState, CommitError> {
        self.rebuild_through(None).await
    }

    /// Replay metadata through an inclusive published version. The table layer
    /// separately checks retention before exposing data or coverage to readers.
    pub(crate) async fn rebuild_through(
        &self,
        requested: Option<u64>,
    ) -> Result<TableState, CommitError> {
        let (checkpoint, target) = self.load_checkpoint_for_replay(requested).await?;
        self.replay_commits(checkpoint, target, None, |_, _, _, _| {})
            .await
            .map(|(state, _)| state)
    }

    /// Rebuild state from every commit through CURRENT and report the first version
    /// with an unknown action so checkpoint writers can reject an incomplete snapshot.
    pub(crate) async fn replay_full_history(
        &self,
    ) -> Result<(TableState, Option<u64>), CommitError> {
        let current = self.load_current_version().await?;
        self.replay_commits(None, current, None, |_, _, _, _| {})
            .await
    }

    /// Observe each commit with its live segments and table coverage before applying its actions.
    pub(crate) async fn replay_commits<F>(
        &self,
        checkpoint: Option<TableState>,
        current_version: u64,
        mut retention: Option<&mut SnapshotRetention<'_>>,
        mut observe: F,
    ) -> Result<(TableState, Option<u64>), CommitError>
    where
        F: FnMut(
            &Commit,
            &HashMap<String, SegmentMeta>,
            Option<&TableCoveragePointer>,
            Option<u64>,
        ),
    {
        #[cfg(feature = "test-counters")]
        REBUILD_TABLE_STATE_COUNT.with(|c| c.set(c.get() + 1));

        if current_version == 0 {
            return Err(CommitError::UninitializedTableState {
                backtrace: snafu::Backtrace::capture(),
            });
        }

        let (base_version, mut table_meta, mut segments, mut table_coverage) = match checkpoint {
            Some(state) if state.version == current_version => return Ok((state, None)),
            Some(state) => (
                state.version,
                Some(state.table_meta),
                state.segments,
                state.table_coverage,
            ),
            None => (0, None, HashMap::new(), None),
        };
        let mut persisted_segment_layouts = Vec::new();
        let mut first_unknown_action_version = None;
        for v in (base_version + 1)..=current_version {
            let (commit, has_unknown_action) = self.load_commit_with_unknown_action_flag(v).await?;
            if let Some(window) = retention.as_deref_mut() {
                window.observe(self, &commit).await?;
            }
            if has_unknown_action {
                first_unknown_action_version.get_or_insert(v);
            }

            observe(
                &commit,
                &segments,
                table_coverage.as_ref(),
                retention.as_ref().and_then(|r| r.first_retained),
            );
            let mut has_deletion_vector = false;
            let mut commit_has_subsecond_coverage = false;
            let mut has_sorted_entity_segment = false;
            for action in commit.actions {
                match action {
                    LogAction::AddSegment(meta) => {
                        validate_persisted_storage_path(&meta.path, "segment path")?;
                        if let Some(vector) = &meta.deletion_vector {
                            validate_persisted_storage_path(&vector.path, "deletion vector path")?;
                            has_deletion_vector = true;
                        }
                        if let Some(coverage_path) = &meta.coverage_path {
                            validate_persisted_storage_path(
                                coverage_path,
                                "segment coverage path",
                            )?;
                        }
                        if segments.contains_key(&meta.path) {
                            return Err(CommitError::DuplicateLiveSegmentPath {
                                path: meta.path,
                                backtrace: snafu::Backtrace::capture(),
                            });
                        }
                        has_sorted_entity_segment |=
                            matches!(meta.entity_layout, SegmentEntityLayout::Sorted { .. });
                        persisted_segment_layouts
                            .push((meta.path.clone(), meta.entity_layout.clone()));
                        segments.insert(meta.path.clone(), meta);
                    }
                    LogAction::RemoveSegment { path } => {
                        validate_persisted_storage_path(&path, "segment path")?;
                        segments.remove(&path);
                    }
                    LogAction::UpdateTableMeta(replacement_meta) => {
                        replacement_meta
                            .ensure_read_compatible()
                            .map_err(CommitError::from)?;
                        if let Some(previous) = &table_meta {
                            previous
                                .ensure_valid_protocol_transition_to(&replacement_meta)
                                .map_err(CommitError::from)?;
                            previous
                                .ensure_valid_schema_transition_to(&replacement_meta)
                                .map_err(CommitError::from)?;
                        }
                        table_meta = Some(replacement_meta);
                    }
                    LogAction::UpdateTableCoverage {
                        index_kind,
                        coverage_path,
                    } => {
                        validate_persisted_storage_path(&coverage_path, "table coverage path")?;
                        commit_has_subsecond_coverage |= index_kind.uses_subsecond_unit();
                        table_coverage = Some(TableCoveragePointer {
                            index_kind,
                            coverage_path,
                            version: v,
                        })
                    }
                }
            }
            if has_deletion_vector
                && !table_meta.as_ref().is_some_and(|meta| {
                    let feature = crate::metadata::protocol::DELETION_VECTORS_FEATURE;
                    meta.required_reader_features().contains(feature)
                        && meta.required_writer_features().contains(feature)
                })
            {
                return Err(TableProtocolError::MissingDeletionVectorFeatures.into());
            }
            if has_sorted_entity_segment
                && !table_meta
                    .as_ref()
                    .is_some_and(TableMeta::declares_sorted_entity_segments)
            {
                return Err(TableProtocolError::MissingSortedEntitySegmentFeatures.into());
            }
            // The feature declaration can follow the coverage pointer in the same commit.
            if commit_has_subsecond_coverage
                && !table_meta.as_ref().is_some_and(|meta| {
                    meta.required_reader_features()
                        .contains(SUBSECOND_TIME_GRANULARITY_FEATURE)
                })
            {
                return Err(TableProtocolError::MissingSubsecondTimeGranularityFeature.into());
            }
        }

        let table_meta = table_meta.ok_or_else(|| CommitError::MissingTableMetadata {
            current_version,
            backtrace: snafu::Backtrace::capture(),
        })?;

        let state = TableState {
            version: current_version,
            table_meta,
            segments,
            table_coverage,
        };
        state.validate_time_series_metadata(
            persisted_segment_layouts
                .iter()
                .map(|(path, layout)| (path.as_str(), layout)),
        )?;
        Ok((state, first_unknown_action_version))
    }
}

impl TableState {
    // Replay also validates layouts of segments removed by later commits.
    pub(super) fn validate_time_series_metadata<'a>(
        &self,
        persisted_segment_layouts: impl Iterator<Item = (&'a str, &'a SegmentEntityLayout)>,
    ) -> Result<(), CommitError> {
        if let TableKind::TimeSeries(index) = &self.table_meta.kind {
            index
                .validate()
                .map_err(|source| CommitError::InvalidIndexSpec {
                    source,
                    backtrace: snafu::Backtrace::capture(),
                })?;
            if let Some(pointer) = &self.table_coverage
                && pointer.index_kind != index.kind
            {
                return Err(CommitError::CoverageIndexKindMismatch {
                    expected: index.kind.clone(),
                    actual: pointer.index_kind.clone(),
                    pointer_version: pointer.version,
                    backtrace: Box::new(snafu::Backtrace::capture()),
                });
            }
            let schema = self.table_meta.logical_schema.as_ref();
            if let Some(schema) = schema {
                ensure_index_spec_matches_schema(schema, index).map_err(|source| {
                    CommitError::TableSchemaCompatibility {
                        source: Box::new(source),
                    }
                })?;
            }
            let entity_column_count = index.entity_columns.len();
            for (path, layout) in persisted_segment_layouts {
                let Some(schema) = schema else {
                    return Err(CommitError::MissingLogicalSchemaForSegments {
                        backtrace: snafu::Backtrace::capture(),
                    });
                };
                let validate_identity = |identity| {
                    ensure_entity_identity_matches_schema(schema, index, identity).map_err(
                        |source| CommitError::SegmentEntityIdentitySchema {
                            path: path.to_owned(),
                            source: Box::new(source),
                        },
                    )
                };
                match (layout, entity_column_count) {
                    (SegmentEntityLayout::NotApplicable, 0) | (SegmentEntityLayout::Mixed, 1..) => {
                    }
                    (SegmentEntityLayout::Single(identity), 1..) => validate_identity(identity)?,
                    (
                        SegmentEntityLayout::Sorted {
                            entity_min,
                            entity_max,
                        },
                        1..,
                    ) if entity_min < entity_max => {
                        validate_identity(entity_min)?;
                        validate_identity(entity_max)?;
                    }
                    _ => {
                        return Err(CommitError::InvalidSegmentEntityLayout {
                            path: path.to_owned(),
                            entity_column_count,
                            layout: layout.clone(),
                            backtrace: Box::new(snafu::Backtrace::capture()),
                        });
                    }
                }
            }
            for segment in self.segments.values() {
                segment.validate_bounds(&index.kind).map_err(|source| {
                    CommitError::SegmentMetadata {
                        source: Box::new(source),
                    }
                })?;
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage::EntityIdentity;
    use crate::metadata::{
        logical_schema::{LogicalDataType, LogicalField, LogicalSchema, LogicalTimestampUnit},
        protocol::TABLE_PROTOCOL_VERSION,
    };
    use crate::storage::layout;
    use crate::storage::{StorageError, TableLocation};
    use crate::transaction_log::{
        FileFormat, IndexKind, IndexSpec, LogAction, SegmentEntityLayout, SegmentMeta, TableKind,
        TableMeta, TimeIndexGranularity, TransactionLogStore,
    };
    use chrono::TimeZone;
    use tempfile::TempDir;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn create_test_log_store() -> (TempDir, TransactionLogStore) {
        let tmp = TempDir::new().expect("create temp dir");
        let location = TableLocation::local(tmp.path());
        let store = TransactionLogStore::new(location);
        (tmp, store)
    }

    fn sample_table_meta() -> TableMeta {
        let entity_columns = vec!["symbol".to_string()];
        TableMeta {
            kind: TableKind::TimeSeries(IndexSpec {
                column: "ts".to_string(),
                entity_columns: entity_columns.clone(),
                kind: IndexKind::Timestamp {
                    index_granularity: TimeIndexGranularity::Minutes(1),
                    timezone: None,
                },
            }),
            logical_schema: Some(schema_for_entities(&entity_columns)),
            created_at: chrono::Utc
                .with_ymd_and_hms(2025, 1, 1, 0, 0, 0)
                .single()
                .expect("valid sample table metadata timestamp"),
            protocol_version: TABLE_PROTOCOL_VERSION,
            required_reader_features: Default::default(),
            required_writer_features: Default::default(),
        }
    }

    fn schema_for_entities(entity_columns: &[String]) -> LogicalSchema {
        let mut fields = vec![LogicalField {
            metadata: Default::default(),
            name: "ts".to_string(),
            data_type: LogicalDataType::Timestamp {
                unit: LogicalTimestampUnit::Millis,
                timezone: None,
            },
            nullable: false,
        }];
        fields.extend(entity_columns.iter().map(|column| LogicalField {
            metadata: Default::default(),
            name: column.clone(),
            data_type: LogicalDataType::Utf8,
            nullable: false,
        }));
        LogicalSchema::new(fields).expect("valid test schema")
    }

    fn sample_segment(id: &str) -> SegmentMeta {
        SegmentMeta {
            deletion_vector: None,
            path: format!("data/{id}.parquet"),
            format: FileFormat::Parquet,
            entity_layout: SegmentEntityLayout::Single(
                EntityIdentity::try_new(vec!["A".into()]).expect("valid sample identity"),
            ),
            index_min: IndexValue::Timestamp(
                chrono::Utc
                    .with_ymd_and_hms(2025, 1, 1, 0, 0, 0)
                    .single()
                    .expect("valid sample segment index_min"),
            ),
            index_max: IndexValue::Timestamp(
                chrono::Utc
                    .with_ymd_and_hms(2025, 1, 1, 1, 0, 0)
                    .single()
                    .expect("valid sample segment index_max"),
            ),
            row_count: 42,
            file_size: None,
            coverage_path: None,
        }
    }

    async fn prepend_raw_action(tmp: &TempDir, action: serde_json::Value) -> TestResult {
        let commit_path = tmp.path().join(layout::commit_rel_path(1));
        let mut commit: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(&commit_path).await?)?;
        commit["actions"]
            .as_array_mut()
            .expect("valid committed actions")
            .insert(0, action);
        tokio::fs::write(commit_path, serde_json::to_vec(&commit)?).await?;
        Ok(())
    }

    fn segment_with_ts(id: &str, ts_min: i64, ts_max: i64) -> SegmentMeta {
        SegmentMeta {
            deletion_vector: None,
            path: format!("data/{id}.parquet"),
            format: FileFormat::Parquet,
            entity_layout: SegmentEntityLayout::Single(
                EntityIdentity::try_new(vec!["A".into()]).expect("valid sample identity"),
            ),
            index_min: (chrono::Utc.timestamp_opt(ts_min, 0).single().unwrap()).into(),
            index_max: (chrono::Utc.timestamp_opt(ts_max, 0).single().unwrap()).into(),
            row_count: 1,
            file_size: None,
            coverage_path: None,
        }
    }

    #[test]
    fn segments_sorted_by_index_orders_hashmap_deterministically() {
        let mut segments = HashMap::new();
        let seg_c = segment_with_ts("c", 10, 30);
        let seg_a = segment_with_ts("a", 10, 20);
        let seg_d = segment_with_ts("d", 5, 7);
        let seg_b = segment_with_ts("b", 10, 20);

        segments.insert(seg_c.path.clone(), seg_c);
        segments.insert(seg_a.path.clone(), seg_a);
        segments.insert(seg_d.path.clone(), seg_d);
        segments.insert(seg_b.path.clone(), seg_b);

        let state = TableState {
            version: 3,
            table_meta: sample_table_meta(),
            segments,
            table_coverage: None,
        };

        let ordered: Vec<(i64, i64, String)> = state
            .segments_sorted_by_index()
            .unwrap()
            .iter()
            .map(|seg| match (&seg.index_min, &seg.index_max) {
                (IndexValue::Timestamp(min), IndexValue::Timestamp(max)) => {
                    (min.timestamp(), max.timestamp(), seg.path.clone())
                }
                _ => panic!("expected timestamp test bounds"),
            })
            .collect();

        let mut expected = ordered.clone();
        expected.sort();
        assert_eq!(ordered, expected);
    }

    #[tokio::test]
    async fn replay_rejects_subsecond_feature_declared_after_first_use() -> TestResult {
        let (_tmp, store) = create_test_log_store();
        let declared = TableMeta::new_time_series(IndexSpec {
            column: "ts".into(),
            entity_columns: vec![],
            kind: IndexKind::Timestamp {
                index_granularity: TimeIndexGranularity::Nanoseconds(1),
                timezone: None,
            },
        });
        let mut undeclared = declared.clone();
        undeclared.required_reader_features.clear();
        let first = store
            .commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(undeclared)])
            .await?;
        store
            .commit_with_expected_version(first, vec![LogAction::UpdateTableMeta(declared)])
            .await?;
        assert!(matches!(
            store.rebuild_table_state().await,
            Err(CommitError::Protocol {
                source: crate::metadata::protocol::TableProtocolError::MissingSubsecondTimeGranularityFeature, ..
            })
        ));
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_happy_path() -> TestResult {
        let (_tmp, store) = create_test_log_store();
        let meta = sample_table_meta();
        let seg1 = sample_segment("seg1");
        let seg2 = sample_segment("seg2");

        let v1 = store
            .commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(meta.clone())])
            .await?;
        let v2 = store
            .commit_with_expected_version(
                v1,
                vec![
                    LogAction::AddSegment(seg1.clone()),
                    LogAction::AddSegment(seg2.clone()),
                ],
            )
            .await?;
        let v3 = store
            .commit_with_expected_version(
                v2,
                vec![LogAction::RemoveSegment {
                    path: seg1.path.clone(),
                }],
            )
            .await?;

        let state = store.rebuild_table_state().await?;
        assert_eq!(state.version, v3);
        assert_eq!(state.table_meta, meta);
        assert!(state.segments.contains_key(&seg2.path));
        assert!(!state.segments.contains_key(&seg1.path));
        Ok(())
    }

    #[tokio::test]
    async fn retention_replay_reports_unknown_actions_after_a_missing_observation() -> TestResult {
        let (dir, store) = create_test_log_store();
        store
            .commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(sample_table_meta())])
            .await?;
        store.commit_with_expected_version(1, vec![]).await?;
        store.commit_with_expected_version(2, vec![]).await?;
        std::fs::remove_file(dir.path().join(layout::publication_time_rel_path(2)))?;
        let successor = dir.path().join(layout::commit_rel_path(3));
        let mut json: serde_json::Value = serde_json::from_slice(&std::fs::read(&successor)?)?;
        json["actions"] = serde_json::json!([{"FutureAction": {}}]);
        std::fs::write(&successor, serde_json::to_vec(&json)?)?;

        let cutoff = chrono::Utc::now() + chrono::Duration::days(1);
        let mut unobserved = Vec::new();
        let mut retention = SnapshotRetention::new(cutoff, 1, Some(&mut unobserved));
        let (state, unknown) = store
            .replay_commits(None, 3, Some(&mut retention), |_, _, _, _| {})
            .await?;
        assert_eq!(unobserved, [2]);
        assert_eq!(state.version, 3);
        assert_eq!(unknown, Some(3));
        Ok(())
    }

    #[tokio::test]
    async fn replay_commits_observes_the_snapshot_before_each_commit() -> TestResult {
        let (_tmp, store) = create_test_log_store();
        let segment = sample_segment("seg1");
        store
            .commit_with_expected_version(
                0,
                vec![
                    LogAction::UpdateTableMeta(sample_table_meta()),
                    LogAction::AddSegment(segment.clone()),
                ],
            )
            .await?;
        let current = store
            .commit_with_expected_version(1, vec![LogAction::RemoveSegment { path: segment.path }])
            .await?;
        let mut observed_versions = Vec::new();

        let (state, _) = store
            .replay_commits(None, current, None, |commit, live, _, _| {
                observed_versions.push((commit.version, live.len()))
            })
            .await?;

        assert_eq!(state.version, 2);
        assert_eq!(observed_versions, [(1, 0), (2, 1)]);
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_leaves_table_kind_validation_to_callers() -> TestResult {
        let (_tmp, store) = create_test_log_store();
        let mut meta = sample_table_meta();
        meta.kind = TableKind::Generic;
        store
            .commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(meta.clone())])
            .await?;

        let state = store.rebuild_table_state().await?;

        assert_eq!(state.table_meta, meta);
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_errors_when_current_zero() {
        let (_tmp, store) = create_test_log_store();

        let err = store
            .rebuild_table_state()
            .await
            .expect_err("expected error");
        assert!(matches!(err, CommitError::UninitializedTableState { .. }));
    }

    #[tokio::test]
    async fn rebuild_table_state_errors_when_no_table_meta() -> TestResult {
        let (_tmp, store) = create_test_log_store();
        let seg = sample_segment("seg");

        store
            .commit_with_expected_version(0, vec![LogAction::AddSegment(seg.clone())])
            .await?;

        let err = store
            .rebuild_table_state()
            .await
            .expect_err("expected error");
        assert!(matches!(err, CommitError::MissingTableMetadata { .. }));
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_rejects_version_6_metadata() -> TestResult {
        let (tmp, store) = create_test_log_store();
        let log_dir = tmp.path().join(layout::LOG_DIR_NAME);
        tokio::fs::create_dir_all(&log_dir).await?;
        tokio::fs::write(
            tmp.path().join(layout::commit_rel_path(1)),
            r#"{
                "version": 1,
                "base_version": 0,
                "timestamp": "2025-01-01T00:00:00Z",
                "actions": [{
                    "UpdateTableMeta": {
                        "kind": {"TimeSeries": {
                            "column": "ts",
                            "entity_columns": ["symbol"],
                            "kind": {
                                "type": "timestamp",
                                "bucket": {"Minutes": 1}
                            }
                        }},
                        "logical_schema": null,
                        "created_at": "2025-01-01T00:00:00Z",
                        "protocol_version": 6,
                        "required_reader_features": [],
                        "required_writer_features": []
                    }
                }]
            }"#,
        )
        .await?;
        tokio::fs::write(tmp.path().join(layout::current_rel_path()), "1\n").await?;

        let err = store
            .rebuild_table_state()
            .await
            .expect_err("version 6 should be rejected");
        assert!(matches!(
            err,
            CommitError::Protocol {
                source: TableProtocolError::UnsupportedVersion {
                    expected: TABLE_PROTOCOL_VERSION,
                    found: 6,
                },
                ..
            }
        ));
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_rejects_persisted_protocol_downgrade() -> TestResult {
        let (_tmp, store) = create_test_log_store();
        let meta = sample_table_meta();
        store
            .commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(meta.clone())])
            .await?;

        let mut downgraded = meta;
        downgraded.protocol_version -= 1;
        store
            .commit_with_expected_version(1, vec![LogAction::UpdateTableMeta(downgraded)])
            .await?;

        let error = store.rebuild_table_state().await.unwrap_err();
        assert!(matches!(
            error,
            CommitError::Protocol {
                source: TableProtocolError::UnsupportedVersion {
                    expected: TABLE_PROTOCOL_VERSION,
                    found: 6,
                },
                ..
            }
        ));
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_allows_unknown_writer_features() -> TestResult {
        let (_tmp, store) = create_test_log_store();
        let mut meta = sample_table_meta();
        meta.required_writer_features
            .insert("future_writer".to_string());
        store
            .commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(meta)])
            .await?;

        let state = store.rebuild_table_state().await?;
        assert_eq!(
            state.table_meta.required_writer_features(),
            &["future_writer".to_string()].into_iter().collect()
        );
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_rejects_unknown_reader_features() -> TestResult {
        let (_tmp, store) = create_test_log_store();
        let mut meta = sample_table_meta();
        meta.required_reader_features
            .insert("future_reader".to_string());
        store
            .commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(meta)])
            .await?;

        let error = store.rebuild_table_state().await.unwrap_err();
        assert!(matches!(
            error,
            CommitError::Protocol {
                source: TableProtocolError::UnsupportedReaderFeatures { features },
                ..
            } if features == ["future_reader"]
        ));
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_applies_writer_feature_before_unknown_action() -> TestResult {
        let (tmp, store) = create_test_log_store();
        let mut meta = sample_table_meta();
        meta.required_writer_features
            .insert("future_action".to_string());
        store
            .commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(meta.clone())])
            .await?;
        prepend_raw_action(
            &tmp,
            serde_json::json!({"FutureAction": {"payload": "ignored by readers"}}),
        )
        .await?;

        let state = store.rebuild_table_state().await?;

        assert_eq!(state.table_meta, meta);
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_checks_reader_features_before_action_decoding() -> TestResult {
        let (tmp, store) = create_test_log_store();
        let mut meta = sample_table_meta();
        meta.required_reader_features
            .insert("future_action".to_string());
        store
            .commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(meta)])
            .await?;
        prepend_raw_action(&tmp, serde_json::json!({"AddSegment": {"path": false}})).await?;
        let commit_path = tmp.path().join(layout::commit_rel_path(1));
        let mut commit: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(&commit_path).await?)?;
        let metadata = commit["actions"]
            .as_array_mut()
            .and_then(|actions| {
                actions
                    .iter_mut()
                    .find_map(|action| action.get_mut("UpdateTableMeta"))
            })
            .expect("valid committed metadata action");
        metadata["kind"] = serde_json::json!({"FutureKind": {"payload": false}});
        tokio::fs::write(commit_path, serde_json::to_vec(&commit)?).await?;

        let error = store.rebuild_table_state().await.unwrap_err();

        assert!(matches!(
            error,
            CommitError::Protocol {
                source: TableProtocolError::UnsupportedReaderFeatures { features },
                ..
            } if features == ["future_action"]
        ));
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_rejects_malformed_known_action() -> TestResult {
        let (tmp, store) = create_test_log_store();
        store
            .commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(sample_table_meta())])
            .await?;
        prepend_raw_action(&tmp, serde_json::json!({"AddSegment": {"path": false}})).await?;

        let error = store.rebuild_table_state().await.unwrap_err();

        assert!(matches!(error, CommitError::CommitDeserialization { .. }));
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_rejects_removed_protocol_features() -> TestResult {
        let (_tmp, store) = create_test_log_store();
        let mut initial = sample_table_meta();
        initial
            .required_writer_features
            .insert("future_writer".to_string());
        store
            .commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(initial.clone())])
            .await?;

        initial.required_writer_features.clear();
        store
            .commit_with_expected_version(1, vec![LogAction::UpdateTableMeta(initial)])
            .await?;

        let error = store.rebuild_table_state().await.unwrap_err();
        assert!(matches!(
            error,
            CommitError::Protocol {
                source: TableProtocolError::WriterFeaturesRemoved { features },
                ..
            } if features == ["future_writer"]
        ));
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_rejects_invalid_persisted_segment_bounds() -> TestResult {
        let (_tmp, store) = create_test_log_store();
        let mut segment = sample_segment("reversed");
        segment.index_min =
            IndexValue::Timestamp(chrono::Utc.timestamp_opt(2, 0).single().unwrap());
        segment.index_max =
            IndexValue::Timestamp(chrono::Utc.timestamp_opt(1, 0).single().unwrap());

        store
            .commit_with_expected_version(
                0,
                vec![
                    LogAction::UpdateTableMeta(sample_table_meta()),
                    LogAction::AddSegment(segment),
                ],
            )
            .await?;

        let error = store.rebuild_table_state().await.unwrap_err();
        assert!(matches!(error, CommitError::SegmentMetadata { .. }));
        assert!(error.to_string().contains("Invalid ordered-index bounds"));
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_rejects_inapplicable_entity_layouts() -> TestResult {
        let single = SegmentEntityLayout::Single(EntityIdentity::try_new(vec!["A".into()])?);
        let cases = [
            (
                vec!["symbol".to_string()],
                SegmentEntityLayout::NotApplicable,
                "Invalid entity layout",
            ),
            (
                Vec::new(),
                SegmentEntityLayout::Mixed,
                "Invalid entity layout",
            ),
            (Vec::new(), single.clone(), "Invalid entity layout"),
            (
                vec!["site".to_string(), "device".to_string()],
                single,
                "has 1 components, but the table configures 2",
            ),
        ];

        for (entity_columns, entity_layout, expected_message) in cases {
            let (_tmp, store) = create_test_log_store();
            let mut table_meta = sample_table_meta();
            let TableKind::TimeSeries(index) = &mut table_meta.kind else {
                unreachable!("sample metadata is time-series");
            };
            index.entity_columns = entity_columns.clone();
            table_meta.logical_schema = Some(schema_for_entities(&entity_columns));

            let mut segment = sample_segment("invalid-layout");
            segment.entity_layout = entity_layout;
            store
                .commit_with_expected_version(
                    0,
                    vec![
                        LogAction::UpdateTableMeta(table_meta),
                        LogAction::AddSegment(segment),
                    ],
                )
                .await?;

            let error = store
                .rebuild_table_state()
                .await
                .expect_err("inapplicable entity layout should be rejected");
            if expected_message == "Invalid entity layout" {
                assert!(matches!(
                    error,
                    CommitError::InvalidSegmentEntityLayout { .. }
                ));
            } else {
                assert!(matches!(
                    error,
                    CommitError::SegmentEntityIdentitySchema { .. }
                ));
            }
            assert!(error.to_string().contains(expected_message), "{error}");
        }

        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_validates_persisted_entity_component_types() -> TestResult {
        let typed_schema = LogicalSchema::new(vec![
            LogicalField {
                metadata: Default::default(),
                name: "ts".to_string(),
                data_type: LogicalDataType::Timestamp {
                    unit: LogicalTimestampUnit::Millis,
                    timezone: None,
                },
                nullable: false,
            },
            LogicalField {
                metadata: Default::default(),
                name: "symbol".to_string(),
                data_type: LogicalDataType::Int32,
                nullable: false,
            },
        ])?;
        let mut typed_meta = sample_table_meta();
        typed_meta.logical_schema = Some(typed_schema);
        let mut typed_segment = sample_segment("typed-layout");
        typed_segment.entity_layout = SegmentEntityLayout::Single(EntityIdentity::try_new(vec![
            crate::coverage::EntityValue::Int32(-1),
        ])?);

        let (_valid_tmp, valid_store) = create_test_log_store();
        valid_store
            .commit_with_expected_version(
                0,
                vec![
                    LogAction::UpdateTableMeta(typed_meta.clone()),
                    LogAction::AddSegment(typed_segment.clone()),
                ],
            )
            .await?;
        valid_store.rebuild_table_state().await?;

        let (_invalid_tmp, invalid_store) = create_test_log_store();
        let mut string_meta = typed_meta;
        string_meta.logical_schema = Some(schema_for_entities(&["symbol".to_string()]));
        invalid_store
            .commit_with_expected_version(
                0,
                vec![
                    LogAction::UpdateTableMeta(string_meta),
                    LogAction::AddSegment(typed_segment),
                ],
            )
            .await?;
        let error = invalid_store
            .rebuild_table_state()
            .await
            .expect_err("persisted component type must match the logical schema");
        assert!(matches!(
            error,
            CommitError::SegmentEntityIdentitySchema { .. }
        ));
        assert!(
            error
                .to_string()
                .contains("column symbol has type int32; expected utf8"),
            "{error}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_validates_removed_segment_layouts() -> TestResult {
        let (_tmp, store) = create_test_log_store();
        let mut segment = sample_segment("removed-invalid-layout");
        segment.entity_layout = SegmentEntityLayout::NotApplicable;
        let path = segment.path.clone();

        store
            .commit_with_expected_version(
                0,
                vec![
                    LogAction::UpdateTableMeta(sample_table_meta()),
                    LogAction::AddSegment(segment),
                    LogAction::RemoveSegment { path },
                ],
            )
            .await?;

        let error = store
            .rebuild_table_state()
            .await
            .expect_err("removed segment metadata should still be validated");
        assert!(matches!(
            error,
            CommitError::InvalidSegmentEntityLayout { .. }
        ));
        assert!(error.to_string().contains("Invalid entity layout"));
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_requires_valid_entity_layout_json() -> TestResult {
        for (replacement, expected_message) in [
            (None, "entity_layout"),
            (
                Some(serde_json::json!({"Single": []})),
                "at least one component",
            ),
        ] {
            let (tmp, store) = create_test_log_store();
            store
                .commit_with_expected_version(
                    0,
                    vec![
                        LogAction::UpdateTableMeta(sample_table_meta()),
                        LogAction::AddSegment(sample_segment("invalid-json")),
                    ],
                )
                .await?;

            let commit_path = tmp.path().join(layout::commit_rel_path(1));
            let mut commit: serde_json::Value =
                serde_json::from_slice(&tokio::fs::read(&commit_path).await?)?;
            let segment = commit["actions"][1]["AddSegment"]
                .as_object_mut()
                .expect("valid committed AddSegment action");
            match replacement {
                Some(layout) => {
                    segment.insert("entity_layout".to_string(), layout);
                }
                None => {
                    segment.remove("entity_layout");
                }
            }
            tokio::fs::write(&commit_path, serde_json::to_vec(&commit)?).await?;

            let error = store
                .rebuild_table_state()
                .await
                .expect_err("missing or malformed entity layout should be rejected");
            assert!(matches!(error, CommitError::CommitDeserialization { .. }));
            assert!(error.to_string().contains(expected_message), "{error}");
        }

        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_rejects_noncanonical_segment_action_paths() -> TestResult {
        for path in [
            "",
            "/data/seg.parquet",
            "../data/seg.parquet",
            "data/../seg.parquet",
            r"data\seg.parquet",
            "data//seg.parquet",
            r"C:\data\seg.parquet",
            "data/C:/seg.parquet",
            "data/C:seg.parquet",
        ] {
            let mut segment = sample_segment("seg");
            segment.path = path.to_owned();

            for action in [
                LogAction::AddSegment(segment.clone()),
                LogAction::RemoveSegment {
                    path: path.to_owned(),
                },
            ] {
                let (_tmp, store) = create_test_log_store();
                store
                    .commit_with_expected_version(
                        0,
                        vec![LogAction::UpdateTableMeta(sample_table_meta()), action],
                    )
                    .await?;

                let err = store
                    .rebuild_table_state()
                    .await
                    .expect_err("noncanonical segment action path should be rejected");
                assert!(matches!(err, CommitError::InvalidPersistedPath { .. }));
                assert!(err.to_string().contains("segment path"), "{err}");
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_rejects_noncanonical_coverage_paths() -> TestResult {
        for path in [
            "",
            "/tmp/coverage.roar",
            "../coverage.roar",
            "_coverage/../coverage.roar",
            r"_coverage\segments\coverage.roar",
            "_coverage//segments/coverage.roar",
            r"C:\coverage.roar",
        ] {
            let mut segment = sample_segment("seg");
            segment.coverage_path = Some(path.to_owned());

            let index_kind = match sample_table_meta().kind {
                TableKind::TimeSeries(index) => index.kind,
                TableKind::Generic => unreachable!("sample metadata is time-series"),
            };
            for (description, action) in [
                ("segment coverage path", LogAction::AddSegment(segment)),
                (
                    "table coverage path",
                    LogAction::UpdateTableCoverage {
                        index_kind,
                        coverage_path: path.to_owned(),
                    },
                ),
            ] {
                let (_tmp, store) = create_test_log_store();
                store
                    .commit_with_expected_version(
                        0,
                        vec![LogAction::UpdateTableMeta(sample_table_meta()), action],
                    )
                    .await?;

                let err = store
                    .rebuild_table_state()
                    .await
                    .expect_err("noncanonical coverage path should be rejected");
                assert!(matches!(err, CommitError::InvalidPersistedPath { .. }));
                assert!(err.to_string().contains(description), "{err}");
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_rejects_mismatched_table_coverage_index() -> TestResult {
        let (_tmp, store) = create_test_log_store();
        store
            .commit_with_expected_version(
                0,
                vec![
                    LogAction::UpdateTableMeta(sample_table_meta()),
                    LogAction::UpdateTableCoverage {
                        index_kind: IndexKind::Int64 {
                            index_granularity: std::num::NonZeroU64::new(1).unwrap(),
                        },
                        coverage_path: "_coverage/table/1-mismatched.roar".to_string(),
                    },
                ],
            )
            .await?;

        let err = store
            .rebuild_table_state()
            .await
            .expect_err("mismatched coverage index should be rejected during replay");
        assert!(matches!(err, CommitError::CoverageIndexKindMismatch { .. }));
        assert!(err.to_string().contains("Table coverage index kind"));
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_fails_on_corrupt_commit_payload() -> TestResult {
        let (tmp, store) = create_test_log_store();
        let meta = sample_table_meta();

        store
            .commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(meta)])
            .await?;

        let commit_path = tmp.path().join(layout::commit_rel_path(1));
        tokio::fs::write(&commit_path, b"not-json").await?;

        let err = store
            .rebuild_table_state()
            .await
            .expect_err("expected error");
        assert!(matches!(err, CommitError::CommitDeserialization { .. }));
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_table_state_fails_when_commit_missing() -> TestResult {
        let (tmp, store) = create_test_log_store();
        let meta = sample_table_meta();

        store
            .commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(meta)])
            .await?;

        let commit_path = tmp.path().join(layout::commit_rel_path(1));
        tokio::fs::remove_file(&commit_path).await?;

        let err = store
            .rebuild_table_state()
            .await
            .expect_err("expected error");
        match err {
            CommitError::Storage { source } => match source {
                StorageError::NotFound { .. } => {}
                other => panic!("unexpected storage error: {other:?}"),
            },
            other => panic!("expected storage error, got {other:?}"),
        }
        Ok(())
    }
}
