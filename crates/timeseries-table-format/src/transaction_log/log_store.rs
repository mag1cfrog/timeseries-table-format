//! Async helpers for persisting and reading the metadata log.
//!
//! This module owns all on-disk interactions with `_timeseries_log/`:
//! - Tracking the `CURRENT` pointer and interpreting the "no file" case as
//!   version `0` (fresh table).
//! - Publishing a single commit per version with optimistic concurrency control.
//! - Mapping failures into [`CommitError`] variants so callers retain typed
//!   storage, protocol, and state-validation causes.
//!
//! All operations delegate to the async storage backend and remain focused on
//! durability, leaving higher-level planning (which actions to commit) to the
//! caller.
use crate::metadata::protocol::RawTableProtocolRequirements;
use crate::storage::{self, StorageError, TableLocation};
use crate::transaction_log::actions::{Commit, LogAction};
use crate::transaction_log::*;
use chrono::{DateTime, Utc};
use snafu::Backtrace;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

const MAX_COMMIT_METADATA_BYTES: usize = 64 * 1024;

/// Check the combined UTF-8 size of a commit's user-provided keys and values.
///
/// # Errors
/// Returns [`CommitError::CommitMetadataTooLarge`] when the total exceeds 64 KiB.
pub fn validate_commit_metadata_size(
    metadata: &BTreeMap<String, String>,
) -> Result<(), CommitError> {
    let size_bytes = metadata
        .iter()
        .map(|(key, value)| key.len() + value.len())
        .sum();
    if size_bytes > MAX_COMMIT_METADATA_BYTES {
        return Err(CommitError::CommitMetadataTooLarge {
            size_bytes,
            limit_bytes: MAX_COMMIT_METADATA_BYTES,
        });
    }
    Ok(())
}

// CURRENT is durable. A later writer or vacuum can record the observation.
// Log only the version because a service error can include the response body.
fn warn_publication_time_failure(version: u64) {
    tracing::warn!(
        name: "transaction.publication_time_write_failed",
        version,
        "Could not record commit publication time"
    );
}

fn is_unknown_action(action: &serde_json::Value) -> bool {
    let name = match action {
        serde_json::Value::Object(fields) if fields.len() == 1 => fields.keys().next(),
        serde_json::Value::String(name) => Some(name),
        _ => None,
    };

    name.is_some_and(|name| {
        !matches!(
            name.as_str(),
            "AddSegment" | "RemoveSegment" | "UpdateTableMeta" | "UpdateTableCoverage"
        )
    })
}

/// Helper for reading and writing the commit log under a table root.
///
/// Local layout
///   `<root>/_timeseries_log/0000000001.json`
///   `<root>/_timeseries_log/0000000002.json`
///   `<root>/_timeseries_log/CURRENT`
///
/// S3 tables use a JSON CURRENT pointer and an immutable chain under
/// `_timeseries_log/commits/`. Copied local logs remain readable on S3.
///
/// All local writers must use this implementation's `WRITE_LOCK` protocol.
/// Upgrade every writer together; versions without the lock cannot safely write
/// concurrently with automatic recovery. The lock file is persistent and must
/// not be removed while writers can be active. Readers do not acquire this lock.
#[derive(Debug, Clone)]
pub struct TransactionLogStore {
    location: TableLocation,
}

pub(crate) enum CommitFiles<'a> {
    Staged,
    /// One-for-one rewrites can reuse verified coverage from live sources.
    SharedCoverage(&'a [&'a SegmentMeta]),
    /// Log replay fixtures construct metadata without writing the data files.
    #[cfg(test)]
    Synthetic,
}

/// Track the first snapshot protected by a cutoff and any publication observations to repair.
pub(crate) struct SnapshotRetention<'a> {
    cutoff: DateTime<Utc>,
    oldest: u64,
    pub(crate) first_retained: Option<u64>,
    unobserved_versions: Option<&'a mut Vec<u64>>,
}

impl<'a> SnapshotRetention<'a> {
    pub(crate) fn new(
        cutoff: DateTime<Utc>,
        oldest: u64,
        unobserved_versions: Option<&'a mut Vec<u64>>,
    ) -> Self {
        Self {
            cutoff,
            oldest,
            first_retained: None,
            unobserved_versions,
        }
    }

    pub(crate) async fn observe(
        &mut self,
        log: &TransactionLogStore,
        commit: &Commit,
    ) -> Result<(), CommitError> {
        let version = commit.version;
        let predecessor = version.saturating_sub(1).max(self.oldest);
        if commit.timestamp >= self.cutoff {
            self.first_retained.get_or_insert(predecessor);
        }
        let published = if version > 1 {
            log.publication_time(version).await?
        } else {
            None
        };
        match published {
            None if version > self.oldest => {
                self.first_retained.get_or_insert(predecessor);
                if let Some(versions) = &mut self.unobserved_versions {
                    versions.push(version);
                }
            }
            Some(time) if time >= self.cutoff => {
                self.first_retained.get_or_insert(predecessor);
            }
            _ => {}
        }
        Ok(())
    }
}

impl TransactionLogStore {
    /// Name of the subdirectory containing the commit log.
    pub const LOG_DIR_NAME: &str = storage::layout::LOG_DIR_NAME;
    /// Name of the file that stores the current version pointer.
    pub const CURRENT_FILE_NAME: &str = storage::layout::CURRENT_FILE_NAME;
    /// Number of digits used in zero-padded commit file names.
    pub const COMMIT_FILENAME_DIGITS: usize = storage::layout::COMMIT_FILENAME_DIGITS;

    /// Create a new TransactionLogStore rooted at a table directory.
    pub fn new(location: TableLocation) -> Self {
        Self { location }
    }

    /// Get the TableLocation of the LogStore.
    pub fn location(&self) -> &TableLocation {
        &self.location
    }

    pub(crate) fn ensure_writable(&self) -> Result<(), CommitError> {
        self.location
            .storage()
            .ensure_writable()
            .map_err(|source| CommitError::Storage { source })
    }

    fn commit_rel_path(version: u64) -> PathBuf {
        storage::layout::commit_rel_path(version)
    }

    /// Helper: read a log-relative file and map storage errors into CommitError.
    async fn read_to_string_rel(&self, rel: &Path) -> Result<String, CommitError> {
        match storage::read_to_string(self.location.as_ref(), rel).await {
            Ok(s) => Ok(s),
            Err(source) => Err(CommitError::Storage { source }),
        }
    }

    async fn rollback_unpublished_commit(
        &self,
        commit_rel: &Path,
        publish_error: StorageError,
    ) -> CommitError {
        match storage::remove_file(self.location.as_ref(), commit_rel).await {
            Ok(()) => CommitError::Storage {
                source: publish_error,
            },
            Err(cleanup_error) => CommitError::AmbiguousOutcome {
                commit_path: commit_rel.display().to_string(),
                operation_error: Box::new(publish_error),
                cleanup_error: Box::new(cleanup_error),
            },
        }
    }

    /// Exclude commit publication while updating CURRENT or reclaiming files.
    pub(crate) async fn acquire_commit_lock(
        &self,
    ) -> Result<storage::PublicationLock, CommitError> {
        let path = storage::layout::commit_lock_rel_path();
        storage::try_acquire_publication_lock(self.location.as_ref(), &path)
            .await
            .map_err(|source| CommitError::Storage { source })?
            .ok_or_else(|| CommitError::CommitInProgress {
                path: path.display().to_string(),
                backtrace: Backtrace::capture(),
            })
    }

    /// An expired writer must report a version conflict even if vacuum already removed its inputs.
    pub(crate) async fn check_writer_snapshot_retained(
        &self,
        version: u64,
    ) -> Result<(), CommitError> {
        if version < self.load_oldest_retained_version().await? {
            self.check_current_version(version).await?;
        }
        Ok(())
    }

    pub(crate) async fn check_current_version(&self, expected: u64) -> Result<(), CommitError> {
        self.check_version_in_span(expected, &tracing::Span::none())
            .await
    }

    async fn check_version_in_span(
        &self,
        expected: u64,
        span: &tracing::Span,
    ) -> Result<(), CommitError> {
        let current = self.load_current_version().await.inspect_err(|_| {
            span.record("failure_stage", "current_read");
            span.record("outcome", "failed");
        })?;
        span.record("observed_version", current);
        if current != expected {
            span.record("failure_stage", "advisory_check");
            span.record("outcome", "conflict");
            return ConflictSnafu {
                expected,
                found: current,
            }
            .fail();
        }
        Ok(())
    }

    /// Load a single commit by version.
    ///
    /// - On storage-layer failures, returns `CommitError::Storage`.
    /// - On JSON parse failures, returns [`CommitError::CommitDeserialization`].
    /// - If the payload version differs from `version`, returns [`CommitError::CommitVersionMismatch`].
    pub async fn load_commit(&self, version: u64) -> Result<Commit, CommitError> {
        self.load_commit_with_unknown_action_flag(version)
            .await
            .map(|(commit, _)| commit)
    }

    /// Return the commit and a flag indicating whether unknown actions were skipped.
    pub(crate) async fn load_commit_with_unknown_action_flag(
        &self,
        version: u64,
    ) -> Result<(Commit, bool), CommitError> {
        #[cfg(feature = "s3")]
        let rel = if let Some(store) = self.location.storage().conditional_store() {
            store
                .commit_path(version)
                .await
                .map_err(|source| CommitError::Storage { source })?
        } else {
            Self::commit_rel_path(version)
        };
        #[cfg(not(feature = "s3"))]
        let rel = Self::commit_rel_path(version);
        let json = self.read_to_string_rel(&rel).await?;

        let mut value: serde_json::Value =
            serde_json::from_str(&json).map_err(|source| CommitError::CommitDeserialization {
                version,
                source,
                backtrace: Backtrace::capture(),
            })?;

        #[cfg(feature = "s3")]
        if let Some(store) = self.location.storage().conditional_store() {
            store
                .validate_commit(version, &value)
                .map_err(|source| CommitError::Storage { source })?;
        }

        for metadata in value
            .get("actions")
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|action| {
                let fields = action.as_object()?;
                if fields.len() == 1 {
                    fields.get("UpdateTableMeta")
                } else {
                    None
                }
            })
        {
            serde_json::from_value::<RawTableProtocolRequirements>(metadata.clone())
                .map_err(|source| CommitError::CommitDeserialization {
                    version,
                    source,
                    backtrace: Backtrace::capture(),
                })?
                .ensure_read_compatible()
                .map_err(CommitError::from)?;
        }

        let mut unknown_actions = false;
        if let Some(actions) = value
            .get_mut("actions")
            .and_then(serde_json::Value::as_array_mut)
        {
            actions.retain(|action| {
                let unknown = is_unknown_action(action);
                unknown_actions |= unknown;
                !unknown
            });
        }

        let commit: Commit =
            serde_json::from_value(value).map_err(|source| CommitError::CommitDeserialization {
                version,
                source,
                backtrace: Backtrace::capture(),
            })?;

        if commit.version != version {
            return Err(CommitError::CommitVersionMismatch {
                expected: version,
                found: commit.version,
                backtrace: Backtrace::capture(),
            });
        }
        Ok((commit, unknown_actions))
    }

    async fn publication_time(&self, version: u64) -> Result<Option<DateTime<Utc>>, CommitError> {
        let path = storage::layout::publication_time_rel_path(version);
        match storage::read_bounded_string(self.location.as_ref(), &path, 64).await {
            Ok(text) => text
                .trim()
                .parse()
                .map(Some)
                .map_err(|source| CommitError::InvalidPublicationTime { version, source }),
            Err(StorageError::NotFound { .. }) => Ok(None),
            Err(source) => Err(CommitError::Storage { source }),
        }
    }

    async fn record_publication_time(
        &self,
        version: u64,
        lock: &storage::PublicationLock,
    ) -> Result<(), StorageError> {
        storage::write_atomic_with_publication(
            self.location.as_ref(),
            &storage::layout::publication_time_rel_path(version),
            Utc::now().to_rfc3339().as_bytes(),
            Some(lock),
            || {},
        )
        .await
    }

    /// An interrupted or older writer may have published CURRENT without recording the time.
    /// Observing it now starts a conservative window, even if the table stays idle.
    pub(crate) async fn record_missing_publication_time(
        &self,
        version: u64,
        lock: &storage::PublicationLock,
    ) -> Result<(), CommitError> {
        if version > 1 && self.publication_time(version).await?.is_none() {
            self.record_publication_time(version, lock)
                .await
                .map_err(|source| CommitError::Storage { source })?;
        }
        Ok(())
    }

    pub(crate) async fn load_oldest_retained_version(&self) -> Result<u64, CommitError> {
        #[cfg(feature = "s3")]
        if let Some(store) = self.location.storage().conditional_store()
            && let Some(oldest) = store
                .retention_boundary()
                .await
                .map_err(|source| CommitError::Storage { source })?
        {
            return Ok(oldest);
        }
        let path = storage::layout::oldest_retained_rel_path();
        let location = self.location.as_ref();
        let read_error = |source| CommitError::Storage { source };
        if !storage::regular_file_exists(location, &path)
            .await
            .map_err(read_error)?
        {
            return Ok(1);
        }
        let contents = storage::read_bounded_string(location, &path, 64)
            .await
            .map_err(read_error)?;
        // Read CURRENT second so a concurrent commit and vacuum can advance both pointers.
        let current = self.load_current_version().await?;
        contents
            .trim()
            .parse::<u64>()
            .ok()
            .filter(|version| (1..=current).contains(version))
            .ok_or(CommitError::InvalidRetentionPointer { contents, current })
    }

    /// Load the CURRENT version pointer.
    ///
    /// Behavior:
    /// - If CURRENT does not exist, treat as a fresh table and return 0.
    /// - If CURRENT contains invalid or empty content, return a typed pointer error.
    pub async fn load_current_version(&self) -> Result<u64, CommitError> {
        #[cfg(feature = "s3")]
        if let Some(store) = self.location.storage().conditional_store() {
            return store
                .current_version()
                .await
                .map_err(|source| CommitError::Storage { source });
        }
        let rel = storage::layout::current_rel_path();

        let contents = match storage::read_to_string(self.location.as_ref(), &rel).await {
            Ok(s) => s,
            Err(StorageError::NotFound { .. }) => return Ok(0),
            Err(source) => return Err(CommitError::Storage { source }),
        };

        let trimmed = contents.trim();
        if trimmed.is_empty() {
            return Err(CommitError::EmptyCurrentPointer {
                path: rel.display().to_string(),
                backtrace: Backtrace::capture(),
            });
        }
        let version =
            trimmed
                .parse::<u64>()
                .map_err(|source| CommitError::CurrentVersionParse {
                    contents: trimmed.to_string(),
                    source,
                    backtrace: Backtrace::capture(),
                })?;

        Ok(version)
    }

    #[cfg(test)]
    pub(crate) async fn commit_with_expected_version(
        &self,
        expected: u64,
        actions: Vec<LogAction>,
    ) -> Result<u64, CommitError> {
        self.publish_commit_with_files(
            expected,
            "test",
            actions,
            BTreeMap::new(),
            CommitFiles::Synthetic,
            || {},
        )
        .await
    }

    /// Commit a new version with an optimistic concurrency guard.
    ///
    /// Local writers acquire the operating system lock before checking CURRENT
    /// again, recovering an unpublished next-version log and publishing by rename.
    /// A busy lock returns [`CommitError::CommitInProgress`]. Failed local cleanup
    /// returns [`CommitError::AmbiguousOutcome`].
    ///
    /// S3 writers upload private files and a linked commit, then publish with
    /// a conditional PUT. When the response is lost, the writer checks the
    /// published chain. If that check is inconclusive it returns
    /// [`CommitError::PublicationUncertain`]. Vacuum reclaims abandoned objects.
    ///
    /// A stale version returns [`CommitError::Conflict`]. The caller decides
    /// whether to rebase or retry.
    ///
    /// `preserve_referenced_paths` runs before post-outcome tracing when the
    /// commit succeeds or becomes ambiguous.
    pub(crate) async fn publish_commit(
        &self,
        expected: u64,
        operation: &str,
        actions: Vec<LogAction>,
        commit_metadata: BTreeMap<String, String>,
        preserve_referenced_paths: impl FnOnce(),
    ) -> Result<u64, CommitError> {
        self.publish_commit_with_files(
            expected,
            operation,
            actions,
            commit_metadata,
            CommitFiles::Staged,
            preserve_referenced_paths,
        )
        .await
    }

    #[tracing::instrument(
        name = "transaction.commit",
        level = "debug",
        skip_all,
        fields(
            expected_version = expected,
            observed_version = tracing::field::Empty,
            proposed_version = tracing::field::Empty,
            committed_version = tracing::field::Empty,
            action_count = actions.len(),
            failure_stage = tracing::field::Empty,
            rollback_outcome = tracing::field::Empty,
            outcome = tracing::field::Empty
        )
    )]
    pub(crate) async fn publish_commit_with_files<F>(
        &self,
        expected: u64,
        operation: &str,
        actions: Vec<LogAction>,
        commit_metadata: BTreeMap<String, String>,
        files: CommitFiles<'_>,
        preserve_referenced_paths: F,
    ) -> Result<u64, CommitError>
    where
        F: FnOnce(),
    {
        let span = crate::operation_span("transaction.commit");

        // Reject invalid input and stale handles before creating lock artifacts.
        self.check_version_in_span(expected, &span).await?;

        // 2) Compute next version with overflow guard
        let version = match checked_next_version(expected) {
            Ok(version) => version,
            Err(error) => {
                span.record("failure_stage", "version_calculation");
                span.record("outcome", "failed");
                return Err(error);
            }
        };
        span.record("proposed_version", version);

        if let Err(error) = validate_commit_metadata_size(&commit_metadata) {
            span.record("failure_stage", "commit_metadata");
            span.record("outcome", "failed");
            return Err(error);
        }

        // 3) Build commit payload
        let commit = Commit {
            version,
            base_version: expected,
            timestamp: Utc::now(),
            operation: Some(operation.to_owned()),
            commit_metadata,
            actions,
        };

        let json = match serde_json::to_vec(&commit).and_then(|json| {
            // Serialization permits deeper nesting than the JSON parser used
            // by load_commit. Never publish a commit that the reader cannot parse.
            serde_json::from_slice::<serde_json::Value>(&json)?;
            Ok(json)
        }) {
            Ok(json) => json,
            Err(error) => {
                span.record("failure_stage", "serialization");
                span.record("outcome", "failed");
                return Err(CommitError::CommitSerialization {
                    version,
                    source: error,
                    backtrace: Backtrace::capture(),
                });
            }
        };

        let actions = commit.actions.as_slice();
        let (local_actions, shared_sources) = match files {
            CommitFiles::Staged => (actions, &[][..]),
            CommitFiles::SharedCoverage(sources) => (actions, sources),
            #[cfg(test)]
            CommitFiles::Synthetic => (&[][..], &[][..]),
        };
        debug_assert!(shared_sources.iter().all(|segment|
            segment.deletion_vector.is_some() && segment.coverage_path.is_some()));
        #[cfg(feature = "s3")]
        if let Some(store) = self.location.storage().conditional_store() {
            return self
                .publish_conditional(
                    store,
                    &commit,
                    json,
                    shared_sources,
                    preserve_referenced_paths,
                )
                .await;
        }

        self.publish_local(
            expected,
            version,
            &json,
            local_actions,
            preserve_referenced_paths,
        )
        .await
    }

    #[cfg(feature = "s3")]
    async fn publish_conditional(
        &self,
        store: &storage::S3Location,
        commit: &Commit,
        json: Vec<u8>,
        shared_sources: &[&SegmentMeta],
        preserve_referenced_paths: impl FnOnce(),
    ) -> Result<u64, CommitError> {
        let span = crate::operation_span("transaction.commit");
        let version = commit.version;
        let expected = commit.base_version;
        if expected == 0 {
            self.check_creation_pointers().await?;
        } else if expected > 1 && self.publication_time(expected).await?.is_none() {
            self.record_remote_observation(store, expected)
                .await
                .map_err(|source| CommitError::Storage { source })?;
        }
        let removed: std::collections::HashSet<_> = commit
            .actions
            .iter()
            .filter_map(|action| match action {
                LogAction::RemoveSegment { path } => Some(path.as_str()),
                _ => None,
            })
            .collect();
        let shared_coverage: std::collections::HashSet<_> = shared_sources
            .iter()
            .filter(|source| removed.contains(source.path.as_str()))
            .filter_map(|source| source.coverage_path.as_deref())
            .collect();
        let mut paths = std::collections::BTreeSet::new();
        for action in &commit.actions {
            match action {
                LogAction::AddSegment(segment) => {
                    // keep_new masks a live file by removing and adding
                    // its path with a fresh vector and coverage sidecar.
                    if segment.deletion_vector.is_some() && removed.contains(segment.path.as_str())
                    {
                        if let Err(source) =
                            storage::file_size(self.location.as_ref(), Path::new(&segment.path))
                                .await
                        {
                            // Vacuum can expire the snapshot after the advisory
                            // version check and remove this original Parquet file.
                            if matches!(source, StorageError::NotFound { .. }) {
                                self.check_writer_snapshot_retained(expected).await?;
                            }
                            return Err(CommitError::Storage { source });
                        }
                    } else {
                        paths.insert(segment.path.as_str());
                    }
                    // A masked rewrite verified this exact live sidecar against
                    // the output. Every other sidecar must be staged by this writer.
                    if let Some(coverage) = segment.coverage_path.as_deref()
                        && !shared_coverage.contains(coverage)
                    {
                        paths.insert(coverage);
                    }
                    paths.extend(segment.deletion_vector.as_ref().map(|v| v.path.as_str()));
                }
                LogAction::UpdateTableCoverage { coverage_path, .. } => {
                    paths.insert(coverage_path.as_str());
                }
                _ => {}
            }
        }
        let paths: Vec<_> = paths.into_iter().collect();
        match store
            .publish(expected, json, &paths)
            .await
            .map_err(|source| CommitError::Storage { source })?
        {
            storage::Publication::Committed => {
                preserve_referenced_paths();
                if version > 1
                    && self
                        .record_remote_observation(store, version)
                        .await
                        .is_err()
                {
                    warn_publication_time_failure(version);
                }
                span.record("committed_version", version);
                span.record("outcome", "succeeded");
                Ok(version)
            }
            storage::Publication::Conflict(found) => {
                span.record("outcome", "conflict");
                ConflictSnafu { expected, found }.fail()
            }
            storage::Publication::Uncertain { path, source } => {
                preserve_referenced_paths();
                span.record("outcome", "ambiguous");
                Err(CommitError::PublicationUncertain {
                    commit_path: path,
                    source: Box::new(source),
                })
            }
        }
    }

    #[cfg(feature = "s3")]
    pub(crate) async fn record_remote_observation(
        &self,
        store: &storage::S3Location,
        version: u64,
    ) -> Result<(), StorageError> {
        store
            .create_once(
                &storage::layout::publication_time_rel_path(version),
                Utc::now().to_rfc3339().into_bytes(),
            )
            .await?;
        Ok(())
    }

    async fn check_creation_pointers(&self) -> Result<(), CommitError> {
        // Creating version 1 must not adopt a previous table's checkpoint on reopen.
        let latest = storage::layout::latest_checkpoint_rel_path();
        if storage::regular_file_exists(self.location.as_ref(), &latest)
            .await
            .map_err(|source| CommitError::Storage { source })?
        {
            return Err(CommitError::ExistingCheckpointPointer);
        }
        // With CURRENT at zero, a leftover retention pointer cannot belong to this table.
        self.load_oldest_retained_version().await?;
        Ok(())
    }

    async fn check_local_references(&self, actions: &[LogAction]) -> Result<(), StorageError> {
        for action in actions {
            let paths = match action {
                LogAction::AddSegment(segment) => [
                    Some(segment.path.as_str()),
                    segment.coverage_path.as_deref(),
                    segment.deletion_vector.as_ref().map(|v| v.path.as_str()),
                ],
                LogAction::UpdateTableCoverage { coverage_path, .. } => {
                    [Some(coverage_path.as_str()), None, None]
                }
                _ => continue,
            };
            for path in paths.into_iter().flatten() {
                if !storage::regular_file_exists(self.location.as_ref(), Path::new(path)).await? {
                    return Err(StorageError::NotFound {
                        path: path.to_owned(),
                        source: std::io::Error::from(std::io::ErrorKind::NotFound).into(),
                        backtrace: Backtrace::capture(),
                    });
                }
            }
        }
        Ok(())
    }

    // Local recovery and publication share an exclusive lock. Keep the guard
    // across the version recheck, CURRENT rename, directory sync and rollback.
    async fn publish_local(
        &self,
        expected: u64,
        version: u64,
        json: &[u8],
        actions: &[LogAction],
        preserve_referenced_paths: impl FnOnce(),
    ) -> Result<u64, CommitError> {
        let span = crate::operation_span("transaction.commit");
        let commit_lock = self.acquire_commit_lock().await.inspect_err(|error| {
            span.record("failure_stage", "commit_lock");
            span.record(
                "outcome",
                if matches!(error, CommitError::CommitInProgress { .. }) {
                    "conflict"
                } else {
                    "failed"
                },
            );
        })?;
        self.check_version_in_span(expected, &span).await?;

        // Vacuum shares this lock but can reclaim staged files before we
        // acquire it. A matching CURRENT alone cannot establish they survived.
        self.check_local_references(actions)
            .await
            .map_err(|source| {
                span.record("failure_stage", "referenced_files");
                span.record("outcome", "failed");
                CommitError::Storage { source }
            })?;

        self.record_missing_publication_time(expected, &commit_lock)
            .await
            .inspect_err(|_| {
                span.record("failure_stage", "publication_time_repair");
                span.record("outcome", "failed");
            })?;

        if expected == 0 {
            self.check_creation_pointers().await?;
        }

        // No live cooperating writer can own this log while we hold the lock.
        // Do not adopt its contents: CURRENT alone determines committed state.
        let commit_rel = Self::commit_rel_path(version);
        // A restored log may contain a time belonging to an unpublished version.
        storage::remove_file_if_exists(
            self.location.as_ref(),
            &storage::layout::publication_time_rel_path(version),
        )
        .await
        .map_err(|source| {
            span.record("failure_stage", "stale_publication_time_cleanup");
            span.record("outcome", "failed");
            CommitError::Storage { source }
        })?;
        let cleanup =
            match storage::regular_file_metadata(self.location.as_ref(), &commit_rel).await {
                Ok(_) => storage::remove_file(self.location.as_ref(), &commit_rel).await,
                Err(StorageError::NotFound { .. }) => Ok(()),
                Err(error) => Err(error),
            };
        if let Err(source) = cleanup {
            span.record("failure_stage", "unpublished_log_cleanup");
            span.record("outcome", "failed");
            return Err(CommitError::Storage { source });
        }
        let mut commit_guard =
            storage::FileCleanupGuard::new_disarmed(self.location.as_ref(), &commit_rel)
                .map_err(|source| CommitError::Storage { source })?;
        match storage::write_new(self.location.as_ref(), &commit_rel, json).await {
            Ok(()) => commit_guard.arm(),
            Err(StorageError::CleanupFailed {
                operation_error,
                cleanup_error,
                ..
            }) => {
                preserve_referenced_paths();
                span.record("failure_stage", "atomic_create");
                span.record("outcome", "ambiguous");
                return Err(CommitError::AmbiguousOutcome {
                    commit_path: commit_rel.display().to_string(),
                    operation_error,
                    cleanup_error,
                });
            }
            Err(source @ StorageError::AlreadyExists { .. }) => {
                span.record("failure_stage", "atomic_create");
                span.record("outcome", "conflict");
                return Err(CommitError::Storage { source });
            }
            Err(source) => {
                span.record("failure_stage", "atomic_create");
                span.record("outcome", "failed");
                return Err(CommitError::Storage { source });
            }
        }

        // 5) Update CURRENT via atomic write (temp + rename).
        let current_rel = storage::layout::current_rel_path();
        let current_contents = format!("{version}\n");
        let mut published = false;
        let mut preserve_paths = Some(preserve_referenced_paths);
        if let Err(publish_error) = storage::write_atomic_with_publication(
            self.location.as_ref(),
            &current_rel,
            current_contents.as_bytes(),
            Some(&commit_lock),
            || {
                published = true;
                commit_guard.disarm();
                if let Some(preserve) = preserve_paths.take() {
                    preserve();
                }
            },
        )
        .await
        {
            if published {
                span.record("failure_stage", "current_directory_sync");
                span.record("outcome", "ambiguous");
                return Err(CommitError::PublicationUncertain {
                    commit_path: commit_rel.display().to_string(),
                    source: Box::new(publish_error),
                });
            }
            let error = self
                .rollback_unpublished_commit(&commit_rel, publish_error)
                .await;
            commit_guard.disarm();
            let ambiguous = matches!(&error, CommitError::AmbiguousOutcome { .. });
            if ambiguous && let Some(preserve) = preserve_paths.take() {
                preserve();
            }
            span.record("failure_stage", "current_publication");
            if ambiguous {
                span.record("rollback_outcome", "failed");
                span.record("outcome", "ambiguous");
            } else {
                span.record("rollback_outcome", "succeeded");
                span.record("outcome", "failed");
            }
            return Err(error);
        }

        if version > 1
            && self
                .record_publication_time(version, &commit_lock)
                .await
                .is_err()
        {
            warn_publication_time_failure(version);
        }
        span.record("committed_version", version);
        span.record("outcome", "succeeded");
        Ok(version)
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;
    use crate::storage::layout;
    use crate::table::test_util::{TraceCapture, assert_capture_excludes};
    use serde_json;
    use tempfile::TempDir;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    // ==================== LogStore tests ====================

    fn create_test_log_store() -> (TempDir, TransactionLogStore) {
        let tmp = TempDir::new().expect("create temp dir");
        let location = TableLocation::local(tmp.path());
        let store = TransactionLogStore::new(location);
        (tmp, store)
    }

    fn assert_commit_span(capture: &TraceCapture, expected_fields: &[(&str, Option<&str>)]) {
        let spans: Vec<_> = capture
            .spans()
            .into_iter()
            .filter(|span| span.name == "transaction.commit")
            .collect();
        assert_eq!(spans.len(), 1, "expected one transaction.commit span");
        assert_eq!(spans[0].level, tracing::Level::DEBUG);
        for (field, expected) in expected_fields {
            assert_eq!(
                spans[0].fields.get(*field).map(String::as_str),
                *expected,
                "unexpected transaction.commit.{field}"
            );
        }
        assert!(
            !capture
                .events()
                .iter()
                .any(|event| event.name == "transaction.commit"),
            "transaction commits must not emit duplicate events"
        );
    }

    #[tokio::test]
    async fn load_current_version_returns_zero_when_no_current_file() -> TestResult {
        let (_tmp, store) = create_test_log_store();

        let version = store.load_current_version().await?;

        assert_eq!(version, 0);
        Ok(())
    }

    #[tokio::test]
    async fn load_current_version_returns_version_from_file() -> TestResult {
        let (tmp, store) = create_test_log_store();

        // Manually create CURRENT file with version 5.
        let log_dir = tmp.path().join(layout::log_rel_dir());
        tokio::fs::create_dir_all(&log_dir).await?;
        let current_path = tmp.path().join(layout::current_rel_path());
        tokio::fs::write(&current_path, "5\n").await?;

        let version = store.load_current_version().await?;

        assert_eq!(version, 5);
        Ok(())
    }

    #[tokio::test]
    async fn load_current_version_handles_whitespace() -> TestResult {
        let (tmp, store) = create_test_log_store();

        let log_dir = tmp.path().join(layout::log_rel_dir());
        tokio::fs::create_dir_all(&log_dir).await?;
        let current_path = tmp.path().join(layout::current_rel_path());
        tokio::fs::write(&current_path, "  42  \n").await?;

        let version = store.load_current_version().await?;

        assert_eq!(version, 42);
        Ok(())
    }

    #[tokio::test]
    async fn load_current_version_returns_empty_pointer_error() -> TestResult {
        let (tmp, store) = create_test_log_store();

        let log_dir = tmp.path().join(layout::log_rel_dir());
        tokio::fs::create_dir_all(&log_dir).await?;
        let current_path = tmp.path().join(layout::current_rel_path());
        tokio::fs::write(&current_path, "").await?;

        let result = store.load_current_version().await;

        assert!(result.is_err());
        let err = result.expect_err("expected EmptyCurrentPointer");
        assert!(matches!(err, CommitError::EmptyCurrentPointer { .. }));
        Ok(())
    }

    #[tokio::test]
    async fn load_current_version_preserves_invalid_integer_source() -> TestResult {
        let (tmp, store) = create_test_log_store();

        let log_dir = tmp.path().join(layout::log_rel_dir());
        tokio::fs::create_dir_all(&log_dir).await?;
        let current_path = tmp.path().join(layout::current_rel_path());
        tokio::fs::write(&current_path, "not-a-number").await?;

        let result = store.load_current_version().await;

        assert!(result.is_err());
        let err = result.expect_err("expected CurrentVersionParse");
        assert!(matches!(err, CommitError::CurrentVersionParse { .. }));
        assert!(
            err.source()
                .is_some_and(|source| source.is::<std::num::ParseIntError>())
        );
        assert!(snafu::ErrorCompat::backtrace(&err).is_some());
        Ok(())
    }

    #[tokio::test]
    async fn load_commit_preserves_json_source() -> TestResult {
        let (tmp, store) = create_test_log_store();
        let commit_path = tmp.path().join(layout::commit_rel_path(1));
        tokio::fs::create_dir_all(commit_path.parent().expect("commit parent")).await?;
        tokio::fs::write(&commit_path, "{ invalid json").await?;

        let err = store
            .load_commit(1)
            .await
            .expect_err("invalid JSON must fail");

        assert!(matches!(err, CommitError::CommitDeserialization { .. }));
        assert!(
            err.source()
                .is_some_and(|source| source.is::<serde_json::Error>())
        );
        assert!(snafu::ErrorCompat::backtrace(&err).is_some());
        Ok(())
    }

    #[tokio::test]
    async fn commit_current_read_failure_records_failure_stage() -> TestResult {
        let (tmp, store) = create_test_log_store();
        let current_path = tmp.path().join(layout::current_rel_path());
        tokio::fs::create_dir_all(current_path.parent().expect("CURRENT parent")).await?;
        tokio::fs::write(current_path, "invalid").await?;
        let capture = TraceCapture::default();

        let err = capture
            .run(store.commit_with_expected_version(0, vec![]))
            .await
            .expect_err("invalid CURRENT should fail");

        assert!(matches!(err, CommitError::CurrentVersionParse { .. }));
        assert_commit_span(
            &capture,
            &[
                ("expected_version", Some("0")),
                ("observed_version", None),
                ("proposed_version", None),
                ("committed_version", None),
                ("action_count", Some("0")),
                ("failure_stage", Some("current_read")),
                ("rollback_outcome", None),
                ("outcome", Some("failed")),
            ],
        );
        Ok(())
    }

    #[tokio::test]
    async fn commit_version_overflow_records_failure_stage() -> TestResult {
        let (tmp, store) = create_test_log_store();
        let current_path = tmp.path().join(layout::current_rel_path());
        tokio::fs::create_dir_all(current_path.parent().expect("CURRENT parent")).await?;
        tokio::fs::write(current_path, format!("{}\n", u64::MAX)).await?;
        let capture = TraceCapture::default();

        let err = capture
            .run(store.commit_with_expected_version(u64::MAX, vec![]))
            .await
            .expect_err("version overflow should fail");

        assert!(matches!(err, CommitError::VersionOverflow { .. }));
        assert_commit_span(
            &capture,
            &[
                ("expected_version", Some("18446744073709551615")),
                ("observed_version", Some("18446744073709551615")),
                ("proposed_version", None),
                ("committed_version", None),
                ("action_count", Some("0")),
                ("failure_stage", Some("version_calculation")),
                ("rollback_outcome", None),
                ("outcome", Some("failed")),
            ],
        );
        Ok(())
    }

    #[tokio::test]
    async fn commit_rejects_unreadable_json_before_creating_files() -> TestResult {
        use crate::metadata::logical_schema::{LogicalDataType, LogicalField, LogicalSchema};

        let (tmp, store) = create_test_log_store();
        let mut meta = crate::table::test_util::make_basic_table_meta();
        let mut nested = LogicalDataType::Int64;
        for _ in 0..32 {
            nested = LogicalDataType::Struct {
                fields: vec![LogicalField {
                    metadata: Default::default(),
                    name: "child".into(),
                    data_type: nested,
                    nullable: true,
                }],
            };
        }
        let mut fields = meta.logical_schema().unwrap().columns().to_vec();
        fields.push(LogicalField {
            metadata: Default::default(),
            name: "nested".into(),
            data_type: nested,
            nullable: true,
        });
        meta.logical_schema = Some(LogicalSchema::new(fields)?);
        let capture = TraceCapture::default();
        let error = capture
            .run(store.commit_with_expected_version(0, vec![LogAction::UpdateTableMeta(meta)]))
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            CommitError::CommitSerialization { version: 1, source, .. } if source.is_syntax()
        ));
        assert_eq!(store.load_current_version().await?, 0);
        assert_eq!(std::fs::read_dir(tmp.path())?.count(), 0);
        assert_commit_span(
            &capture,
            &[
                ("failure_stage", Some("serialization")),
                ("committed_version", None),
                ("outcome", Some("failed")),
            ],
        );
        Ok(())
    }

    #[tokio::test]
    async fn commit_first_version_succeeds() -> TestResult {
        let (tmp, store) = create_test_log_store();

        let version = store.commit_with_expected_version(0, vec![]).await?;

        assert_eq!(version, 1);

        // Verify CURRENT was updated.
        let current_version = store.load_current_version().await?;
        assert_eq!(current_version, 1);

        // Verify commit file was created.
        let commit_path = tmp.path().join(layout::commit_rel_path(1));
        let json: serde_json::Value = serde_json::from_slice(&tokio::fs::read(commit_path).await?)?;
        assert!(json.get("commit_metadata").is_none());
        assert!(store.load_commit(1).await?.commit_metadata.is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn commit_metadata_is_published_with_its_actions() -> TestResult {
        let (_tmp, store) = create_test_log_store();
        let metadata = BTreeMap::from([("source".to_owned(), "vendor-a".to_owned())]);
        let actions = vec![LogAction::UpdateTableMeta(
            crate::table::test_util::make_basic_table_meta(),
        )];
        let version = store
            .publish_commit(0, "test", actions.clone(), metadata.clone(), || {})
            .await?;
        let stale_metadata = BTreeMap::from([("source".to_owned(), "vendor-b".to_owned())]);
        let stale = store
            .publish_commit(0, "test", vec![], stale_metadata, || {})
            .await;
        assert!(matches!(
            stale,
            Err(CommitError::Conflict {
                expected: 0,
                found: 1,
                ..
            })
        ));
        assert_eq!(store.load_current_version().await?, version);
        let committed = store.load_commit(version).await?;
        assert_eq!(committed.commit_metadata, metadata);
        assert_eq!(committed.actions, actions);

        let next = store.commit_with_expected_version(version, vec![]).await?;
        assert!(store.load_commit(next).await?.commit_metadata.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn commit_metadata_limit_counts_utf8_key_and_value_bytes() -> TestResult {
        let (tmp, store) = create_test_log_store();
        let key = "source";
        let value = "é".repeat((MAX_COMMIT_METADATA_BYTES - key.len()) / 2);
        let oversized = BTreeMap::from([(key.to_owned(), format!("{value}x"))]);
        let result = store
            .publish_commit(0, "test", vec![], oversized, || {})
            .await;
        assert!(matches!(result, Err(CommitError::CommitMetadataTooLarge {
            size_bytes, limit_bytes: MAX_COMMIT_METADATA_BYTES
        }) if size_bytes == MAX_COMMIT_METADATA_BYTES + 1));
        assert_eq!(store.load_current_version().await?, 0);
        assert!(!tmp.path().join(layout::commit_rel_path(1)).exists());

        let at_limit = BTreeMap::from([(key.to_owned(), value)]);
        let version = store
            .publish_commit(0, "test", vec![], at_limit.clone(), || {})
            .await?;
        assert_eq!(store.load_commit(version).await?.commit_metadata, at_limit);
        Ok(())
    }

    #[tokio::test]
    async fn next_writer_records_the_current_publication_before_publishing_its_own() -> TestResult {
        let (dir, store) = create_test_log_store();
        store.commit_with_expected_version(0, vec![]).await?;
        let marker = dir.path().join(layout::publication_time_rel_path(2));
        storage::inject_atomic_write_failure(marker.clone());
        let capture = TraceCapture::default();
        capture
            .run(store.commit_with_expected_version(1, vec![]))
            .await?;
        assert!(!marker.exists());
        assert!(capture.events().iter().any(|event| {
            event.name == "transaction.publication_time_write_failed"
                && event.level == tracing::Level::WARN
                && event.fields.get("version").map(String::as_str) == Some("2")
        }));
        assert_capture_excludes(&capture, &[&dir.path().display().to_string()]);

        storage::inject_atomic_write_failure(marker.clone());
        let capture = TraceCapture::default();
        assert!(matches!(
            capture
                .run(store.commit_with_expected_version(2, vec![]))
                .await,
            Err(CommitError::Storage { .. })
        ));
        assert_commit_span(
            &capture,
            &[
                ("failure_stage", Some("publication_time_repair")),
                ("outcome", Some("failed")),
            ],
        );
        assert_capture_excludes(&capture, &[&dir.path().display().to_string()]);
        assert_eq!(store.load_current_version().await?, 2);
        assert!(!dir.path().join(layout::commit_rel_path(3)).exists());
        let before_retry = Utc::now();
        store.commit_with_expected_version(2, vec![]).await?;
        let observed = store.publication_time(2).await?.unwrap();
        assert!((before_retry..=Utc::now()).contains(&observed));
        assert!(store.publication_time(3).await?.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn stale_publication_time_cleanup_failure_is_traced_before_commit() -> TestResult {
        let (dir, store) = create_test_log_store();
        store.commit_with_expected_version(0, vec![]).await?;
        let marker = dir.path().join(layout::publication_time_rel_path(2));
        std::fs::write(&marker, b"stale")?;
        storage::inject_cleanup_failure(marker.clone());
        let capture = TraceCapture::default();
        assert!(matches!(
            capture
                .run(store.commit_with_expected_version(1, vec![]))
                .await,
            Err(CommitError::Storage { .. })
        ));
        assert_commit_span(
            &capture,
            &[
                ("failure_stage", Some("stale_publication_time_cleanup")),
                ("outcome", Some("failed")),
            ],
        );
        assert_capture_excludes(&capture, &[&dir.path().display().to_string()]);
        assert_eq!(store.load_current_version().await?, 1);
        assert!(!dir.path().join(layout::commit_rel_path(2)).exists());
        assert_eq!(std::fs::read(&marker)?, b"stale");
        assert_eq!(store.commit_with_expected_version(1, vec![]).await?, 2);
        assert!(store.publication_time(2).await?.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn commit_subsequent_versions_succeeds() -> TestResult {
        let (_tmp, store) = create_test_log_store();

        // Commit versions 1, 2, 3.
        let v1 = store.commit_with_expected_version(0, vec![]).await?;
        let v2 = store.commit_with_expected_version(1, vec![]).await?;
        let v3 = store.commit_with_expected_version(2, vec![]).await?;

        assert_eq!(v1, 1);
        assert_eq!(v2, 2);
        assert_eq!(v3, 3);

        let current = store.load_current_version().await?;
        assert_eq!(current, 3);

        Ok(())
    }

    #[tokio::test]
    async fn commit_with_wrong_expected_version_returns_conflict() -> TestResult {
        let (_tmp, store) = create_test_log_store();

        // Commit version 1.
        store.commit_with_expected_version(0, vec![]).await?;

        // Try to commit with expected=0 again (stale).
        let capture = TraceCapture::default();
        let result = capture
            .run(store.commit_with_expected_version(0, vec![]))
            .await;

        assert!(result.is_err());
        let err = result.expect_err("expected Conflict");
        match err {
            CommitError::Conflict {
                expected, found, ..
            } => {
                assert_eq!(expected, 0);
                assert_eq!(found, 1);
            }
            _ => panic!("expected Conflict error, got {err:?}"),
        }
        assert_commit_span(
            &capture,
            &[
                ("expected_version", Some("0")),
                ("observed_version", Some("1")),
                ("proposed_version", None),
                ("committed_version", None),
                ("action_count", Some("0")),
                ("failure_stage", Some("advisory_check")),
                ("rollback_outcome", None),
                ("outcome", Some("conflict")),
            ],
        );

        Ok(())
    }

    #[tokio::test]
    async fn commit_creates_valid_json_file() -> TestResult {
        let (tmp, store) = create_test_log_store();

        let action = LogAction::RemoveSegment {
            path: "data/test-seg.parquet".to_string(),
        };

        let capture = TraceCapture::default();
        capture
            .run(store.commit_with_expected_version(0, vec![action]))
            .await?;

        assert_commit_span(
            &capture,
            &[
                ("expected_version", Some("0")),
                ("observed_version", Some("0")),
                ("proposed_version", Some("1")),
                ("committed_version", Some("1")),
                ("action_count", Some("1")),
                ("failure_stage", None),
                ("rollback_outcome", None),
                ("outcome", Some("succeeded")),
            ],
        );
        for value in capture
            .spans()
            .into_iter()
            .flat_map(|span| span.fields.into_values())
        {
            assert!(!value.contains("data/test-seg.parquet"));
            assert!(!value.contains(&tmp.path().display().to_string()));
        }

        // Read and parse the commit file.
        let commit_path = tmp.path().join(layout::commit_rel_path(1));
        let contents = tokio::fs::read_to_string(&commit_path).await?;
        let commit: Commit = serde_json::from_str(&contents)?;

        assert_eq!(commit.version, 1);
        assert_eq!(commit.base_version, 0);
        assert_eq!(commit.actions.len(), 1);
        assert!(matches!(
            &commit.actions[0],
            LogAction::RemoveSegment { path } if path == "data/test-seg.parquet"
        ));

        Ok(())
    }

    #[tokio::test]
    async fn commit_current_file_contains_version_with_newline() -> TestResult {
        let (tmp, store) = create_test_log_store();

        store.commit_with_expected_version(0, vec![]).await?;

        let current_path = tmp.path().join(layout::current_rel_path());
        let contents = tokio::fs::read_to_string(&current_path).await?;

        assert_eq!(contents, "1\n");

        Ok(())
    }

    #[tokio::test]
    async fn commit_replaces_unpublished_log_after_acquiring_lock() -> TestResult {
        let (tmp, store) = create_test_log_store();

        // Manually create the commit file that version 1 would use
        let log_dir = tmp.path().join(layout::log_rel_dir());
        tokio::fs::create_dir_all(&log_dir).await?;
        let commit_file = tmp.path().join(layout::commit_rel_path(1));
        tokio::fs::write(&commit_file, b"{}").await?;

        let capture = TraceCapture::default();
        let result = capture
            .run(store.commit_with_expected_version(0, vec![]))
            .await;

        assert_eq!(result?, 1);
        assert_eq!(store.load_commit(1).await?.version, 1);
        assert_commit_span(
            &capture,
            &[
                ("observed_version", Some("0")),
                ("proposed_version", Some("1")),
                ("committed_version", Some("1")),
                ("failure_stage", None),
                ("rollback_outcome", None),
                ("outcome", Some("succeeded")),
            ],
        );

        Ok(())
    }

    #[tokio::test]
    async fn recovery_discards_empty_partial_and_complete_unpublished_logs() -> TestResult {
        let complete = serde_json::to_vec(&Commit {
            version: 1,
            base_version: 0,
            timestamp: Utc::now(),
            operation: None,
            commit_metadata: Default::default(),
            actions: vec![LogAction::RemoveSegment {
                path: "never-published.parquet".into(),
            }],
        })?;
        for contents in [Vec::new(), b"{\"version\":".to_vec(), complete] {
            let (tmp, store) = create_test_log_store();
            let path = tmp.path().join(layout::commit_rel_path(1));
            std::fs::create_dir_all(path.parent().expect("log directory"))?;
            std::fs::write(&path, &contents)?;
            assert_eq!(store.commit_with_expected_version(0, vec![]).await?, 1);
            assert!(store.load_commit(1).await?.actions.is_empty());
            assert_eq!(store.load_current_version().await?, 1);
        }
        Ok(())
    }

    #[tokio::test]
    async fn recovery_cleanup_failure_preserves_log_and_releases_lock() -> TestResult {
        let (tmp, store) = create_test_log_store();
        let path = tmp.path().join(layout::commit_rel_path(1));
        std::fs::create_dir_all(path.parent().expect("log directory"))?;
        std::fs::write(&path, b"unpublished")?;
        storage::inject_cleanup_failure(path.clone());
        assert!(matches!(
            store.commit_with_expected_version(0, vec![]).await,
            Err(CommitError::Storage { .. })
        ));
        assert_eq!(std::fs::read(&path)?, b"unpublished");
        assert_eq!(store.load_current_version().await?, 0);
        assert_eq!(store.commit_with_expected_version(0, vec![]).await?, 1);
        Ok(())
    }

    #[tokio::test]
    async fn stale_handle_does_not_remove_any_log() -> TestResult {
        let (tmp, store) = create_test_log_store();
        store.commit_with_expected_version(0, vec![]).await?;
        let committed = std::fs::read(tmp.path().join(layout::commit_rel_path(1)))?;
        let unpublished = tmp.path().join(layout::commit_rel_path(2));
        std::fs::write(&unpublished, b"partial")?;
        assert!(matches!(
            store.commit_with_expected_version(0, vec![]).await,
            Err(CommitError::Conflict { .. })
        ));
        assert_eq!(std::fs::read(&unpublished)?, b"partial");
        assert_eq!(
            std::fs::read(tmp.path().join(layout::commit_rel_path(1)))?,
            committed
        );
        assert_eq!(store.commit_with_expected_version(1, vec![]).await?, 2);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn active_publisher_is_not_recovered_by_another_handle() -> TestResult {
        for after_create in [true, false] {
            let (tmp, store) = create_test_log_store();
            store.commit_with_expected_version(0, vec![]).await?;
            let next = tmp.path().join(layout::commit_rel_path(2));
            let mut pause = if after_create {
                storage::pause_write_new_after_create(next.clone())
            } else {
                storage::pause_atomic_write_before_rename(
                    tmp.path().join(layout::current_rel_path()),
                )
            };
            let mut winner = Box::pin(store.commit_with_expected_version(1, vec![]));
            tokio::select! {
                () = pause.wait_until_paused() => {},
                result = &mut winner => panic!("commit completed before pause: {result:?}"),
            }
            let before = std::fs::read(&next)?;
            assert!(matches!(
                store.clone().commit_with_expected_version(1, vec![]).await,
                Err(CommitError::CommitInProgress { .. })
            ));
            assert_eq!(std::fs::read(&next)?, before);
            assert_eq!(store.load_current_version().await?, 1);
            pause.release();
            assert_eq!(winner.await?, 2);
            assert_eq!(store.load_commit(2).await?.version, 2);
        }
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancellation_releases_commit_lock_after_cleaning_owned_log() -> TestResult {
        let (tmp, store) = create_test_log_store();
        let path = tmp.path().join(layout::commit_rel_path(1));
        let mut pause = storage::pause_write_new_after_create(path.clone());
        let mut commit = Box::pin(store.commit_with_expected_version(0, vec![]));
        tokio::select! {
            () = pause.wait_until_paused() => {},
            result = &mut commit => panic!("commit completed before pause: {result:?}"),
        }
        drop(commit);
        pause.release();
        assert!(!path.exists());
        assert_eq!(store.commit_with_expected_version(0, vec![]).await?, 1);
        Ok(())
    }

    #[tokio::test]
    async fn commit_write_failure_records_atomic_create_failure() -> TestResult {
        let (tmp, store) = create_test_log_store();
        let commit_path = tmp.path().join(layout::commit_rel_path(1));
        storage::inject_write_new_failure(commit_path.clone(), false);
        let capture = TraceCapture::default();

        let err = capture
            .run(store.commit_with_expected_version(0, vec![]))
            .await
            .expect_err("commit write should fail");

        assert!(matches!(err, CommitError::Storage { .. }));
        assert!(!commit_path.exists());
        assert_commit_span(
            &capture,
            &[
                ("observed_version", Some("0")),
                ("proposed_version", Some("1")),
                ("committed_version", None),
                ("failure_stage", Some("atomic_create")),
                ("rollback_outcome", None),
                ("outcome", Some("failed")),
            ],
        );
        Ok(())
    }

    #[tokio::test]
    async fn directory_sync_failure_after_publication_preserves_commit() -> TestResult {
        let (tmp, store) = create_test_log_store();
        storage::inject_parent_sync_failure(tmp.path().join(layout::current_rel_path()));
        let preserved = std::cell::Cell::new(false);
        let error = store
            .publish_commit(0, "test", vec![], BTreeMap::new(), || preserved.set(true))
            .await
            .expect_err("directory sync must fail after CURRENT is visible");
        assert!(matches!(error, CommitError::PublicationUncertain { .. }));
        assert!(error.may_have_committed());
        assert!(preserved.get());
        assert_eq!(store.load_current_version().await?, 1);
        assert_eq!(store.load_commit(1).await?.version, 1);
        assert!(snafu::ErrorCompat::backtrace(&error).is_some());
        Ok(())
    }

    #[tokio::test]
    async fn current_update_failure_removes_owned_commit_file() -> TestResult {
        let (tmp, store) = create_test_log_store();
        storage::inject_atomic_write_failure(tmp.path().join(layout::current_rel_path()));

        let capture = TraceCapture::default();
        let err = capture
            .run(store.commit_with_expected_version(0, vec![]))
            .await
            .expect_err("CURRENT update should fail");

        assert!(matches!(err, CommitError::Storage { .. }));
        assert!(!tmp.path().join(layout::commit_rel_path(1)).exists());
        assert_eq!(store.load_current_version().await?, 0);
        assert_commit_span(
            &capture,
            &[
                ("observed_version", Some("0")),
                ("proposed_version", Some("1")),
                ("committed_version", None),
                ("failure_stage", Some("current_publication")),
                ("rollback_outcome", Some("succeeded")),
                ("outcome", Some("failed")),
            ],
        );
        Ok(())
    }

    #[tokio::test]
    async fn current_update_cleanup_failure_records_ambiguous_outcome() -> TestResult {
        let (tmp, store) = create_test_log_store();
        storage::inject_atomic_write_failure(tmp.path().join(layout::current_rel_path()));
        let commit_path = tmp.path().join(layout::commit_rel_path(1));
        storage::inject_cleanup_failure(commit_path.clone());
        let capture = TraceCapture::default();

        let err = capture
            .run(store.commit_with_expected_version(0, vec![]))
            .await
            .expect_err("CURRENT update and rollback should fail");

        assert!(matches!(err, CommitError::AmbiguousOutcome { .. }));
        assert!(commit_path.exists());
        assert_eq!(store.load_current_version().await?, 0);
        assert_commit_span(
            &capture,
            &[
                ("observed_version", Some("0")),
                ("proposed_version", Some("1")),
                ("committed_version", None),
                ("failure_stage", Some("current_publication")),
                ("rollback_outcome", Some("failed")),
                ("outcome", Some("ambiguous")),
            ],
        );
        tokio::fs::remove_file(commit_path).await?;
        Ok(())
    }

    #[tokio::test]
    async fn cleanup_failure_returns_ambiguous_outcome() -> TestResult {
        let (tmp, store) = create_test_log_store();
        let commit_rel = layout::commit_rel_path(1);
        tokio::fs::create_dir_all(tmp.path().join(&commit_rel)).await?;
        let publish_error =
            storage::read_to_string(store.location.as_ref(), Path::new("missing-current.tmp"))
                .await
                .expect_err("missing path should fail");

        let err = store
            .rollback_unpublished_commit(&commit_rel, publish_error)
            .await;
        let message = err.to_string();
        let (operation_error, cleanup_error) = match &err {
            CommitError::AmbiguousOutcome {
                operation_error,
                cleanup_error,
                ..
            } => (operation_error, cleanup_error),
            other => panic!("unexpected commit error: {other:?}"),
        };
        let primary = err
            .source()
            .and_then(|source| source.downcast_ref::<Box<StorageError>>())
            .map(Box::as_ref)
            .expect("primary storage source");

        assert!(matches!(err, CommitError::AmbiguousOutcome { .. }));
        assert!(std::ptr::eq(primary, operation_error.as_ref()));
        assert!(matches!(primary, StorageError::NotFound { .. }));
        assert!(matches!(
            cleanup_error.as_ref(),
            StorageError::OtherIo { .. }
        ));
        assert!(std::ptr::eq(
            snafu::ErrorCompat::backtrace(&err).expect("commit backtrace"),
            snafu::ErrorCompat::backtrace(primary).expect("storage backtrace")
        ));
        assert!(message.contains("missing-current.tmp"));
        assert!(message.contains(&commit_rel.display().to_string()));
        Ok(())
    }

    #[tokio::test]
    async fn commit_write_cleanup_failure_returns_ambiguous_outcome() -> TestResult {
        let (tmp, store) = create_test_log_store();
        let commit_rel = layout::commit_rel_path(1);
        let commit_path = tmp.path().join(&commit_rel);
        storage::inject_write_new_failure(commit_path.clone(), true);

        let capture = TraceCapture::default();
        let err = capture
            .run(store.commit_with_expected_version(0, vec![]))
            .await
            .expect_err("commit write and cleanup should fail");

        assert!(matches!(err, CommitError::AmbiguousOutcome { .. }));
        assert!(commit_path.exists());
        assert_eq!(store.load_current_version().await?, 0);
        assert_commit_span(
            &capture,
            &[
                ("observed_version", Some("0")),
                ("proposed_version", Some("1")),
                ("committed_version", None),
                ("failure_stage", Some("atomic_create")),
                ("rollback_outcome", None),
                ("outcome", Some("ambiguous")),
            ],
        );
        tokio::fs::remove_file(commit_path).await?;
        Ok(())
    }
}
