//! Retention-aware removal of unreferenced table-managed artifacts.

use std::{collections::HashMap, ops::RangeInclusive, path::Path};

use chrono::{DateTime, Utc};
use futures::{StreamExt, stream};
use parquet::arrow::async_reader::AsyncFileReader;
use snafu::{Backtrace, ResultExt, Snafu};
use uuid::Uuid;

use crate::{
    coverage::layout::{COVERAGE_EXT, SEGMENT_COVERAGE_DIR, TABLE_SNAPSHOT_DIR},
    metadata::protocol::TableProtocolError,
    storage::{self, StorageError, StorageFileMetadata},
    table::{TableError, TimeSeriesTable},
    transaction_log::{Commit, CommitError, LogAction, SegmentMeta, SnapshotRetention, TableKind},
};

/// Whether vacuum previews or applies snapshot expiration and file deletion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum VacuumMode {
    /// Preview which snapshots would expire and which files would be deleted.
    DryRun,
    /// Permanently expire old snapshots and delete eligible table-managed files.
    /// Snapshots can expire even when no files are deleted.
    Apply,
}

impl VacuumMode {
    /// Return the stable snake-case mode name.
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::DryRun => "dry_run",
            Self::Apply => "apply",
        }
    }
}

/// The action vacuum took or would take for one considered file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum VacuumArtifactDisposition {
    /// Vacuum preserved the file.
    Retained,
    /// Dry-run identified the file as removable.
    Removable,
    /// Apply mode removed the file.
    Deleted,
    /// Apply mode found the file already absent.
    AlreadyAbsent,
}

impl VacuumArtifactDisposition {
    /// Return the stable snake-case disposition name.
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Retained => "retained",
            Self::Removable => "removable",
            Self::Deleted => "deleted",
            Self::AlreadyAbsent => "already_absent",
        }
    }
}

/// Why vacuum retained or selected one file.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum VacuumArtifactReason {
    /// A retained snapshot references this path or a possible alias of it.
    ReferencedByCommit {
        /// First retained snapshot with a matching reference. If vacuum cannot distinguish
        /// hard links to the same file, the snapshot may use a different link.
        version: u64,
    },
    /// The file modification time is at or after the required cutoff.
    WithinRetention,
    /// The size, modification time or S3 ETag changed after planning.
    ChangedSincePlanning,
    /// The file is below a scanned directory but does not have a reserved managed shape.
    UnrecognizedArtifact,
    /// The file is expired and no retained snapshot uses it.
    Unreferenced,
    /// The expired, unreferenced Parquet file has no readable valid footer.
    InvalidOrUnreadableParquet,
}

impl VacuumArtifactReason {
    /// Return the stable snake-case reason name.
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::ReferencedByCommit { .. } => "referenced_by_commit",
            Self::WithinRetention => "within_retention",
            Self::ChangedSincePlanning => "changed_since_planning",
            Self::UnrecognizedArtifact => "unrecognized_artifact",
            Self::Unreferenced => "unreferenced",
            Self::InvalidOrUnreadableParquet => "invalid_or_unreadable_parquet",
        }
    }
}

/// Vacuum classification for one file below a scanned directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VacuumArtifact {
    /// Canonical table-relative path.
    pub path: String,
    /// Latest file size observed by this invocation.
    pub size_bytes: u64,
    /// Latest modification time observed by this invocation.
    pub modified_at: DateTime<Utc>,
    /// Action taken or proposed by this invocation.
    pub disposition: VacuumArtifactDisposition,
    /// Reason for the disposition.
    pub reason: VacuumArtifactReason,
}

/// Structured result of one vacuum invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VacuumReport {
    /// Latest validated transaction-log version used for deletion safety.
    pub table_version: u64,
    /// Oldest retained snapshot before this vacuum's proposed or applied changes.
    pub oldest_retained_version_before: u64,
    /// Oldest snapshot that dry-run would retain or that apply actually retained.
    pub oldest_retained_version_after: u64,
    /// Required exclusive upper bound on removable file modification times.
    pub older_than: DateTime<Utc>,
    /// Requested vacuum behavior.
    pub mode: VacuumMode,
    /// One artifact per directory entry below `data/` and `_coverage/`, plus
    /// unpublished commit attempts on S3.
    /// When scan paths overlap, a table-managed path takes precedence.
    pub artifacts: Vec<VacuumArtifact>,
    /// Number of files considered by this invocation.
    pub considered_files: usize,
    /// Number of files retained by this invocation.
    pub retained_files: usize,
    /// Number of files reported as removable by dry-run.
    pub removable_files: usize,
    /// Number of files removed by apply mode.
    pub deleted_files: usize,
    /// Number of candidates already absent when apply checked or removed them.
    pub already_absent_files: usize,
    /// Bytes across every considered file.
    pub considered_bytes: u128,
    /// Bytes retained by this invocation.
    pub retained_bytes: u128,
    /// Bytes reported as removable by dry-run.
    pub removable_bytes: u128,
    /// Bytes removed by apply mode.
    pub deleted_bytes: u128,
    /// Bytes last observed for candidates already absent during apply.
    pub already_absent_bytes: u128,
}

impl VacuumReport {
    fn new(
        table_version: u64,
        oldest_retained_version_before: u64,
        oldest_retained_version_after: u64,
        older_than: DateTime<Utc>,
        mode: VacuumMode,
        artifacts: Vec<VacuumArtifact>,
    ) -> Self {
        let considered_files = artifacts.len();
        let mut retained_files = 0usize;
        let mut removable_files = 0usize;
        let mut deleted_files = 0usize;
        let mut already_absent_files = 0usize;
        let mut considered_bytes = 0u128;
        let mut retained_bytes = 0u128;
        let mut removable_bytes = 0u128;
        let mut deleted_bytes = 0u128;
        let mut already_absent_bytes = 0u128;
        for artifact in &artifacts {
            let bytes = u128::from(artifact.size_bytes);
            considered_bytes += bytes;
            match artifact.disposition {
                VacuumArtifactDisposition::Retained => {
                    retained_files += 1;
                    retained_bytes += bytes;
                }
                VacuumArtifactDisposition::Removable => {
                    removable_files += 1;
                    removable_bytes += bytes;
                }
                VacuumArtifactDisposition::Deleted => {
                    deleted_files += 1;
                    deleted_bytes += bytes;
                }
                VacuumArtifactDisposition::AlreadyAbsent => {
                    already_absent_files += 1;
                    already_absent_bytes += bytes;
                }
            }
        }
        Self {
            table_version,
            oldest_retained_version_before,
            oldest_retained_version_after,
            older_than,
            mode,
            artifacts,
            considered_files,
            retained_files,
            removable_files,
            deleted_files,
            already_absent_files,
            considered_bytes,
            retained_bytes,
            removable_bytes,
            deleted_bytes,
            already_absent_bytes,
        }
    }
}

/// Errors owned by a vacuum operation.
#[derive(Debug, Snafu)]
#[snafu(module, visibility(pub(crate)))]
#[non_exhaustive]
pub enum VacuumError {
    /// The retention cutoff is later than the current time.
    #[snafu(display("Vacuum cutoff {older_than} is in the future"))]
    FutureCutoff {
        /// Rejected exclusive retention cutoff.
        older_than: DateTime<Utc>,
    },

    /// The latest table protocol does not permit this client to vacuum.
    #[snafu(context(false), display("Table protocol error: {source}"))]
    Protocol {
        /// Complete table protocol failure.
        #[snafu(source)]
        source: TableProtocolError,
        /// Backtrace captured at the vacuum boundary.
        backtrace: Backtrace,
    },

    /// The latest metadata no longer describes a time-series table.
    #[snafu(display("Latest table kind is {kind:?}, expected a time-series table"))]
    NotTimeSeries {
        /// Rejected table kind.
        kind: TableKind,
    },

    /// Reading or validating retained transaction-log history failed.
    #[snafu(context(false), display("Vacuum transaction-log error: {source}"))]
    Commit {
        /// Complete transaction-log failure.
        #[snafu(source, backtrace)]
        source: CommitError,
    },

    /// An unrecognized action may refer to files outside the known snapshot state.
    #[snafu(display("Cannot determine snapshot retention: unknown action in version {version}"))]
    UnknownAction {
        /// First commit containing an unrecognized action.
        version: u64,
    },

    /// Listing or inspecting table-managed storage failed.
    #[snafu(context(false), display("Vacuum storage error: {source}"))]
    Storage {
        /// Complete storage failure.
        #[snafu(source, backtrace)]
        source: StorageError,
    },

    /// Removing one selected file failed.
    #[snafu(display("Failed to delete vacuum candidate {path}: {source}"))]
    Delete {
        /// First failed path, or the first path of a failed S3 request.
        path: String,
        /// Complete storage failure.
        #[snafu(source(from(StorageError, Box::new)), backtrace)]
        source: Box<StorageError>,
        /// Report including all confirmed deletions in this attempt.
        partial_report: Box<VacuumReport>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ArtifactKind {
    Parquet,
    Coverage,
    Scratch,
    Unrecognized,
}

fn is_canonical_uuid(value: &str) -> bool {
    Uuid::parse_str(value).is_ok_and(|uuid| uuid.hyphenated().to_string() == value)
}

fn is_rewrite_attempt_file(path: &str, directory: &str) -> bool {
    let Some((attempt, ordinal)) = path
        .strip_prefix(directory)
        .and_then(|path| path.strip_prefix('/'))
        .and_then(|path| path.split_once('/'))
    else {
        return false;
    };
    is_canonical_uuid(attempt)
        && ordinal
            .parse::<usize>()
            .is_ok_and(|value| format!("{value:010}") == ordinal)
}

fn is_managed_parquet_path(path: &str) -> bool {
    let Some(path) = path.strip_suffix(".parquet") else {
        return false;
    };

    if let Some(id) = path
        .strip_prefix(storage::layout::APPEND_DATA_DIR)
        .and_then(|path| path.strip_prefix('/'))
    {
        return !id.contains('/') && is_canonical_uuid(id);
    }

    [
        storage::layout::ENTITY_REWRITE_DATA_DIR,
        storage::layout::SORTED_ENTITY_REWRITE_DATA_DIR,
        storage::layout::SORTED_MAINTENANCE_DATA_DIR,
        storage::layout::UPDATE_REWRITE_DATA_DIR,
    ]
    .into_iter()
    .any(|directory| is_rewrite_attempt_file(path, directory))
}

fn artifact_kind(path: &str) -> ArtifactKind {
    // Only orphan_commits can supply paths outside data/ and _coverage/.
    #[cfg(feature = "s3")]
    if path.starts_with("_timeseries_log/commits/") {
        return ArtifactKind::Scratch;
    }
    if path.strip_suffix(".ipc").is_some_and(|path| {
        [
            storage::layout::ENTITY_REWRITE_DATA_DIR,
            storage::layout::SORTED_ENTITY_REWRITE_DATA_DIR,
        ]
        .into_iter()
        .any(|directory| is_rewrite_attempt_file(path, directory))
    }) {
        return ArtifactKind::Scratch;
    }
    if let Some((attempt, file)) = path
        .strip_prefix(storage::layout::UPDATE_PREPARE_DIR)
        .and_then(|path| path.strip_prefix('/'))
        .and_then(|path| path.split_once('/'))
        && is_canonical_uuid(attempt)
        && file.strip_suffix(".run").is_some_and(|ordinal| {
            ordinal
                .parse::<u64>()
                .is_ok_and(|value| format!("{value:020}") == ordinal)
        })
    {
        return ArtifactKind::Scratch;
    }
    if is_managed_parquet_path(path) {
        return ArtifactKind::Parquet;
    }
    let path = Path::new(path);
    let extension = path.extension().and_then(|extension| extension.to_str());
    if (path.starts_with(SEGMENT_COVERAGE_DIR)
        || path.starts_with(TABLE_SNAPSHOT_DIR)
        || path.starts_with(crate::formats::parquet::deletion_vector::DIRECTORY))
        && extension == Some(COVERAGE_EXT)
    {
        ArtifactKind::Coverage
    } else {
        ArtifactKind::Unrecognized
    }
}

async fn parquet_footer_is_valid(table: &TimeSeriesTable, path: &str) -> bool {
    let Ok(mut file) =
        storage::open_parquet_reader(table.location().as_ref(), Path::new(path)).await
    else {
        return false;
    };
    file.get_metadata(None).await.is_ok()
}

fn retain_segment(paths: &mut HashMap<String, u64>, segment: &SegmentMeta, version: u64) {
    paths.entry(segment.path.clone()).or_insert(version);
    if let Some(vector) = &segment.deletion_vector {
        paths.entry(vector.path.clone()).or_insert(version);
    }
    if let Some(path) = &segment.coverage_path {
        paths.entry(path.clone()).or_insert(version);
    }
}

fn retain_snapshot_paths<'a>(
    paths: &mut HashMap<String, u64>,
    segments: impl Iterator<Item = &'a SegmentMeta>,
    coverage_path: Option<&str>,
    version: u64,
) {
    for segment in segments {
        retain_segment(paths, segment, version);
    }
    if let Some(path) = coverage_path {
        paths.entry(path.to_owned()).or_insert(version);
    }
}

fn retain_published_additions(paths: &mut HashMap<String, u64>, commit: &Commit) {
    // A commit can add and remove the same path or change table coverage twice.
    // Readers see only the references still present after its last action.
    let mut added = HashMap::new();
    let mut coverage = None;
    for action in &commit.actions {
        match action {
            LogAction::AddSegment(segment) => {
                added.insert(&segment.path, segment);
            }
            LogAction::RemoveSegment { path } => {
                added.remove(path);
            }
            LogAction::UpdateTableCoverage { coverage_path, .. } => {
                coverage = Some(coverage_path.as_str())
            }
            LogAction::UpdateTableMeta(_) => {}
        }
    }
    retain_snapshot_paths(paths, added.into_values(), coverage, commit.version);
}

const VACUUM_DIRECTORIES: [&str; 2] = ["data", "_coverage"];

async fn list_vacuum_files(
    table: &TimeSeriesTable,
) -> Result<Vec<StorageFileMetadata>, StorageError> {
    use std::collections::hash_map::Entry;
    let location = table.location().as_ref();
    let mut files: Vec<StorageFileMetadata> = Vec::new();
    let mut directory_ids = HashMap::new();
    let mut entries = HashMap::new();
    for directory in VACUUM_DIRECTORIES {
        for file in storage::list_files(location, Path::new(directory)).await? {
            let (parent, name) = file
                .path
                .rsplit_once('/')
                .unwrap_or(("", file.path.as_str()));
            let id = match directory_ids.entry(parent.to_owned()) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    entry.insert(storage::local_object_id(location, Path::new(parent)).await?)
                }
            };
            // Unlink removes a name in a directory. Distinct hard links have separate names.
            if let Some(id) = id {
                match entries.entry((id.to_owned(), name.to_owned())) {
                    Entry::Vacant(entry) => {
                        entry.insert(files.len());
                    }
                    Entry::Occupied(entry) => {
                        let previous = &mut files[*entry.get()];
                        let preference =
                            |path: &str| artifact_kind(path) == ArtifactKind::Unrecognized;
                        if (preference(&file.path), &file.path)
                            < (preference(&previous.path), &previous.path)
                        {
                            *previous = file;
                        }
                        continue;
                    }
                }
            }
            files.push(file);
        }
    }
    files.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(files)
}

async fn include_retained_file_aliases<'a>(
    table: &TimeSeriesTable,
    retained: &mut HashMap<String, u64>,
    listed: impl Iterator<Item = &'a str>,
) -> Result<(), StorageError> {
    let location = table.location().as_ref();
    let mut resolver = storage::FileLinkResolver::default();
    let mut references = HashMap::<_, HashMap<_, u64>>::new();
    for (key, &version) in retained.iter() {
        if let Some((id, entry)) = resolver.identify(location, Path::new(key)).await? {
            let first = references
                .entry(id)
                .or_default()
                .entry(entry)
                .or_insert(version);
            *first = (*first).min(version);
        }
    }
    if references.is_empty() {
        return Ok(());
    }
    for key in listed {
        let Some((id, entry)) = resolver.identify(location, Path::new(key)).await? else {
            continue;
        };
        let Some(versions) = references.get(&id) else {
            continue;
        };
        // With an uncertain directory entry, protect every possible name for the inode.
        let version = if entry.is_some() {
            versions
                .get(&entry)
                .into_iter()
                .chain(versions.get(&None))
                .min()
        } else {
            versions.values().min()
        };
        if let Some(&version) = version {
            retained.insert(key.to_owned(), version);
        }
    }
    Ok(())
}

async fn retained_paths(
    table: &TimeSeriesTable,
    cutoff: DateTime<Utc>,
    published_oldest: u64,
    unobserved_versions: Option<&mut Vec<u64>>,
) -> Result<(RangeInclusive<u64>, HashMap<String, u64>), VacuumError> {
    let mut paths = HashMap::new();
    let latest = table.log.load_current_version().await?;
    let mut window = SnapshotRetention::new(cutoff, published_oldest, unobserved_versions);
    let (state, unknown_action) = table
        .log
        .replay_commits(
            None,
            latest,
            Some(&mut window),
            |commit, segments, coverage, first| {
                let Some(oldest) = first.filter(|&v| v < commit.version) else {
                    return;
                };
                if oldest == commit.version - 1 {
                    retain_snapshot_paths(
                        &mut paths,
                        segments.values(),
                        coverage.map(|pointer| pointer.coverage_path.as_str()),
                        oldest,
                    );
                }
                retain_published_additions(&mut paths, commit);
            },
        )
        .await?;
    if let Some(version) = unknown_action {
        return Err(VacuumError::UnknownAction { version });
    }
    let oldest = window.first_retained.unwrap_or(state.version);
    if oldest == state.version {
        retain_snapshot_paths(
            &mut paths,
            state.segments.values(),
            state
                .table_coverage
                .as_ref()
                .map(|pointer| pointer.coverage_path.as_str()),
            state.version,
        );
    }
    state
        .table_meta
        .ensure_write_compatible()
        .map_err(VacuumError::from)?;
    if !matches!(state.table_meta.kind, TableKind::TimeSeries(_)) {
        return Err(VacuumError::NotTimeSeries {
            kind: state.table_meta.kind,
        });
    }

    Ok((oldest..=state.version, paths))
}

fn retention_reason(
    referenced_by: Option<&u64>,
    kind: ArtifactKind,
    modified_at: DateTime<Utc>,
    older_than: DateTime<Utc>,
) -> Option<VacuumArtifactReason> {
    if let Some(&version) = referenced_by {
        Some(VacuumArtifactReason::ReferencedByCommit { version })
    } else if kind == ArtifactKind::Unrecognized {
        Some(VacuumArtifactReason::UnrecognizedArtifact)
    } else if modified_at >= older_than {
        Some(VacuumArtifactReason::WithinRetention)
    } else {
        None
    }
}

async fn removal_reason(
    table: &TimeSeriesTable,
    path: &str,
    kind: ArtifactKind,
) -> VacuumArtifactReason {
    if kind == ArtifactKind::Parquet && !parquet_footer_is_valid(table, path).await {
        VacuumArtifactReason::InvalidOrUnreadableParquet
    } else {
        VacuumArtifactReason::Unreferenced
    }
}

async fn classify_artifact(
    table: &TimeSeriesTable,
    file: StorageFileMetadata,
    older_than: DateTime<Utc>,
    retained: &HashMap<String, u64>,
) -> VacuumArtifact {
    let modified_at = DateTime::<Utc>::from(file.modified_at);
    let kind = artifact_kind(&file.path);
    let (disposition, reason) =
        match retention_reason(retained.get(&file.path), kind, modified_at, older_than) {
            Some(reason) => (VacuumArtifactDisposition::Retained, reason),
            None => (
                VacuumArtifactDisposition::Removable,
                removal_reason(table, &file.path, kind).await,
            ),
        };
    VacuumArtifact {
        path: file.path,
        size_bytes: file.size_bytes,
        modified_at,
        disposition,
        reason,
    }
}

async fn recheck_candidate(
    table: &TimeSeriesTable,
    artifact: &mut VacuumArtifact,
    e_tag: Option<&str>,
) -> Result<bool, StorageError> {
    let fresh =
        match storage::regular_file_metadata(table.location().as_ref(), Path::new(&artifact.path))
            .await
        {
            Ok(fresh) => fresh,
            Err(StorageError::NotFound { .. }) => {
                artifact.disposition = VacuumArtifactDisposition::AlreadyAbsent;
                return Ok(false);
            }
            Err(source) => return Err(source),
        };
    let modified_at = DateTime::<Utc>::from(fresh.modified_at);
    // LIST can expose subsecond timestamps that HEAD rounds to seconds.
    // Compare S3 object validators and keep the original cutoff precision.
    let changed = match e_tag {
        Some(expected) => {
            fresh.e_tag.as_deref() != Some(expected)
                || (modified_at != artifact.modified_at
                    && (modified_at.timestamp_subsec_nanos() != 0
                        || modified_at.timestamp() != artifact.modified_at.timestamp()))
        }
        None => fresh.e_tag.is_some() || modified_at != artifact.modified_at,
    };
    if fresh.size_bytes != artifact.size_bytes || changed {
        artifact.size_bytes = fresh.size_bytes;
        artifact.modified_at = modified_at;
        artifact.disposition = VacuumArtifactDisposition::Retained;
        artifact.reason = VacuumArtifactReason::ChangedSincePlanning;
        return Ok(false);
    }
    Ok(true)
}

async fn apply_vacuum_candidates(
    table: &TimeSeriesTable,
    older_than: DateTime<Utc>,
    planned_versions: RangeInclusive<u64>,
    mut artifacts: Vec<VacuumArtifact>,
    mut unobserved_versions: Vec<u64>,
) -> Result<VacuumReport, VacuumError> {
    // Hold the writer lock from the version check through the last unlink.
    let lock = table.log.acquire_commit_lock().await?;
    let retained = table.log.load_oldest_retained_version().await?;
    let versions = if table.log.load_current_version().await? != *planned_versions.end()
        || retained > *planned_versions.start()
    {
        unobserved_versions.clear();
        let (versions, mut paths) =
            retained_paths(table, older_than, retained, Some(&mut unobserved_versions)).await?;
        include_retained_file_aliases(
            table,
            &mut paths,
            artifacts.iter().map(|file| file.path.as_str()),
        )
        .await?;
        // Reclassify the whole plan before publishing the boundary, including the entries
        // that a partial report would return if deletion later stops.
        for file in &mut artifacts {
            let kind = artifact_kind(&file.path);
            if let Some(reason) =
                retention_reason(paths.get(&file.path), kind, file.modified_at, older_than)
            {
                file.disposition = VacuumArtifactDisposition::Retained;
                file.reason = reason;
                continue;
            }
            if matches!(file.reason, VacuumArtifactReason::ReferencedByCommit { .. }) {
                file.reason = VacuumArtifactReason::Unreferenced;
            }
            // An unchanged candidate already has its footer classification from planning.
            if recheck_candidate(table, file, None).await?
                && file.disposition != VacuumArtifactDisposition::Removable
            {
                file.disposition = VacuumArtifactDisposition::Removable;
                file.reason = removal_reason(table, &file.path, kind).await;
            }
        }
        versions
    } else {
        planned_versions
    };
    let table_version = *versions.end();
    for version in unobserved_versions {
        table
            .log
            .record_missing_publication_time(version, &lock)
            .await?;
    }
    let oldest = retained.max(*versions.start());
    let path = storage::layout::oldest_retained_rel_path();
    if oldest > retained {
        storage::write_atomic_with_publication(
            table.location().as_ref(),
            &path,
            format!("{oldest}\n").as_bytes(),
            Some(&lock),
            || {},
        )
        .await?;
    } else if table_version > 1 {
        // The boundary or publication time may be visible after a failed log-directory sync.
        storage::sync_file_parent(table.location().as_ref(), &path)?;
    }
    let mut delete_failure = None;
    for artifact in &mut artifacts {
        if artifact.disposition != VacuumArtifactDisposition::Removable {
            continue;
        }
        match recheck_candidate(table, artifact, None).await {
            Ok(true) => {}
            Ok(false) => continue,
            Err(source) => {
                delete_failure = Some((artifact.path.clone(), source));
                break;
            }
        }
        match storage::remove_file(table.location().as_ref(), Path::new(&artifact.path)).await {
            Ok(()) => {
                artifact.disposition = VacuumArtifactDisposition::Deleted;
            }
            Err(StorageError::NotFound { .. }) => {
                artifact.disposition = VacuumArtifactDisposition::AlreadyAbsent;
            }
            Err(source) => {
                delete_failure = Some((artifact.path.clone(), source));
                break;
            }
        }
    }
    finish_apply(
        table_version,
        retained,
        oldest,
        older_than,
        artifacts,
        delete_failure,
    )
}

#[cfg(feature = "s3")]
async fn delete_remote_candidates(
    table: &TimeSeriesTable,
    store: &storage::S3Location,
    artifacts: &mut [VacuumArtifact],
    validators: &HashMap<String, String>,
) -> Result<(), (String, StorageError)> {
    const HEAD_CONCURRENCY: usize = 32;
    let mut remaining = artifacts.iter_mut();
    loop {
        // Finish all checks for this batch before issuing its delete. A failed
        // HEAD leaves the batch untouched. Missing and changed files are skipped.
        let batch = remaining
            .by_ref()
            .filter(|a| a.disposition == VacuumArtifactDisposition::Removable)
            .take(storage::S3Location::DELETE_BATCH_SIZE)
            .map(|artifact| async move {
                let tag = validators.get(&artifact.path).map(String::as_str);
                let result = recheck_candidate(table, artifact, tag).await;
                (artifact, result)
            })
            .collect::<Vec<_>>();
        if batch.is_empty() {
            return Ok(());
        }
        let mut checks = stream::iter(batch).buffered(HEAD_CONCURRENCY);
        let mut ready = Vec::new();
        while let Some((artifact, result)) = checks.next().await {
            if result.map_err(|source| (artifact.path.clone(), source))? {
                ready.push(artifact);
            }
        }
        let Some(first) = ready.first() else { continue };
        let paths = ready.iter().map(|a| a.path.as_str()).collect::<Vec<_>>();
        let results = store
            .delete_vacuum_batch(&paths)
            .await
            .map_err(|source| (first.path.clone(), source))?;
        // S3 may have deleted keys after the first failed key in this batch.
        // Account for every confirmed result before stopping at a failed batch.
        let mut failure = None;
        for (artifact, result) in ready.into_iter().zip(results) {
            match result {
                Ok(()) => artifact.disposition = VacuumArtifactDisposition::Deleted,
                Err(StorageError::NotFound { .. }) => {
                    artifact.disposition = VacuumArtifactDisposition::AlreadyAbsent
                }
                Err(source) => {
                    failure.get_or_insert_with(|| (artifact.path.clone(), source));
                }
            }
        }
        if let Some(error) = failure {
            return Err(error);
        }
    }
}

fn finish_apply(
    table_version: u64,
    retained: u64,
    oldest: u64,
    older_than: DateTime<Utc>,
    artifacts: Vec<VacuumArtifact>,
    delete_failure: Option<(String, StorageError)>,
) -> Result<VacuumReport, VacuumError> {
    let report = VacuumReport::new(
        table_version,
        retained,
        oldest,
        older_than,
        VacuumMode::Apply,
        artifacts,
    );
    if let Some((path, source)) = delete_failure {
        return Err(VacuumError::Delete {
            path,
            source: Box::new(source),
            partial_report: Box::new(report),
        });
    }
    Ok(report)
}

impl TimeSeriesTable {
    /// Number of whole days retained by default across the vacuum interfaces.
    pub const DEFAULT_VACUUM_RETENTION_DAYS: u32 = 7;

    /// Run vacuum with the default retention window of seven days.
    /// See [`Self::vacuum`] for snapshot expiration and file deletion behavior.
    pub async fn vacuum_with_default_retention(
        &self,
        mode: VacuumMode,
    ) -> Result<VacuumReport, TableError> {
        let window = chrono::TimeDelta::days(i64::from(Self::DEFAULT_VACUUM_RETENTION_DAYS));
        self.vacuum(Utc::now() - window, mode).await
    }

    /// Inspect or delete expired files unreachable from retained table history.
    ///
    /// Both modes protect files live in any retained snapshot, using
    /// [`Self::versions_to_retain_since`] at the latest published version. They also
    /// keep files modified at or after `older_than`. Use [`Self::vacuum_with_default_retention`]
    /// for the default seven-day window. A future cutoff is rejected.
    /// Vacuum considers managed files under `data/` and `_coverage/`.
    /// On S3 it also checks for unpublished commit attempts.
    ///
    /// Apply publishes the oldest retained version before deleting files, even when there
    /// are no candidates. A longer window cannot restore expired snapshots.
    /// Local apply holds the commit lock through deletion and rechecks snapshot
    /// references if CURRENT advanced. S3 apply conditionally advances the vacuum
    /// generation in CURRENT and aborts a stale plan. Both recheck candidates
    /// before removal. Choose a cutoff that covers active readers and writers.
    /// An old handle or scan can still need files from a superseded snapshot.
    /// Commit history remains available after the data files are gone.
    ///
    /// Apply can delete some candidates before reporting an error. On S3,
    /// this includes successful deletions in a partially failed batch.
    /// [`VacuumError::Delete`] includes the partial report from that attempt.
    #[tracing::instrument(
        name = "table.vacuum",
        target = "timeseries_table_format::table::vacuum",
        level = "debug",
        skip_all,
        fields(
            mode = mode.as_str(),
            table_version = tracing::field::Empty,
            outcome = tracing::field::Empty
        )
    )]
    pub async fn vacuum(
        &self,
        older_than: DateTime<Utc>,
        mode: VacuumMode,
    ) -> Result<VacuumReport, TableError> {
        let result: Result<VacuumReport, VacuumError> = async {
            if older_than > Utc::now() {
                return Err(VacuumError::FutureCutoff { older_than });
            }
            self.location().storage().ensure_writable()?;
            let oldest = self.log.load_oldest_retained_version().await?;
            let mut unobserved_versions = Vec::new();
            let (versions, mut retained) = retained_paths(
                self,
                older_than,
                oldest,
                (mode == VacuumMode::Apply).then_some(&mut unobserved_versions),
            )
            .await?;
            let files = list_vacuum_files(self).await?;
            #[cfg(feature = "s3")]
            let (files, validators, footer_concurrency) =
                if let Some(store) = self.location().storage().conditional_store() {
                    let mut files = files;
                    files.extend(store.orphan_commits(*versions.end()).await?);
                    let validators = files
                        .iter()
                        .filter_map(|f| Some((f.path.clone(), f.e_tag.clone()?)))
                        .collect();
                    (files, validators, 16)
                } else {
                    (files, HashMap::new(), 1)
                };
            #[cfg(not(feature = "s3"))]
            let footer_concurrency = 1;
            include_retained_file_aliases(
                self,
                &mut retained,
                files.iter().map(|file| file.path.as_str()),
            )
            .await?;

            // Overlap remote footer reads without reordering the report.
            let artifacts = stream::iter(files)
                .map(|file| classify_artifact(self, file, older_than, &retained))
                .buffered(footer_concurrency)
                .collect::<Vec<_>>()
                .await;

            if mode == VacuumMode::Apply
                && (*versions.start() > oldest
                    || artifacts
                        .iter()
                        .any(|file| file.disposition == VacuumArtifactDisposition::Removable)
                    || self.log.load_oldest_retained_version().await? != oldest
                    || self.log.load_current_version().await? != *versions.end()
                    || !unobserved_versions.is_empty())
            {
                #[cfg(feature = "s3")]
                if let Some(store) = self.location().storage().conditional_store() {
                    let expected = *versions.end();
                    let boundary = *versions.start();
                    for version in unobserved_versions {
                        self.log.record_remote_observation(store, version).await?;
                    }
                    if let Some(found) = store.fence_vacuum(expected, boundary).await? {
                        return Err(CommitError::Conflict {
                            expected,
                            found,
                            backtrace: Backtrace::capture(),
                        }
                        .into());
                    }
                    let mut artifacts = artifacts;
                    let failed = delete_remote_candidates(self, store, &mut artifacts, &validators)
                        .await
                        .err();
                    return finish_apply(expected, oldest, boundary, older_than, artifacts, failed);
                }
                return apply_vacuum_candidates(
                    self,
                    older_than,
                    versions,
                    artifacts,
                    unobserved_versions,
                )
                .await;
            }
            if mode == VacuumMode::Apply && *versions.end() > 1 {
                // A no-op retry must also persist the boundary and publication time.
                storage::sync_file_parent(
                    self.location().as_ref(),
                    &storage::layout::oldest_retained_rel_path(),
                )?;
            }
            Ok(VacuumReport::new(
                *versions.end(),
                oldest,
                *versions.start(),
                older_than,
                mode,
                artifacts,
            ))
        }
        .await;

        let span = tracing::Span::current();
        match &result {
            Ok(report) => {
                span.record("table_version", report.table_version);
                span.record(
                    "outcome",
                    match mode {
                        VacuumMode::DryRun => "dry_run",
                        VacuumMode::Apply => "applied",
                    },
                );
            }
            Err(_) => {
                span.record("outcome", "failed");
            }
        }
        result.context(crate::table::error::VacuumSnafu)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs::{self, FileTimes},
        io::Write as _,
        time::{Duration as StdDuration, SystemTime},
    };

    use chrono::Duration;
    use tempfile::TempDir;

    use super::*;
    use crate::{
        coverage::EntityIdentity,
        storage::{TableLocation, inject_cleanup_failure, layout, open_new_output_sink, write_new},
        table::test_util::{
            TestResult, TestRow, make_basic_table_meta, set_commit_timestamp, utc_datetime,
            write_test_parquet,
        },
        transaction_log::{
            FileFormat, IndexValue, SegmentEntityLayout, SegmentMeta, TransactionLogStore,
        },
    };

    fn artifact<'a>(report: &'a VacuumReport, path: &str) -> &'a VacuumArtifact {
        report
            .artifacts
            .iter()
            .find(|artifact| artifact.path == path)
            .unwrap_or_else(|| panic!("missing vacuum artifact {path}"))
    }

    fn mark_expired(path: &Path) -> std::io::Result<()> {
        fs::OpenOptions::new()
            .write(true)
            .open(path)?
            .set_times(FileTimes::new().set_modified(SystemTime::UNIX_EPOCH))
    }

    fn expired_cutoff() -> DateTime<Utc> {
        DateTime::from(SystemTime::UNIX_EPOCH + StdDuration::from_secs(1))
    }

    #[tokio::test]
    async fn update_scratch_obeys_retention_and_exact_reserved_path_shape() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let prefix = "data/_staged/update-prepare/00000000-0000-0000-0000-000000000001";
        let expired = format!("{prefix}/00000000000000000000.run");
        let recent = format!("{prefix}/00000000000000000001.run");
        let unknown = format!("{prefix}/1.run");
        for path in [&expired, &recent, &unknown] {
            write_new(location.as_ref(), Path::new(path), b"private scratch").await?;
        }
        mark_expired(&temp.path().join(&expired))?;
        mark_expired(&temp.path().join(&unknown))?;
        let report = table.vacuum(expired_cutoff(), VacuumMode::DryRun).await?;
        assert_eq!(
            artifact(&report, &expired).disposition,
            VacuumArtifactDisposition::Removable
        );
        assert_eq!(
            artifact(&report, &recent).reason,
            VacuumArtifactReason::WithinRetention
        );
        assert_eq!(
            artifact(&report, &unknown).reason,
            VacuumArtifactReason::UnrecognizedArtifact
        );
        assert!(temp.path().join(&expired).exists());
        table.vacuum(expired_cutoff(), VacuumMode::Apply).await?;
        assert!(!temp.path().join(&expired).exists());
        assert!(temp.path().join(&recent).exists());
        assert!(temp.path().join(&unknown).exists());
        Ok(())
    }

    #[test]
    fn sorted_maintenance_only_owns_canonical_parquet_replacements() {
        let prefix = format!(
            "{}/00000000-0000-0000-0000-000000000001",
            layout::SORTED_MAINTENANCE_DATA_DIR
        );
        assert_eq!(
            artifact_kind(&format!("{prefix}/0000000000.parquet")),
            ArtifactKind::Parquet
        );
        for name in ["1.parquet", "0000000000.ipc"] {
            assert_eq!(
                artifact_kind(&format!("{prefix}/{name}")),
                ArtifactKind::Unrecognized
            );
        }
    }

    #[test]
    fn only_reserved_spill_names_are_managed() {
        for directory in [
            storage::layout::ENTITY_REWRITE_DATA_DIR,
            storage::layout::SORTED_ENTITY_REWRITE_DATA_DIR,
        ] {
            let prefix = format!("{directory}/00000000-0000-0000-0000-000000000001");
            assert_eq!(
                artifact_kind(&format!("{prefix}/0000000000.ipc")),
                ArtifactKind::Scratch
            );
            assert_eq!(
                artifact_kind(&format!("{prefix}/0000000000.parquet")),
                ArtifactKind::Parquet
            );
            assert_eq!(
                artifact_kind(&format!("{prefix}/1.ipc")),
                ArtifactKind::Unrecognized
            );
        }
        assert_eq!(
            artifact_kind("data/0000000000.ipc"),
            ArtifactKind::Unrecognized
        );
    }

    fn referenced_segment(
        path: &str,
        coverage_path: &str,
    ) -> Result<SegmentMeta, Box<dyn std::error::Error>> {
        Ok(SegmentMeta {
            deletion_vector: None,
            path: path.to_string(),
            format: FileFormat::Parquet,
            entity_layout: SegmentEntityLayout::Single(EntityIdentity::try_new(vec!["A".into()])?),
            index_min: IndexValue::Timestamp(utc_datetime(2025, 1, 1, 0, 0, 0)),
            index_max: IndexValue::Timestamp(utc_datetime(2025, 1, 1, 0, 1, 0)),
            row_count: 2,
            file_size: None,
            coverage_path: Some(coverage_path.to_string()),
        })
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn vacuum_protects_coverage_referenced_through_a_directory_symlink() -> TestResult {
        let dir = TempDir::new()?;
        let location = TableLocation::local(dir.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let segments = dir.path().join("_coverage/segments");
        fs::create_dir_all(&segments)?;
        std::os::unix::fs::symlink("segments", dir.path().join("_coverage/table"))?;
        let referenced = "_coverage/table/live.roar";
        let listed = "_coverage/segments/live.roar";
        let orphan = "_coverage/segments/orphan.roar";
        for path in [referenced, orphan] {
            write_new(location.as_ref(), Path::new(path), b"coverage").await?;
            mark_expired(&dir.path().join(path))?;
        }
        let cutoff = expired_cutoff();
        let stale = table.vacuum(cutoff, VacuumMode::DryRun).await?;
        assert_eq!(stale.removable_files, 2);
        table
            .log
            .commit_with_expected_version(
                1,
                vec![LogAction::UpdateTableCoverage {
                    index_kind: table.index_spec().kind.clone(),
                    coverage_path: referenced.into(),
                }],
            )
            .await?;

        let preview = table.vacuum(cutoff, VacuumMode::DryRun).await?;
        assert_eq!(
            artifact(&preview, listed).reason,
            VacuumArtifactReason::ReferencedByCommit { version: 2 }
        );
        assert_eq!(preview.removable_files, 1);
        let applied = apply_vacuum_candidates(
            &table,
            cutoff,
            1..=stale.table_version,
            stale.artifacts,
            vec![],
        )
        .await?;
        assert_eq!(
            artifact(&applied, listed).reason,
            VacuumArtifactReason::ReferencedByCommit { version: 2 }
        );
        assert_eq!(applied.deleted_files, 1);
        assert!(!dir.path().join(orphan).exists());
        assert_eq!(fs::read(dir.path().join(referenced))?, b"coverage");
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn vacuum_removes_only_unreferenced_hard_links() -> TestResult {
        let dir = TempDir::new()?;
        let location = TableLocation::local(dir.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let live = "_coverage/table/live.roar";
        let orphans = ["_coverage/table/old.roar", "_coverage/segments/live.roar"];
        write_new(location.as_ref(), Path::new(live), b"coverage").await?;
        fs::create_dir_all(dir.path().join("_coverage/segments"))?;
        for orphan in orphans {
            fs::hard_link(dir.path().join(live), dir.path().join(orphan))?;
        }
        std::os::unix::fs::symlink(live, dir.path().join("current.roar"))?;
        mark_expired(&dir.path().join(live))?;
        let cutoff = expired_cutoff();
        let stale = table.vacuum(cutoff, VacuumMode::DryRun).await?;
        table
            .log
            .commit_with_expected_version(
                1,
                vec![LogAction::UpdateTableCoverage {
                    index_kind: table.index_spec().kind.clone(),
                    coverage_path: "current.roar".into(),
                }],
            )
            .await?;

        let preview = table.vacuum(cutoff, VacuumMode::DryRun).await?;
        assert_eq!(
            artifact(&preview, live).reason,
            VacuumArtifactReason::ReferencedByCommit { version: 2 }
        );
        assert_eq!(preview.removable_files, 2);
        for orphan in orphans {
            assert_eq!(
                artifact(&preview, orphan).disposition,
                VacuumArtifactDisposition::Removable
            );
        }
        let applied = apply_vacuum_candidates(
            &table,
            cutoff,
            1..=stale.table_version,
            stale.artifacts,
            vec![],
        )
        .await?;
        assert_eq!(applied.deleted_files, 2);
        assert_eq!(fs::read(dir.path().join("current.roar"))?, b"coverage");
        for orphan in orphans {
            assert!(!dir.path().join(orphan).exists());
        }
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn vacuum_counts_each_directory_entry_once_when_scan_roots_overlap() -> TestResult {
        let dir = TempDir::new()?;
        let location = TableLocation::local(dir.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        fs::create_dir_all(dir.path().join("data/coverage/table"))?;
        std::os::unix::fs::symlink("data/coverage", dir.path().join("_coverage"))?;
        let first = "_coverage/table/first.roar";
        let second = "_coverage/table/second.roar";
        write_new(location.as_ref(), Path::new(first), b"old").await?;
        fs::hard_link(dir.path().join(first), dir.path().join(second))?;
        mark_expired(&dir.path().join(first))?;

        for mode in [VacuumMode::DryRun, VacuumMode::Apply] {
            let report = table.vacuum(expired_cutoff(), mode).await?;
            let paths: Vec<_> = report
                .artifacts
                .iter()
                .map(|file| file.path.as_str())
                .collect();
            assert_eq!(paths, [first, second]);
            assert_eq!((report.considered_files, report.considered_bytes), (2, 6));
            assert_eq!((report.retained_files, report.retained_bytes), (0, 0));
            if mode == VacuumMode::DryRun {
                assert_eq!((report.removable_files, report.removable_bytes), (2, 6));
            } else {
                assert_eq!((report.deleted_files, report.deleted_bytes), (2, 6));
            }
            for path in paths {
                assert_eq!(dir.path().join(path).is_file(), mode == VacuumMode::DryRun);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn dry_run_keeps_sidecars_visible_in_any_retained_snapshot() -> TestResult {
        let dir = TempDir::new()?;
        let location = TableLocation::local(dir.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let data = "data/segment.parquet";
        let transient = "_coverage/segments/transient.roar";
        let published = "_coverage/segments/published.roar";
        let interim_table = "_coverage/table/interim.roar";
        let published_table = "_coverage/table/published.roar";
        for path in [transient, published, interim_table, published_table] {
            write_new(location.as_ref(), Path::new(path), b"coverage").await?;
            mark_expired(&dir.path().join(path))?;
        }
        let remove = LogAction::RemoveSegment { path: data.into() };
        let coverage = |path: &str| LogAction::UpdateTableCoverage {
            index_kind: table.index_spec().kind.clone(),
            coverage_path: path.into(),
        };
        table
            .log
            .commit_with_expected_version(
                1,
                vec![
                    LogAction::AddSegment(referenced_segment(data, transient)?),
                    remove.clone(),
                    LogAction::AddSegment(referenced_segment(data, published)?),
                    coverage(interim_table),
                    coverage(published_table),
                ],
            )
            .await?;
        table
            .log
            .commit_with_expected_version(2, vec![remove, coverage("_coverage/table/latest.roar")])
            .await?;
        let cutoff = utc_datetime(2025, 6, 1, 0, 0, 0);
        for (version, timestamp) in [
            (1, cutoff - Duration::days(1)),
            (2, cutoff),
            (3, cutoff - Duration::days(1)),
        ] {
            set_commit_timestamp(dir.path(), version, timestamp)?;
        }
        let report = table.vacuum(cutoff, VacuumMode::DryRun).await?;
        for path in [published, published_table] {
            assert_eq!(
                artifact(&report, path).reason,
                VacuumArtifactReason::ReferencedByCommit { version: 2 }
            );
        }
        for path in [transient, interim_table] {
            assert_eq!(
                artifact(&report, path).disposition,
                VacuumArtifactDisposition::Removable
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn vacuum_rejects_unknown_actions_that_might_reference_files() -> TestResult {
        let dir = TempDir::new()?;
        let table =
            TimeSeriesTable::create(TableLocation::local(dir.path()), make_basic_table_meta())
                .await?;
        let path = dir.path().join(layout::commit_rel_path(1));
        let mut commit: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
        commit["actions"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({"FutureAction": {}}));
        fs::write(path, serde_json::to_vec(&commit)?)?;
        for mode in [VacuumMode::DryRun, VacuumMode::Apply] {
            assert!(
                matches!(table.vacuum(expired_cutoff(), mode).await, Err(TableError::Vacuum { source }) if matches!(source.as_ref(), VacuumError::UnknownAction { version: 1 }))
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn vacuum_recognizes_complete_and_interrupted_update_replacements() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let attempt = "00000000-0000-0000-0000-000000000003";
        let expired = format!(
            "{}/{attempt}/0000000000.parquet",
            layout::UPDATE_REWRITE_DATA_DIR
        );
        let complete = format!(
            "{}/{attempt}/0000000001.parquet",
            layout::UPDATE_REWRITE_DATA_DIR
        );
        let recent = format!(
            "{}/{attempt}/0000000002.parquet",
            layout::UPDATE_REWRITE_DATA_DIR
        );
        write_new(location.as_ref(), Path::new(&expired), b"incomplete").await?;
        write_new(location.as_ref(), Path::new(&recent), b"active").await?;
        write_test_parquet(
            &temp.path().join(&complete),
            true,
            false,
            &[TestRow {
                ts_millis: 0,
                symbol: "A",
                price: 1.0,
            }],
        )?;
        mark_expired(&temp.path().join(&expired))?;
        mark_expired(&temp.path().join(&complete))?;
        let report = table.vacuum(expired_cutoff(), VacuumMode::Apply).await?;
        assert_eq!(report.deleted_files, 2);
        assert!(!temp.path().join(expired).exists());
        assert!(!temp.path().join(complete).exists());
        assert!(temp.path().join(recent).exists());
        Ok(())
    }

    #[tokio::test]
    async fn vacuum_dry_run_and_apply_preserve_retained_history_and_logs() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let historical_data = "data/historical.parquet";
        let historical_coverage = "_coverage/segments/historical.roar";
        let historical_snapshot = "_coverage/table/2-historical.roar";
        for (path, bytes) in [
            (historical_data, b"historical data".as_slice()),
            (historical_coverage, b"historical coverage".as_slice()),
            (historical_snapshot, b"historical snapshot".as_slice()),
        ] {
            write_new(location.as_ref(), Path::new(path), bytes).await?;
        }

        let log = TransactionLogStore::new(location.clone());
        log.commit_with_expected_version(
            1,
            vec![
                LogAction::AddSegment(referenced_segment(historical_data, historical_coverage)?),
                LogAction::UpdateTableCoverage {
                    index_kind: table.index_spec().kind.clone(),
                    coverage_path: historical_snapshot.to_string(),
                },
            ],
        )
        .await?;
        log.commit_with_expected_version(
            2,
            vec![LogAction::RemoveSegment {
                path: historical_data.to_string(),
            }],
        )
        .await?;

        table.write_checkpoint().await?;

        let invalid_orphan = "data/_managed/append/00000000-0000-0000-0000-000000000001.parquet";
        let valid_orphan =
            "data/_staged/entity-rewrite/00000000-0000-0000-0000-000000000002/0000000000.parquet";
        let coverage_orphan = "_coverage/segments/orphan.roar";
        let unrecognized = "data/keep.txt";
        let external_source = "data/00000000-0000-0000-0000-000000000009.parquet";
        write_new(location.as_ref(), Path::new(invalid_orphan), b"incomplete").await?;
        write_test_parquet(
            &temp.path().join(valid_orphan),
            true,
            false,
            &[TestRow {
                ts_millis: 0,
                symbol: "A",
                price: 1.0,
            }],
        )?;
        write_new(
            location.as_ref(),
            Path::new(coverage_orphan),
            b"orphan coverage",
        )
        .await?;
        write_new(location.as_ref(), Path::new(unrecognized), b"keep").await?;
        write_test_parquet(
            &temp.path().join(external_source),
            true,
            false,
            &[TestRow {
                ts_millis: 60_000,
                symbol: "A",
                price: 2.0,
            }],
        )?;
        for path in [
            invalid_orphan,
            valid_orphan,
            coverage_orphan,
            unrecognized,
            external_source,
        ] {
            mark_expired(&temp.path().join(path))?;
        }

        let log_paths = [
            layout::current_rel_path(),
            layout::commit_rel_path(1),
            layout::commit_rel_path(2),
            layout::commit_rel_path(3),
        ];
        let log_before = log_paths
            .iter()
            .map(|path| fs::read(temp.path().join(path)))
            .collect::<Result<Vec<_>, _>>()?;
        let older_than = expired_cutoff();

        let dry_run = table.vacuum(older_than, VacuumMode::DryRun).await?;

        assert_eq!(dry_run.table_version, 3);
        assert_eq!(dry_run.mode, VacuumMode::DryRun);
        assert_eq!(dry_run.considered_files, 8);
        assert_eq!(dry_run.retained_files, 5);
        assert_eq!(dry_run.removable_files, 3);
        assert_eq!(dry_run.deleted_files, 0);
        assert_eq!(dry_run.deleted_bytes, 0);
        let historical = artifact(&dry_run, historical_data);
        assert_eq!(historical.size_bytes, b"historical data".len() as u64);
        assert_eq!(historical.disposition, VacuumArtifactDisposition::Retained);
        assert_eq!(
            historical.reason,
            VacuumArtifactReason::ReferencedByCommit { version: 2 }
        );
        assert_eq!(
            artifact(&dry_run, invalid_orphan).disposition,
            VacuumArtifactDisposition::Removable
        );
        assert_eq!(
            artifact(&dry_run, invalid_orphan).reason,
            VacuumArtifactReason::InvalidOrUnreadableParquet
        );
        assert_eq!(
            artifact(&dry_run, valid_orphan).reason,
            VacuumArtifactReason::Unreferenced
        );
        assert_eq!(
            artifact(&dry_run, coverage_orphan).disposition,
            VacuumArtifactDisposition::Removable
        );
        assert_eq!(
            artifact(&dry_run, unrecognized).reason,
            VacuumArtifactReason::UnrecognizedArtifact
        );
        assert_eq!(
            artifact(&dry_run, external_source).reason,
            VacuumArtifactReason::UnrecognizedArtifact
        );
        let removable_bytes = u128::from(b"incomplete".len() as u64)
            + u128::from(fs::metadata(temp.path().join(valid_orphan))?.len())
            + u128::from(b"orphan coverage".len() as u64);
        assert_eq!(dry_run.removable_bytes, removable_bytes);
        for path in [invalid_orphan, valid_orphan, coverage_orphan] {
            assert!(temp.path().join(path).exists());
        }

        let applied = table.vacuum(older_than, VacuumMode::Apply).await?;

        assert_eq!(applied.table_version, 3);
        assert_eq!(applied.considered_files, 8);
        assert_eq!(applied.retained_files, 5);
        assert_eq!(applied.removable_files, 0);
        assert_eq!(applied.deleted_files, 3);
        assert_eq!(applied.removable_bytes, 0);
        assert_eq!(applied.deleted_bytes, removable_bytes);
        for path in [invalid_orphan, valid_orphan, coverage_orphan] {
            assert_eq!(
                artifact(&applied, path).disposition,
                VacuumArtifactDisposition::Deleted
            );
            assert!(!temp.path().join(path).exists());
        }
        for path in [
            historical_data,
            historical_coverage,
            historical_snapshot,
            unrecognized,
            external_source,
        ] {
            assert!(temp.path().join(path).exists(), "vacuum removed {path}");
        }
        let log_after = log_paths
            .iter()
            .map(|path| fs::read(temp.path().join(path)))
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(log_after, log_before);
        assert_eq!(table.current_version().await?, 3);
        Ok(())
    }

    #[tokio::test]
    async fn vacuum_preserves_a_recent_reserved_writer_path() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let path = "data/_managed/append/00000000-0000-0000-0000-000000000003.parquet";
        let unrecognized = "data/keep.txt";
        let mut sink = open_new_output_sink(location.as_ref(), Path::new(path)).await?;
        sink.write_all(b"incomplete")?;
        sink.flush()?;
        write_new(location.as_ref(), Path::new(unrecognized), b"keep").await?;

        let report = table
            .vacuum(Utc::now() - Duration::hours(1), VacuumMode::Apply)
            .await?;

        assert_eq!(
            artifact(&report, path).disposition,
            VacuumArtifactDisposition::Retained
        );
        assert_eq!(
            artifact(&report, path).reason,
            VacuumArtifactReason::WithinRetention
        );
        assert_eq!(
            artifact(&report, unrecognized).reason,
            VacuumArtifactReason::UnrecognizedArtifact
        );
        assert!(temp.path().join(path).exists());
        assert!(temp.path().join(unrecognized).exists());
        drop(sink);
        assert!(!temp.path().join(path).exists());
        Ok(())
    }

    #[tokio::test]
    async fn vacuum_preview_and_apply_reject_the_same_invalid_publication_time() -> TestResult {
        let dir = TempDir::new()?;
        let location = TableLocation::local(dir.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        table.log.commit_with_expected_version(1, vec![]).await?;
        table.log.commit_with_expected_version(2, vec![]).await?;
        let missing = dir.path().join(layout::publication_time_rel_path(2));
        fs::remove_file(&missing)?;
        fs::write(
            dir.path().join(layout::publication_time_rel_path(3)),
            b"invalid",
        )?;
        let orphan = "data/_managed/append/00000000-0000-0000-0000-000000000004.parquet";
        write_new(location.as_ref(), Path::new(orphan), b"incomplete").await?;
        mark_expired(&dir.path().join(orphan))?;

        for mode in [VacuumMode::DryRun, VacuumMode::Apply] {
            assert!(
                matches!(table.vacuum(expired_cutoff(), mode).await, Err(TableError::Vacuum { source }) if matches!(source.as_ref(), VacuumError::Commit {
                    source: CommitError::InvalidPublicationTime { version: 3, .. }
                }))
            );
            assert!(!missing.exists());
            assert!(!dir.path().join(layout::oldest_retained_rel_path()).exists());
            assert!(dir.path().join(orphan).exists());
        }
        Ok(())
    }

    #[tokio::test]
    async fn vacuum_fails_closed_when_retained_history_is_corrupt() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let orphan = "data/_managed/append/00000000-0000-0000-0000-000000000004.parquet";
        write_new(location.as_ref(), Path::new(orphan), b"incomplete").await?;
        fs::write(temp.path().join(layout::commit_rel_path(1)), b"{invalid")?;

        let error = table
            .vacuum(expired_cutoff(), VacuumMode::Apply)
            .await
            .expect_err("corrupt retained history must stop vacuum");

        assert!(
            matches!(error, TableError::Vacuum { source } if matches!(source.as_ref(), VacuumError::Commit {
                source: CommitError::CommitDeserialization { version: 1, .. }
            }))
        );
        assert!(temp.path().join(orphan).exists());
        Ok(())
    }

    #[tokio::test]
    async fn apply_preserves_changed_and_reports_missing_candidates() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let path = "data/_managed/append/00000000-0000-0000-0000-000000000005.parquet";
        write_new(location.as_ref(), Path::new(path), b"old").await?;
        mark_expired(&temp.path().join(path))?;
        let file = storage::list_files(location.as_ref(), Path::new("data"))
            .await?
            .pop()
            .ok_or("missing planned file")?;
        let mut candidate =
            classify_artifact(&table, file, expired_cutoff(), &HashMap::new()).await;
        fs::write(temp.path().join(path), b"new contents")?;

        assert!(!recheck_candidate(&table, &mut candidate, None).await?);
        assert_eq!(candidate.disposition, VacuumArtifactDisposition::Retained);
        assert_eq!(candidate.reason, VacuumArtifactReason::ChangedSincePlanning);
        assert_eq!(candidate.size_bytes, b"new contents".len() as u64);
        assert!(temp.path().join(path).exists());

        fs::remove_file(temp.path().join(path))?;
        assert!(!recheck_candidate(&table, &mut candidate, None).await?);
        assert_eq!(
            candidate.disposition,
            VacuumArtifactDisposition::AlreadyAbsent
        );
        let report = VacuumReport::new(
            1,
            1,
            1,
            expired_cutoff(),
            VacuumMode::Apply,
            vec![candidate],
        );
        assert_eq!(report.deleted_files, 0);
        assert_eq!(report.deleted_bytes, 0);
        assert_eq!(report.already_absent_files, 1);
        assert_eq!(report.already_absent_bytes, b"new contents".len() as u128);
        Ok(())
    }

    #[tokio::test]
    async fn vacuum_expires_versions_without_candidates_and_never_restores_them() -> TestResult {
        let dir = TempDir::new()?;
        let location = TableLocation::local(dir.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        table.log.commit_with_expected_version(1, vec![]).await?;
        let old = utc_datetime(2025, 1, 1, 0, 0, 0);
        for version in 1..=2 {
            set_commit_timestamp(dir.path(), version, old)?;
        }
        let cutoff = old + Duration::days(1);
        let pointer = dir.path().join(layout::oldest_retained_rel_path());
        let longer_window = table.vacuum(old, VacuumMode::DryRun).await?;
        let preview = table.vacuum(cutoff, VacuumMode::DryRun).await?;
        assert_eq!(preview.oldest_retained_version_before, 1);
        assert_eq!(preview.oldest_retained_version_after, 2);
        assert!(!pointer.exists());
        let applied = table.vacuum(cutoff, VacuumMode::Apply).await?;
        assert_eq!(applied.deleted_files, 0);
        assert_eq!(applied.oldest_retained_version_before, 1);
        assert_eq!(applied.oldest_retained_version_after, 2);

        // Another vacuum advanced the boundary without advancing CURRENT.
        let stale_apply = apply_vacuum_candidates(
            &table,
            old,
            longer_window.oldest_retained_version_after..=longer_window.table_version,
            longer_window.artifacts,
            vec![],
        )
        .await?;
        assert_eq!(stale_apply.oldest_retained_version_before, 2);
        assert_eq!(stale_apply.oldest_retained_version_after, 2);
        let no_change = table.vacuum(old, VacuumMode::Apply).await?;
        assert_eq!(no_change.oldest_retained_version_before, 2);
        assert_eq!(
            no_change.oldest_retained_version_after,
            table.oldest_retained_version().await?
        );

        let orphan = "_coverage/table/orphan.roar";
        write_new(location.as_ref(), Path::new(orphan), b"coverage").await?;
        mark_expired(&dir.path().join(orphan))?;
        for invalid in ["", "bad", "0", "3"] {
            fs::write(&pointer, invalid)?;
            assert!(
                matches!(table.vacuum(cutoff, VacuumMode::Apply).await, Err(TableError::Vacuum { source }) if matches!(source.as_ref(), VacuumError::Commit {
                    source: CommitError::InvalidRetentionPointer { current: 2, .. }
                }))
            );
            assert!(dir.path().join(orphan).is_file());
        }
        Ok(())
    }

    #[tokio::test]
    async fn apply_recovers_missing_publication_time_after_current_advances() -> TestResult {
        let dir = TempDir::new()?;
        let table =
            TimeSeriesTable::create(TableLocation::local(dir.path()), make_basic_table_meta())
                .await?;
        // An old writer or a process stopped immediately after publishing CURRENT leaves no time.
        let path = dir.path().join(layout::publication_time_rel_path(2));
        storage::inject_atomic_write_failure(path.clone());
        assert_eq!(table.log.commit_with_expected_version(1, vec![]).await?, 2);
        let cutoff = Utc::now();
        let preview = table.vacuum(cutoff, VacuumMode::DryRun).await?;
        assert_eq!(preview.oldest_retained_version_after, 1);
        assert!(!path.exists());
        let applied = table.vacuum(cutoff, VacuumMode::Apply).await?;
        assert_eq!(applied.oldest_retained_version_after, 1);
        let observed: DateTime<Utc> = fs::read_to_string(path)?.parse()?;
        assert!(observed >= cutoff);
        // Age the fixture so both sides of the cutoff are in the past on a fixed clock.
        let aged = utc_datetime(2020, 1, 1, 0, 0, 0);
        set_commit_timestamp(dir.path(), 1, DateTime::UNIX_EPOCH)?;
        set_commit_timestamp(dir.path(), 2, aged)?;
        assert_eq!(
            table
                .vacuum(aged, VacuumMode::DryRun)
                .await?
                .oldest_retained_version_after,
            1
        );
        assert_eq!(
            table
                .vacuum(aged + Duration::nanoseconds(1), VacuumMode::Apply)
                .await?
                .oldest_retained_version_after,
            2
        );
        Ok(())
    }

    #[tokio::test]
    async fn apply_repairs_historical_gaps_even_without_files_to_delete() -> TestResult {
        let dir = TempDir::new()?;
        let table =
            TimeSeriesTable::create(TableLocation::local(dir.path()), make_basic_table_meta())
                .await?;
        for version in 1..4 {
            table
                .log
                .commit_with_expected_version(version, vec![])
                .await?;
        }
        let marker = |version| dir.path().join(layout::publication_time_rel_path(version));
        fs::remove_file(marker(2))?;
        fs::remove_file(marker(3))?;
        let latest = fs::read(marker(4))?;
        let cutoff = Utc::now();
        storage::inject_atomic_write_failure(marker(3));
        assert!(table.vacuum(cutoff, VacuumMode::Apply).await.is_err());
        let first_repair = fs::read(marker(2))?;
        assert!(!marker(3).exists());
        assert_eq!(table.oldest_retained_version().await?, 1);
        let retry = table.vacuum(cutoff, VacuumMode::Apply).await?;
        assert_eq!(retry.deleted_files, 0);
        assert_eq!(retry.oldest_retained_version_after, 1);
        assert_eq!(fs::read(marker(2))?, first_repair);
        assert!(fs::read_to_string(marker(3))?.parse::<DateTime<Utc>>()? >= cutoff);
        assert_eq!(fs::read(marker(4))?, latest);
        Ok(())
    }

    #[tokio::test]
    async fn apply_records_publication_time_for_the_version_seen_during_recheck() -> TestResult {
        let dir = TempDir::new()?;
        let location = TableLocation::local(dir.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let cutoff = Utc::now();
        let plan = table.vacuum(cutoff, VacuumMode::DryRun).await?;

        // An older writer publishes v2 between the file scan and the locked recheck.
        let path = dir.path().join(layout::publication_time_rel_path(2));
        storage::inject_atomic_write_failure(path.clone());
        table.log.commit_with_expected_version(1, vec![]).await?;
        assert!(!path.exists());
        let applied = apply_vacuum_candidates(
            &table,
            cutoff,
            plan.oldest_retained_version_after..=plan.table_version,
            plan.artifacts,
            vec![],
        )
        .await?;
        assert_eq!(applied.table_version, 2);
        assert_eq!(applied.oldest_retained_version_after, 1);
        let observed: DateTime<Utc> = fs::read_to_string(&path)?.parse()?;
        assert!(observed >= cutoff);
        let latest = TimeSeriesTable::open(location).await?;
        assert_eq!(latest.versions_to_retain_since(observed).await?, 1..=2);
        assert_eq!(
            latest
                .versions_to_retain_since(observed + Duration::nanoseconds(1))
                .await?,
            2..=2
        );
        Ok(())
    }

    #[tokio::test]
    async fn retain_files_until_replacement_is_published() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let previous = "_coverage/table/previous.roar";
        let next = "_coverage/table/next.roar";
        let action = |path: &str| LogAction::UpdateTableCoverage {
            index_kind: table.index_spec().kind.clone(),
            coverage_path: path.into(),
        };
        for path in [previous, next] {
            write_new(location.as_ref(), Path::new(path), b"coverage").await?;
            mark_expired(&tmp.path().join(path))?;
        }
        table
            .log
            .commit_with_expected_version(1, vec![action(previous)])
            .await?;
        let mut pause =
            storage::pause_atomic_write_before_rename(tmp.path().join(layout::current_rel_path()));
        let mut writer = Box::pin(
            table
                .log
                .commit_with_expected_version(2, vec![action(next)]),
        );
        tokio::select! {
            () = pause.wait_until_paused() => {},
            r = &mut writer => panic!("did not reach pause {r:?}"),
        }
        assert_eq!(table.current_version().await?, 2);
        let cutoff = Utc::now();
        pause.release();
        writer.await?;
        let preview = table.vacuum(cutoff, VacuumMode::DryRun).await?;
        assert_eq!(
            artifact(&preview, previous).disposition,
            VacuumArtifactDisposition::Retained
        );
        Ok(())
    }

    #[tokio::test]
    async fn retry_syncs_publication_time_before_success_or_deletion() -> TestResult {
        let dir = TempDir::new()?;
        let location = TableLocation::local(dir.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let marker = dir.path().join(layout::publication_time_rel_path(2));
        storage::inject_atomic_write_failure(marker.clone());
        table.log.commit_with_expected_version(1, vec![]).await?;
        let cutoff = expired_cutoff();
        storage::inject_parent_sync_failure(marker.clone());
        assert!(table.vacuum(cutoff, VacuumMode::Apply).await.is_err());
        let observed = fs::read(&marker)?;
        let pointer = dir.path().join(layout::oldest_retained_rel_path());
        assert!(!pointer.exists());

        // The marker and retention pointer share the same directory.
        storage::inject_parent_sync_failure(pointer.clone());
        assert!(table.vacuum(cutoff, VacuumMode::Apply).await.is_err());
        let orphan = "_coverage/table/orphan.roar";
        write_new(location.as_ref(), Path::new(orphan), b"old").await?;
        mark_expired(&dir.path().join(orphan))?;
        storage::inject_parent_sync_failure(pointer.clone());
        assert!(table.vacuum(cutoff, VacuumMode::Apply).await.is_err());
        assert!(dir.path().join(orphan).is_file());

        let applied = table.vacuum(cutoff, VacuumMode::Apply).await?;
        assert_eq!(applied.deleted_files, 1);
        assert_eq!(applied.oldest_retained_version_after, 1);
        assert!(!pointer.exists());
        assert_eq!(fs::read(marker)?, observed);
        Ok(())
    }

    #[tokio::test]
    async fn no_candidate_retry_confirms_durable_boundary() -> TestResult {
        let tmp = TempDir::new()?;
        let table =
            TimeSeriesTable::create(TableLocation::local(tmp.path()), make_basic_table_meta())
                .await?;
        table.log.commit_with_expected_version(1, vec![]).await?;
        for version in 1..=2 {
            set_commit_timestamp(tmp.path(), version, DateTime::UNIX_EPOCH)?;
        }
        let pointer = tmp.path().join(layout::oldest_retained_rel_path());
        storage::inject_parent_sync_failure(pointer.clone());
        assert!(
            table
                .vacuum(expired_cutoff(), VacuumMode::Apply)
                .await
                .is_err()
        );
        assert_eq!(table.oldest_retained_version().await?, 2);
        storage::inject_parent_sync_failure(pointer);
        assert!(
            table
                .vacuum(expired_cutoff(), VacuumMode::Apply)
                .await
                .is_err(),
            "retry succeeded without syncing previously published boundary"
        );
        let retry = table.vacuum(expired_cutoff(), VacuumMode::Apply).await?;
        assert_eq!(retry.oldest_retained_version_after, 2);
        assert_eq!(retry.deleted_files, 0);
        Ok(())
    }

    #[tokio::test]
    async fn refreshed_vacuum_plan_reads_footers_only_for_new_candidates() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let orphan = "data/_managed/append/00000000-0000-0000-0000-000000000001.parquet";
        let live = "data/_managed/append/00000000-0000-0000-0000-000000000002.parquet";
        write_test_parquet(&tmp.path().join(orphan), true, false, &[])?;
        write_new(location.as_ref(), Path::new(live), b"bad footer").await?;
        for path in [orphan, live] {
            mark_expired(&tmp.path().join(path))?;
        }
        table
            .log
            .commit_with_expected_version(
                1,
                vec![LogAction::AddSegment(referenced_segment(
                    live,
                    "_coverage/segments/live.roar",
                )?)],
            )
            .await?;
        table
            .log
            .commit_with_expected_version(2, vec![LogAction::RemoveSegment { path: live.into() }])
            .await?;
        let cutoff = expired_cutoff();
        for version in 1..=3 {
            set_commit_timestamp(tmp.path(), version, cutoff)?;
        }
        let plan = table.vacuum(cutoff, VacuumMode::DryRun).await?;
        assert_eq!(
            artifact(&plan, orphan).reason,
            VacuumArtifactReason::Unreferenced
        );
        assert_eq!(
            artifact(&plan, live).disposition,
            VacuumArtifactDisposition::Retained
        );

        // A competing vacuum expires the old snapshots but stops at its first unlink.
        inject_cleanup_failure(tmp.path().join(orphan));
        assert!(matches!(table
                .vacuum(cutoff + Duration::seconds(1), VacuumMode::Apply)
                .await, Err(TableError::Vacuum { source }) if matches!(source.as_ref(), VacuumError::Delete { .. })));
        assert_eq!(table.oldest_retained_version().await?, 3);
        storage::inject_parquet_read_failure(tmp.path().join(orphan));
        let applied = apply_vacuum_candidates(
            &table,
            cutoff,
            plan.oldest_retained_version_after..=plan.table_version,
            plan.artifacts,
            vec![],
        )
        .await?;
        assert_eq!(applied.deleted_files, 2);
        assert_eq!(
            artifact(&applied, orphan).reason,
            VacuumArtifactReason::Unreferenced
        );
        assert_eq!(
            artifact(&applied, live).reason,
            VacuumArtifactReason::InvalidOrUnreadableParquet
        );
        // The one-shot failure is still armed because apply never reopened this file.
        assert!(matches!(
            storage::open_parquet_reader(location.as_ref(), Path::new(orphan)).await,
            Err(StorageError::OtherIo { .. })
        ));
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_writer_cleanup_counts_only_missing_vacuum_candidates() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let prefix = "data/_staged/update-prepare/00000000-0000-0000-0000-000000000001";
        let recent = format!("{prefix}/00000000000000000000.run");
        let unknown = format!("{prefix}/notes");
        let expired = format!("{prefix}/00000000000000000001.run");
        for (path, bytes) in [(&recent, "recent"), (&unknown, "notes"), (&expired, "old")] {
            write_new(location.as_ref(), Path::new(path), bytes.as_bytes()).await?;
        }
        mark_expired(&tmp.path().join(&unknown))?;
        mark_expired(&tmp.path().join(&expired))?;
        let cutoff = expired_cutoff();
        let plan = table.vacuum(cutoff, VacuumMode::DryRun).await?;
        assert_eq!(plan.removable_files, 1);

        // The writer publishes and clears its staging files between planning and apply.
        table.log.commit_with_expected_version(1, vec![]).await?;
        for path in [&recent, &unknown, &expired] {
            fs::remove_file(tmp.path().join(path))?;
        }
        let applied = apply_vacuum_candidates(
            &table,
            cutoff,
            1..=plan.table_version,
            plan.artifacts,
            vec![],
        )
        .await?;
        assert_eq!(applied.table_version, 2);
        assert_eq!(applied.already_absent_files, 1);
        assert_eq!(applied.already_absent_bytes, 3);
        assert_eq!(applied.deleted_files, 0);
        assert_eq!(
            artifact(&applied, &expired).disposition,
            VacuumArtifactDisposition::AlreadyAbsent
        );
        for (path, reason) in [
            (&recent, VacuumArtifactReason::WithinRetention),
            (&unknown, VacuumArtifactReason::UnrecognizedArtifact),
        ] {
            let file = artifact(&applied, path);
            assert_eq!(file.disposition, VacuumArtifactDisposition::Retained);
            assert_eq!(file.reason, reason);
        }
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_vacuum_report_obeys_its_published_boundary() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let historical = "_coverage/table/historical.roar";
        let current = "_coverage/table/current.roar";
        for (base, path) in [(1, historical), (2, current)] {
            write_new(location.as_ref(), Path::new(path), b"coverage").await?;
            mark_expired(&tmp.path().join(path))?;
            table
                .log
                .commit_with_expected_version(
                    base,
                    vec![LogAction::UpdateTableCoverage {
                        index_kind: table.index_spec().kind.clone(),
                        coverage_path: path.into(),
                    }],
                )
                .await?;
        }
        let a = utc_datetime(2025, 1, 1, 0, 0, 0);
        for version in 1..=3 {
            set_commit_timestamp(tmp.path(), version, a + Duration::days(version as i64))?;
        }
        let longer = a + Duration::days(3);
        let preview = table.vacuum(longer, VacuumMode::DryRun).await?;
        assert_eq!(preview.oldest_retained_version_after, 2);
        assert_eq!(
            artifact(&preview, historical).reason,
            VacuumArtifactReason::ReferencedByCommit { version: 2 }
        );
        let other = table
            .vacuum(longer + Duration::days(1), VacuumMode::Apply)
            .await?;
        assert_eq!(other.oldest_retained_version_after, 3);
        assert!(!tmp.path().join(historical).exists());
        let applied =
            apply_vacuum_candidates(&table, longer, 2..=3, preview.artifacts, vec![]).await?;
        assert_eq!(applied.oldest_retained_version_after, 3);
        assert_eq!(
            artifact(&applied, historical).disposition,
            VacuumArtifactDisposition::AlreadyAbsent
        );
        assert_eq!(
            artifact(&applied, historical).reason,
            VacuumArtifactReason::Unreferenced
        );
        assert_eq!(applied.already_absent_files, 1);
        assert_eq!(applied.retained_files, 1);
        assert_eq!(applied.retained_bytes, b"coverage".len() as u128);
        Ok(())
    }

    #[tokio::test]
    async fn apply_protects_a_candidate_referenced_after_planning() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let path = "_coverage/table/reused.roar";
        write_new(location.as_ref(), Path::new(path), b"coverage").await?;
        mark_expired(&temp.path().join(path))?;
        set_commit_timestamp(temp.path(), 1, DateTime::UNIX_EPOCH)?;
        let cutoff = expired_cutoff();
        let plan = table.vacuum(cutoff, VacuumMode::DryRun).await?;
        assert_eq!(
            artifact(&plan, path).disposition,
            VacuumArtifactDisposition::Removable
        );

        let lock = table.log.acquire_commit_lock().await?;
        assert!(
            matches!(table.vacuum(cutoff, VacuumMode::Apply).await, Err(TableError::Vacuum { source }) if matches!(source.as_ref(), VacuumError::Commit {
                source: CommitError::CommitInProgress { .. }
            }))
        );
        assert!(temp.path().join(path).is_file());
        drop(lock);

        table
            .log
            .commit_with_expected_version(
                plan.table_version,
                vec![LogAction::UpdateTableCoverage {
                    index_kind: table.index_spec().kind.clone(),
                    coverage_path: path.into(),
                }],
            )
            .await?;
        set_commit_timestamp(temp.path(), 2, DateTime::UNIX_EPOCH)?;
        let applied = apply_vacuum_candidates(
            &table,
            cutoff,
            1..=plan.table_version,
            plan.artifacts,
            vec![],
        )
        .await?;
        assert_eq!(applied.table_version, 2);
        assert_eq!(plan.oldest_retained_version_after, 1);
        assert_eq!(applied.oldest_retained_version_before, 1);
        assert_eq!(applied.oldest_retained_version_after, 2);
        assert_eq!(
            artifact(&applied, path).reason,
            VacuumArtifactReason::ReferencedByCommit { version: 2 }
        );
        assert_eq!(applied.deleted_files, 0);
        assert!(temp.path().join(path).is_file());
        Ok(())
    }

    #[tokio::test]
    async fn apply_error_includes_deletions_completed_before_the_failure() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let first = "data/_managed/append/00000000-0000-0000-0000-000000000006.parquet";
        let failed = "data/_managed/append/00000000-0000-0000-0000-000000000007.parquet";
        for path in [first, failed] {
            write_new(location.as_ref(), Path::new(path), b"incomplete").await?;
            mark_expired(&temp.path().join(path))?;
        }
        table.log.commit_with_expected_version(1, vec![]).await?;
        for version in 1..=2 {
            set_commit_timestamp(temp.path(), version, DateTime::UNIX_EPOCH)?;
        }
        inject_cleanup_failure(temp.path().join(failed));

        let error = table
            .vacuum(expired_cutoff(), VacuumMode::Apply)
            .await
            .expect_err("injected deletion failure must fail apply");

        let TableError::Vacuum { source } = error else {
            panic!("unexpected error: {error:?}");
        };
        let VacuumError::Delete {
            path,
            partial_report,
            ..
        } = *source
        else {
            panic!("unexpected vacuum error: {source:?}");
        };
        assert_eq!(table.oldest_retained_version().await?, 2);
        assert_eq!(partial_report.oldest_retained_version_before, 1);
        assert_eq!(partial_report.oldest_retained_version_after, 2);
        assert_eq!(path, failed);
        assert_eq!(
            artifact(&partial_report, first).disposition,
            VacuumArtifactDisposition::Deleted
        );
        assert_eq!(
            artifact(&partial_report, failed).disposition,
            VacuumArtifactDisposition::Removable
        );
        assert!(!temp.path().join(first).exists());
        assert!(temp.path().join(failed).exists());
        Ok(())
    }

    #[tokio::test]
    async fn vacuum_accepts_an_inferred_cutoff_and_offers_a_seven_day_default() -> TestResult {
        let temp = TempDir::new()?;
        let table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), make_basic_table_meta())
                .await?;
        let explicit = table
            .vacuum("2025-01-01T00:00:00Z".parse()?, VacuumMode::DryRun)
            .await?;
        assert_eq!(explicit.older_than, utc_datetime(2025, 1, 1, 0, 0, 0));

        let week = Duration::days(7);
        let before = Utc::now() - week;
        let preview = table
            .vacuum_with_default_retention(VacuumMode::DryRun)
            .await?;
        assert!((before..=Utc::now() - week).contains(&preview.older_than));
        Ok(())
    }

    #[tokio::test]
    async fn vacuum_rejects_a_future_cutoff_before_inspecting_storage() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let table = TimeSeriesTable::create(location, make_basic_table_meta()).await?;
        let older_than = Utc::now() + Duration::hours(1);

        let error = table
            .vacuum(older_than, VacuumMode::DryRun)
            .await
            .expect_err("a future retention cutoff must fail");

        assert!(match error {
            TableError::Vacuum {
                source: boxed_source,
            } => matches!(*boxed_source, VacuumError::FutureCutoff {
                    older_than: rejected
                } if rejected == older_than),
            _ => false,
        });
        Ok(())
    }
}
