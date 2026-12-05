//! Log actions and commit payload definitions.
//!
//! Each commit file stores a [`Commit`] containing ordered [`LogAction`] values
//! that mutate table state: adding/removing segments or updating table metadata.
//! The surrounding modules own the data structures referenced here, while this
//! module focuses on the log’s “verbs”.
use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::transaction_log::{IndexKind, TableMetaDelta, segments::SegmentMeta};
/// An action recorded in a commit.
///
/// Each commit contains a sequence of actions that are applied in order to
/// evolve table state.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum LogAction {
    /// Add a segment whose path is not currently live.
    AddSegment(SegmentMeta),

    /// Remove a segment by its canonical table-relative path.
    RemoveSegment {
        /// Canonical table-relative path of the segment to remove.
        path: String,
    },

    /// Update table-level metadata (v0.1 uses full replacement).
    UpdateTableMeta(TableMetaDelta),

    /// Points to the table-level coverage snapshot sidecar for this commit version.
    UpdateTableCoverage {
        /// Canonical ordered-index coverage descriptor.
        index_kind: IndexKind,
        /// Path to the coverage data.
        coverage_path: String,
    },
}

/// A single, immutable commit in the metadata log.
///
/// Commits are written to files such as `_timeseries_log/0000000001.json`.
/// The version field must match the file name; `base_version` records what
/// the writer believed was the current version when the commit was prepared.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Commit {
    /// The version number of this commit (monotonic, starting from 1).
    pub version: u64,

    /// The version that the writer believed was current when preparing this
    /// commit. Used by the OCC layer as a guard.
    pub base_version: u64,

    /// Commit creation timestamp, stored as RFC3339 UTC.
    pub timestamp: DateTime<Utc>,

    /// Operation name supplied by the writer, absent from older commits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,

    /// User-supplied provenance for this version. Missing in older logs and empty by default.
    /// Writers accept up to 64 KiB of UTF-8 key and value bytes combined.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub commit_metadata: BTreeMap<String, String>,

    /// Ordered list of actions that describe how table state changes in this commit.
    pub actions: Vec<LogAction>,
}

impl Commit {
    /// A commit in the window protects the snapshot it superseded.
    pub(crate) fn retained_predecessor(&self, cutoff: DateTime<Utc>) -> Option<u64> {
        (self.timestamp >= cutoff).then(|| self.version.saturating_sub(1).max(1))
    }
}

/// Provenance of one published version, without its segment and coverage actions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CommitHistoryEntry {
    /// Published transaction log version.
    pub version: u64,
    /// UTC commit creation time.
    pub timestamp: DateTime<Utc>,
    /// Writer-recorded operation, or None for a commit without an operation name.
    pub operation: Option<String>,
    /// User-supplied keys and values for this version only.
    pub commit_metadata: BTreeMap<String, String>,
}
