//! On-disk layout helpers for a table root.
//!
//! This module centralizes all *relative* path conventions under a table root:
//! - reserved directories for table-created Parquet files,
//! - transaction log directory / commit file naming (`_timeseries_log/`)
//!
//! The functions here return relative [`std::path::PathBuf`] values. Callers are
//! expected to join these with a table root (for example, a
//! [`crate::storage::TableLocation`] / backend root) before doing IO.

use std::path::PathBuf;

// ====================
// Data layout
// ====================

/// Reserved directory for Parquet segments created by append.
pub(crate) const APPEND_DATA_DIR: &str = "data/_managed/append";

/// Reserved directory for Parquet segments created by entity rewrites.
pub(crate) const ENTITY_REWRITE_DATA_DIR: &str = "data/_staged/entity-rewrite";

/// Reserved directory for Parquet segments created by sorted entity rewrites.
pub(crate) const SORTED_ENTITY_REWRITE_DATA_DIR: &str = "data/_staged/sorted-entity-rewrite";

/// One-for-one replacements of sorted files that remain eligible for repacking.
pub(crate) const SORTED_MAINTENANCE_DATA_DIR: &str = "data/_staged/sorted-maintenance";

/// Reserved private scratch for keyed update preparation (never live segments).
pub(crate) const UPDATE_PREPARE_DIR: &str = "data/_staged/update-prepare";

/// Immutable replacement segments staged by keyed updates.
pub(crate) const UPDATE_REWRITE_DATA_DIR: &str = "data/_staged/update-rewrite";

// ====================
// Transaction log layout
// ====================

/// Name of the subdirectory containing the commit log.
pub const LOG_DIR_NAME: &str = "_timeseries_log";

/// Name of the file that stores the current version pointer.
pub const CURRENT_FILE_NAME: &str = "CURRENT";

/// Number of digits used in zero-padded commit file names.
pub const COMMIT_FILENAME_DIGITS: usize = 10;

/// Relative path: `_timeseries_log/`
pub fn log_rel_dir() -> PathBuf {
    PathBuf::from(LOG_DIR_NAME)
}

/// Relative path: `_timeseries_log/CURRENT`
pub fn current_rel_path() -> PathBuf {
    log_rel_dir().join(CURRENT_FILE_NAME)
}

/// UTC observation recorded after CURRENT publishes this version.
pub(crate) fn publication_time_rel_path(version: u64) -> PathBuf {
    log_rel_dir().join(format!(
        "{version:0width$}.published",
        width = COMMIT_FILENAME_DIGITS
    ))
}

/// Earliest snapshot still retained after vacuum.
pub(crate) fn oldest_retained_rel_path() -> PathBuf {
    log_rel_dir().join("OLDEST_RETAINED")
}

/// Persistent lock inode shared by local commit and recovery operations.
pub(crate) fn commit_lock_rel_path() -> PathBuf {
    log_rel_dir().join("WRITE_LOCK")
}

/// Relative path: `_timeseries_log/<zero-padded>.json`
pub fn commit_rel_path(version: u64) -> PathBuf {
    let file_name = format!("{:0width$}.json", version, width = COMMIT_FILENAME_DIGITS);
    log_rel_dir().join(file_name)
}

pub(crate) fn checkpoint_rel_dir() -> PathBuf {
    log_rel_dir().join("checkpoints")
}

pub(crate) fn checkpoint_rel_path(version: u64) -> PathBuf {
    checkpoint_rel_dir().join(format!(
        "{version:0width$}.checkpoint.parquet",
        width = COMMIT_FILENAME_DIGITS
    ))
}

pub(crate) fn latest_checkpoint_rel_path() -> PathBuf {
    checkpoint_rel_dir().join("LATEST")
}

pub(crate) fn checkpoint_lock_rel_path() -> PathBuf {
    checkpoint_rel_dir().join("WRITE_LOCK")
}
