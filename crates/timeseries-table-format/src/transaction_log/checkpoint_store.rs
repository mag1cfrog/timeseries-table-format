//! Publish a compressed Parquet snapshot under `_checkpoints/table_state/`.

use bytes::Bytes;
use parquet::errors::ParquetError;
use snafu::{Backtrace, ResultExt, Snafu};

use crate::{
    storage::{self, StorageError, layout},
    transaction_log::{
        CommitError, TransactionLogStore,
        checkpoint::{decode_checkpoint, encode_checkpoint},
    },
};

/// Failures while publishing an immutable checkpoint and its LATEST pointer.
#[derive(Debug, Snafu)]
#[snafu(module)]
#[non_exhaustive]
pub enum CheckpointError {
    /// The log or table protocol cannot supply a writable snapshot.
    #[snafu(
        context(false),
        display("Unable to checkpoint the transaction log: {source}")
    )]
    Log {
        /// Underlying replay or protocol failure.
        #[snafu(backtrace)]
        source: CommitError,
    },
    /// Another checkpoint writer holds the publication lock.
    #[snafu(display("Another writer is publishing a checkpoint"))]
    InProgress,
    /// Replaying this commit skipped an action the codec cannot preserve.
    #[snafu(display("Cannot checkpoint unknown log actions in version {version}"))]
    UnknownAction {
        /// First commit containing an unknown action.
        version: u64,
    },
    /// LATEST contains an invalid or uncommitted version.
    #[snafu(display("Invalid checkpoint LATEST {contents:?} for committed version {current}"))]
    InvalidLatest {
        /// Contents of the pointer.
        contents: String,
        /// Latest committed version selected for checkpointing.
        current: u64,
    },
    /// An existing immutable checkpoint differs from replay of the same version.
    #[snafu(display("Checkpoint {version} does not match the committed state"))]
    StateMismatch {
        /// Version of the existing checkpoint.
        version: u64,
    },
    /// Encoding or decoding the immutable Parquet file failed.
    #[snafu(display("Checkpoint {version} Parquet error: {source}"))]
    Parquet {
        /// Committed checkpoint version.
        version: u64,
        /// Original codec error.
        source: ParquetError,
        /// Backtrace captured at the codec boundary.
        backtrace: Backtrace,
    },
    /// A checkpoint storage operation failed. Publication can be retried.
    #[snafu(context(false), display("Checkpoint storage error: {source}"))]
    Storage {
        /// Original storage failure.
        #[snafu(backtrace)]
        source: StorageError,
    },
}

impl TransactionLogStore {
    pub(crate) async fn write_checkpoint(&self) -> Result<u64, CheckpointError> {
        let location = self.location().as_ref();
        let _lock =
            storage::try_acquire_publication_lock(location, &layout::checkpoint_lock_rel_path())
                .await?
                .ok_or(CheckpointError::InProgress)?;
        let (state, first_unknown_action) = self.replay_table_state(|_, _| {}).await?;
        state
            .table_meta
            .ensure_write_compatible()
            .map_err(CommitError::from)?;
        if let Some(version) = first_unknown_action {
            return Err(CheckpointError::UnknownAction { version });
        }
        let version = state.version;
        let latest = self.latest_checkpoint_version(version).await?;
        let path = layout::checkpoint_rel_path(version);
        match storage::regular_file_metadata(location, &path).await {
            Ok(_) => {
                let bytes = storage::read_all_bytes(location, &path).await?;
                if decode_checkpoint(Bytes::from(bytes), version)
                    .context(checkpoint_error::ParquetSnafu { version })?
                    != state
                {
                    return Err(CheckpointError::StateMismatch { version });
                }
                // A prior rename can have succeeded before its directory sync failed.
                storage::sync_file_parent(location, &path)?;
            }
            Err(StorageError::NotFound { .. }) if latest != Some(version) => {
                // The checkpoint lock covers the absence check and the atomic rename.
                let mut sink = storage::open_output_sink(location, &path).await?;
                encode_checkpoint(&state, &mut sink)
                    .context(checkpoint_error::ParquetSnafu { version })?;
                sink.finish().await?;
            }
            Err(error) => return Err(error.into()),
        }
        if latest != Some(version) {
            storage::write_atomic(
                location,
                &layout::latest_checkpoint_rel_path(),
                format!("{version}\n").as_bytes(),
            )
            .await?;
        }
        Ok(version)
    }

    pub(super) async fn latest_checkpoint_version(
        &self,
        current: u64,
    ) -> Result<Option<u64>, CheckpointError> {
        match storage::read_to_string(
            self.location().as_ref(),
            &layout::latest_checkpoint_rel_path(),
        )
        .await
        {
            Ok(contents) => contents
                .trim()
                .parse::<u64>()
                .ok()
                .filter(|v| (1..=current).contains(v))
                .map(Some)
                .ok_or(CheckpointError::InvalidLatest { contents, current }),
            Err(StorageError::NotFound { .. }) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }
}
