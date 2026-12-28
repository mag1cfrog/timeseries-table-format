//! Read and publish compressed Parquet snapshots under `_timeseries_log/checkpoints/`.

use parquet::errors::ParquetError;
use snafu::{Backtrace, ResultExt, Snafu};
use tokio::task::{JoinError, spawn_blocking};

use crate::{
    storage::{self, StorageError, layout},
    transaction_log::{
        CommitError, TableProtocolError, TableState, TransactionLogStore,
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
    /// Another writer published a newer checkpoint while this snapshot was being replayed.
    #[snafu(display("Checkpoint {selected} was superseded by published checkpoint {published}"))]
    Superseded {
        /// Version selected at the start of replay.
        selected: u64,
        /// Newer version already named by LATEST.
        published: u64,
    },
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
        self.location().storage().ensure_writable()?;
        let (state, first_unknown_action) = self.replay_full_history().await?;
        state
            .table_meta
            .ensure_write_compatible()
            .map_err(CommitError::from)?;
        if let Some(version) = first_unknown_action {
            return Err(CheckpointError::UnknownAction { version });
        }
        self.publish_checkpoint(state).await
    }

    pub(super) async fn publish_checkpoint(
        &self,
        state: TableState,
    ) -> Result<u64, CheckpointError> {
        let location = self.location().as_ref();
        #[cfg(feature = "s3")]
        if let Some(store) = location.conditional_store() {
            return self.publish_remote_checkpoint(store, state).await;
        }
        let lock =
            storage::try_acquire_publication_lock(location, &layout::checkpoint_lock_rel_path())
                .await?
                .ok_or(CheckpointError::InProgress)?;
        // CURRENT can become visible before the commit writer syncs its directory.
        // Make the selected version durable before a checkpoint can reference it.
        storage::sync_file_parent(location, &layout::current_rel_path())?;
        let version = state.version;
        let latest = if let Some(contents) = self.read_checkpoint_pointer().await? {
            // A second publisher may have finished a newer snapshot during our replay.
            let current = self.load_current_version().await?;
            let published = parse_checkpoint_version(&contents, current)
                .ok_or(CheckpointError::InvalidLatest { contents, current })?;
            if published > version {
                return Err(CheckpointError::Superseded {
                    selected: version,
                    published,
                });
            }
            Some(published)
        } else {
            None
        };
        let path = layout::checkpoint_rel_path(version);
        let lock =
            if latest == Some(version) || storage::regular_file_exists(location, &path).await? {
                let file = storage::open_regular_file(location, &path).await?;
                let matches = spawn_blocking(move || {
                    decode_checkpoint(file, version).map(|stored| stored == state)
                })
                .await
                .map_err(codec_worker_error)
                .flatten()
                .context(checkpoint_error::ParquetSnafu { version })?;
                if !matches {
                    return Err(CheckpointError::StateMismatch { version });
                }
                // A prior rename can have succeeded before its directory sync failed.
                storage::sync_file_parent(location, &path)?;
                lock
            } else {
                // The checkpoint lock covers the absence check and the atomic rename.
                let output = LockedCheckpointOutput {
                    sink: storage::open_output_sink_with_lock(location, &path, Some(&lock)).await?,
                    lock,
                };
                spawn_blocking(move || output.write(state))
                    .await
                    .map_err(codec_worker_error)
                    .context(checkpoint_error::ParquetSnafu { version })??
            };
        if latest != Some(version) {
            storage::write_atomic_with_publication(
                location,
                &layout::latest_checkpoint_rel_path(),
                format!("{version}\n").as_bytes(),
                Some(&lock),
                || {},
            )
            .await?;
        }
        Ok(version)
    }

    #[cfg(feature = "s3")]
    async fn publish_remote_checkpoint(
        &self,
        store: &storage::S3Location,
        state: TableState,
    ) -> Result<u64, CheckpointError> {
        let version = state.version;
        let pointer = self.read_checkpoint_pointer().await?;
        let current = self.load_current_version().await?;
        store.ensure_writable()?;
        let latest = if let Some(contents) = pointer.as_deref() {
            let published = store
                .checkpoint_version(contents, current)
                .await?
                .ok_or_else(|| CheckpointError::InvalidLatest {
                    contents: contents.to_owned(),
                    current,
                })?;
            if published > version {
                return Err(CheckpointError::Superseded {
                    selected: version,
                    published,
                });
            }
            Some(published)
        } else {
            None
        };
        let path = layout::checkpoint_rel_path(version);
        let (state, bytes) = spawn_blocking(move || {
            let mut bytes = Vec::new();
            encode_checkpoint(&state, &mut bytes).map(|_| (state, bytes))
        })
        .await
        .map_err(codec_worker_error)
        .flatten()
        .context(checkpoint_error::ParquetSnafu { version })?;
        if latest == Some(version) || !store.create_once(&path, bytes).await? {
            let file = storage::open_regular_file(self.location().as_ref(), &path).await?;
            let matches = spawn_blocking(move || {
                decode_checkpoint(file, version).map(|stored| stored == state)
            })
            .await
            .map_err(codec_worker_error)
            .flatten()
            .context(checkpoint_error::ParquetSnafu { version })?;
            if !matches {
                return Err(CheckpointError::StateMismatch { version });
            }
        }
        if latest != Some(version)
            && !store
                .advance_checkpoint(pointer.as_deref(), version)
                .await?
        {
            return Err(CheckpointError::InProgress);
        }
        Ok(version)
    }

    async fn read_checkpoint_pointer(&self) -> storage::StorageResult<Option<String>> {
        let location = self.location().as_ref();
        let latest = layout::latest_checkpoint_rel_path();
        if storage::regular_file_exists(location, &latest).await? {
            // A u64, separator, commit UUID and newline fit within 64 bytes.
            return storage::read_bounded_string(location, &latest, 64)
                .await
                .map(Some);
        }
        Ok(None)
    }

    pub(super) async fn load_checkpoint_for_replay(
        &self,
        requested: Option<u64>,
    ) -> Result<(Option<TableState>, u64), CommitError> {
        // A published checkpoint is immutable. Reading LATEST first lets CURRENT
        // advance concurrently without making a newly published checkpoint appear too new.
        let pointer = self
            .read_checkpoint_pointer()
            .await
            .map_err(|source| CommitError::Storage { source })?;
        let current = self.load_current_version().await?;
        let target = requested.unwrap_or(current);
        if target > current {
            return Err(CommitError::VersionNotFound {
                version: target,
                current,
            });
        }
        let Some(contents) = pointer else {
            return Ok((None, target));
        };
        #[cfg(feature = "s3")]
        let version = if let Some(store) = self.location().storage().conditional_store() {
            store
                .checkpoint_version(&contents, current)
                .await
                .map_err(|source| CommitError::Storage { source })?
        } else {
            parse_checkpoint_version(&contents, current)
        };
        #[cfg(not(feature = "s3"))]
        let version = parse_checkpoint_version(&contents, current);
        let version = version.ok_or(CommitError::InvalidCheckpointPointer { contents, current })?;
        // A newer checkpoint cannot reconstruct older schema or segment membership.
        // Skip it before opening the file, even if its reader features have changed.
        if version > target {
            return Ok((None, target));
        }
        let file = storage::open_regular_file(
            self.location().as_ref(),
            &layout::checkpoint_rel_path(version),
        )
        .await
        .map_err(|source| CommitError::Storage { source })?;
        let state = spawn_blocking(move || decode_checkpoint(file, version))
            .await
            .map_err(codec_worker_error)
            .flatten()
            .map_err(|source| {
                let source = match source {
                    ParquetError::External(error) => match error.downcast::<TableProtocolError>() {
                        Ok(protocol) => return CommitError::from(*protocol),
                        Err(error) => ParquetError::External(error),
                    },
                    other => other,
                };
                CommitError::CheckpointDecode {
                    version,
                    source,
                    backtrace: Backtrace::capture(),
                }
            })?;
        Ok((Some(state), target))
    }
}

// If the async caller is cancelled, the worker still owns the temporary file.
// Drop the sink before releasing the lock so a retry cannot race its cleanup.
struct LockedCheckpointOutput {
    sink: storage::OutputSink,
    lock: storage::PublicationLock,
}

impl LockedCheckpointOutput {
    fn write(mut self, state: TableState) -> Result<storage::PublicationLock, CheckpointError> {
        encode_checkpoint(&state, &mut self.sink).context(checkpoint_error::ParquetSnafu {
            version: state.version,
        })?;
        self.sink.finish_blocking()?;
        Ok(self.lock)
    }
}

fn codec_worker_error(error: JoinError) -> ParquetError {
    ParquetError::External(Box::new(error))
}

fn parse_checkpoint_version(contents: &str, current: u64) -> Option<u64> {
    contents
        .trim()
        .parse::<u64>()
        .ok()
        .filter(|v| (1..=current).contains(v))
}
