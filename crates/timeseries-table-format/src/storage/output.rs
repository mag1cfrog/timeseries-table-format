#[cfg(feature = "cli")]
mod export;

#[cfg(test)]
use std::{
    collections::{HashMap, HashSet},
    sync::{LazyLock, Mutex},
};
use std::{
    io::{self, Write},
    path::{Path, PathBuf},
};

use snafu::{IntoError, ResultExt};

use crate::storage::{
    FileCleanupGuard, OtherIoSnafu, PublicationLock, StorageBackendError, StorageLocation,
    StorageResult, create_new_file, create_rewrite_file, create_temporary_file, join_local,
    sync_parent_dir,
};

#[cfg(test)]
type WriteHook = Box<dyn FnOnce() + Send>;

#[cfg(test)]
static FIRST_WRITE_HOOKS: LazyLock<Mutex<HashMap<PathBuf, WriteHook>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(test)]
pub(crate) fn on_first_output_write(path: PathBuf, hook: WriteHook) {
    FIRST_WRITE_HOOKS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(path, hook);
}

#[cfg(test)]
static FINISH_FAILURES: LazyLock<Mutex<HashSet<PathBuf>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

#[cfg(test)]
static WRITE_FAILURES: LazyLock<Mutex<Vec<(PathBuf, usize)>>> =
    LazyLock::new(|| Mutex::new(Vec::new()));

#[cfg(test)]
pub(crate) fn inject_output_finish_failure(path: PathBuf) {
    FINISH_FAILURES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(path);
}

#[cfg(test)]
pub(crate) fn inject_output_write_failure(path_prefix: PathBuf, write_number: usize) {
    assert!(write_number > 0);
    WRITE_FAILURES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push((path_prefix, write_number));
}

#[cfg(test)]
fn take_output_finish_failure(path: &Path) -> bool {
    let mut failures = FINISH_FAILURES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some(target) = failures
        .iter()
        .find(|target| path.starts_with(target))
        .cloned()
    else {
        return false;
    };
    failures.remove(&target)
}

#[cfg(test)]
fn take_output_write_failure(path: &Path) -> bool {
    let mut failures = WRITE_FAILURES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some(index) = failures
        .iter()
        .position(|(prefix, _)| path.starts_with(prefix))
    else {
        return false;
    };
    if failures[index].1 == 1 {
        failures.remove(index);
        true
    } else {
        failures[index].1 -= 1;
        false
    }
}

enum LocalFinish {
    Rename(PathBuf, FileCleanupGuard),
    Keep(Option<FileCleanupGuard>),
    #[cfg(feature = "cli")]
    Export(export::StagedExport),
}

/// Local filesystem sink that either renames or keeps its path on finish.
struct LocalSink {
    path: PathBuf,
    writer: io::BufWriter<std::fs::File>,
    finish: LocalFinish,
}

#[cfg(feature = "cli")]
impl Drop for LocalSink {
    fn drop(&mut self) {
        if let LocalFinish::Export(staged) = &self.finish {
            staged.discard(self.writer.get_ref());
        }
    }
}

impl LocalSink {
    async fn open(
        location: &StorageLocation,
        rel_path: &Path,
        lock: Option<&PublicationLock>,
    ) -> StorageResult<Self> {
        let final_path = join_local(location, rel_path)?;
        let (tmp_path, file) = create_temporary_file(location, &final_path, lock).await?;
        Ok(Self::staged(final_path, tmp_path, file))
    }

    fn staged(final_path: PathBuf, path: PathBuf, file: std::fs::File) -> Self {
        Self {
            writer: io::BufWriter::new(file),
            finish: LocalFinish::Rename(final_path, FileCleanupGuard::new_armed(path.clone())),
            path,
        }
    }

    async fn open_new(location: &StorageLocation, rel_path: &Path) -> StorageResult<Self> {
        let path = join_local(location, rel_path)?;
        let file = create_new_file(location, &path).await?;
        let guard = FileCleanupGuard::new_armed(path.clone());
        Ok(Self::from_new_file(path, file, Some(guard)))
    }

    fn from_new_file(
        path: PathBuf,
        file: std::fs::File,
        cleanup_on_drop: Option<FileCleanupGuard>,
    ) -> Self {
        Self {
            path,
            finish: LocalFinish::Keep(cleanup_on_drop),
            writer: io::BufWriter::new(file),
        }
    }

    #[cfg(test)]
    fn destination(&self) -> &Path {
        match &self.finish {
            LocalFinish::Rename(path, _) => path,
            LocalFinish::Keep(_) => &self.path,
            #[cfg(feature = "cli")]
            LocalFinish::Export(_) => &self.path,
        }
    }

    fn writer(&mut self) -> &mut dyn Write {
        &mut self.writer
    }

    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        #[cfg(test)]
        {
            let hook = FIRST_WRITE_HOOKS
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(self.destination());
            if let Some(hook) = hook {
                hook();
            }
        }
        #[cfg(test)]
        if take_output_write_failure(self.destination()) {
            return Err(io::Error::other("injected output write failure"));
        }
        self.writer.write(bytes)
    }

    fn finish(&mut self) -> StorageResult<()> {
        self.writer
            .flush()
            .map_err(StorageBackendError::from)
            .context(OtherIoSnafu {
                path: self.path.display().to_string(),
            })?;

        self.writer
            .get_ref()
            .sync_all()
            .map_err(StorageBackendError::from)
            .context(OtherIoSnafu {
                path: self.path.display().to_string(),
            })?;

        #[cfg(test)]
        if take_output_finish_failure(self.destination()) {
            return Err(OtherIoSnafu {
                path: self.path.display().to_string(),
            }
            .into_error(StorageBackendError::from(io::Error::other(
                "injected output finish failure",
            ))));
        }

        match &mut self.finish {
            LocalFinish::Rename(final_path, guard) => {
                std::fs::rename(&self.path, &*final_path)
                    .map_err(StorageBackendError::from)
                    .context(OtherIoSnafu {
                        path: final_path.display().to_string(),
                    })?;
                sync_parent_dir(final_path)?;
                guard.disarm();
            }
            LocalFinish::Keep(guard) => {
                sync_parent_dir(&self.path)?;
                if let Some(guard) = guard {
                    guard.disarm();
                }
            }
            #[cfg(feature = "cli")]
            LocalFinish::Export(staged) => staged
                .publish(&self.path, self.writer.get_ref())
                .map_err(StorageBackendError::from)
                .context(OtherIoSnafu {
                    path: self.path.display().to_string(),
                })?,
        }
        Ok(())
    }
}

enum OutputSinkInner {
    Local(LocalSink),
    // S3(S3Sink),
}

/// A streaming output sink for writing bytes to a storage backend.
///
/// This type abstracts over backend-specific sink implementations. Callers
/// obtain a sink via `open_output_sink` and then stream bytes through the
/// `writer()` handle. Finalization is explicit via `finish()` to allow
/// backend-specific commit semantics (e.g., atomic rename or multipart upload).
pub struct OutputSink {
    inner: OutputSinkInner,
}

impl OutputSink {
    /// Return a mutable Write handle for streaming bytes.
    pub fn writer(&mut self) -> &mut dyn Write {
        match &mut self.inner {
            OutputSinkInner::Local(s) => s.writer(),
        }
    }

    /// Flush, fsync, and commit to final location.
    pub async fn finish(self) -> StorageResult<()> {
        self.finish_blocking()
    }

    pub(crate) fn finish_blocking(self) -> StorageResult<()> {
        match self.inner {
            OutputSinkInner::Local(mut s) => s.finish(),
        }
    }
}

impl Write for OutputSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        match &mut self.inner {
            OutputSinkInner::Local(s) => s.write(bytes),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.writer().flush()
    }
}

/// Open a streaming output sink with exclusive creation.
///
/// The final path is created immediately and removed if the sink is dropped
/// before [`OutputSink::finish`] succeeds.
///
/// # Errors
///
/// Returns [`crate::storage::StorageError::AlreadyExists`] when `rel_path`
/// already exists, or another storage error when creation fails.
pub(crate) async fn open_new_output_sink(
    location: &StorageLocation,
    rel_path: &Path,
) -> StorageResult<OutputSink> {
    match location {
        #[cfg(feature = "s3")]
        StorageLocation::S3(s3) => Err(s3.read_only()),
        StorageLocation::Local(_) => Ok(OutputSink {
            inner: OutputSinkInner::Local(LocalSink::open_new(location, rel_path).await?),
        }),
    }
}

/// The first output exclusively creates the attempt directory. Later outputs reuse it.
pub(crate) async fn open_new_rewrite_output(
    location: &StorageLocation,
    rel_path: &Path,
    first_output: bool,
) -> StorageResult<(OutputSink, FileCleanupGuard)> {
    let path = join_local(location, rel_path)?;
    let file = create_rewrite_file(location, &path, first_output).await?;
    let guard = FileCleanupGuard::for_rewrite_output(path.clone());
    let local = LocalSink::from_new_file(path, file, None);
    Ok((
        OutputSink {
            inner: OutputSinkInner::Local(local),
        },
        guard,
    ))
}

/// Open a streaming output sink at `location` + `rel_path`.
///
/// The `location` identifies the backend root, while `rel_path` identifies
/// the object/key within that backend. For local filesystems this performs a
/// temp-file write and atomic rename on `finish()`.
///
/// v0.1: only StorageLocation::Local is supported.
pub async fn open_output_sink(
    location: &StorageLocation,
    rel_path: &Path,
) -> StorageResult<OutputSink> {
    open_output_sink_with_lock(location, rel_path, None).await
}

pub(crate) async fn open_output_sink_with_lock(
    location: &StorageLocation,
    rel_path: &Path,
    lock: Option<&PublicationLock>,
) -> StorageResult<OutputSink> {
    match location {
        #[cfg(feature = "s3")]
        StorageLocation::S3(s3) => Err(s3.read_only()),
        StorageLocation::Local(_) => {
            let sink = LocalSink::open(location, rel_path, lock).await?;
            Ok(OutputSink {
                inner: OutputSinkInner::Local(sink),
            })
        }
    }
}

/// Fully-qualified output target: backend + relative path/key.
#[derive(Debug, Clone)]
pub struct OutputLocation {
    /// Backend where the output will be written.
    pub storage: StorageLocation,
    /// Path within the backend for the output object.
    pub rel_path: PathBuf,
}

impl OutputLocation {
    /// Parse a string specification into an `OutputLocation`, validating it is non-empty and supported.
    pub fn parse(spec: &str) -> StorageResult<OutputLocation> {
        let trimmed = spec.trim();
        if trimmed.is_empty() {
            return Err(OtherIoSnafu {
                path: "<empty output location>".to_string(),
            }
            .into_error(StorageBackendError::from(std::io::Error::new(
                io::ErrorKind::InvalidInput,
                "output location is empty",
            ))));
        }

        let storage = StorageLocation::parse(trimmed)?;

        match &storage {
            #[cfg(feature = "s3")]
            StorageLocation::S3(s3) => Err(s3.read_only()),
            StorageLocation::Local(_) => {
                let path = PathBuf::from(trimmed);
                let rel_path = path.file_name().ok_or_else(|| {
                    OtherIoSnafu {
                        path: trimmed.to_string(),
                    }
                    .into_error(StorageBackendError::from(
                        std::io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "output location has no file name",
                        ),
                    ))
                })?;
                let base = path
                    .parent()
                    .filter(|parent| !parent.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new("."));

                Ok(OutputLocation {
                    storage: StorageLocation::Local(base.to_path_buf()),
                    rel_path: PathBuf::from(rel_path),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::StorageError;
    use tempfile::TempDir;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    #[tokio::test]
    async fn dropping_one_sink_preserves_another_writing_to_the_same_destination() -> TestResult {
        let temp = TempDir::new()?;
        let location = StorageLocation::local(temp.path());
        let path = Path::new("query-result.tmp");
        let mut first = open_output_sink(&location, path).await?;
        let second = open_output_sink(&location, path).await?;
        first.write_all(b"complete")?;
        drop(second);
        assert!(!temp.path().join(path).exists());
        first.finish().await?;
        assert_eq!(std::fs::read(temp.path().join(path))?, b"complete");
        Ok(())
    }

    #[tokio::test]
    async fn new_output_sink_creates_exclusively_and_finishes() -> TestResult {
        let temp = TempDir::new()?;
        let location = StorageLocation::local(temp.path());
        let path = Path::new("staged/output.parquet");
        let mut sink = open_new_output_sink(&location, path).await?;
        sink.writer().write_all(b"parquet")?;
        sink.finish().await?;

        assert_eq!(tokio::fs::read(temp.path().join(path)).await?, b"parquet");
        Ok(())
    }

    #[tokio::test]
    async fn new_output_sink_preserves_an_existing_object() -> TestResult {
        let temp = TempDir::new()?;
        let location = StorageLocation::local(temp.path());
        let path = Path::new("staged/existing.parquet");
        crate::storage::write_new(&location, path, b"existing").await?;

        let error = match open_new_output_sink(&location, path).await {
            Ok(_) => panic!("existing output must not be replaced"),
            Err(error) => error,
        };
        assert!(matches!(error, StorageError::AlreadyExists { .. }));
        assert_eq!(tokio::fs::read(temp.path().join(path)).await?, b"existing");
        Ok(())
    }

    #[tokio::test]
    async fn first_rewrite_output_cleans_its_attempt_directory_on_sync_failure() -> TestResult {
        let temp = TempDir::new()?;
        let location = StorageLocation::local(temp.path());
        let attempt = Path::new("staged/attempt");
        let file = attempt.join("0.parquet");
        crate::storage::inject_parent_sync_failure(temp.path().join(attempt));
        assert!(
            open_new_rewrite_output(&location, &file, true)
                .await
                .is_err()
        );
        assert!(!temp.path().join(attempt).exists());

        let (sink, mut guard) = open_new_rewrite_output(&location, &file, true).await?;
        drop(sink);
        guard.remove_staged_file()?;
        assert!(!temp.path().join(attempt).exists());
        Ok(())
    }

    #[tokio::test]
    async fn dropping_unfinished_new_output_removes_it() -> TestResult {
        let temp = TempDir::new()?;
        let location = StorageLocation::local(temp.path());
        let path = Path::new("staged/unfinished.parquet");
        let mut sink = open_new_output_sink(&location, path).await?;
        sink.writer().write_all(b"incomplete")?;
        drop(sink);

        assert!(!temp.path().join(path).exists());
        Ok(())
    }
}
