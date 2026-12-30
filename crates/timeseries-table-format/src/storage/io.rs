#[cfg(any(test, unix))]
use std::collections::HashMap;

#[cfg(test)]
use futures::channel::oneshot;
use parquet::arrow::async_reader::AsyncFileReader;
use snafu::{Backtrace, IntoError, prelude::*};
#[cfg(test)]
use std::{
    collections::HashSet,
    sync::{LazyLock, Mutex},
};
use std::{
    ffi::OsString,
    io,
    path::{Path, PathBuf},
    time::SystemTime,
};
use tokio::{fs, io::AsyncWriteExt};

use crate::storage::{
    NotFoundSnafu, OtherIoSnafu, StorageBackendError, StorageError, StorageLocation, StorageResult,
    normalize_relative_storage_path,
};

/// Metadata for one file stored below a table-relative directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StorageFileMetadata {
    pub(crate) path: String,
    pub(crate) size_bytes: u64,
    pub(crate) modified_at: SystemTime,
    pub(crate) e_tag: Option<String>,
}

/// Backend-owned exclusion for writers publishing through the same pointer.
///
/// Dropping the guard releases exclusion. Native handles stay inside storage.
#[must_use = "hold the lock until publication and cleanup finish"]
pub(crate) struct PublicationLock {
    file: std::fs::File,
    staging_path: PathBuf,
}

impl Drop for PublicationLock {
    fn drop(&mut self) {
        // A child process can inherit the open file description until exec.
        let _ = self.file.unlock();
    }
}

/// Guard that removes a file on drop unless disarmed.
#[derive(Debug)]
pub(crate) struct FileCleanupGuard {
    path: PathBuf,
    armed: bool,
    remove_empty_parent: bool,
}

impl FileCleanupGuard {
    pub(super) fn new_armed(path: PathBuf) -> Self {
        Self {
            path,
            armed: true,
            remove_empty_parent: false,
        }
    }

    /// Resolve a path for a file that has not been created yet.
    /// Arm the guard immediately after exclusive creation succeeds.
    pub(crate) fn new_disarmed(location: &StorageLocation, rel_path: &Path) -> StorageResult<Self> {
        Ok(Self {
            path: join_local(location, rel_path)?,
            armed: false,
            remove_empty_parent: false,
        })
    }

    pub(super) fn for_rewrite_output(path: PathBuf) -> Self {
        Self {
            path,
            armed: true,
            remove_empty_parent: true,
        }
    }

    /// Remove a staged file and its private attempt directory once empty.
    pub(crate) fn remove_staged_file(&mut self) -> StorageResult<()> {
        if !self.armed {
            return Ok(());
        }
        match remove_local_file(&self.path) {
            Ok(()) | Err(StorageError::NotFound { .. }) => self.disarm(),
            Err(error) => return Err(error),
        }
        if self.remove_empty_parent
            && let Some(parent) = self.path.parent()
        {
            match std::fs::remove_dir(parent) {
                Ok(()) => {}
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::DirectoryNotEmpty
                    ) => {}
                Err(e) => {
                    return Err(StorageBackendError::from(e)).context(OtherIoSnafu {
                        path: parent.display().to_string(),
                    });
                }
            }
        }
        Ok(())
    }

    pub(crate) fn arm(&mut self) {
        self.armed = true;
    }

    /// Disarm the guard so the file is NOT removed on drop.
    /// Call this after a successful rename.
    pub(crate) fn disarm(&mut self) {
        self.armed = false;
    }

    async fn cleanup(&mut self) -> io::Result<()> {
        #[cfg(test)]
        if take_cleanup_failure(&self.path) {
            self.disarm();
            return Err(io::Error::other("injected cleanup failure"));
        }

        // Unlink and disarm in one poll. A detached Tokio unlink could finish,
        // let another writer reuse the path, then cancellation would drop this
        // still-armed guard and delete the new writer's file.
        let result = std::fs::remove_file(&self.path);
        self.disarm();
        result
    }
}

impl Drop for FileCleanupGuard {
    fn drop(&mut self) {
        if self.armed {
            #[cfg(test)]
            if has_cleanup_failure(&self.path) {
                return;
            }
            // Best-effort cleanup; ignore errors since we're likely already handling another error.
            let _ = self.remove_staged_file();
        }
    }
}

fn cleanup_failure(path: &Path, operation: StorageError, cleanup: io::Error) -> StorageError {
    let path = path.display().to_string();
    let cleanup_error = StorageError::OtherIo {
        path: path.clone(),
        source: cleanup.into(),
        backtrace: Backtrace::capture(),
    };
    StorageError::CleanupFailed {
        path,
        operation_error: Box::new(operation),
        cleanup_error: Box::new(cleanup_error),
    }
}

#[cfg(test)]
static ATOMIC_WRITE_FAILURES: LazyLock<Mutex<HashSet<PathBuf>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

#[cfg(test)]
pub(crate) fn inject_atomic_write_failure(destination: PathBuf) {
    ATOMIC_WRITE_FAILURES
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(destination);
}

#[cfg(test)]
pub(crate) fn temporary_files_in(directory: &Path) -> io::Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(directory)? {
        let path = entry?.path();
        if path.extension().is_some_and(|ext| ext == "tmp") {
            files.push(path);
        }
    }
    Ok(files)
}

#[cfg(test)]
static WRITE_NEW_FAILURES: LazyLock<Mutex<HashSet<PathBuf>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

#[cfg(test)]
static PARQUET_READ_FAILURES: LazyLock<Mutex<HashSet<PathBuf>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

#[cfg(test)]
pub(crate) fn inject_parquet_read_failure(path: PathBuf) {
    PARQUET_READ_FAILURES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(path);
}

#[cfg(test)]
static PARENT_SYNC_FAILURES: LazyLock<Mutex<HashSet<PathBuf>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

#[cfg(test)]
pub(crate) fn inject_parent_sync_failure(path: PathBuf) {
    PARENT_SYNC_FAILURES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(path);
}

#[cfg(test)]
static CLEANUP_FAILURES: LazyLock<Mutex<HashSet<PathBuf>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

#[cfg(test)]
static LIST_FILE_TYPE_NOT_FOUND: LazyLock<Mutex<HashSet<PathBuf>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

#[cfg(test)]
struct AtomicWritePausePoint {
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

#[cfg(test)]
static ATOMIC_WRITE_OPEN_PAUSES: LazyLock<Mutex<HashMap<PathBuf, AtomicWritePausePoint>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(test)]
static ATOMIC_WRITE_RENAME_PAUSES: LazyLock<Mutex<HashMap<PathBuf, AtomicWritePausePoint>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(test)]
static WRITE_NEW_CREATE_PAUSES: LazyLock<Mutex<HashMap<PathBuf, AtomicWritePausePoint>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(test)]
pub(crate) struct AtomicWritePause {
    entered: Option<oneshot::Receiver<()>>,
    release: Option<oneshot::Sender<()>>,
}

#[cfg(test)]
impl AtomicWritePause {
    pub(crate) async fn wait_until_paused(&mut self) {
        self.entered
            .take()
            .expect("pause wait called once")
            .await
            .expect("atomic write reached rename pause");
    }

    pub(crate) fn release(mut self) {
        if let Some(release) = self.release.take() {
            let _ = release.send(());
        }
    }
}

#[cfg(test)]
fn pause_atomic_write_at(
    pauses: &Mutex<HashMap<PathBuf, AtomicWritePausePoint>>,
    path: PathBuf,
) -> AtomicWritePause {
    let (entered_sender, entered_receiver) = oneshot::channel();
    let (release_sender, release_receiver) = oneshot::channel();
    let previous = pauses
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(
            path,
            AtomicWritePausePoint {
                entered: entered_sender,
                release: release_receiver,
            },
        );
    assert!(previous.is_none(), "atomic write pause already installed");
    AtomicWritePause {
        entered: Some(entered_receiver),
        release: Some(release_sender),
    }
}

#[cfg(test)]
pub(crate) fn pause_atomic_write_before_open(path: PathBuf) -> AtomicWritePause {
    pause_atomic_write_at(&ATOMIC_WRITE_OPEN_PAUSES, path)
}

#[cfg(test)]
pub(crate) fn pause_atomic_write_before_rename(path: PathBuf) -> AtomicWritePause {
    pause_atomic_write_at(&ATOMIC_WRITE_RENAME_PAUSES, path)
}

#[cfg(test)]
pub(crate) fn pause_write_new_after_create(path_prefix: PathBuf) -> AtomicWritePause {
    pause_atomic_write_at(&WRITE_NEW_CREATE_PAUSES, path_prefix)
}

#[cfg(test)]
async fn wait_at_atomic_write_pause(
    pauses: &Mutex<HashMap<PathBuf, AtomicWritePausePoint>>,
    path: &Path,
) {
    let pause = pauses
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(path);
    if let Some(pause) = pause {
        let _ = pause.entered.send(());
        let _ = pause.release.await;
    }
}

#[cfg(test)]
pub(crate) fn inject_write_new_failure(path: PathBuf, cleanup_fails: bool) {
    if cleanup_fails {
        inject_cleanup_failure(path.clone());
    }
    WRITE_NEW_FAILURES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(path);
}

#[cfg(test)]
pub(crate) fn inject_cleanup_failure(path: PathBuf) {
    CLEANUP_FAILURES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(path);
}

#[cfg(test)]
fn inject_list_file_type_not_found(path: PathBuf) {
    LIST_FILE_TYPE_NOT_FOUND
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(path);
}

#[cfg(test)]
fn take_write_new_failure(path: &Path) -> bool {
    let mut failures = WRITE_NEW_FAILURES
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
fn take_cleanup_failure(path: &Path) -> bool {
    let mut failures = CLEANUP_FAILURES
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
fn has_cleanup_failure(path: &Path) -> bool {
    CLEANUP_FAILURES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .iter()
        .any(|target| path.starts_with(target))
}

#[cfg(test)]
fn take_list_file_type_not_found(path: &Path) -> bool {
    LIST_FILE_TYPE_NOT_FOUND
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(path)
}

#[cfg(test)]
fn write_failure(path: &Path) -> StorageError {
    StorageError::OtherIo {
        path: path.display().to_string(),
        source: io::Error::other("injected write failure").into(),
        backtrace: Backtrace::capture(),
    }
}

async fn cleanup_created_file(
    guard: &mut FileCleanupGuard,
    path: &Path,
    operation: StorageError,
) -> StorageError {
    match guard.cleanup().await {
        Ok(()) => operation,
        Err(cleanup) => cleanup_failure(path, operation, cleanup),
    }
}

async fn write_created_file(mut file: fs::File, path: &Path, contents: &[u8]) -> StorageResult<()> {
    let mut guard = FileCleanupGuard::new_armed(path.to_owned());
    #[cfg(test)]
    {
        let prefix = WRITE_NEW_CREATE_PAUSES
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .keys()
            .find(|prefix| path.starts_with(prefix))
            .cloned();
        if let Some(prefix) = prefix {
            wait_at_atomic_write_pause(&WRITE_NEW_CREATE_PAUSES, &prefix).await;
        }
    }
    #[cfg(test)]
    let injected_write_failure = take_write_new_failure(path);
    let result = async {
        #[cfg(test)]
        if injected_write_failure {
            return Err(write_failure(path));
        }

        file.write_all(contents)
            .await
            .map_err(StorageBackendError::from)
            .context(OtherIoSnafu {
                path: path.display().to_string(),
            })?;

        file.sync_all()
            .await
            .map_err(StorageBackendError::from)
            .context(OtherIoSnafu {
                path: path.display().to_string(),
            })?;

        sync_parent_dir(path)?;
        Ok(())
    }
    .await;

    match result {
        Ok(()) => {
            guard.disarm();
            Ok(())
        }
        Err(operation) => {
            drop(file);
            Err(cleanup_created_file(&mut guard, path, operation).await)
        }
    }
}

pub(super) async fn create_new_file(
    location: &StorageLocation,
    path: &Path,
) -> StorageResult<std::fs::File> {
    create_parent_dir(location, path).await?;

    open_new_local_file(path)
}

fn create_error(path: &Path, source: io::Error) -> StorageError {
    if source.kind() == io::ErrorKind::AlreadyExists {
        StorageError::AlreadyExists {
            path: path.display().to_string(),
            source: source.into(),
            backtrace: Backtrace::capture(),
        }
    } else {
        StorageError::OtherIo {
            path: path.display().to_string(),
            source: source.into(),
            backtrace: Backtrace::capture(),
        }
    }
}

// Exclusive creation and acquisition of its cleanup guard must share a poll.
fn open_new_local_file(path: &Path) -> StorageResult<std::fs::File> {
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|source| create_error(path, source))
}

pub(super) async fn create_rewrite_file(
    location: &StorageLocation,
    path: &Path,
    first_output: bool,
) -> StorageResult<std::fs::File> {
    if !first_output {
        return open_new_local_file(path);
    }
    let directory = path.parent().ok_or_else(|| {
        create_error(
            path,
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "rewrite output needs an attempt directory",
            ),
        )
    })?;
    create_parent_dir(location, directory).await?;
    // No await after mkdir: cancellation cannot leave a directory without an owner.
    std::fs::create_dir(directory).map_err(|source| create_error(directory, source))?;
    match sync_parent_dir(directory).and_then(|()| open_new_local_file(path)) {
        Ok(file) => Ok(file),
        Err(operation) => match std::fs::remove_dir(directory) {
            Ok(()) => Err(operation),
            Err(cleanup) => Err(cleanup_failure(directory, operation, cleanup)),
        },
    }
}

/// Locked publications share one staging file per lock. Independent outputs need private names.
pub(super) async fn create_temporary_file(
    location: &StorageLocation,
    destination: &Path,
    lock: Option<&PublicationLock>,
) -> StorageResult<(PathBuf, std::fs::File)> {
    if let Some(lock) = lock {
        let file = create_new_file(location, &lock.staging_path).await?;
        return Ok((lock.staging_path.clone(), file));
    }
    loop {
        let path = destination.with_file_name(format!(".tsf-{}.tmp", uuid::Uuid::new_v4()));
        if path == destination {
            continue;
        }
        match create_new_file(location, &path).await {
            Ok(file) => return Ok((path, file)),
            Err(StorageError::AlreadyExists { .. }) => continue,
            Err(error) => return Err(error),
        }
    }
}

/// Acquire exclusion on a persistent lock file without waiting for another publisher.
///
/// `None` means another publisher owns it. Each backend must provide exclusion
/// valid for unpublished-log recovery, or return an error rather than a no-op guard.
pub(crate) async fn try_acquire_publication_lock(
    location: &StorageLocation,
    rel_path: &Path,
) -> StorageResult<Option<PublicationLock>> {
    match location {
        #[cfg(feature = "s3")]
        StorageLocation::S3(s3) => Err(s3.read_only()),
        StorageLocation::Local(_) => {
            let path = join_local(location, rel_path)?;
            let staging_rel = rel_path.with_added_extension("pending.tmp");
            let staging_path = join_local(location, &staging_rel)?;
            create_parent_dir(location, &path).await?;
            // Keep this inode in place so all publishers lock the same object.
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&path)
                .map_err(StorageBackendError::from)
                .context(OtherIoSnafu {
                    path: path.display().to_string(),
                })?;
            match file.try_lock() {
                Ok(()) => {}
                Err(std::fs::TryLockError::WouldBlock) => return Ok(None),
                Err(std::fs::TryLockError::Error(error)) => {
                    return Err(StorageBackendError::from(error)).context(OtherIoSnafu {
                        path: path.display().to_string(),
                    });
                }
            }
            let lock = PublicationLock { file, staging_path };
            // Only the lock holder can have a live write in this reserved slot.
            match regular_file_metadata(location, &staging_rel).await {
                Ok(_) => remove_file(location, &staging_rel).await?,
                Err(StorageError::NotFound { .. }) => {}
                Err(error) => return Err(error),
            }
            Ok(Some(lock))
        }
    }
}

/// Resolve a key under the local table or private staging directory.
pub(super) fn join_local(location: &StorageLocation, rel: &Path) -> StorageResult<PathBuf> {
    let (_, native_path) = normalize_relative_storage_path(rel)?;
    Ok(location.staging_root()?.join(native_path))
}

/// Open a stored Parquet file for asynchronous range reads.
pub(crate) async fn open_parquet_reader(
    location: &StorageLocation,
    rel_path: &Path,
) -> StorageResult<Box<dyn AsyncFileReader>> {
    #[cfg(feature = "s3")]
    if let StorageLocation::S3(s3) = location {
        return match s3.read_staged(rel_path, Ok).await? {
            Some(file) => Ok(Box::new(fs::File::from_std(file))),
            None => s3.parquet_reader(rel_path).await,
        };
    }
    let path = rel_path.display().to_string();
    let absolute_path = join_local(location, rel_path)?;

    #[cfg(test)]
    if PARQUET_READ_FAILURES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&absolute_path)
    {
        return Err(StorageBackendError::from(io::Error::other(
            "injected Parquet reader failure",
        )))
        .context(OtherIoSnafu { path });
    }

    match fs::File::open(absolute_path).await {
        Ok(file) => Ok(Box::new(file)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            Err(StorageBackendError::from(error)).context(NotFoundSnafu { path })
        }
        Err(error) => Err(StorageBackendError::from(error)).context(OtherIoSnafu { path }),
    }
}

pub(super) fn path_or_current_dir(path: &Path) -> &Path {
    if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        path
    }
}

pub(super) fn ensure_local_root(root: &Path) -> StorageResult<()> {
    let mut missing = Vec::new();
    for ancestor in root.ancestors() {
        if ancestor
            .try_exists()
            .map_err(StorageBackendError::from)
            .context(OtherIoSnafu {
                path: ancestor.display().to_string(),
            })?
        {
            break;
        }
        missing.push(ancestor);
    }
    // Root creation and its syncs share one poll so cancellation cannot
    // leave a background creator with unpersisted external directory links.
    if !missing.is_empty() {
        std::fs::create_dir_all(root)
            .map_err(StorageBackendError::from)
            .context(OtherIoSnafu {
                path: root.display().to_string(),
            })?;
        for directory in missing {
            sync_parent_dir(directory)?;
        }
    }

    Ok(())
}

pub(super) async fn create_parent_dir(location: &StorageLocation, abs: &Path) -> StorageResult<()> {
    if let Some(parent) = abs.parent() {
        let root = location.staging_root()?;
        let root = std::path::absolute(path_or_current_dir(root))
            .map_err(StorageBackendError::from)
            .context(OtherIoSnafu {
                path: root.display().to_string(),
            })?;
        let parent = std::path::absolute(path_or_current_dir(parent))
            .map_err(StorageBackendError::from)
            .context(OtherIoSnafu {
                path: parent.display().to_string(),
            })?;
        if !parent.starts_with(&root) {
            return Err(StorageError::InvalidRelativePath {
                path: abs.display().to_string(),
                reason: "file parent is outside the storage root".into(),
                backtrace: Box::new(Backtrace::capture()),
            });
        }

        ensure_local_root(&root)?;

        fs::create_dir_all(&parent)
            .await
            .map_err(StorageBackendError::from)
            .context(OtherIoSnafu {
                path: parent.display().to_string(),
            })?;
        // Revisit existing child links too: a cancelled/crashed writer may
        // have created them without syncing. The established root is the boundary.
        for directory in parent
            .ancestors()
            .take_while(|directory| *directory != root)
        {
            sync_parent_dir(directory)?;
        }
    }
    Ok(())
}

/// Persist the directory entry naming a file or newly created directory.
pub(super) fn sync_parent_dir(path: &Path) -> StorageResult<()> {
    #[cfg(test)]
    if PARENT_SYNC_FAILURES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(path)
    {
        return Err(write_failure(path));
    }
    #[cfg(unix)]
    {
        let Some(parent) = path.parent() else {
            return Ok(());
        };
        let parent = path_or_current_dir(parent);
        std::fs::File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(StorageBackendError::from)
            .context(OtherIoSnafu {
                path: parent.display().to_string(),
            })?;
    }
    // Directory fsync is a Unix operation. Other targets retain their existing
    // file-sync and atomic-rename behavior; power-loss durability is not verified.
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// Ensure an existing file's directory entry is durable before referencing it.
pub(crate) fn sync_file_parent(location: &StorageLocation, rel_path: &Path) -> StorageResult<()> {
    // Object writes have no separate directory entry to sync.
    #[cfg(feature = "s3")]
    if location.conditional_store().is_some() {
        return Ok(());
    }
    sync_parent_dir(&join_local(location, rel_path)?)
}

/// Write `contents` to `rel_path` inside `location` using an atomic write.
///
/// This performs a write-then-rename sequence on the local filesystem:
/// it writes the payload to a temporary file next to the target path,
/// syncs the file, and then renames it into place to provide an atomic
/// replacement. Currently only `StorageLocation::Local` is supported.
///
/// # Parameters
///
/// - `location`: the table root location to resolve the relative path.
/// - `rel_path`: the relative path (under `location`) to write the file to.
/// - `contents`: the bytes to write.
///
/// # Errors
///
/// Returns `StorageError::OtherIo` when filesystem I/O fails; other internal
/// helpers may add context to the returned error.
#[cfg(test)]
pub(crate) async fn write_atomic(
    location: &StorageLocation,
    rel_path: &Path,
    contents: &[u8],
) -> StorageResult<()> {
    write_atomic_with_publication(location, rel_path, contents, None, || {}).await
}

/// Replace a file and notify its owner before syncing the directory on Unix.
///
/// `on_published` must preserve referenced files even if the subsequent sync
/// fails. Rename, the callback and directory sync run without an await boundary.
pub(crate) async fn write_atomic_with_publication(
    location: &StorageLocation,
    rel_path: &Path,
    contents: &[u8],
    lock: Option<&PublicationLock>,
    on_published: impl FnOnce(),
) -> StorageResult<()> {
    match location {
        #[cfg(feature = "s3")]
        StorageLocation::S3(s3) => Err(s3.read_only()),
        StorageLocation::Local(_) => {
            let abs = join_local(location, rel_path)?;

            #[cfg(test)]
            {
                wait_at_atomic_write_pause(&ATOMIC_WRITE_OPEN_PAUSES, &abs).await;
                if ATOMIC_WRITE_FAILURES
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&abs)
                {
                    return Err(write_failure(&abs));
                }
            }
            let (tmp_path, file) = create_temporary_file(location, &abs, lock).await?;
            let mut guard = FileCleanupGuard::new_armed(tmp_path.clone());
            {
                let mut file = fs::File::from_std(file);

                file.write_all(contents)
                    .await
                    .map_err(StorageBackendError::from)
                    .context(OtherIoSnafu {
                        path: tmp_path.display().to_string(),
                    })?;

                file.sync_all()
                    .await
                    .map_err(StorageBackendError::from)
                    .context(OtherIoSnafu {
                        path: tmp_path.display().to_string(),
                    })?;
            }

            #[cfg(test)]
            wait_at_atomic_write_pause(&ATOMIC_WRITE_RENAME_PAUSES, &abs).await;

            // Keep publication and guard disarming in one synchronous poll so
            // dropping the future cannot publish CURRENT and then roll back
            // the commit file before this function observes success.
            std::fs::rename(&tmp_path, &abs)
                .map_err(StorageBackendError::from)
                .context(OtherIoSnafu {
                    path: abs.display().to_string(),
                })?;

            // Success - don't remove the temp file (it's been renamed)
            guard.disarm();
            on_published();
            sync_parent_dir(&abs)?;

            Ok(())
        }
    }
}

pub(super) fn open_local_regular_file(path: &Path) -> io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // Opening a FIFO can block before we can inspect its file type.
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options.read(true).open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected a regular file",
        ));
    }
    Ok(file)
}

/// Open a checked regular file for seekable reads on a blocking worker.
pub(crate) async fn open_regular_file(
    location: &StorageLocation,
    rel_path: &Path,
) -> StorageResult<std::fs::File> {
    #[cfg(feature = "s3")]
    if let StorageLocation::S3(s3) = location {
        return match s3.read_staged(rel_path, Ok).await? {
            Some(file) => Ok(file),
            None => s3.seekable_file(rel_path).await,
        };
    }
    let path = join_local(location, rel_path)?;
    let opened = tokio::task::spawn_blocking(move || open_local_regular_file(&path))
        .await
        .map_err(io::Error::other)
        .and_then(|result| result);
    let path = rel_path.display().to_string();
    match opened {
        Ok(file) => Ok(file),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            Err(StorageBackendError::from(e)).context(NotFoundSnafu { path })
        }
        Err(e) => Err(StorageBackendError::from(e)).context(OtherIoSnafu { path }),
    }
}

async fn read_local_regular_file(path: PathBuf, limit: u64) -> io::Result<Vec<u8>> {
    tokio::task::spawn_blocking(move || {
        use std::io::Read;
        let file = open_local_regular_file(&path)?;
        let mut bytes = Vec::new();
        file.take(limit).read_to_end(&mut bytes)?;
        Ok(bytes)
    })
    .await?
}

/// Read the file at `rel_path` within the given `location` and return its
/// contents as a `String`.
///
/// Missing objects return `StorageError::NotFound`. Other read failures
/// return `StorageError::OtherIo`.
pub(crate) async fn read_to_string(
    location: &StorageLocation,
    rel_path: &Path,
) -> StorageResult<String> {
    read_bounded_string(location, rel_path, u64::MAX).await
}

/// Reject oversized text after reading at most one byte beyond the limit.
pub(crate) async fn read_bounded_string(
    location: &StorageLocation,
    rel_path: &Path,
    max_bytes: u64,
) -> StorageResult<String> {
    let limit = max_bytes.saturating_add(1);
    let (path, bytes) = match location {
        #[cfg(feature = "s3")]
        StorageLocation::S3(s3) => (
            rel_path.display().to_string(),
            s3.read(rel_path, limit).await?,
        ),
        StorageLocation::Local(_) => {
            let abs = join_local(location, rel_path)?;
            let path = abs.display().to_string();
            let bytes = read_local_regular_file(abs, limit).await.map_err(|e| {
                let missing = e.kind() == io::ErrorKind::NotFound;
                let source = StorageBackendError::from(e);
                if missing {
                    NotFoundSnafu { path: &path }.into_error(source)
                } else {
                    OtherIoSnafu { path: &path }.into_error(source)
                }
            })?;
            (path, bytes)
        }
    };
    let invalid = |error: io::Error| {
        OtherIoSnafu { path: &path }.into_error(StorageBackendError::from(error))
    };
    if bytes.len() as u64 > max_bytes {
        let prefix = String::from_utf8_lossy(&bytes[..bytes.len() - 1]);
        return Err(invalid(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("file exceeds {max_bytes} bytes (prefix {prefix:?})"),
        )));
    }
    String::from_utf8(bytes)
        .map_err(|e| invalid(io::Error::new(io::ErrorKind::InvalidData, e.utf8_error())))
}

pub(crate) async fn remove_file(location: &StorageLocation, rel_path: &Path) -> StorageResult<()> {
    #[cfg(feature = "s3")]
    if let Some(store) = location.conditional_store() {
        store.forget(&normalize_relative_storage_path(rel_path)?.0);
    }
    remove_local_file(&join_local(location, rel_path)?)
}

fn remove_local_file(abs: &Path) -> StorageResult<()> {
    #[cfg(test)]
    if take_cleanup_failure(abs) {
        return Err(StorageError::OtherIo {
            path: abs.display().to_string(),
            source: io::Error::other("injected cleanup failure").into(),
            backtrace: Backtrace::capture(),
        });
    }
    // Commit rollback must observe unlink before its cleanup guard can
    // be cancelled. As with create/rename, keep this local metadata
    // operation in one poll so a reused path cannot be deleted by Drop.
    match std::fs::remove_file(abs) {
        Ok(()) => Ok(()),
        Err(source) if source.kind() == io::ErrorKind::NotFound => Err(StorageError::NotFound {
            path: abs.display().to_string(),
            source: source.into(),
            backtrace: Backtrace::capture(),
        }),
        Err(source) => Err(StorageError::OtherIo {
            path: abs.display().to_string(),
            source: source.into(),
            backtrace: Backtrace::capture(),
        }),
    }
}

pub(crate) async fn remove_file_if_exists(
    location: &StorageLocation,
    rel_path: &Path,
) -> StorageResult<()> {
    match remove_file(location, rel_path).await {
        Ok(()) | Err(StorageError::NotFound { .. }) => Ok(()),
        Err(error) => Err(error),
    }
}

/// Create a *new* file at `rel_path` and write `contents`, failing if the file
/// already exists.
///
/// This is used for objects that must not overwrite existing data, including
/// commit files and writer-owned sidecars.
pub(crate) async fn write_new(
    location: &StorageLocation,
    rel_path: &Path,
    contents: &[u8],
) -> StorageResult<()> {
    let abs = join_local(location, rel_path)?;
    let file = fs::File::from_std(create_new_file(location, &abs).await?);
    write_created_file(file, &abs, contents).await
}

/// Read the full contents of a file at `rel_path` within `location` and return
/// them as a `Vec<u8>`.
///
/// Errors:
/// - If the file does not exist this returns `StorageError::NotFound`.
/// - On any other I/O error this returns `StorageError::OtherIo`.
pub(crate) async fn read_all_bytes(
    location: &StorageLocation,
    rel_path: &Path,
) -> StorageResult<Vec<u8>> {
    match location {
        #[cfg(feature = "s3")]
        StorageLocation::S3(s3) => {
            let staged = s3
                .read_staged(rel_path, |mut file| {
                    use std::io::Read;
                    let mut bytes = Vec::new();
                    file.read_to_end(&mut bytes)?;
                    Ok(bytes)
                })
                .await?;
            match staged {
                Some(bytes) => Ok(bytes),
                None => s3.read(rel_path, u64::MAX).await,
            }
        }
        StorageLocation::Local(_) => {
            let abs = join_local(location, rel_path)?;
            let path_str = rel_path.display().to_string();

            match read_local_regular_file(abs, u64::MAX).await {
                Ok(bytes) => Ok(bytes),
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    Err(StorageBackendError::from(e)).context(NotFoundSnafu { path: path_str })
                }
                Err(e) => {
                    Err(StorageBackendError::from(e)).context(OtherIoSnafu { path: path_str })
                }
            }
        }
    }
}

/// Get the length (in bytes) of a file at `rel_path` within `location`.
///
pub(crate) async fn file_size(location: &StorageLocation, rel_path: &Path) -> StorageResult<u64> {
    match location {
        #[cfg(feature = "s3")]
        StorageLocation::S3(s3) => match s3
            .read_staged(rel_path, |file| Ok(file.metadata()?.len()))
            .await?
        {
            Some(size) => Ok(size),
            None => s3.size(rel_path).await,
        },
        StorageLocation::Local(_) => {
            let abs = join_local(location, rel_path)?;
            let path_str = rel_path.display().to_string();

            let meta = fs::metadata(&abs).await;
            match meta {
                Ok(m) => Ok(m.len()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    Err(StorageBackendError::from(e)).context(NotFoundSnafu { path: path_str })
                }
                Err(e) => {
                    Err(StorageBackendError::from(e)).context(OtherIoSnafu { path: path_str })
                }
            }
        }
    }
}

/// Check for an optional file. An existing entry must resolve to a regular file.
pub(crate) async fn regular_file_exists(
    location: &StorageLocation,
    rel_path: &Path,
) -> StorageResult<bool> {
    #[cfg(feature = "s3")]
    if let StorageLocation::S3(s3) = location {
        if s3.read_staged(rel_path, |_| Ok(())).await?.is_some() {
            return Ok(true);
        }
        return match s3.size(rel_path).await {
            Ok(_) => Ok(true),
            Err(StorageError::NotFound { .. }) => Ok(false),
            Err(error) => Err(error),
        };
    }
    let path = join_local(location, rel_path)?;
    let metadata = match fs::symlink_metadata(&path).await {
        // A dangling link is an existing, unreadable entry.
        Ok(entry) if entry.is_symlink() => fs::metadata(&path).await,
        // A file in place of a parent directory cannot contain the requested entry.
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            return Ok(false);
        }
        result => result,
    };
    metadata
        .and_then(|entry| {
            if entry.is_file() {
                Ok(true)
            } else {
                Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "expected a regular file",
                ))
            }
        })
        .map_err(StorageBackendError::from)
        .with_context(|_| OtherIoSnafu {
            path: path.display().to_string(),
        })
}

/// Read fresh metadata for one regular file without following symbolic links.
pub(crate) async fn regular_file_metadata(
    location: &StorageLocation,
    rel_path: &Path,
) -> StorageResult<StorageFileMetadata> {
    let (path, native_path) = normalize_relative_storage_path(rel_path)?;

    match location {
        #[cfg(feature = "s3")]
        StorageLocation::S3(s3) => s3.metadata(rel_path).await,
        StorageLocation::Local(root) => {
            let metadata = match fs::symlink_metadata(root.join(native_path)).await {
                Ok(metadata) => metadata,
                Err(source) if source.kind() == io::ErrorKind::NotFound => {
                    return Err(StorageError::NotFound {
                        path,
                        source: source.into(),
                        backtrace: Backtrace::capture(),
                    });
                }
                Err(source) => {
                    return Err(StorageError::OtherIo {
                        path,
                        source: source.into(),
                        backtrace: Backtrace::capture(),
                    });
                }
            };
            if !metadata.file_type().is_file() {
                return Err(StorageError::OtherIo {
                    path,
                    source: io::Error::new(
                        io::ErrorKind::InvalidData,
                        "path is no longer a regular file",
                    )
                    .into(),
                    backtrace: Backtrace::capture(),
                });
            }
            let modified_at = metadata
                .modified()
                .map_err(|source| StorageError::OtherIo {
                    path: path.clone(),
                    source: source.into(),
                    backtrace: Backtrace::capture(),
                })?;
            Ok(StorageFileMetadata {
                path,
                size_bytes: metadata.len(),
                e_tag: None,
                modified_at,
            })
        }
    }
}

/// List regular files recursively below a table-relative directory.
pub(crate) async fn list_files(
    location: &StorageLocation,
    rel_dir: &Path,
) -> StorageResult<Vec<StorageFileMetadata>> {
    let (canonical_dir, native_dir) = normalize_relative_storage_path(rel_dir)?;

    match location {
        #[cfg(feature = "s3")]
        StorageLocation::S3(s3) => s3.list(rel_dir).await,
        StorageLocation::Local(root) => {
            let mut pending = vec![(root.join(native_dir), PathBuf::from(canonical_dir))];
            let mut files = Vec::new();

            while let Some((absolute_dir, relative_dir)) = pending.pop() {
                let mut entries = match fs::read_dir(&absolute_dir).await {
                    Ok(entries) => entries,
                    Err(source) if source.kind() == io::ErrorKind::NotFound => continue,
                    Err(source) => {
                        return Err(StorageBackendError::from(source)).context(OtherIoSnafu {
                            path: relative_dir.display().to_string(),
                        });
                    }
                };

                while let Some(entry) = entries
                    .next_entry()
                    .await
                    .map_err(StorageBackendError::from)
                    .context(OtherIoSnafu {
                        path: relative_dir.display().to_string(),
                    })?
                {
                    let relative_path = relative_dir.join(entry.file_name());
                    let (path, native_path) = normalize_relative_storage_path(&relative_path)?;
                    if native_path != relative_path {
                        return Err(StorageError::InvalidRelativePath {
                            path: relative_path.display().to_string(),
                            reason: format!("native path aliases canonical storage path {path:?}"),
                            backtrace: Box::new(Backtrace::capture()),
                        });
                    }
                    #[cfg(test)]
                    let file_type = if take_list_file_type_not_found(&entry.path()) {
                        Err(io::Error::from(io::ErrorKind::NotFound))
                    } else {
                        entry.file_type().await
                    };
                    #[cfg(not(test))]
                    let file_type = entry.file_type().await;
                    let file_type = match file_type {
                        Ok(file_type) => file_type,
                        Err(source) if source.kind() == io::ErrorKind::NotFound => continue,
                        Err(source) => {
                            return Err(StorageBackendError::from(source))
                                .context(OtherIoSnafu { path });
                        }
                    };

                    if file_type.is_dir() {
                        pending.push((entry.path(), relative_path));
                    } else if file_type.is_file() {
                        let metadata = match entry.metadata().await {
                            Ok(metadata) => metadata,
                            Err(source) if source.kind() == io::ErrorKind::NotFound => continue,
                            Err(source) => {
                                return Err(StorageBackendError::from(source))
                                    .context(OtherIoSnafu { path });
                            }
                        };
                        let modified_at = metadata
                            .modified()
                            .map_err(StorageBackendError::from)
                            .context(OtherIoSnafu { path: path.clone() })?;
                        files.push(StorageFileMetadata {
                            path,
                            size_bytes: metadata.len(),
                            e_tag: None,
                            modified_at,
                        });
                    }
                }
            }

            files.sort_by(|left, right| left.path.cmp(&right.path));
            Ok(files)
        }
    }
}

#[cfg(unix)]
pub(crate) type LocalObjectId = (u64, u64);
#[cfg(not(unix))]
pub(crate) type LocalObjectId = PathBuf;

#[cfg(unix)]
fn unix_object_id(metadata: &std::fs::Metadata) -> LocalObjectId {
    use std::os::unix::fs::MetadataExt;
    (metadata.dev(), metadata.ino())
}

/// Identify the target after following links. Unix device and inode also survive bind mounts.
pub(crate) async fn local_object_id(
    location: &StorageLocation,
    key: &Path,
) -> StorageResult<Option<LocalObjectId>> {
    #[cfg(feature = "s3")]
    if location.conditional_store().is_some() {
        return Ok(None);
    }
    let path = join_local(location, key)?;
    #[cfg(unix)]
    let result = fs::metadata(&path)
        .await
        .map(|metadata| unix_object_id(&metadata));
    #[cfg(not(unix))]
    let result = fs::canonicalize(&path).await;

    optional_lookup(key, result)
}

fn optional_lookup<T>(key: &Path, result: io::Result<T>) -> StorageResult<Option<T>> {
    match result {
        Ok(id) => Ok(Some(id)),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(StorageBackendError::from(error)).context(OtherIoSnafu {
            path: key.display().to_string(),
        }),
    }
}

/// An inode alone suffices unless multiple names can be unlinked independently.
pub(crate) type HardLinkEntry = (LocalObjectId, OsString);

#[derive(Default)]
pub(crate) struct FileLinkResolver {
    #[cfg(unix)]
    directories: HashMap<LocalObjectId, HashMap<OsString, u64>>,
}

impl FileLinkResolver {
    pub(crate) async fn identify(
        &mut self,
        location: &StorageLocation,
        key: &Path,
    ) -> StorageResult<Option<(LocalObjectId, Option<HardLinkEntry>)>> {
        #[cfg(feature = "s3")]
        if location.conditional_store().is_some() {
            return Ok(None);
        }
        #[cfg(not(unix))]
        return Ok(local_object_id(location, key).await?.map(|id| (id, None)));

        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let path = join_local(location, key)?;
            let result = async {
                let metadata = fs::metadata(&path).await?;
                let id = unix_object_id(&metadata);
                let entry = if metadata.nlink() > 1 {
                    self.hard_link_entry(&path, id).await?
                } else {
                    None
                };
                Ok((id, entry))
            }
            .await;
            optional_lookup(key, result)
        }
    }

    #[cfg(unix)]
    async fn hard_link_entry(
        &mut self,
        path: &Path,
        file: LocalObjectId,
    ) -> io::Result<Option<HardLinkEntry>> {
        use std::collections::hash_map::Entry;
        let target = fs::canonicalize(path).await?;
        let (Some(parent), Some(name)) = (target.parent(), target.file_name()) else {
            return Ok(None);
        };
        let directory = unix_object_id(&fs::metadata(parent).await?);
        if file.0 != directory.0 {
            return Ok(None);
        }
        let names = match self.directories.entry(directory) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let mut names = HashMap::new();
                let mut children = match fs::read_dir(parent).await {
                    Err(error) if error.kind() == io::ErrorKind::PermissionDenied => {
                        return Ok(None);
                    }
                    result => result?,
                };
                while let Some(child) = children.next_entry().await? {
                    names.insert(child.file_name(), child.ino());
                }
                entry.insert(names)
            }
        };
        // An alternate spelling or file mount may resolve without naming this inode in the directory.
        Ok((names.get(name) == Some(&file.1)).then(|| (directory, name.to_owned())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use tempfile::TempDir;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    #[cfg(unix)]
    #[tokio::test]
    async fn existing_root_does_not_require_reading_external_ancestors() -> TestResult {
        use std::os::unix::fs::PermissionsExt;

        let temp = TempDir::new()?;
        let ancestor = temp.path().join("search-only");
        let root = ancestor.join("table");
        std::fs::create_dir_all(&root)?;
        // Establish the caller-owned namespace before removing read permission.
        sync_parent_dir(&root)?;
        sync_parent_dir(&ancestor)?;
        let original = std::fs::metadata(&ancestor)?.permissions();
        std::fs::set_permissions(&ancestor, std::fs::Permissions::from_mode(0o111))?;
        let location = StorageLocation::local(&root);
        let written = write_new(&location, Path::new("child/deep/segment"), b"payload").await;
        std::fs::set_permissions(&ancestor, original)?;
        written?;
        assert_eq!(std::fs::read(root.join("child/deep/segment"))?, b"payload");
        Ok(())
    }

    #[tokio::test]
    async fn existing_child_directory_links_are_still_synced() -> TestResult {
        let temp = TempDir::new()?;
        let location = StorageLocation::local(temp.path());
        std::fs::create_dir_all(temp.path().join("child/deep"))?;
        inject_parent_sync_failure(temp.path().join("child"));
        let key = Path::new("child/deep/segment");
        assert!(write_new(&location, key, b"payload").await.is_err());
        assert!(!temp.path().join(key).exists());
        write_new(&location, key, b"payload").await?;
        assert_eq!(std::fs::read(temp.path().join(key))?, b"payload");
        Ok(())
    }

    #[tokio::test]
    async fn newly_created_root_links_are_synced_before_artifacts() -> TestResult {
        let temp = TempDir::new()?;
        let root = temp.path().join("new/root");
        let location = StorageLocation::local(&root);
        inject_parent_sync_failure(root.clone());
        assert!(
            write_new(&location, Path::new("segment"), b"payload")
                .await
                .is_err()
        );
        assert!(!root.join("segment").exists());
        Ok(())
    }

    #[tokio::test]
    async fn commit_lock_excludes_competitors_until_guard_is_dropped() -> TestResult {
        let temp = TempDir::new()?;
        let location = StorageLocation::local(temp.path());
        let key = crate::storage::layout::commit_lock_rel_path();
        let path = temp.path().join(&key);
        create_parent_dir(&location, &path).await?;
        std::fs::write(&path, b"persistent lock inode")?;
        let first = try_acquire_publication_lock(&location, &key)
            .await?
            .expect("first owner");
        assert!(
            try_acquire_publication_lock(&location, &key)
                .await?
                .is_none()
        );
        // A fork can leave another handle to the same lock open until exec.
        #[cfg(unix)]
        let inherited_handle = first.file.try_clone()?;
        drop(first);
        let second = try_acquire_publication_lock(&location, &key)
            .await?
            .expect("lock released on drop");
        #[cfg(unix)]
        drop(inherited_handle);
        assert_eq!(std::fs::read(path)?, b"persistent lock inode");
        drop(second);
        Ok(())
    }

    #[tokio::test]
    async fn commit_lock_rejects_invalid_keys_before_creating_files() -> TestResult {
        let temp = TempDir::new()?;
        let location = StorageLocation::local(temp.path().join("table"));
        assert!(matches!(
            try_acquire_publication_lock(&location, Path::new("../outside-lock")).await,
            Err(StorageError::InvalidRelativePath { .. })
        ));
        assert_eq!(std::fs::read_dir(temp.path())?.count(), 0);
        Ok(())
    }

    // Hold Tokio's blocking worker so the first cleanup poll cannot race with
    // its completion. Then let unlink finish without polling its owner again.
    fn assert_cancelled_cleanup_preserves_reused_path(guard_cleanup: bool) {
        use std::{
            future::Future,
            task::{Context, Poll},
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join("commit.json");
            std::fs::write(&path, "first writer").unwrap();
            let location = crate::storage::TableLocation::local(temp.path());
            let mut guard = super::FileCleanupGuard::new_armed(path.clone());
            let (release, waiting) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || waiting.recv().unwrap());
            let mut cleanup = Box::pin(async {
                if guard_cleanup {
                    guard.cleanup().await
                } else {
                    let result =
                        super::remove_file(location.as_ref(), std::path::Path::new("commit.json"))
                            .await;
                    guard.disarm();
                    result.map_err(std::io::Error::other)
                }
            });
            let first_poll = cleanup
                .as_mut()
                .poll(&mut Context::from_waker(futures::task::noop_waker_ref()));
            if let Poll::Ready(result) = first_poll {
                result.unwrap();
            }
            release.send(()).unwrap();
            blocker.await.unwrap();
            let started = std::time::Instant::now();
            while path.exists() {
                assert!(
                    started.elapsed() < std::time::Duration::from_secs(5),
                    "cleanup must finish on the blocking worker"
                );
                tokio::task::yield_now().await;
            }
            std::fs::write(&path, "second writer").unwrap();
            drop(cleanup);
            drop(guard);
            assert_eq!(std::fs::read_to_string(&path).unwrap(), "second writer");
        });
    }

    #[test]
    fn cancelled_guard_cleanup_preserves_a_reused_commit_path() {
        assert_cancelled_cleanup_preserves_reused_path(true);
    }

    #[test]
    fn cancelled_unlink_preserves_a_reused_commit_path() {
        assert_cancelled_cleanup_preserves_reused_path(false);
    }

    #[tokio::test]
    async fn write_atomic_creates_file_with_contents() -> TestResult {
        let tmp = TempDir::new()?;
        let location = StorageLocation::local(tmp.path());

        let rel_path = Path::new("test.txt");
        let contents = b"hello world";

        write_atomic(&location, rel_path, contents).await?;

        // Verify file exists and has correct contents.
        let abs = tmp.path().join(rel_path);
        let read_back = tokio::fs::read_to_string(&abs).await?;
        assert_eq!(read_back, "hello world");
        Ok(())
    }

    #[tokio::test]
    async fn write_atomic_creates_parent_directories() -> TestResult {
        let tmp = TempDir::new()?;
        let location = StorageLocation::local(tmp.path());

        let rel_path = Path::new("nested/deep/dir/file.txt");
        let contents = b"nested content";

        write_atomic(&location, rel_path, contents).await?;

        let abs = tmp.path().join(rel_path);
        assert!(abs.exists());
        let read_back = tokio::fs::read_to_string(&abs).await?;
        assert_eq!(read_back, "nested content");
        Ok(())
    }

    #[tokio::test]
    async fn write_atomic_overwrites_existing_file() -> TestResult {
        let tmp = TempDir::new()?;
        let location = StorageLocation::local(tmp.path());
        let rel_path = Path::new("overwrite.txt");

        // Write initial content.
        write_atomic(&location, rel_path, b"original").await?;

        // Overwrite with new content.
        write_atomic(&location, rel_path, b"updated").await?;

        let abs = tmp.path().join(rel_path);
        let read_back = tokio::fs::read_to_string(&abs).await?;
        assert_eq!(read_back, "updated");
        Ok(())
    }

    #[tokio::test]
    async fn write_atomic_no_leftover_tmp_file() -> TestResult {
        let tmp = TempDir::new()?;
        let location = StorageLocation::local(tmp.path());
        let rel_path = Path::new("clean.txt");

        write_atomic(&location, rel_path, b"data").await?;

        // The .tmp file should not remain after successful write.
        assert!(temporary_files_in(tmp.path())?.is_empty());
        Ok(())
    }

    #[test]
    fn cancelling_atomic_write_during_open_does_not_recreate_tmp() -> TestResult {
        let tmp = TempDir::new()?;
        let location = StorageLocation::local(tmp.path());
        let rel_path = Path::new("cancelled.txt");
        let abs = tmp.path().join(rel_path);
        let mut pause = pause_atomic_write_before_open(abs);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()?;

        runtime.block_on(async {
            let mut write = Box::pin(write_atomic(&location, rel_path, b"cancelled"));
            tokio::select! {
                () = pause.wait_until_paused() => {}
                result = &mut write => panic!("atomic write completed before pause: {result:?}"),
            }

            let (started_tx, started_rx) = oneshot::channel();
            let (release_tx, release_rx) = mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                let _ = started_tx.send(());
                let _ = release_rx.recv();
            });
            started_rx.await?;

            pause.release();
            assert!(futures::poll!(write.as_mut()).is_pending());
            drop(write);
            release_tx.send(())?;
            blocker.await?;
            TestResult::Ok(())
        })?;
        drop(runtime);

        assert!(temporary_files_in(tmp.path())?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn read_to_string_returns_file_contents() -> TestResult {
        let tmp = TempDir::new()?;
        let location = StorageLocation::local(tmp.path());
        let rel_path = Path::new("readable.txt");

        // Create a file directly.
        let abs = tmp.path().join(rel_path);
        tokio::fs::write(&abs, "file contents").await?;

        let result = read_to_string(&location, rel_path).await?;
        assert_eq!(result, "file contents");
        Ok(())
    }

    #[tokio::test]
    async fn read_to_string_returns_not_found_for_missing_file() -> TestResult {
        let tmp = TempDir::new()?;
        let location = StorageLocation::local(tmp.path());
        let rel_path = Path::new("does_not_exist.txt");

        let result = read_to_string(&location, rel_path).await;

        assert!(result.is_err());
        let err = result.expect_err("expected NotFound error");
        assert!(matches!(err, StorageError::NotFound { .. }));
        Ok(())
    }

    #[tokio::test]
    async fn write_then_read_roundtrip() -> TestResult {
        let tmp = TempDir::new()?;
        let location = StorageLocation::local(tmp.path());
        let rel_path = Path::new("roundtrip.txt");

        let original = "roundtrip content 🎉";
        write_atomic(&location, rel_path, original.as_bytes()).await?;

        let read_back = read_to_string(&location, rel_path).await?;
        assert_eq!(read_back, original);
        Ok(())
    }

    #[tokio::test]
    async fn write_new_creates_file_with_contents() -> TestResult {
        let tmp = TempDir::new()?;
        let location = StorageLocation::local(tmp.path());
        let rel_path = Path::new("new_file.txt");

        write_new(&location, rel_path, b"new content").await?;

        let abs = tmp.path().join(rel_path);
        let read_back = tokio::fs::read_to_string(&abs).await?;
        assert_eq!(read_back, "new content");
        Ok(())
    }

    #[tokio::test]
    async fn write_new_fails_if_file_exists() -> TestResult {
        let tmp = TempDir::new()?;
        let location = StorageLocation::local(tmp.path());
        let rel_path = Path::new("existing.txt");

        // Create the file first.
        write_new(&location, rel_path, b"first").await?;

        // Second write should fail with AlreadyExists.
        let result = write_new(&location, rel_path, b"second").await;

        assert!(result.is_err());
        let err = result.expect_err("expected AlreadyExists error");
        assert!(matches!(err, StorageError::AlreadyExists { .. }));

        // Original content should be unchanged.
        let read_back = read_to_string(&location, rel_path).await?;
        assert_eq!(read_back, "first");
        Ok(())
    }

    #[tokio::test]
    async fn write_new_removes_target_after_write_failure() -> TestResult {
        let tmp = TempDir::new()?;
        let location = StorageLocation::local(tmp.path());
        let rel_path = Path::new("failed.txt");
        let path = tmp.path().join(rel_path);
        inject_write_new_failure(path.clone(), false);

        let err = write_new(&location, rel_path, b"contents")
            .await
            .expect_err("write should fail");

        assert!(matches!(err, StorageError::OtherIo { .. }));
        assert!(!path.exists());
        Ok(())
    }

    #[tokio::test]
    async fn write_new_reports_cleanup_failure() -> TestResult {
        let tmp = TempDir::new()?;
        let location = StorageLocation::local(tmp.path());
        let rel_path = Path::new("orphaned.txt");
        let path = tmp.path().join(rel_path);
        inject_write_new_failure(path.clone(), true);

        let err = write_new(&location, rel_path, b"contents")
            .await
            .expect_err("write and cleanup should fail");
        let message = err.to_string();

        assert!(matches!(err, StorageError::CleanupFailed { .. }));
        assert!(message.contains("orphaned.txt"));
        assert!(message.contains("injected write failure"));
        assert!(message.contains("injected cleanup failure"));
        assert!(path.exists());
        tokio::fs::remove_file(path).await?;
        Ok(())
    }

    #[tokio::test]
    async fn write_new_creates_parent_directories() -> TestResult {
        let tmp = TempDir::new()?;
        let location = StorageLocation::local(tmp.path());
        let rel_path = Path::new("nested/path/new_file.txt");

        write_new(&location, rel_path, b"nested new").await?;

        let abs = tmp.path().join(rel_path);
        assert!(abs.exists());
        let read_back = tokio::fs::read_to_string(&abs).await?;
        assert_eq!(read_back, "nested new");
        Ok(())
    }

    #[tokio::test]
    async fn storage_operations_reject_paths_outside_root() -> TestResult {
        let tmp = TempDir::new()?;
        let table_root = tmp.path().join("table");
        tokio::fs::create_dir(&table_root).await?;
        let location = StorageLocation::local(&table_root);
        let outside = tmp.path().join("outside.txt");

        for path in [PathBuf::from("../outside.txt"), outside.clone()] {
            let write_error = write_new(&location, &path, b"escaped")
                .await
                .expect_err("outside write path must be rejected");
            assert!(matches!(
                write_error,
                StorageError::InvalidRelativePath { .. }
            ));

            let read_error = read_all_bytes(&location, &path)
                .await
                .expect_err("outside read path must be rejected");
            assert!(matches!(
                read_error,
                StorageError::InvalidRelativePath { .. }
            ));

            let list_error = list_files(&location, &path)
                .await
                .expect_err("outside list path must be rejected");
            assert!(matches!(
                list_error,
                StorageError::InvalidRelativePath { .. }
            ));
        }

        assert!(!outside.exists());
        Ok(())
    }

    #[tokio::test]
    async fn list_files_returns_recursive_metadata_without_creating_missing_directories()
    -> TestResult {
        let tmp = TempDir::new()?;
        let location = StorageLocation::local(tmp.path());
        write_new(&location, Path::new("data/b.parquet"), b"second").await?;
        write_new(&location, Path::new("data/nested/a.parquet"), b"first").await?;

        let files = list_files(&location, Path::new("data")).await?;

        assert_eq!(
            files
                .iter()
                .map(|file| (file.path.as_str(), file.size_bytes))
                .collect::<Vec<_>>(),
            [("data/b.parquet", 6), ("data/nested/a.parquet", 5)]
        );
        for file in &files {
            assert_eq!(
                file.modified_at,
                std::fs::metadata(tmp.path().join(&file.path))?.modified()?
            );
        }

        assert!(
            list_files(&location, Path::new("missing"))
                .await?
                .is_empty()
        );
        assert!(!tmp.path().join("missing").exists());
        Ok(())
    }

    #[tokio::test]
    async fn list_files_ignores_not_found_from_entry_type_lookup() -> TestResult {
        let tmp = TempDir::new()?;
        let location = StorageLocation::local(tmp.path());
        let path = tmp.path().join("data/vanished.parquet");
        write_new(&location, Path::new("data/vanished.parquet"), b"data").await?;
        inject_list_file_type_not_found(path);

        assert!(list_files(&location, Path::new("data")).await?.is_empty());
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn list_files_rejects_native_paths_that_alias_portable_keys() -> TestResult {
        let tmp = TempDir::new()?;
        let location = StorageLocation::local(tmp.path());
        write_new(&location, Path::new("data/a/b.parquet"), b"nested").await?;
        let alias = tmp.path().join("data").join(r"a\b.parquet");
        tokio::fs::write(&alias, b"alias").await?;

        let error = list_files(&location, Path::new("data"))
            .await
            .expect_err("native path alias must fail closed");

        assert!(matches!(error, StorageError::InvalidRelativePath { .. }));
        assert!(error.to_string().contains("data/a/b.parquet"));
        assert_eq!(tokio::fs::read(alias).await?, b"alias");
        assert_eq!(
            tokio::fs::read(tmp.path().join("data/a/b.parquet")).await?,
            b"nested"
        );
        Ok(())
    }
}
