//! Recoverable staging for CLI exports to a local file.
#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;
#[cfg(unix)]
use unix::ExportDirectory;

#[cfg(not(unix))]
use std::ffi::OsStr;
use std::{
    fs::{File, TryLockError},
    io::{self, ErrorKind},
    path::Path,
};

use snafu::ResultExt;
use uuid::Uuid;

use super::{LocalFinish, LocalSink, OutputLocation, OutputSink, OutputSinkInner};
use crate::storage::{
    OtherIoSnafu, StorageBackendError, StorageResult, normalize_relative_storage_path,
};

impl OutputLocation {
    /// Stage a private sibling of the destination and reclaim abandoned attempts.
    /// Cleanup requires directory listing access and skips attempts the caller cannot lock or remove.
    pub async fn open_export_sink(&self) -> StorageResult<OutputSink> {
        // OutputLocation can be constructed directly. An export must never
        // finish in an S3 writer's temporary staging directory.
        let root = self.storage.local_root()?;
        let dest = root.join(normalize_relative_storage_path(&self.rel_path)?.1);
        #[cfg(not(unix))]
        crate::storage::create_parent_dir(&self.storage, &dest).await?;
        let sink = open_export(&dest)
            .await
            .map_err(StorageBackendError::from)
            .with_context(|_| OtherIoSnafu {
                path: dest.display().to_string(),
            })?;
        Ok(OutputSink {
            inner: OutputSinkInner::Local(sink),
        })
    }
}

async fn open_export(dest: &Path) -> io::Result<LocalSink> {
    let name = dest
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing export filename"))?;
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let prefix = format!(".tstable-export-{}-", blake3::hash(name.as_encoded_bytes()));
    let parent = parent.to_owned();
    let (dir, prefix) = tokio::task::spawn_blocking(move || {
        let dir = ExportDirectory::open(&parent)?;
        dir.visit_names(|entry| {
            let attempt = entry
                .to_str()
                .and_then(|n| n.strip_prefix(&prefix))
                .and_then(|s| s.strip_suffix(".tmp"));
            if attempt.is_some_and(|s| {
                Uuid::parse_str(s)
                    .is_ok_and(|id| id.get_version_num() == 4 && id.hyphenated().to_string() == s)
            }) {
                match dir.reclaim(entry) {
                    Err(e)
                        if matches!(
                            e.kind(),
                            ErrorKind::NotFound | ErrorKind::PermissionDenied
                        ) => {}
                    result => result?,
                }
            }
            Ok(())
        })?;
        Ok::<_, io::Error>((dir, prefix))
    })
    .await
    .map_err(io::Error::other)??;
    loop {
        let attempt = format!("{prefix}{}.tmp", Uuid::new_v4());
        let file = match dir.create(attempt.as_ref()) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            result => result?,
        };
        // A concurrent retry may reclaim the empty file before we acquire its lock.
        match file.try_lock() {
            Ok(()) if dir.still_names(attempt.as_ref(), &file)? => {
                return Ok(LocalSink {
                    path: dest.to_owned(),
                    writer: io::BufWriter::new(file),
                    finish: LocalFinish::Export(StagedExport {
                        dir,
                        attempt: Some(attempt),
                    }),
                });
            }
            Ok(()) | Err(TryLockError::WouldBlock) => continue,
            Err(TryLockError::Error(e)) => {
                if dir.still_names(attempt.as_ref(), &file)? {
                    dir.remove(attempt.as_ref())?;
                }
                return Err(e);
            }
        }
    }
}

pub(super) struct StagedExport {
    dir: ExportDirectory,
    attempt: Option<String>,
}

impl StagedExport {
    pub(super) fn publish(&mut self, destination: &Path, file: &File) -> io::Result<()> {
        let name = destination
            .file_name()
            .ok_or_else(|| io::Error::other("missing export filename"))?;
        let attempt = self
            .attempt
            .as_deref()
            .ok_or_else(|| io::Error::other("export already published"))?;
        if !self.dir.still_names(attempt.as_ref(), file)? {
            return Err(io::Error::other(
                "export staging file was moved or replaced",
            ));
        }
        self.dir.rename(attempt.as_ref(), name)?;
        self.attempt = None;
        self.dir.sync()
    }

    pub(super) fn discard(&self, file: &File) {
        if let Some(name) = &self.attempt
            && self.dir.still_names(name.as_ref(), file).unwrap_or(false)
        {
            let _ = self.dir.remove(name.as_ref());
        }
    }
}

#[cfg(not(unix))]
struct ExportDirectory(std::path::PathBuf);

#[cfg(not(unix))]
impl ExportDirectory {
    fn open(path: &Path) -> io::Result<Self> {
        Ok(Self(path.to_owned()))
    }
    fn visit_names(&self, mut visit: impl FnMut(&OsStr) -> io::Result<()>) -> io::Result<()> {
        let entries = match std::fs::read_dir(&self.0) {
            Ok(entries) => entries,
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => return Ok(()),
            Err(e) => return Err(e),
        };
        for entry in entries {
            visit(&entry?.file_name())?;
        }
        Ok(())
    }
    fn create(&self, name: &OsStr) -> io::Result<File> {
        let mut options = File::options();
        options.read(true).write(true).create_new(true);
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            options.share_mode(1 | 4); // FILE_SHARE_READ | FILE_SHARE_DELETE
        }
        options.open(self.0.join(name))
    }
    fn still_names(&self, name: &OsStr, _file: &File) -> io::Result<bool> {
        self.0.join(name).try_exists()
    }
    #[cfg(windows)]
    fn reclaim(&self, name: &OsStr) -> io::Result<()> {
        windows::reclaim(&self.0.join(name))
    }
    #[cfg(not(windows))]
    fn reclaim(&self, name: &OsStr) -> io::Result<()> {
        let path = self.0.join(name);
        if !std::fs::symlink_metadata(&path)?.is_file() {
            return Ok(());
        }
        let file = File::open(path)?;
        match file.try_lock() {
            Ok(()) => self.remove(name),
            Err(TryLockError::WouldBlock) => Ok(()),
            Err(TryLockError::Error(e)) => Err(e),
        }
    }
    fn remove(&self, name: &OsStr) -> io::Result<()> {
        std::fs::remove_file(self.0.join(name))
    }
    fn rename(&self, from: &OsStr, to: &OsStr) -> io::Result<()> {
        std::fs::rename(self.0.join(from), self.0.join(to))
    }
    fn sync(&self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, io::Write};

    #[cfg(unix)]
    #[tokio::test]
    async fn export_uses_private_staging_in_a_shared_directory()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir()?;
        let dest = temp.path().join("report.csv");
        fs::write(&dest, b"original")?;
        let shared = temp
            .path()
            .join(format!(".tstable-export-{}", blake3::hash(b"report.csv")));
        fs::create_dir(&shared)?;
        fs::set_permissions(&shared, fs::Permissions::from_mode(0o777))?;
        fs::write(shared.join("keep"), b"unrelated")?;
        let output = OutputLocation::parse(&dest.to_string_lossy())?;
        fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o777))?;
        let mut sink = output.open_export_sink().await?;
        sink.write_all(b"result")?;
        assert_eq!(fs::read_dir(&shared)?.count(), 1);
        let staging = fs::read_dir(temp.path())?
            .collect::<io::Result<Vec<_>>>()?
            .into_iter()
            .find(|e| e.path() != dest && e.path() != shared)
            .ok_or("missing private staging file")?;
        assert_eq!(staging.metadata()?.permissions().mode() & 0o077, 0);
        assert_eq!(fs::read(&dest)?, b"original");
        sink.finish().await?;
        assert_eq!(fs::read(&dest)?, b"result");
        assert_eq!(fs::read(shared.join("keep"))?, b"unrelated");
        assert_eq!(fs::read_dir(temp.path())?.count(), 2);
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn export_uses_the_opened_directory_through_publication_and_cleanup()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir()?;
        let parent = temp.path().join("parent");
        let dir = parent.join("out");
        fs::create_dir_all(&dir)?;
        let link = temp.path().join("alias");
        std::os::unix::fs::symlink("parent", &link)?;
        let location = OutputLocation::parse(&link.join("out/new/report").to_string_lossy())?;
        fs::set_permissions(&parent, fs::Permissions::from_mode(0o777))?;
        let mut publish = location.open_export_sink().await?;
        publish.write_all(b"published")?;
        let cancel = location.open_export_sink().await?;
        let moved = temp.path().join("moved");
        let dir = dir.join("new");
        fs::rename(&dir, &moved)?;
        fs::create_dir(&dir)?;
        fs::write(dir.join("report"), b"unrelated")?;
        drop(cancel);
        publish.finish().await?;
        assert_eq!(fs::read(dir.join("report"))?, b"unrelated");
        assert_eq!(fs::read(moved.join("report"))?, b"published");
        assert_eq!(fs::read_dir(&moved)?.count(), 1);
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn export_leaves_a_replaced_staging_file_alone() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp = tempfile::tempdir()?;
        let dest = temp.path().join("report.csv");
        let location = OutputLocation::parse(&dest.to_string_lossy())?;
        fs::write(&dest, b"previous")?;
        let mut sink = location.open_export_sink().await?;
        sink.write_all(b"new")?;
        let staging = fs::read_dir(temp.path())?
            .collect::<io::Result<Vec<_>>>()?
            .into_iter()
            .find(|e| e.path() != dest)
            .ok_or("missing staging file")?
            .path();
        fs::remove_file(&staging)?;
        fs::write(&staging, b"unrelated")?;
        assert!(sink.finish().await.is_err());
        assert_eq!(fs::read(dest)?, b"previous");
        assert_eq!(fs::read(staging)?, b"unrelated");
        Ok(())
    }

    #[tokio::test]
    async fn overlapping_exports_keep_live_staging_files() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("report.csv");
        let output = OutputLocation::parse(&path.to_string_lossy())?;
        let mut first = output.open_export_sink().await?;
        first.write_all(b"first")?;
        let mut second = output.open_export_sink().await?;
        second.write_all(b"second")?;
        second.finish().await?;
        assert_eq!(fs::read(&path)?, b"second");
        first.finish().await?;
        assert_eq!(fs::read(path)?, b"first");
        assert_eq!(fs::read_dir(temp.path())?.count(), 1);
        Ok(())
    }
}
