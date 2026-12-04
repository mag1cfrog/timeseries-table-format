//! Recoverable staging for CLI exports to a local file.
use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io,
    path::{Path, PathBuf},
};

use snafu::ResultExt;
use uuid::Uuid;

use super::{LocalSink, OutputLocation, OutputSink, OutputSinkInner};
use crate::storage::{
    OtherIoSnafu, StorageBackendError, StorageResult, create_parent_dir, join_local,
};

impl OutputLocation {
    /// Stage an export in a new sibling file. On Unix, only the exporting user
    /// can access the file. Shared writable Unix parents must protect other
    /// users' entries with the sticky bit. A retry reclaims abandoned attempts.
    pub async fn open_export_sink(&self) -> StorageResult<OutputSink> {
        let dest = join_local(&self.storage, &self.rel_path)?;
        create_parent_dir(&self.storage, &dest).await?;
        let dir = dest
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let hash = blake3::hash(dest.file_name().unwrap_or_default().as_encoded_bytes());
        let prefix = format!(".tstable-export-{hash}-");
        let (path, file) = async {
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                let parent = fs::metadata(dir)?;
                // A private file mode alone cannot protect its name from replacement.
                if parent.mode() & 0o022 != 0
                    && (parent.mode() & 0o1000 == 0 || (parent.uid() != 0 && parent.uid() != unsafe { libc::geteuid() })) {
                    return Err(io::Error::new(io::ErrorKind::PermissionDenied,
                        "shared writable export directory must be sticky and owned by the exporting user or root"));
                }
            }
            reclaim_abandoned_exports(dir, &prefix).await?;
            create_export_file(dir, &prefix)
        }
        .await
        .map_err(StorageBackendError::from)
        .with_context(|_| OtherIoSnafu {
            path: dest.display().to_string(),
        })?;
        Ok(OutputSink {
            inner: OutputSinkInner::Local(LocalSink::staged(dest, path, file)),
        })
    }
}

fn create_export_file(dir: &Path, prefix: &str) -> io::Result<(PathBuf, File)> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        // Allow recovery to inspect the file and publication to rename it.
        options.share_mode(1 | 4); // FILE_SHARE_READ | FILE_SHARE_DELETE
    }
    loop {
        let path = dir.join(format!("{prefix}{}.tmp", Uuid::new_v4()));
        let file = match options.open(&path) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            result => result?,
        };
        // A concurrent retry may have reclaimed the empty file before we locked it.
        match file.try_lock() {
            Ok(()) if path.try_exists()? => return Ok((path, file)),
            Ok(()) | Err(TryLockError::WouldBlock) => continue,
            Err(TryLockError::Error(e)) => {
                fs::remove_file(path)?;
                return Err(e);
            }
        }
    }
}

async fn reclaim_abandoned_exports(dir: &Path, prefix: &str) -> io::Result<()> {
    let mut entries = tokio::fs::read_dir(dir).await?;
    while let Some(entry) = entries.next_entry().await? {
        let name = entry.file_name();
        let attempt = name
            .to_str()
            .and_then(|n| n.strip_prefix(prefix))
            .and_then(|s| s.strip_suffix(".tmp"));
        if attempt.is_some_and(|s| {
            Uuid::parse_str(s)
                .is_ok_and(|id| id.get_version_num() == 4 && id.hyphenated().to_string() == s)
        }) {
            match reclaim_export_file(&entry.path()) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                result => result?,
            }
        }
    }
    Ok(())
}

fn reclaim_export_file(path: &Path) -> io::Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_file() {
        return Ok(());
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
        // The output parent may be shared by several accounts.
        if metadata.uid() != unsafe { libc::geteuid() } || metadata.mode() & 0o077 != 0 {
            return Ok(());
        }
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let previous = options.open(path)?;
    match previous.try_lock() {
        Ok(()) => fs::remove_file(path),
        Err(TryLockError::WouldBlock) => Ok(()),
        Err(TryLockError::Error(e)) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[cfg(unix)]
    #[tokio::test]
    async fn export_keeps_its_payload_out_of_preexisting_shared_directories()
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
        assert!(output.open_export_sink().await.is_err());
        assert_eq!(fs::read(&dest)?, b"original");
        fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o1777))?;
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
