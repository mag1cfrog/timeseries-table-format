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

pub(super) struct ExportDirectory(PathBuf);

impl Drop for ExportDirectory {
    fn drop(&mut self) {
        // A concurrent export may still own a file in this directory.
        let _ = fs::remove_dir(&self.0);
    }
}

impl OutputLocation {
    /// Stage a CLI export beside its destination. A retry removes abandoned
    /// attempts for the same destination and skips files locked by live writers.
    /// The reserved `.tstable-export-<hash>` directory is removed when empty.
    pub async fn open_export_sink(&self) -> StorageResult<OutputSink> {
        let dest = join_local(&self.storage, &self.rel_path)?;
        let hash = blake3::hash(
            self.rel_path
                .file_name()
                .unwrap_or_default()
                .as_encoded_bytes(),
        );
        let dir = dest.with_file_name(format!(".tstable-export-{hash}"));
        // Removing an empty directory can race another writer entering it.
        loop {
            create_parent_dir(&self.storage, &dest).await?;
            match open_attempt(&dir) {
                Ok((directory, path, file)) => {
                    return Ok(OutputSink {
                        inner: OutputSinkInner::Local(LocalSink::staged(dest, path, file)),
                        _export_directory: Some(directory),
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(StorageBackendError::from(error)).context(OtherIoSnafu {
                        path: dir.display().to_string(),
                    });
                }
            }
        }
    }
}

fn open_attempt(dir: &Path) -> io::Result<(ExportDirectory, PathBuf, File)> {
    match fs::create_dir(dir) {
        Ok(()) => {}
        Err(e)
            if e.kind() == io::ErrorKind::AlreadyExists && fs::symlink_metadata(dir)?.is_dir() => {}
        Err(e) => return Err(e),
    }
    let directory = ExportDirectory(dir.to_owned());
    reclaim_abandoned_exports(dir)?;
    loop {
        let path = dir.join(Uuid::new_v4().to_string());
        let file = match File::create_new(&path) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            result => result?,
        };
        // A concurrent retry may have reclaimed the empty file before we locked it.
        match file.try_lock() {
            Ok(()) if path.try_exists()? => return Ok((directory, path, file)),
            Ok(()) | Err(TryLockError::WouldBlock) => continue,
            Err(TryLockError::Error(e)) => {
                fs::remove_file(path)?;
                return Err(e);
            }
        }
    }
}

fn reclaim_abandoned_exports(dir: &Path) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if !name
            .to_str()
            .is_some_and(|s| Uuid::parse_str(s).is_ok_and(|id| id.hyphenated().to_string() == s))
            || !entry.file_type()?.is_file()
        {
            continue;
        }
        let path = entry.path();
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        let previous = options.open(&path)?;
        match previous.try_lock() {
            Ok(()) => fs::remove_file(path)?,
            Err(TryLockError::WouldBlock) => {}
            Err(TryLockError::Error(e)) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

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
