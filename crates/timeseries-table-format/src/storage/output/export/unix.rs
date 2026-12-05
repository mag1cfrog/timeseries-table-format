//! Resolve the export directory once. All subsequent names are relative to its descriptor.
use std::{
    ffi::OsStr,
    fs::{File, TryLockError},
    io,
    os::unix::ffi::OsStrExt,
    path::{Component, Path},
};

use rustix::{
    fs::{self, AtFlags, FileType, Mode, OFlags},
    io::Errno,
};

pub(super) struct ExportDirectory(File);

impl ExportDirectory {
    pub(super) fn open(path: &Path) -> io::Result<Self> {
        let flags = OFlags::DIRECTORY | OFlags::CLOEXEC;
        // Use search-only directory handles where supported.
        #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
        let flags = flags | OFlags::PATH;
        #[cfg(any(
            target_vendor = "apple",
            target_os = "netbsd",
            target_os = "solaris",
            target_os = "illumos",
            target_os = "aix"
        ))]
        let flags = flags | OFlags::from_bits_retain(libc::O_SEARCH as _);
        let start = if path.is_absolute() { "/" } else { "." };
        let mut dir = Self(fs::open(start, flags, Mode::empty())?.into());
        for component in path.components() {
            let name = match component {
                Component::RootDir | Component::CurDir => continue,
                Component::ParentDir => OsStr::new(".."),
                Component::Normal(name) => name,
                Component::Prefix(_) => return Err(Errno::INVAL.into()),
            };
            let next = match fs::openat(&dir.0, name, flags, Mode::empty()) {
                Err(Errno::NOENT) => {
                    match fs::mkdirat(&dir.0, name, Mode::from_raw_mode(0o777)) {
                        Ok(()) => dir.sync()?,
                        Err(Errno::EXIST) => (),
                        Err(e) => return Err(e.into()),
                    }
                    fs::openat(&dir.0, name, flags, Mode::empty())?
                }
                result => result?,
            };
            dir = Self(next.into());
        }
        Ok(dir)
    }

    fn open_for_read(&self) -> io::Result<Option<File>> {
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
        match fs::openat(&self.0, ".", flags, Mode::empty()) {
            Ok(fd) => Ok(Some(fd.into())),
            // Listing old attempts and syncing the directory need read permission.
            Err(Errno::ACCESS) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub(super) fn visit_names(
        &self,
        mut visit: impl FnMut(&OsStr) -> io::Result<()>,
    ) -> io::Result<()> {
        let Some(dir) = self.open_for_read()? else {
            return Ok(());
        };
        for entry in fs::Dir::new(dir)? {
            visit(OsStr::from_bytes(entry?.file_name().to_bytes()))?;
        }
        Ok(())
    }

    pub(super) fn create(&self, name: &OsStr) -> io::Result<File> {
        let flags = OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC;
        Ok(fs::openat(&self.0, name, flags, Mode::RUSR | Mode::WUSR)?.into())
    }

    pub(super) fn still_names(&self, name: &OsStr, file: &File) -> io::Result<bool> {
        match fs::statat(&self.0, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => {
                let meta = fs::fstat(file)?;
                Ok(stat.st_ino == meta.st_ino && stat.st_dev == meta.st_dev)
            }
            Err(Errno::NOENT) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    pub(super) fn reclaim(&self, name: &OsStr) -> io::Result<()> {
        let stat = fs::statat(&self.0, name, AtFlags::SYMLINK_NOFOLLOW)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile
            || stat.st_uid != unsafe { libc::geteuid() }
            || stat.st_mode & 0o077 != 0
        {
            return Ok(());
        }
        let flags = OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let open = |access| fs::openat(&self.0, name, flags | access, Mode::empty());
        // The original writer's umask may have left only one access mode available.
        let file = File::from(match open(OFlags::WRONLY) {
            Err(Errno::ACCESS | Errno::PERM) => open(OFlags::RDONLY)?,
            result => result?,
        });
        let meta = fs::fstat(&file)?;
        if meta.st_ino != stat.st_ino || meta.st_dev != stat.st_dev {
            return Ok(());
        }
        match file.try_lock() {
            Ok(()) if self.still_names(name, &file)? => self.remove(name),
            Ok(()) | Err(TryLockError::WouldBlock) => Ok(()),
            Err(TryLockError::Error(e)) => Err(e),
        }
    }

    pub(super) fn remove(&self, name: &OsStr) -> io::Result<()> {
        Ok(fs::unlinkat(&self.0, name, AtFlags::empty())?)
    }

    pub(super) fn rename(&self, from: &OsStr, to: &OsStr) -> io::Result<()> {
        Ok(fs::renameat(&self.0, from, &self.0, to)?)
    }

    pub(super) fn sync(&self) -> io::Result<()> {
        if let Some(dir) = self.open_for_read()? {
            dir.sync_all()?;
        }
        Ok(())
    }
}
