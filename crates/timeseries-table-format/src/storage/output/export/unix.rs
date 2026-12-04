//! Resolve the export directory once. All subsequent names are relative to its descriptor.
use std::{
    ffi::OsStr,
    fs::{File, TryLockError},
    io,
    os::unix::{ffi::OsStrExt, fs::MetadataExt},
    path::{Component, Path},
};

use rustix::{
    fs::{self, AtFlags, FileType, Mode, OFlags},
    io::Errno,
};

pub(super) struct ExportDirectory(File);

impl ExportDirectory {
    pub(super) fn open(path: &Path) -> io::Result<Self> {
        let start = if path.is_absolute() { "/" } else { "." };
        let dir = resolve_directory(File::open(start)?, path, &mut 40, true)?;
        Ok(Self(read_directory(&dir)?))
    }

    pub(super) fn visit_names(
        &self,
        mut visit: impl FnMut(&OsStr) -> io::Result<()>,
    ) -> io::Result<()> {
        for entry in fs::Dir::read_from(&self.0)? {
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
        let flags = OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let file = File::from(fs::openat(&self.0, name, flags, Mode::empty())?);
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
        self.0.sync_all()
    }
}

fn read_directory(dir: &File) -> io::Result<File> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
    Ok(fs::openat(dir, ".", flags, Mode::empty())?.into())
}

fn validate_directory(dir: &File) -> io::Result<()> {
    let meta = dir.metadata()?;
    if !trusted_owner(meta.uid()) || (meta.mode() & 0o022 != 0 && meta.mode() & 0o1000 == 0) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "export directories must belong to you or root and require the sticky bit when shared writable",
        ));
    }
    Ok(())
}

fn trusted_owner(uid: u32) -> bool {
    uid == 0 || uid == unsafe { libc::geteuid() }
}

fn resolve_directory(
    mut dir: File,
    path: &Path,
    remaining_links: &mut usize,
    create_missing: bool,
) -> io::Result<File> {
    validate_directory(&dir)?;
    for component in path.components() {
        let name = match component {
            Component::RootDir | Component::CurDir => continue,
            Component::ParentDir => OsStr::new(".."),
            Component::Normal(name) => name,
            Component::Prefix(_) => return Err(Errno::INVAL.into()),
        };
        #[cfg(any(target_os = "linux", target_os = "android"))]
        let access = OFlags::PATH; // Ancestors need search permission only.
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        let access = OFlags::RDONLY;
        let flags = access | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let next = match fs::openat(&dir, name, flags, Mode::empty()) {
            Err(Errno::NOENT) if create_missing => {
                match fs::mkdirat(&dir, name, Mode::from_raw_mode(0o777)) {
                    Ok(()) => {
                        read_directory(&dir)?.sync_all()?;
                    }
                    Err(Errno::EXIST) => (),
                    Err(e) => return Err(e.into()),
                }
                fs::openat(&dir, name, flags, Mode::empty())
            }
            result => result,
        };
        dir = match next {
            Ok(fd) => fd.into(),
            Err(e @ (Errno::NOTDIR | Errno::LOOP)) => {
                let stat = fs::statat(&dir, name, AtFlags::SYMLINK_NOFOLLOW)?;
                if FileType::from_raw_mode(stat.st_mode) != FileType::Symlink {
                    return Err(e.into());
                }
                if !trusted_owner(stat.st_uid) {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "untrusted symlink in export path",
                    ));
                }
                *remaining_links = remaining_links.checked_sub(1).ok_or(Errno::LOOP)?;
                let target = fs::readlinkat(&dir, name, Vec::new())?;
                let path = Path::new(OsStr::from_bytes(target.to_bytes()));
                let start = if path.is_absolute() {
                    File::open("/")?
                } else {
                    dir
                };
                resolve_directory(start, path, remaining_links, false)?
            }
            Err(e) => return Err(e.into()),
        };
        validate_directory(&dir)?;
    }
    Ok(dir)
}
