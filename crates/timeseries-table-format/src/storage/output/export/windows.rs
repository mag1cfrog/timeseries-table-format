use std::{
    fs::File,
    io,
    os::windows::{
        fs::{MetadataExt, OpenOptionsExt},
        io::AsRawHandle,
    },
    path::Path,
};

use windows_sys::Win32::{
    Foundation::ERROR_SHARING_VIOLATION,
    Storage::FileSystem::{
        DELETE, FILE_ATTRIBUTE_REPARSE_POINT, FILE_DISPOSITION_INFO, FILE_FLAG_OPEN_REPARSE_POINT,
        FILE_READ_ATTRIBUTES, FileDispositionInfo, SetFileInformationByHandle,
    },
};

pub(super) fn reclaim(path: &Path) -> io::Result<()> {
    let file = match open_for_reclaim(path) {
        Ok(file) => file,
        Err(e) if e.raw_os_error() == Some(ERROR_SHARING_VIOLATION as i32) => return Ok(()),
        Err(e) => return Err(e),
    };
    let meta = file.metadata()?;
    if meta.is_file() && meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0 {
        delete_on_close(&file)?;
    }
    Ok(())
}

fn open_for_reclaim(path: &Path) -> io::Result<File> {
    // Exclusive sharing skips live writers and prevents the name being replaced during cleanup.
    File::options()
        .access_mode(DELETE | FILE_READ_ATTRIBUTES)
        .share_mode(0)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)
}

fn delete_on_close(file: &File) -> io::Result<()> {
    let disposition = FILE_DISPOSITION_INFO { DeleteFile: true };
    // SAFETY: file owns the handle and disposition matches the information class and buffer size.
    let ok = unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FileDispositionInfo,
            (&raw const disposition).cast(),
            size_of::<FILE_DISPOSITION_INFO>() as u32,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn staging_cannot_be_replaced_while_cleanup_holds_it() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("attempt.tmp");
        let moved = dir.path().join("moved.tmp");
        fs::write(&path, b"old export")?;
        let file = open_for_reclaim(&path)?;
        let result = fs::rename(&path, &moved);
        assert_eq!(
            result.err().and_then(|e| e.raw_os_error()),
            Some(ERROR_SHARING_VIOLATION as i32)
        );
        delete_on_close(&file)?;
        drop(file);
        assert!(!path.try_exists()?);
        assert!(!moved.try_exists()?);
        Ok(())
    }

    #[test]
    fn retry_preserves_an_open_writer_and_removes_its_abandoned_file() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("attempt.tmp");
        let writer = File::create(&path)?;
        reclaim(&path)?;
        assert!(path.try_exists()?);
        drop(writer);
        reclaim(&path)?;
        assert!(!path.try_exists()?);
        Ok(())
    }
}
