//! Access tables through the S3 API. Keep the bucket and prefix in
//! the client so every consumer, including DataFusion, uses table-relative keys.

use std::{fmt, io, ops::Range, path::Path, sync::Arc};

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, future::BoxFuture, stream};
use object_store::{
    GetOptions, GetRange, ObjectStore, ObjectStoreExt, aws::AmazonS3Builder, path::Path as Key,
    prefix::PrefixStore,
};
use parquet::{
    arrow::{arrow_reader::ArrowReaderOptions, async_reader::AsyncFileReader},
    errors::{ParquetError, Result as ParquetResult},
    file::metadata::{ParquetMetaData, ParquetMetaDataReader},
};
use snafu::IntoError;
use tokio::io::{AsyncSeekExt, AsyncWriteExt};

use super::{
    NotFoundSnafu, OtherIoSnafu, StorageBackendError, StorageError, StorageResult,
    ensure_canonical_relative_storage_path, normalize_relative_storage_path,
};

mod publication;
pub(crate) use publication::Publication;

/// S3 location parsed by [super::StorageLocation::parse].
#[derive(Clone)]
pub struct S3Location {
    pub(super) uri: String,
    pub(super) state: Arc<publication::State>,
    pub(super) store: Arc<dyn ObjectStore>,
}

impl fmt::Debug for S3Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.uri)
    }
}

fn remote_error(path: &str, error: object_store::Error) -> StorageError {
    // object_store's conversion retains the client error and maps missing keys
    // to NotFound without growing every public error that embeds StorageError.
    let error = io::Error::from(error);
    if error.kind() == io::ErrorKind::NotFound {
        NotFoundSnafu { path }.into_error(error.into())
    } else {
        io_error(path, error)
    }
}

fn io_error(path: &str, error: io::Error) -> StorageError {
    OtherIoSnafu { path }.into_error(error.into())
}

fn key(path: &Path) -> StorageResult<Key> {
    let (canonical, _) = normalize_relative_storage_path(path)?;
    Key::parse(&canonical).map_err(|e| remote_error(&canonical, e.into()))
}

impl S3Location {
    pub(super) fn parse(root: &str) -> StorageResult<Self> {
        let (bucket, prefix) = root.split_once('/').unwrap_or((root, ""));
        let prefix = prefix.strip_suffix('/').unwrap_or(prefix);
        if !(3..=63).contains(&bucket.len())
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'-')
            || bucket.starts_with(['.', '-'])
            || bucket.ends_with(['.', '-'])
            || bucket.contains("..")
            || root.contains(['?', '#', '%'])
            || root.contains("//")
        {
            return Err(io_error(
                "s3://",
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "expected s3://bucket or s3://bucket/prefix",
                ),
            ));
        }
        if !prefix.is_empty() {
            ensure_canonical_relative_storage_path(prefix)?;
        }
        let prefix = Key::parse(prefix).map_err(|e| remote_error("s3://", e.into()))?;
        let uri = format!("s3://{}", root.trim_end_matches('/'));
        let store = AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .build()
            .map_err(|e| remote_error(&uri, e))?;
        Ok(Self {
            uri,
            state: Arc::default(),
            store: Arc::new(PrefixStore::new(store, prefix)),
        })
    }

    pub(super) fn staging_root(&self) -> StorageResult<&Path> {
        self.ensure_writable()?;
        if let Some(dir) = self.state.scratch.get() {
            // A temp cleaner may remove the directory between writes. Never
            // recreate it with the process umask or follow a replacement link.
            let metadata = dir
                .path()
                .symlink_metadata()
                .map_err(|e| io_error(&self.uri, e))?;
            if !metadata.is_dir() {
                return Err(io_error(
                    &self.uri,
                    io::Error::other("S3 staging directory was replaced"),
                ));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if metadata.permissions().mode() & 0o077 != 0 {
                    return Err(io_error(
                        &self.uri,
                        io::Error::other("S3 staging directory is not private"),
                    ));
                }
            }
            return Ok(dir.path());
        }
        // Staged data and sidecars may contain plaintext in a shared temp directory.
        let builder = &mut tempfile::Builder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            builder.permissions(std::fs::Permissions::from_mode(0o700));
        }
        let dir = builder.tempdir().map_err(|e| io_error(&self.uri, e))?;
        // A concurrent initializer can win. Dropping our unused directory is safe.
        Ok(self.state.scratch.get_or_init(|| dir).path())
    }

    // Cloned locations share staging. Once CURRENT is visible, the writer may
    // unlink its copy at any time. Open it directly and read through that handle,
    // or let the caller use the published object if cleanup won the race.
    pub(super) async fn read_staged<T: Send + 'static>(
        &self,
        path: &Path,
        read: impl FnOnce(std::fs::File) -> io::Result<T> + Send + 'static,
    ) -> StorageResult<Option<T>> {
        if self.state.scratch.get().is_none() {
            return Ok(None);
        }
        let (name, native) = normalize_relative_storage_path(path)?;
        let local = self.staging_root()?.join(native);
        tokio::task::spawn_blocking(move || match super::io::open_local_regular_file(&local) {
            Ok(file) => read(file).map(Some),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        })
        .await
        .map_err(io::Error::other)
        .and_then(|result| result)
        .map_err(|e| io_error(&name, e))
    }

    pub(super) fn read_only(&self) -> StorageError {
        OtherIoSnafu { path: &self.uri }.into_error(StorageBackendError::ReadOnly)
    }

    pub(super) async fn metadata(&self, path: &Path) -> StorageResult<super::StorageFileMetadata> {
        let key = key(path)?;
        let m = self
            .store
            .head(&key)
            .await
            .map_err(|e| remote_error(key.as_ref(), e))?;
        Ok(super::StorageFileMetadata {
            path: key.to_string(),
            size_bytes: m.size,
            e_tag: m.e_tag,
            modified_at: m.last_modified.into(),
        })
    }

    pub(super) async fn list(&self, path: &Path) -> StorageResult<Vec<super::StorageFileMetadata>> {
        let prefix = key(path)?;
        let mut objects = self.store.list(Some(&prefix));
        let mut files = Vec::new();
        while let Some(m) = objects
            .try_next()
            .await
            .map_err(|e| remote_error(prefix.as_ref(), e))?
        {
            let path = m.location.to_string();
            ensure_canonical_relative_storage_path(&path)?;
            files.push(super::StorageFileMetadata {
                path,
                size_bytes: m.size,
                e_tag: m.e_tag,
                modified_at: m.last_modified.into(),
            });
        }
        Ok(files)
    }

    // One DeleteObjects request per batch. A request failure can yield
    // a single error instead of one result per key.
    pub(crate) const DELETE_BATCH_SIZE: usize = 1_000;

    /// Only vacuum may remove objects, after fencing competing publishers.
    pub(crate) async fn delete_vacuum_batch(
        &self,
        paths: &[&str],
    ) -> StorageResult<Vec<StorageResult<()>>> {
        debug_assert!(!paths.is_empty() && paths.len() <= Self::DELETE_BATCH_SIZE);
        let keys = paths
            .iter()
            .map(|path| key(Path::new(path)))
            .collect::<StorageResult<Vec<_>>>()?;
        let input = stream::iter(keys.into_iter().map(Ok)).boxed();
        let results = self.store.delete_stream(input).collect::<Vec<_>>().await;
        // delete_stream preserves input order. Never assign a request-level
        // error to one key and treat the remaining keys as deleted.
        if results.len() != paths.len() {
            return Err(match results.into_iter().find_map(Result::err) {
                Some(error) => remote_error(&self.uri, error),
                None => io_error(&self.uri, io::Error::other("incomplete S3 delete response")),
            });
        }
        Ok(paths
            .iter()
            .zip(results)
            .map(|(&path, result)| match result {
                Ok(deleted) if deleted.as_ref() == path => Ok(()),
                Ok(_) => Err(io_error(
                    path,
                    io::Error::other("unexpected key in S3 delete response"),
                )),
                Err(error) => Err(remote_error(path, error)),
            })
            .collect())
    }

    pub(super) async fn size(&self, path: &Path) -> StorageResult<u64> {
        let key = key(path)?;
        self.store
            .head(&key)
            .await
            .map(|m| m.size)
            .map_err(|e| remote_error(key.as_ref(), e))
    }

    pub(super) async fn read(&self, path: &Path, limit: u64) -> StorageResult<Vec<u8>> {
        let key = key(path)?;
        let options = GetOptions {
            range: (limit < u64::MAX).then_some(GetRange::Bounded(0..limit)),
            ..Default::default()
        };
        let result = self
            .store
            .get_opts(&key, options)
            .await
            .map_err(|e| remote_error(key.as_ref(), e))?;
        result
            .bytes()
            .await
            .map(|bytes| bytes.to_vec())
            .map_err(|e| remote_error(key.as_ref(), e))
    }

    // Checkpoint decoding uses blocking, seekable reads. Stream the snapshot
    // into an anonymous file so its size does not dictate peak memory.
    pub(super) async fn seekable_file(&self, path: &Path) -> StorageResult<std::fs::File> {
        let key = key(path)?;
        let remote = |e| remote_error(key.as_ref(), e);
        let local = |e| io_error(key.as_ref(), e);
        let mut stream = self.store.get(&key).await.map_err(remote)?.into_stream();
        let mut file = tokio::fs::File::from_std(tempfile::tempfile().map_err(local)?);
        while let Some(chunk) = stream.try_next().await.map_err(remote)? {
            file.write_all(&chunk).await.map_err(local)?;
        }
        file.flush().await.map_err(local)?;
        file.rewind().await.map_err(local)?;
        Ok(file.into_std().await)
    }

    pub(super) async fn parquet_reader(
        &self,
        path: &Path,
    ) -> StorageResult<Box<dyn AsyncFileReader>> {
        Ok(Box::new(RangeReader {
            store: self.store.clone(),
            key: key(path)?,
            size: self.size(path).await?,
        }))
    }
}

struct RangeReader {
    store: Arc<dyn ObjectStore>,
    key: Key,
    size: u64,
}

impl AsyncFileReader for RangeReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        Box::pin(async move {
            self.store
                .get_range(&self.key, range)
                .await
                .map_err(|e| ParquetError::External(Box::new(e)))
        })
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        Box::pin(async move {
            self.store
                .get_ranges(&self.key, &ranges)
                .await
                .map_err(|e| ParquetError::External(Box::new(e)))
        })
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        Box::pin(async move {
            let size = self.size;
            let meta = ParquetMetaDataReader::new()
                .with_arrow_reader_options(options)
                .load_and_finish(self, size)
                .await?;
            Ok(Arc::new(meta))
        })
    }
}
