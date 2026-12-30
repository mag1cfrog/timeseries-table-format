use std::path::{Path, PathBuf};

#[cfg(feature = "datafusion")]
use datafusion::execution::{
    object_store::{ObjectStoreRegistry, ObjectStoreUrl},
    runtime_env::RuntimeEnv,
};
#[cfg(feature = "datafusion")]
use object_store::{local::LocalFileSystem, path::Path as ObjectStorePath};

use crate::storage::{StorageError, StorageLocation, StorageResult};

/// Keep a private registration alive as long as any physical scan needs it.
/// Replacing a provider must not invalidate plans that are already running.
#[cfg(feature = "datafusion")]
#[derive(Debug)]
pub(crate) struct ScanStore {
    pub(crate) url: ObjectStoreUrl,
    pub(crate) prefix: ObjectStorePath,
    registry: Option<std::sync::Arc<dyn ObjectStoreRegistry>>,
}

#[cfg(feature = "datafusion")]
impl ScanStore {
    pub(crate) fn is_private(&self) -> bool {
        self.registry.is_some()
    }
}

#[cfg(feature = "datafusion")]
impl Drop for ScanStore {
    fn drop(&mut self) {
        if let Some(registry) = &self.registry {
            let _ = registry.deregister_store(self.url.as_ref());
        }
    }
}

/// Table root location with table-scoped semantics.
///
/// This wraps `StorageLocation` and is used when callers need to treat the
/// location as a table root (e.g. log layout and segment paths).
#[derive(Debug, Clone)]
pub struct TableLocation(StorageLocation);

impl From<TableLocation> for StorageLocation {
    fn from(t: TableLocation) -> Self {
        t.0
    }
}

impl AsRef<StorageLocation> for TableLocation {
    fn as_ref(&self) -> &StorageLocation {
        &self.0
    }
}

impl TableLocation {
    /// Creates a new `TableLocation` for a local filesystem path.
    /// See [`StorageLocation::Local`] for the existing-root durability contract.
    pub fn local(root: impl Into<PathBuf>) -> Self {
        TableLocation(StorageLocation::Local(root.into()))
    }

    /// Parse a user-facing table location into a TableLocation.
    /// Accepts local paths and, with the `s3` feature, S3 URIs.
    pub fn parse(spec: &str) -> StorageResult<Self> {
        StorageLocation::parse(spec).map(TableLocation)
    }

    /// Bind the handle to the local directory selected at create or open.
    /// Subsequent reads and writes must not follow a changed working directory
    /// or a retargeted alias. Resolve new directories before the first commit.
    pub(crate) async fn resolve_root(self, create: bool) -> StorageResult<Self> {
        use crate::storage::{OtherIoSnafu, StorageBackendError, path_or_current_dir};
        use snafu::ResultExt;

        match self.storage() {
            StorageLocation::Local(root) => {
                let path = std::path::absolute(path_or_current_dir(root))
                    .map_err(StorageBackendError::from)
                    .with_context(|_| OtherIoSnafu {
                        path: root.display().to_string(),
                    })?;
                if create {
                    super::io::ensure_local_root(&path)?;
                }
                let resolved = tokio::fs::canonicalize(path).await.map_err(|source| {
                    use snafu::IntoError;
                    let path = root.display().to_string();
                    if source.kind() == std::io::ErrorKind::NotFound {
                        super::NotFoundSnafu { path }.into_error(source.into())
                    } else {
                        OtherIoSnafu { path }.into_error(source.into())
                    }
                })?;
                Ok(Self::local(resolved))
            }
            #[cfg(feature = "s3")]
            StorageLocation::S3(_) => Ok(self),
        }
    }

    /// Return the underlying StorageLocation
    pub fn storage(&self) -> &StorageLocation {
        &self.0
    }

    #[cfg(feature = "datafusion")]
    pub(crate) fn scan_object_store(
        &self,
        runtime: &RuntimeEnv,
    ) -> datafusion::error::Result<ScanStore> {
        #[cfg(feature = "s3")]
        if let StorageLocation::S3(s3) = self.storage() {
            // Isolate clients even if two handles use different endpoints for the same bucket.
            let url = ObjectStoreUrl::parse(format!("tstable://{}", uuid::Uuid::new_v4()))?;
            runtime.register_object_store(url.as_ref(), s3.store.clone());
            return Ok(ScanStore {
                url,
                prefix: ObjectStorePath::default(),
                registry: Some(runtime.object_store_registry.clone()),
            });
        }
        let root = self
            .storage()
            .local_root()
            .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;
        let root = std::path::absolute(super::path_or_current_dir(root))?;
        if let Ok(prefix) = ObjectStorePath::from_absolute_path(&root) {
            return Ok(ScanStore {
                url: ObjectStoreUrl::local_filesystem(),
                prefix,
                registry: None,
            });
        }

        // Roots containing e.g. `..` or non-UTF-8 bytes need a store with table-relative keys.
        let root = std::fs::canonicalize(root)?;
        let id = blake3::hash(root.as_os_str().as_encoded_bytes());
        let url = ObjectStoreUrl::parse(format!("tstable://{id}"))?;
        let store = LocalFileSystem::new_with_prefix(root)?;
        runtime.register_object_store(url.as_ref(), std::sync::Arc::new(store));
        Ok(ScanStore {
            url,
            prefix: ObjectStorePath::default(),
            registry: None,
        })
    }
}

/// Normalize a portable table-relative path into its storage key and native path.
pub(crate) fn normalize_relative_storage_path(path: &Path) -> StorageResult<(String, PathBuf)> {
    let supplied = path
        .to_str()
        .ok_or_else(|| invalid_relative_storage_path(path, "path is not valid UTF-8"))?;
    let portable = supplied.replace('\\', "/");

    if portable.is_empty() {
        return Err(invalid_relative_storage_path(path, "path is empty"));
    }
    if portable.starts_with('/') {
        return Err(invalid_relative_storage_path(path, "path must be relative"));
    }

    let mut components = Vec::new();
    for component in portable
        .split('/')
        .filter(|component| !component.is_empty())
    {
        if component == "." || component == ".." {
            return Err(invalid_relative_storage_path(
                path,
                "path contains a current- or parent-directory component",
            ));
        }
        let bytes = component.as_bytes();
        if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
            return Err(invalid_relative_storage_path(
                path,
                "path contains a platform prefix",
            ));
        }
        components.push(component);
    }

    if components.is_empty() {
        return Err(invalid_relative_storage_path(path, "path is empty"));
    }
    let normalized = components.join("/");
    let mut native_path = PathBuf::new();
    for component in components {
        native_path.push(component);
    }
    Ok((normalized, native_path))
}

/// Verify that a table-relative storage key is already in canonical form.
pub(crate) fn ensure_canonical_relative_storage_path(path: &str) -> StorageResult<()> {
    let (canonical, _) = normalize_relative_storage_path(Path::new(path))?;
    if canonical != path {
        return Err(invalid_relative_storage_path(
            Path::new(path),
            format!("path is not canonical; expected {canonical:?}"),
        ));
    }
    Ok(())
}

fn invalid_relative_storage_path(path: &Path, reason: impl Into<String>) -> StorageError {
    let path = if path.as_os_str().is_empty() {
        "<empty>".to_owned()
    } else {
        path.display().to_string()
    };
    StorageError::InvalidRelativePath {
        path,
        reason: reason.into(),
        backtrace: Box::new(snafu::Backtrace::capture()),
    }
}

#[cfg(test)]
mod tests {
    use crate::storage::StorageError;

    use super::*;

    #[test]
    fn normalize_relative_storage_path_normalizes_separators_and_rejects_unsafe_components() {
        assert_eq!(
            normalize_relative_storage_path(Path::new("data/seg.parquet")).unwrap(),
            (
                "data/seg.parquet".to_string(),
                PathBuf::from("data").join("seg.parquet")
            )
        );
        assert_eq!(
            normalize_relative_storage_path(Path::new(r"data\seg.parquet")).unwrap(),
            (
                "data/seg.parquet".to_string(),
                PathBuf::from("data").join("seg.parquet")
            )
        );

        for invalid in [
            "",
            "/data/seg.parquet",
            r"C:\data\seg.parquet",
            "data/C:/seg.parquet",
            "data/C:seg.parquet",
            "data/./seg.parquet",
            "data/../seg.parquet",
        ] {
            let err = normalize_relative_storage_path(Path::new(invalid))
                .expect_err("path must be rejected");
            assert!(
                matches!(err, StorageError::InvalidRelativePath { .. }),
                "{invalid}"
            );
        }
    }

    #[test]
    fn canonical_relative_storage_path_rejects_normalizable_spellings() {
        ensure_canonical_relative_storage_path("data/seg.parquet").unwrap();

        for path in [r"data\seg.parquet", "data//seg.parquet"] {
            let error = ensure_canonical_relative_storage_path(path)
                .expect_err("non-canonical path must be rejected");
            assert!(
                matches!(error, StorageError::InvalidRelativePath { .. }),
                "{path}"
            );
            assert!(error.to_string().contains("data/seg.parquet"));
        }
    }
}

#[cfg(all(test, feature = "s3"))]
mod s3_tests;
