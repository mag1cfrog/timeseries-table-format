//! S3 has one linearization point, the conditional PUT of CURRENT. Each writer
//! owns distinct immutable objects. Only the chain reachable from CURRENT is
//! committed, even when a writer dies or a PUT response is lost.

use std::{
    collections::{BTreeMap, HashMap},
    io,
    path::Path,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};

use bytes::Bytes;
use object_store::{ObjectStoreExt, PutMode, UpdateVersion, path::Path as Key};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{S3Location, io_error, key, remote_error};
use crate::storage::{StorageError, StorageResult, layout};

#[derive(Default)]
pub(in crate::storage) struct State {
    pub(super) scratch: OnceLock<tempfile::TempDir>,
    legacy: AtomicBool,
    // Only cache identities reached from a committed root, never proposed commits.
    versions: Mutex<BTreeMap<u64, Uuid>>,
    // An append can rebase its own staged Parquet file after a version conflict.
    retry: Mutex<HashMap<String, u64>>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Head {
    format: u32,
    version: u64,
    commit: Uuid,
    oldest: u64,
    epoch: u64,
}

#[derive(Deserialize)]
struct Link {
    version: u64,
    base_version: u64,
    parent: Option<Uuid>,
}

pub(crate) enum Publication {
    Committed,
    Conflict(u64),
    Uncertain { path: String, source: StorageError },
}

fn invalid(
    path: &str,
    reason: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> StorageError {
    io_error(path, io::Error::new(io::ErrorKind::InvalidData, reason))
}

fn commit_key(version: u64, id: Uuid) -> Key {
    Key::from(format!(
        "{}/commits/{version:010}-{id}.json",
        layout::LOG_DIR_NAME
    ))
}

// S3 accepts up to 10,000 parts of at most 5 GiB each. Size the upload
// before reserving a key so even very large segments fit in one upload.
fn upload_part_size(size: u64) -> Option<usize> {
    let bytes = size.div_ceil(10_000).max(8 * 1024 * 1024);
    (bytes <= 5 * 1024 * 1024 * 1024 && bytes <= isize::MAX as u64).then_some(bytes as usize)
}

fn rejected(error: &object_store::Error) -> bool {
    matches!(
        error,
        object_store::Error::Precondition { .. } | object_store::Error::AlreadyExists { .. }
    )
}

impl S3Location {
    pub(crate) fn ensure_writable(&self) -> StorageResult<()> {
        if self.state.legacy.load(Ordering::Acquire) {
            return Err(self.read_only());
        }
        Ok(())
    }

    // Read the bytes and the validator from the SAME response. A separate HEAD
    // could pair an old snapshot with a newer writer's ETag.
    async fn pointer(&self, path: &Key) -> StorageResult<Option<(Bytes, UpdateVersion)>> {
        let result = match self.store.get(path).await {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(remote_error(path.as_ref(), e)),
        };
        if result.meta.size > 4096 {
            return Err(invalid(path.as_ref(), "oversized S3 pointer"));
        }
        let version = UpdateVersion {
            e_tag: result.meta.e_tag.clone(),
            version: result.meta.version.clone(),
        };
        let bytes = result
            .bytes()
            .await
            .map_err(|e| remote_error(path.as_ref(), e))?;
        Ok(Some((bytes, version)))
    }

    async fn current(&self) -> StorageResult<Option<(Head, UpdateVersion)>> {
        let path = key(&layout::current_rel_path())?;
        let Some((bytes, tag)) = self.pointer(&path).await? else {
            return Ok(None);
        };
        if let Ok(text) = std::str::from_utf8(&bytes)
            && let Ok(version) = text.trim().parse::<u64>()
        {
            // A byte-for-byte copy of a local table uses numbered log keys.
            self.state.legacy.store(true, Ordering::Release);
            return Ok(Some((
                Head {
                    format: 0,
                    version,
                    commit: Uuid::nil(),
                    oldest: 1,
                    epoch: 0,
                },
                tag,
            )));
        }
        let head: Head = serde_json::from_slice(&bytes).map_err(|e| invalid(path.as_ref(), e))?;
        if head.format != 1 || !(1..=head.version).contains(&head.oldest) || head.commit.is_nil() {
            return Err(invalid(path.as_ref(), "invalid S3 CURRENT"));
        }
        self.remember(head.version, head.commit)?;
        Ok(Some((head, tag)))
    }

    fn remember(&self, version: u64, id: Uuid) -> StorageResult<()> {
        let mut versions = self
            .state
            .versions
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if *versions.entry(version).or_insert(id) != id {
            return Err(invalid(&self.uri, "S3 log history was replaced"));
        }
        Ok(())
    }

    pub(crate) async fn current_version(&self) -> StorageResult<u64> {
        Ok(self.current().await?.map_or(0, |(h, _)| h.version))
    }

    pub(crate) async fn retention_boundary(&self) -> StorageResult<Option<u64>> {
        Ok(self
            .current()
            .await?
            .and_then(|(h, _)| (h.format == 1).then_some(h.oldest)))
    }

    // Validate even on cache hits. A warm handle may have observed each
    // version as CURRENT without ever following the links between them.
    fn check_link(&self, version: u64, link: Link) -> StorageResult<Option<Uuid>> {
        if link.version != version || version.checked_sub(1) != Some(link.base_version) {
            return Err(invalid(&self.uri, "invalid S3 commit ancestry"));
        }
        match link.parent {
            None if version == 1 => Ok(None),
            Some(parent) if version > 1 && !parent.is_nil() => {
                self.remember(version - 1, parent)?;
                Ok(Some(parent))
            }
            _ => Err(invalid(&self.uri, "invalid S3 commit parent")),
        }
    }

    pub(crate) fn validate_commit(
        &self,
        version: u64,
        record: &serde_json::Value,
    ) -> StorageResult<()> {
        if !self.state.legacy.load(Ordering::Acquire) {
            let link = Link::deserialize(record).map_err(|e| invalid(&self.uri, e))?;
            self.check_link(version, link)?;
        }
        Ok(())
    }

    // Walk backwards from the nearest known descendant. Replay requests
    // versions in ascending order, so each link needs discovery at most once.
    async fn resolve(&self, target: u64) -> StorageResult<Uuid> {
        let known = || {
            self.state
                .versions
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .range(target..)
                .next()
                .map(|(&v, &id)| (v, id))
        };
        if known().is_none() {
            self.current().await?;
        }
        let Some((mut version, mut id)) = known() else {
            return Err(invalid(&self.uri, "version outside S3 history"));
        };
        while version > target {
            let path = commit_key(version, id);
            let bytes = self.read(Path::new(path.as_ref()), u64::MAX).await?;
            let link: Link =
                serde_json::from_slice(&bytes).map_err(|e| invalid(path.as_ref(), e))?;
            id = self
                .check_link(version, link)?
                .ok_or_else(|| invalid(path.as_ref(), "missing S3 commit parent"))?;
            version -= 1;
        }
        Ok(id)
    }

    pub(crate) async fn commit_path(&self, version: u64) -> StorageResult<std::path::PathBuf> {
        if !self.state.legacy.load(Ordering::Acquire)
            && self
                .state
                .versions
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty()
        {
            self.current().await?;
        }
        if self.state.legacy.load(Ordering::Acquire) {
            return Ok(layout::commit_rel_path(version));
        }
        Ok(commit_key(version, self.resolve(version).await?)
            .as_ref()
            .into())
    }

    async fn replace_head(&self, head: &Head, tag: Option<UpdateVersion>) -> StorageResult<()> {
        let path = key(&layout::current_rel_path())?;
        let bytes = serde_json::to_vec(head).map_err(|e| invalid(path.as_ref(), e))?;
        self.put_pointer(&path, bytes, tag).await
    }

    async fn put_pointer(
        &self,
        path: &Key,
        bytes: Vec<u8>,
        tag: Option<UpdateVersion>,
    ) -> StorageResult<()> {
        let mode = match tag {
            None => PutMode::Create,
            Some(v) if v.e_tag.as_ref().is_some_and(|e| !e.is_empty()) => PutMode::Update(v),
            Some(_) => {
                return Err(invalid(
                    path.as_ref(),
                    "conditional update requires an ETag",
                ));
            }
        };
        self.store
            .put_opts(path, bytes.into(), mode.into())
            .await
            .map(|_| ())
            .map_err(|e| remote_error(path.as_ref(), e))
    }

    pub(crate) async fn create_once(&self, path: &Path, bytes: Vec<u8>) -> StorageResult<bool> {
        let path = key(path)?;
        match self
            .store
            .put_opts(&path, bytes.into(), PutMode::Create.into())
            .await
        {
            Ok(_) => Ok(true),
            Err(e) if rejected(&e) => Ok(false),
            Err(e) => Err(remote_error(path.as_ref(), e)),
        }
    }

    // Vacuum replays all versions before listing. Exclude all published
    // commits, including expired history, and keys outside the reserved shape.
    pub(crate) async fn orphan_commits(
        &self,
        latest: u64,
    ) -> StorageResult<Vec<crate::storage::StorageFileMetadata>> {
        let directory = layout::log_rel_dir().join("commits");
        let mut files = Vec::new();
        for file in self.list(&directory).await? {
            let Some((version, id)) = file
                .path
                .rsplit('/')
                .next()
                .and_then(|name| name.strip_suffix(".json"))
                .and_then(|name| name.split_once('-'))
            else {
                continue;
            };
            let (Ok(version), Ok(id)) = (version.parse::<u64>(), Uuid::parse_str(id)) else {
                continue;
            };
            if version == 0
                || version > latest.saturating_add(1)
                || commit_key(version, id).as_ref() != file.path
            {
                continue;
            }
            if version > latest || self.resolve(version).await? != id {
                files.push(file);
            }
        }
        Ok(files)
    }

    // A numeric version alone cannot distinguish competing S3 commits.
    // Copied local tables keep their original decimal LATEST pointer.
    pub(crate) async fn checkpoint_version(
        &self,
        contents: &str,
        current: u64,
    ) -> StorageResult<Option<u64>> {
        let text = contents.trim();
        if self.state.legacy.load(Ordering::Acquire) {
            return Ok(text.parse().ok().filter(|v| (1..=current).contains(v)));
        }
        let Some((number, id)) = text.split_once('-') else {
            return Ok(None);
        };
        let Some(version) = number.parse().ok().filter(|v| (1..=current).contains(v)) else {
            return Ok(None);
        };
        Ok((Uuid::parse_str(id).ok() == Some(self.resolve(version).await?)).then_some(version))
    }

    // LATEST is only an accelerator. Require exactly the pointer that the
    // checkpoint writer validated so a slower writer cannot move it backwards.
    pub(crate) async fn advance_checkpoint(
        &self,
        previous: Option<&str>,
        version: u64,
    ) -> StorageResult<bool> {
        let path = key(&layout::latest_checkpoint_rel_path())?;
        let pointer = self.pointer(&path).await?;
        if pointer.as_ref().map(|(bytes, _)| bytes.as_ref()) != previous.map(str::as_bytes) {
            return Ok(false);
        }
        self.put_pointer(
            &path,
            format!("{version}-{}\n", self.resolve(version).await?).into_bytes(),
            pointer.map(|(_, tag)| tag),
        )
        .await?;
        Ok(true)
    }

    // The plan was built before this read. If any commit won since planning,
    // abandon it. After the CAS no old writer can publish a listed object, even
    // when the retention boundary itself did not advance.
    pub(crate) async fn fence_vacuum(
        &self,
        version: u64,
        oldest: u64,
    ) -> StorageResult<Option<u64>> {
        let Some((mut head, tag)) = self.current().await? else {
            return Err(invalid(&self.uri, "missing CURRENT during vacuum"));
        };
        self.ensure_writable()?;
        if head.version != version || head.oldest > oldest {
            return Ok(Some(head.version));
        }
        head.oldest = oldest;
        head.epoch = head
            .epoch
            .checked_add(1)
            .ok_or_else(|| invalid(&self.uri, "vacuum generation overflow"))?;
        self.replace_head(&head, Some(tag)).await?;
        Ok(None)
    }

    pub(crate) async fn publish(
        &self,
        expected: u64,
        json: Vec<u8>,
        paths: &[&str],
    ) -> StorageResult<Publication> {
        let current = self.current().await?;
        self.ensure_writable()?;
        let found = current.as_ref().map_or(0, |(h, _)| h.version);
        if found != expected {
            return Ok(Publication::Conflict(found));
        }
        let (oldest, epoch, parent, tag) = match current {
            Some((h, tag)) => (h.oldest, h.epoch, Some(h.commit), Some(tag)),
            None => (1, 0, None, None),
        };
        let head = Head {
            format: 1,
            version: expected + 1,
            commit: Uuid::new_v4(),
            oldest,
            epoch,
        };
        let path = commit_key(head.version, head.commit);

        // Every new object is created AFTER observing this epoch. A vacuum
        // that listed it must change CURRENT before deleting it.
        for &name in paths {
            self.upload_staged(Path::new(name), epoch).await?;
        }

        // Keep the ordinary commit payload at the top level and add one link.
        let mut record: serde_json::Value =
            serde_json::from_slice(&json).map_err(|e| invalid(path.as_ref(), e))?;
        record["parent"] = serde_json::json!(parent);
        let bytes = serde_json::to_vec(&record).map_err(|e| invalid(path.as_ref(), e))?;
        if !self.create_once(Path::new(path.as_ref()), bytes).await? {
            return Err(invalid(path.as_ref(), "S3 commit key already exists"));
        }

        let outcome = match self.replace_head(&head, tag).await {
            Ok(()) => match self.remember(head.version, head.commit) {
                Ok(()) => Publication::Committed,
                Err(source) => Publication::Uncertain {
                    path: path.to_string(),
                    source,
                },
            },
            Err(source) => {
                // Even a 412 can be a retry of a successful PUT whose response
                // was lost. Only a different committed identity proves a loss.
                match self.current().await {
                    Ok(Some((live, _))) if live.format == 1 && live.version >= head.version => {
                        match self.resolve(head.version).await {
                            Ok(id) if id == head.commit => Publication::Committed,
                            Ok(_) => Publication::Conflict(live.version),
                            Err(_) => Publication::Uncertain {
                                path: path.to_string(),
                                source,
                            },
                        }
                    }
                    Ok(Some((live, _))) if live.version == expected && live.epoch != epoch => {
                        Publication::Conflict(expected)
                    }
                    _ => Publication::Uncertain {
                        path: path.to_string(),
                        source,
                    },
                }
            }
        };
        if matches!(outcome, Publication::Conflict(_)) {
            // Only an append's original Parquet output can survive a rebase.
            let mut retry = self.state.retry.lock().unwrap_or_else(|e| e.into_inner());
            for &name in paths {
                if name.starts_with(layout::APPEND_DATA_DIR) {
                    retry.insert(name.into(), epoch);
                }
            }
        } else {
            // Remote objects are durable (or publication is uncertain). Only
            // private scratch files can be discarded, never the remote copies.
            for &name in paths {
                self.discard_staged(name);
            }
        }
        Ok(outcome)
    }

    fn discard_staged(&self, name: &str) {
        self.forget(name);
        if let Some(dir) = self.state.scratch.get() {
            let path = dir.path().join(name);
            let _ = std::fs::remove_file(&path);
            if name.starts_with("data/_staged/")
                && let Some(parent) = path.parent()
            {
                let _ = std::fs::remove_dir(parent);
            }
        }
    }

    pub(in crate::storage) fn forget(&self, name: &str) {
        self.state
            .retry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(name);
    }

    async fn upload_staged(&self, path: &Path, epoch: u64) -> StorageResult<()> {
        use tokio::io::AsyncReadExt;
        let object = key(path)?;
        let name = object.as_ref();
        let previous = self
            .state
            .retry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(name)
            .copied();
        if let Some(previous) = previous {
            if previous != epoch {
                return Err(invalid(
                    name,
                    "vacuum fenced staged append, restart the append",
                ));
            }
            return Ok(());
        }
        let mut input = tokio::fs::File::open(self.staging_root()?.join(path))
            .await
            .map_err(|e| io_error(name, e))?;
        let size = input.metadata().await.map_err(|e| io_error(name, e))?.len();
        let chunk = upload_part_size(size)
            .ok_or_else(|| invalid(name, "file exceeds S3 multipart upload limits"))?;
        let multipart = size > chunk as u64;
        let mut buf = Vec::new();
        if !multipart {
            input
                .read_to_end(&mut buf)
                .await
                .map_err(|e| io_error(name, e))?;
        }
        // Multipart completion lacks PutMode in object_store. Reserve this
        // UUID key exclusively before streaming into our own empty object.
        if !self.create_once(path, buf).await? {
            return Err(invalid(name, "S3 output key already exists"));
        }
        if multipart {
            let remote = |e| remote_error(name, e);
            let mut upload = self.store.put_multipart(&object).await.map_err(remote)?;
            let result = async {
                let mut remaining = size;
                while remaining != 0 {
                    let len = remaining.min(chunk as u64) as usize;
                    let mut part = vec![0; len];
                    input
                        .read_exact(&mut part)
                        .await
                        .map_err(|e| io_error(name, e))?;
                    upload.put_part(part.into()).await.map_err(remote)?;
                    remaining -= len as u64;
                }
                upload.complete().await.map_err(remote)?;
                Ok(())
            }
            .await;
            if result.is_err() {
                let _ = upload.abort().await;
            }
            result?;
        }
        Ok(())
    }
}

#[test]
fn part_sizes_respect_s3_upload_limits() {
    let small = 8 * 1024 * 1024;
    let boundary = 10_000 * small;
    assert_eq!(upload_part_size(boundary), Some(small as usize));
    assert_eq!(upload_part_size(boundary + 1), Some(small as usize + 1));
    let limit = (5_u64 * 1024 * 1024 * 1024).min(isize::MAX as u64);
    assert_eq!(upload_part_size(10_000 * limit), Some(limit as usize));
    assert_eq!(upload_part_size(10_000 * limit + 1), None);
    assert_eq!(upload_part_size(u64::MAX), None);
}
