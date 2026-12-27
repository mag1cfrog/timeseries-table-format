//! Exercise the S3 vacuum path without credentials or a network service.
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use futures::{
    StreamExt,
    stream::{self, BoxStream},
};
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
    memory::InMemory, path::Path as Key,
};

use super::{TestResult, TimeSeriesTable, make_basic_table_meta, object_table};
use crate::table::{
    TableError, VacuumArtifactDisposition, VacuumArtifactReason, VacuumError, VacuumMode,
};

#[derive(Clone, Copy, Debug)]
enum Fault {
    ChangedAndMissing,
    SameContents,
    Head,
    Key,
    Request,
    RequestNotFound,
}

#[derive(Debug)]
struct VacuumStore {
    inner: InMemory,
    fault: Fault,
    batches: Arc<Mutex<Vec<usize>>>,
    active: AtomicUsize,
    peak: AtomicUsize,
}

impl VacuumStore {
    fn batch_sizes(&self) -> Vec<usize> {
        self.batches
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
    }
}

fn sidecar(i: usize) -> Key {
    Key::from(format!("_coverage/segments/{i:04}.roar"))
}

async fn fixture(
    fault: Fault,
    count: usize,
) -> std::result::Result<(Arc<VacuumStore>, TimeSeriesTable), Box<dyn std::error::Error>> {
    let store = Arc::new(VacuumStore {
        inner: InMemory::new(),
        fault,
        batches: Arc::default(),
        active: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
    });
    let table = TimeSeriesTable::create(object_table(&store), make_basic_table_meta()).await?;
    for i in 0..count {
        store.inner.put(&sidecar(i), "old".into()).await?;
    }
    Ok((store, table))
}

fn injected() -> object_store::Error {
    object_store::Error::Generic {
        store: "test",
        source: "injected failure".into(),
    }
}

impl std::fmt::Display for VacuumStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("vacuum test")
    }
}

#[async_trait::async_trait]
impl ObjectStore for VacuumStore {
    async fn get_opts(&self, path: &Key, opts: GetOptions) -> Result<GetResult> {
        if opts.head && path.as_ref().starts_with("_coverage/") {
            let count = self.active.fetch_add(1, Ordering::Relaxed) + 1;
            self.peak.fetch_max(count, Ordering::Relaxed);
            tokio::task::yield_now().await;
            self.active.fetch_sub(1, Ordering::Relaxed);
            match self.fault {
                // Replace with the same size so only the validator changes.
                Fault::ChangedAndMissing if path == &sidecar(0) => {
                    self.inner.put(path, "new".into()).await?;
                }
                Fault::ChangedAndMissing if path == &sidecar(1) => self.inner.delete(path).await?,
                Fault::SameContents => {
                    let mut result = self.inner.get_opts(path, opts).await?;
                    result.meta.last_modified += chrono::Duration::seconds(30);
                    return Ok(result);
                }
                Fault::Head if path == &sidecar(1) => return Err(injected()),
                _ => {}
            }
        }
        self.inner.get_opts(path, opts).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Key>>,
    ) -> BoxStream<'static, Result<Key>> {
        let mut batches = self.batches.lock().unwrap_or_else(|err| err.into_inner());
        let index = batches.len();
        batches.push(0);
        let counts = self.batches.clone();
        let fault = self.fault;
        if matches!(fault, Fault::RequestNotFound) {
            return stream::once(async {
                Err(object_store::Error::NotFound {
                    path: sidecar(0).to_string(),
                    source: "DeleteObjects returned HTTP 404".into(),
                })
            })
            .boxed();
        }
        if matches!(fault, Fault::Request) {
            // S3 returns just one error when the request itself fails.
            return stream::once(async { Err(injected()) }).boxed();
        }
        let paths = paths.map(move |result| {
            counts.lock().unwrap_or_else(|err| err.into_inner())[index] += 1;
            let path = result?;
            if matches!(fault, Fault::Key) && path == sidecar(1) {
                return Err(injected());
            }
            Ok(path)
        });
        self.inner.delete_stream(paths.boxed())
    }

    async fn put_opts(&self, path: &Key, data: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.inner.put_opts(path, data, opts).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Key,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }
    fn list(&self, prefix: Option<&Key>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Key>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Key, to: &Key, opts: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

#[tokio::test]
async fn rechecks_in_parallel_and_batches_only_unchanged_keys() -> TestResult {
    let (store, table) = fixture(Fault::ChangedAndMissing, 2_001).await?;
    let cutoff = chrono::Utc::now();
    let preview = table.vacuum(cutoff, VacuumMode::DryRun).await?;
    assert_eq!(preview.removable_files, 2_001);
    assert!(store.batch_sizes().is_empty());
    let report = table.vacuum(cutoff, VacuumMode::Apply).await?;
    assert!((2..=32).contains(&store.peak.load(Ordering::Relaxed)));
    assert_eq!(store.batch_sizes(), [998, 1_000, 1]);
    assert_eq!(report.deleted_files, 1_999);
    assert_eq!(report.already_absent_files, 1);
    assert_eq!(report.retained_files, 1);
    assert_eq!(
        report.artifacts[0].reason,
        VacuumArtifactReason::ChangedSincePlanning
    );
    assert_eq!(
        report.artifacts[1].disposition,
        VacuumArtifactDisposition::AlreadyAbsent
    );
    assert_eq!(store.inner.get(&sidecar(0)).await?.bytes().await?, "new");
    Ok(())
}

#[tokio::test]
async fn reports_successes_after_a_failed_key_and_stops_before_next_batch() -> TestResult {
    let (store, table) = fixture(Fault::Key, 1_001).await?;
    let Err(TableError::Vacuum { source }) =
        table.vacuum(chrono::Utc::now(), VacuumMode::Apply).await
    else {
        panic!("expected partial failure")
    };
    let VacuumError::Delete {
        path,
        partial_report,
        ..
    } = *source
    else {
        panic!("expected delete failure")
    };
    assert_eq!(path, sidecar(1).as_ref());
    assert_eq!(store.batch_sizes(), [1_000]);
    assert_eq!(partial_report.deleted_files, 999);
    assert_eq!(partial_report.removable_files, 2);
    assert_eq!(
        partial_report.artifacts[2].disposition,
        VacuumArtifactDisposition::Deleted
    );
    store.inner.head(&sidecar(1)).await?;
    store.inner.head(&sidecar(1_000)).await?;
    Ok(())
}

#[tokio::test]
async fn failed_recheck_or_request_never_claims_unconfirmed_deletes() -> TestResult {
    for (fault, count) in [
        (Fault::Head, 3),
        (Fault::Request, 3),
        (Fault::RequestNotFound, 1),
    ] {
        let (store, table) = fixture(fault, count).await?;
        let Err(TableError::Vacuum { source }) =
            table.vacuum(chrono::Utc::now(), VacuumMode::Apply).await
        else {
            panic!("expected failed batch")
        };
        let VacuumError::Delete {
            path,
            partial_report,
            ..
        } = *source
        else {
            panic!("expected delete failure")
        };
        assert_eq!(
            path,
            sidecar(usize::from(matches!(fault, Fault::Head))).as_ref()
        );
        assert_eq!(
            store.batch_sizes().len(),
            usize::from(!matches!(fault, Fault::Head))
        );
        assert_eq!(partial_report.deleted_files, 0);
        assert_eq!(partial_report.removable_files, count);
        assert_eq!(partial_report.already_absent_files, 0);
        for i in 0..count {
            store.inner.head(&sidecar(i)).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn keeps_a_newer_object_even_when_size_and_etag_match() -> TestResult {
    let (store, table) = fixture(Fault::SameContents, 1).await?;
    let report = table.vacuum(chrono::Utc::now(), VacuumMode::Apply).await?;
    assert_eq!(
        report.artifacts[0].reason,
        VacuumArtifactReason::ChangedSincePlanning
    );
    assert_eq!(report.retained_files, 1);
    assert!(store.batch_sizes().is_empty());
    store.inner.head(&sidecar(0)).await?;
    Ok(())
}
