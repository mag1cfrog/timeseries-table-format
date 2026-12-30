//! Inject faults at the object store boundary without credentials or a network service.
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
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

use super::{TestResult, TimeSeriesTable, make_basic_table_meta, object_table, sample_batch};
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
    LoseReply,
    LoseReplyAndRead,
    VacuumBeforePublish,
    RecoveryWarnings,
    PauseMaskPublication,
    PauseHistoricalReplay,
}

#[derive(Debug)]
struct FaultStore {
    inner: InMemory,
    fault: Fault,
    lost_reply: AtomicBool,
    reached: tokio::sync::Notify,
    resume: tokio::sync::Notify,
    batches: Arc<Mutex<Vec<usize>>>,
    active: AtomicUsize,
    peak: AtomicUsize,
}

impl FaultStore {
    fn new(fault: Fault) -> Self {
        Self {
            inner: InMemory::new(),
            fault,
            lost_reply: AtomicBool::new(false),
            reached: Default::default(),
            resume: Default::default(),
            batches: Arc::default(),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        }
    }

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
) -> std::result::Result<(Arc<FaultStore>, TimeSeriesTable), Box<dyn std::error::Error>> {
    let store = Arc::new(FaultStore::new(fault));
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

impl std::fmt::Display for FaultStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("S3 fault injection")
    }
}

#[async_trait::async_trait]
impl ObjectStore for FaultStore {
    async fn get_opts(&self, path: &Key, opts: GetOptions) -> Result<GetResult> {
        if (matches!(self.fault, Fault::PauseMaskPublication)
            && path.as_ref() == "_timeseries_log/0000000002.published")
            || (matches!(self.fault, Fault::PauseHistoricalReplay)
                && path
                    .as_ref()
                    .starts_with("_timeseries_log/commits/0000000001-"))
        {
            self.reached.notify_one();
            self.resume.notified().await;
        }
        if matches!(self.fault, Fault::RecoveryWarnings)
            && path.as_ref().starts_with("_coverage/table/")
        {
            return Err(injected());
        }
        if matches!(self.fault, Fault::LoseReplyAndRead)
            && self.lost_reply.load(Ordering::Acquire)
            && path.as_ref() == "_timeseries_log/CURRENT"
        {
            return Err(injected());
        }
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
        if matches!(self.fault, Fault::RecoveryWarnings)
            && path.as_ref() == "_timeseries_log/0000000003.published"
        {
            return Err(injected());
        }
        if path.as_ref() == "_timeseries_log/CURRENT"
            && matches!(opts.mode, object_store::PutMode::Update(_))
        {
            match self.fault {
                Fault::LoseReply | Fault::LoseReplyAndRead => {
                    self.inner.put_opts(path, data, opts).await?;
                    self.lost_reply.store(true, Ordering::Release);
                    return Err(injected());
                }
                Fault::VacuumBeforePublish => {
                    // Run a second client after upload but before the writer's conditional PUT.
                    let vacuum_error = |source| object_store::Error::Generic {
                        store: "competing vacuum",
                        source: Box::new(source),
                    };
                    let table = TimeSeriesTable::open(object_table(&Arc::new(self.inner.clone())))
                        .await
                        .map_err(vacuum_error)?;
                    let report = table
                        .vacuum(chrono::Utc::now(), VacuumMode::Apply)
                        .await
                        .map_err(vacuum_error)?;
                    assert!(report.artifacts.iter().any(|a| a.path.ends_with(".parquet")
                        && a.disposition == VacuumArtifactDisposition::Deleted));
                }
                _ => {}
            }
        }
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
async fn vacuum_of_a_masked_input_reports_the_winning_version() -> TestResult {
    use crate::{AppendRequest, table::AppendError, transaction_log::CommitError};

    let (store, mut stale) = fixture(Fault::PauseMaskPublication, 0).await?;
    let first = stale
        .append(sample_batch(vec![0, 60_000], vec![1., 2.])?)
        .await?;
    let mut winner = TimeSeriesTable::open(object_table(&Arc::new(store.inner.clone()))).await?;
    let pending = stale
        .append_keep_new(AppendRequest::new(sample_batch(vec![0], vec![3.])?).commit_retries(0));
    tokio::pin!(pending);
    // The partial replacement has read its input and checked CURRENT. Pause
    // immediately before publication rechecks the masked Parquet file.
    tokio::select! {
        _ = store.reached.notified() => {},
        result = &mut pending => panic!("writer did not reach publication: {result:?}"),
    }
    winner
        .append_keep_new(sample_batch(vec![0, 60_000], vec![4., 5.])?)
        .await?;
    let report = winner.vacuum(chrono::Utc::now(), VacuumMode::Apply).await?;
    assert!(report.artifacts.iter().any(
        |a| a.path == first.segment_path && a.disposition == VacuumArtifactDisposition::Deleted
    ));
    store.resume.notify_one();
    let error = pending.await.expect_err("expired writer");
    let TableError::Append { source } = error else {
        panic!("expected an append conflict, got {error}");
    };
    assert!(
        matches!(
            *source,
            AppendError::Commit {
                source: CommitError::Conflict {
                    expected: 2,
                    found: 3,
                    ..
                }
            }
        ),
        "unexpected error: {source}"
    );
    let fresh = TimeSeriesTable::open(object_table(&store)).await?;
    assert_eq!(fresh.state(), winner.state());
    Ok(())
}

#[tokio::test]
async fn recovery_warnings_do_not_log_object_store_responses() -> TestResult {
    use crate::{
        table::test_util::{TraceCapture, assert_capture_excludes},
        transaction_log::TableKind,
    };

    for mode in ["global", "entity"] {
        let store = Arc::new(FaultStore::new(Fault::RecoveryWarnings));
        let mut meta = make_basic_table_meta();
        if mode == "global"
            && let TableKind::TimeSeries(index) = &mut meta.kind
        {
            index.entity_columns.clear();
        }
        let mut table = TimeSeriesTable::create(object_table(&store), meta).await?;
        table.append(sample_batch(vec![0], vec![1.0])?).await?;
        let capture = TraceCapture::default();
        let result = capture
            .run(table.append(sample_batch(vec![60_000], vec![2.0])?))
            .await?;
        assert_eq!(result.committed_version, 3);
        assert_eq!(
            TimeSeriesTable::open(object_table(&store)).await?.state(),
            table.state()
        );
        assert_capture_excludes(&capture, &["injected failure"]);
        let warnings: Vec<_> = capture
            .events()
            .into_iter()
            .filter(|event| event.level == tracing::Level::WARN)
            .collect();
        assert!(warnings.iter().any(|event| {
            event.name == "coverage.recover"
                && event
                    .fields
                    .get("coverage_mode")
                    .is_some_and(|value| value == mode)
        }));
        assert!(warnings.iter().any(|event| {
            event.name == "transaction.publication_time_write_failed"
                && event
                    .fields
                    .get("version")
                    .is_some_and(|value| value == "3")
        }));
    }
    Ok(())
}

#[tokio::test]
async fn lost_reply_preserves_the_committed_row_even_when_resolution_fails() -> TestResult {
    use super::{collect_scan_rows, utc_datetime};
    use crate::{table::AppendError, transaction_log::CommitError};

    for fault in [Fault::LoseReply, Fault::LoseReplyAndRead] {
        let (store, mut table) = fixture(fault, 0).await?;
        let result = table.append(sample_batch(vec![1_000], vec![1.5])?).await;
        assert!(store.lost_reply.load(Ordering::Acquire));
        if matches!(fault, Fault::LoseReply) {
            assert_eq!(result?.committed_version, 2);
        } else {
            let Err(TableError::Append { source }) = result else {
                panic!("expected an ambiguous append, got {result:?}");
            };
            let AppendError::CommitAmbiguous { source, .. } = *source else {
                panic!("expected an ambiguous append, got {source}");
            };
            assert!(matches!(*source, CommitError::PublicationUncertain { .. }));
            assert_eq!(table.state().version, 1);
        }
        let fresh = TimeSeriesTable::open(object_table(&Arc::new(store.inner.clone()))).await?;
        assert_eq!(fresh.state().version, 2);
        let start = utc_datetime(1970, 1, 1, 0, 0, 0);
        let end = utc_datetime(1970, 1, 1, 0, 1, 0);
        assert_eq!(
            collect_scan_rows(&fresh, start, end).await?,
            [(1_000, "A".into(), 1.5)]
        );
    }
    Ok(())
}

#[tokio::test]
async fn vacuum_invalidates_an_inflight_append_without_advancing_the_version() -> TestResult {
    use crate::{table::AppendError, transaction_log::CommitError};

    let (store, mut table) = fixture(Fault::VacuumBeforePublish, 0).await?;
    let error = table
        .append(sample_batch(vec![1_000], vec![1.5])?)
        .await
        .expect_err("stale writer");
    assert!(error.to_string().contains("vacuum"));
    let TableError::Append { source } = error else {
        panic!("expected an append conflict, got {error}");
    };
    assert!(matches!(
        *source,
        AppendError::Commit {
            source: CommitError::Conflict {
                expected: 1,
                found: 1,
                ..
            }
        }
    ));
    let fresh = TimeSeriesTable::open(object_table(&store)).await?;
    assert_eq!(fresh.state().version, 1);
    assert!(fresh.state().segments.is_empty());
    Ok(())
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

#[tokio::test]
async fn historical_open_rechecks_retention_after_concurrent_publication() -> TestResult {
    use crate::TableStateAccessError;

    for expire in [false, true] {
        let store = Arc::new(FaultStore::new(Fault::PauseHistoricalReplay));
        let writer_location = object_table(&Arc::new(store.inner.clone()));
        let mut writer = TimeSeriesTable::create(writer_location, make_basic_table_meta()).await?;
        writer.append(sample_batch(vec![0], vec![1.])?).await?;
        let expected = writer.state().clone();

        let pending = TimeSeriesTable::open_at_version(object_table(&store), 2);
        tokio::pin!(pending);
        tokio::select! {
            _ = store.reached.notified() => {},
            result = &mut pending => panic!("reader did not reach replay: {result:?}"),
        }
        writer
            .append_keep_new(sample_batch(vec![0], vec![2.])?)
            .await?;
        if expire {
            writer.vacuum(chrono::Utc::now(), VacuumMode::Apply).await?;
        }
        store.resume.notify_one();
        if expire {
            assert!(
                matches!(pending.await, Err(TableError::StateAccess { source })
                if matches!(*source, TableStateAccessError::SnapshotExpired {version: 2, oldest: 3}))
            );
        } else {
            assert_eq!(pending.await?.state(), &expected);
        }
    }
    Ok(())
}

#[tokio::test]
async fn range_changes_preserve_sidecars_when_the_publication_response_is_lost() -> TestResult {
    use super::collect_scan_rows;
    use crate::{
        IndexValue, RangeChangeError, coverage::EntityValue, transaction_log::CommitError,
    };
    let ms = IndexValue::timestamp_millis;
    for replace in [false, true] {
        for fault in [Fault::LoseReply, Fault::LoseReplyAndRead] {
            let store = Arc::new(FaultStore::new(fault));
            let normal = Arc::new(store.inner.clone());
            let mut base =
                TimeSeriesTable::create(object_table(&normal), make_basic_table_meta()).await?;
            base.append(sample_batch(vec![0, 60_000], vec![1., 2.])?)
                .await?;
            base.write_checkpoint().await?;
            let mut table = TimeSeriesTable::open(object_table(&store)).await?;
            let entity = [("symbol", EntityValue::from("A"))];
            let result = if replace {
                table
                    .replace_range(
                        sample_batch(vec![1], vec![3.])?,
                        &entity,
                        ms(0)?,
                        ms(60_000)?,
                        2,
                    )
                    .await
            } else {
                table.delete_range(&entity, ms(0)?, ms(60_000)?, 2).await
            };
            assert!(store.lost_reply.load(Ordering::Acquire));
            if matches!(fault, Fault::LoseReply) {
                assert_eq!(result?.committed_version, 3);
            } else {
                let Err(TableError::RangeChange { source }) = result else {
                    panic!("expected an uncertain range commit, got {result:?}");
                };
                let RangeChangeError::CommitAmbiguous {
                    segment_path,
                    source: CommitError::PublicationUncertain { .. },
                } = *source
                else {
                    panic!("unexpected range error: {source:?}");
                };
                assert_eq!(segment_path.is_some(), replace);
                if let Some(path) = segment_path {
                    normal.head(&Key::from(path)).await?;
                }
                assert_eq!(table.state().version, 2);
            }
            let fresh = TimeSeriesTable::open(object_table(&normal)).await?;
            assert_eq!(fresh.state().version, 3);
            let mut rows = collect_scan_rows(&fresh, ms(0)?, ms(120_000)?).await?;
            rows.sort_by_key(|row| row.0);
            let mut expected = vec![(60_000, "A".to_owned(), 2.)];
            if replace {
                expected.insert(0, (1, "A".to_owned(), 3.));
            }
            assert_eq!(rows, expected);
            assert_eq!(
                fresh
                    .coverage_ratio_for_entity_range(&entity, ms(0)?, ms(120_000)?)
                    .await?,
                if replace { 1. } else { 0.5 }
            );
            assert_eq!(
                collect_scan_rows(&base, ms(0)?, ms(120_000)?).await?.len(),
                2
            );
        }
    }
    Ok(())
}
