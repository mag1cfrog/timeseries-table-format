use std::sync::Arc;

use object_store::{ObjectStoreExt, memory::InMemory, path::Path as Key, prefix::PrefixStore};
use tempfile::TempDir;

use super::*;
use crate::{
    TimeSeriesTable,
    coverage::EntityValue,
    storage::{self, S3Location, layout},
    table::test_util::{
        TestResult, TestRow, append_parquet_fixture, collect_scan_rows, make_basic_table_meta,
        utc_datetime, write_test_parquet,
    },
};

mod faults;

#[cfg(unix)]
#[test]
fn s3_staging_directory_is_private() -> TestResult {
    use std::os::unix::fs::PermissionsExt;

    let location = object_table(&Arc::new(InMemory::new()));
    let root = location.storage().staging_root()?;
    assert_eq!(root.metadata()?.permissions().mode() & 0o077, 0);
    std::fs::remove_dir(root)?;
    assert!(location.storage().staging_root().is_err());
    assert!(!root.exists());
    Ok(())
}

#[test]
fn s3_rejects_invalid_roots() {
    for uri in [
        "s3://",
        "s3:///dir",
        "s3://user:password@bucket/t",
        "s3://bucket/a/../b",
        "s3://bucket/a//b",
        "s3://bucket/a%2fb",
        "s3://bucket/p?query",
        "s3://bucket/a#b",
        "s3://bucket/path\\dir",
    ] {
        assert!(TableLocation::parse(uri).is_err(), "{uri}");
    }
}

#[tokio::test]
async fn s3_replays_after_checkpoint_and_reads_only_from_the_table_prefix() -> TestResult {
    let tmp = TempDir::new()?;
    let mut local =
        TimeSeriesTable::create(TableLocation::local(tmp.path()), make_basic_table_meta()).await?;
    for (i, symbol) in ["A", "B"].into_iter().enumerate() {
        let path = format!("data/source-{i}.parquet");
        write_test_parquet(
            &tmp.path().join(&path),
            true,
            false,
            &[TestRow {
                ts_millis: 1000 + i as i64 * 60_000,
                symbol,
                price: i as f64,
            }],
        )?;
        append_parquet_fixture(&mut local, &path).await?;
        if i == 0 {
            local.write_checkpoint().await?;
        }
    }
    let bucket = Arc::new(InMemory::new());
    let store = Arc::new(PrefixStore::new(bucket.clone(), "tables/one"));
    for dir in ["_timeseries_log", "data", "_coverage"] {
        for file in storage::list_files(local.location().as_ref(), Path::new(dir)).await? {
            // Force checkpoint replay by omitting earlier commits.
            if Path::new(&file.path) == layout::commit_rel_path(1) {
                continue;
            }
            let bytes = std::fs::read(tmp.path().join(&file.path))?;
            store.put(&Key::parse(file.path)?, bytes.into()).await?;
        }
    }
    bucket
        .put(&Key::from("_timeseries_log/CURRENT"), "wrong root".into())
        .await?;
    let location = TableLocation(StorageLocation::S3(S3Location {
        uri: "s3://test-bucket/tables/one".to_owned(),
        store,
        state: Arc::default(),
    }));
    let remote = TimeSeriesTable::open(location.clone()).await?;
    assert_eq!(remote.state(), local.state());
    let start = utc_datetime(1970, 1, 1, 0, 0, 0);
    let end = utc_datetime(1970, 1, 1, 0, 2, 0);
    assert_eq!(
        collect_scan_rows(&remote, start, end).await?,
        collect_scan_rows(&local, start, end).await?
    );
    assert_eq!(
        remote
            .coverage_ratio_for_entity_range(&[("symbol", EntityValue::from("A"))], start, end)
            .await?,
        0.5
    );
    assert!(
        remote
            .write_checkpoint()
            .await
            .unwrap_err()
            .to_string()
            .contains("read-only")
    );
    assert!(
        storage::write_new(location.as_ref(), Path::new("data/new"), b"no")
            .await
            .is_err()
    );
    assert!(
        storage::remove_file(location.as_ref(), &layout::current_rel_path())
            .await
            .is_err()
    );
    assert!(matches!(
        storage::read_all_bytes(location.as_ref(), Path::new("missing")).await,
        Err(StorageError::NotFound { .. })
    ));
    assert!(
        storage::read_bounded_string(location.as_ref(), &layout::current_rel_path(), 1)
            .await
            .is_err()
    );
    assert_eq!(
        TimeSeriesTable::open(location).await?.state(),
        local.state()
    );
    Ok(())
}

fn object_table(store: &Arc<impl object_store::ObjectStore>) -> TableLocation {
    TableLocation(StorageLocation::S3(S3Location {
        uri: "s3://test-bucket/live".into(),
        store: store.clone(),
        state: Arc::default(),
    }))
}

#[tokio::test]
async fn s3_native_checkpoint_replay_rewrite_and_vacuum() -> TestResult {
    use crate::table::VacuumMode;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let tmp = TempDir::new()?;
    let file = tmp.path().join("input.parquet");
    let store = Arc::new(InMemory::new());
    let mut table = TimeSeriesTable::create(object_table(&store), make_basic_table_meta()).await?;
    for (i, symbol) in ["A", "B"].into_iter().enumerate() {
        write_test_parquet(
            &file,
            true,
            false,
            &[TestRow {
                ts_millis: 1000 + i as i64 * 60_000,
                symbol,
                price: i as f64,
            }],
        )?;
        let input =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&file)?)?.build()?;
        table.append(input).await?;
        if i == 0 {
            table.write_checkpoint().await?;
            table.write_checkpoint().await?;
        }
    }
    let mut reopened = TimeSeriesTable::open(object_table(&store)).await?;
    assert_eq!(reopened.state(), table.state());
    reopened.optimize().await?;
    let cutoff = chrono::Utc::now();
    let preview = reopened.vacuum(cutoff, VacuumMode::DryRun).await?;
    assert!(preview.removable_files > 0);
    let applied = reopened.vacuum(cutoff, VacuumMode::Apply).await?;
    assert_eq!(applied.deleted_files, preview.removable_files);
    let fresh = TimeSeriesTable::open(object_table(&store)).await?;
    assert_eq!(fresh.state(), reopened.state());
    let start = utc_datetime(1970, 1, 1, 0, 0, 0);
    let end = utc_datetime(1970, 1, 1, 0, 2, 0);
    assert_eq!(collect_scan_rows(&fresh, start, end).await?.len(), 2);
    assert!(
        store
            .head(&Key::from("_timeseries_log/WRITE_LOCK"))
            .await
            .is_err()
    );
    Ok(())
}

fn sample_batch(
    times: Vec<i64>,
    prices: Vec<f64>,
) -> arrow::error::Result<arrow::array::RecordBatch> {
    use arrow::array::{
        ArrayRef, Float64Array, RecordBatch, StringArray, TimestampMillisecondArray,
    };
    RecordBatch::try_from_iter([
        (
            "ts",
            Arc::new(TimestampMillisecondArray::from(times)) as ArrayRef,
        ),
        (
            "symbol",
            Arc::new(StringArray::from(vec!["A"; prices.len()])),
        ),
        ("price", Arc::new(Float64Array::from(prices))),
    ])
}

#[tokio::test]
async fn optimize_keeps_live_coverage_after_a_partial_keep_new() -> TestResult {
    use crate::{table::VacuumMode, transaction_log::TableKind};

    let store = Arc::new(InMemory::new());
    let mut meta = make_basic_table_meta();
    let TableKind::TimeSeries(index) = &mut meta.kind else {
        panic!("expected a time series");
    };
    index.entity_columns.clear();
    let mut table = TimeSeriesTable::create(object_table(&store), meta).await?;
    table
        .append(sample_batch(vec![0, 60_000], vec![1., 2.])?)
        .await?;
    table
        .append_keep_new(sample_batch(vec![0], vec![3.])?)
        .await?;
    let coverage = table
        .state()
        .segments
        .values()
        .find(|s| s.deletion_vector.is_some())
        .and_then(|s| s.coverage_path.clone())
        .ok_or("missing masked coverage")?;
    let original = store.head(&Key::from(coverage.as_str())).await?;
    assert_eq!(table.optimize().await?.committed_version, 4);
    table.vacuum(chrono::Utc::now(), VacuumMode::Apply).await?;

    let fresh = TimeSeriesTable::open(object_table(&store)).await?;
    assert!(
        fresh
            .state()
            .segments
            .values()
            .any(|s| s.coverage_path.as_ref() == Some(&coverage) && s.deletion_vector.is_none())
    );
    assert_eq!(store.head(&original.location).await?.e_tag, original.e_tag);
    let start = utc_datetime(1970, 1, 1, 0, 0, 0);
    let end = utc_datetime(1970, 1, 1, 0, 2, 0);
    let mut rows = collect_scan_rows(&fresh, start, end).await?;
    rows.sort_by_key(|r| r.0);
    assert_eq!(rows, [(0, "A".into(), 3.), (60_000, "A".into(), 2.)]);
    Ok(())
}

#[tokio::test]
async fn an_unpublished_remote_sidecar_cannot_replace_a_missing_staged_output() -> TestResult {
    use crate::transaction_log::{CommitError, LogAction, TransactionLogStore};
    let store = Arc::new(InMemory::new());
    let location = object_table(&store);
    let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
    table.append(sample_batch(vec![1_000], vec![1.5])?).await?;
    let mut segment = table
        .state()
        .segments
        .values()
        .next()
        .ok_or("segment")?
        .clone();
    let original = store
        .get(&Key::from(segment.path.as_str()))
        .await?
        .bytes()
        .await?;
    let orphan = "_coverage/segments/orphan.roar";
    store.put(&Key::from(orphan), "unpublished".into()).await?;
    segment.coverage_path = Some(orphan.to_owned());
    segment.path = format!("data/_managed/append/{}.parquet", uuid::Uuid::new_v4());
    let staged = location.storage().staging_root()?.join(&segment.path);
    std::fs::create_dir_all(staged.parent().ok_or("staging directory")?)?;
    std::fs::write(staged, original)?;
    let log = TransactionLogStore::new(location);
    let err = log
        .commit_with_expected_version(2, vec![LogAction::AddSegment(segment)])
        .await
        .expect_err("missing local sidecar");
    assert!(matches!(err, CommitError::Storage { .. }));
    assert!(err.to_string().contains(orphan));
    assert_eq!(
        TimeSeriesTable::open(object_table(&store)).await?.state(),
        table.state()
    );
    Ok(())
}

#[test]
fn readers_can_open_published_objects_during_staging_cleanup() -> TestResult {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?;
    runtime.block_on(async {
        let store = Arc::new(InMemory::new());
        let writer = object_table(&store);
        let reader = writer.clone();
        let location = reader.storage();
        let path = Path::new("data/published.parquet");
        let key = Key::from("data/published.parquet");
        // The conditional PUT succeeded but its response has not reached the writer.
        store.put(&key, "published".into()).await?;
        let local = writer.storage().staging_root()?.join(path);
        std::fs::create_dir_all(local.parent().ok_or("parent")?)?;
        std::fs::write(&local, b"published")?;

        // Queue every local open behind one worker, then model the writer's
        // confirmation and cleanup before any queued operation can start.
        let (release, wait) = std::sync::mpsc::channel::<()>();
        let worker = tokio::task::spawn_blocking(move || {
            wait.recv_timeout(std::time::Duration::from_secs(10))
        });
        let (parquet, file, bytes, len, exists, cleanup) = tokio::join!(
            biased;
            storage::open_parquet_reader(location, path),
            storage::open_regular_file(location, path),
            storage::read_all_bytes(location, path),
            storage::file_size(location, path),
            storage::regular_file_exists(location, path),
            async move {
                let result = std::fs::remove_file(local);
                drop(release);
                result
            },
        );
        cleanup?;
        assert_eq!(
            worker.await?,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected)
        );
        assert_eq!(parquet?.get_bytes(0..9).await?.as_ref(), b"published");
        assert_eq!(file?.metadata()?.len(), 9);
        assert_eq!(bytes?, b"published");
        assert_eq!(len?, 9);
        assert!(exists?);
        Ok(())
    })
}

#[tokio::test]
async fn s3_fails_closed_on_invalid_current_or_missing_ancestry() -> TestResult {
    let store = Arc::new(InMemory::new());
    let current = Key::from("_timeseries_log/CURRENT");
    for contents in ["", "{}", r#"{"version":2,"commit":"../../other"}"#] {
        store.put(&current, contents.into()).await?;
        assert!(TimeSeriesTable::open(object_table(&store)).await.is_err());
        assert!(
            TimeSeriesTable::create(object_table(&store), make_basic_table_meta())
                .await
                .is_err()
        );
        assert_eq!(store.get(&current).await?.bytes().await?, contents);
    }
    store.delete(&current).await?;
    TimeSeriesTable::create(object_table(&store), make_basic_table_meta()).await?;
    let head: serde_json::Value =
        serde_json::from_slice(&store.get(&current).await?.bytes().await?)?;
    let id = head["commit"].as_str().ok_or("commit id")?;
    store
        .delete(&Key::from(format!(
            "_timeseries_log/commits/0000000001-{id}.json"
        )))
        .await?;
    assert!(TimeSeriesTable::open(object_table(&store)).await.is_err());
    Ok(())
}

#[tokio::test]
async fn cached_history_cannot_hide_a_replaced_parent_from_vacuum() -> TestResult {
    use crate::{table::VacuumMode, transaction_log::TransactionLogStore};
    let store = Arc::new(InMemory::new());
    let location = object_table(&store);
    let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
    let log = TransactionLogStore::new(location);
    let original = Key::from("_timeseries_log/CURRENT");
    let head: serde_json::Value =
        serde_json::from_slice(&store.get(&original).await?.bytes().await?)?;
    let first = Key::from(format!(
        "_timeseries_log/commits/0000000001-{}.json",
        head["commit"].as_str().unwrap()
    ));
    let other_id = uuid::Uuid::new_v4();
    let other = Key::from(format!(
        "_timeseries_log/commits/0000000001-{other_id}.json"
    ));
    store
        .put(&other, store.get(&first).await?.bytes().await?.into())
        .await?;
    log.commit_with_expected_version(1, vec![]).await?;
    let current = store.get(&original).await?.bytes().await?;
    let head: serde_json::Value = serde_json::from_slice(&current)?;
    let second = Key::from(format!(
        "_timeseries_log/commits/0000000002-{}.json",
        head["commit"].as_str().unwrap()
    ));
    let mut record: serde_json::Value =
        serde_json::from_slice(&store.get(&second).await?.bytes().await?)?;
    record["parent"] = serde_json::json!(other_id);
    store
        .put(&second, serde_json::to_vec(&record)?.into())
        .await?;

    // A fresh handle follows B. A handle which already observed A must
    // refuse to classify B as an orphan, even with both versions cached.
    TimeSeriesTable::open(object_table(&store)).await?;
    assert!(
        table
            .vacuum(chrono::Utc::now(), VacuumMode::Apply)
            .await
            .is_err()
    );
    assert_eq!(store.get(&original).await?.bytes().await?, current);
    store.head(&first).await?;
    store.head(&other).await?;
    TimeSeriesTable::open(object_table(&store)).await?;
    Ok(())
}

#[tokio::test]
async fn checkpoint_rejects_unrelated_or_missing_parent() -> TestResult {
    use crate::transaction_log::TransactionLogStore;
    let store = Arc::new(InMemory::new());
    let location = object_table(&store);
    let table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
    table.write_checkpoint().await?;
    let log = TransactionLogStore::new(location);
    log.commit_with_expected_version(1, vec![]).await?;
    TimeSeriesTable::open(object_table(&store)).await?;
    let current = store
        .get(&Key::from("_timeseries_log/CURRENT"))
        .await?
        .bytes()
        .await?;
    let head: serde_json::Value = serde_json::from_slice(&current)?;
    let key = Key::from(format!(
        "_timeseries_log/commits/0000000002-{}.json",
        head["commit"].as_str().unwrap()
    ));
    let mut record: serde_json::Value =
        serde_json::from_slice(&store.get(&key).await?.bytes().await?)?;
    for parent in [
        serde_json::Value::Null,
        serde_json::json!(uuid::Uuid::new_v4()),
    ] {
        record["parent"] = parent;
        store.put(&key, serde_json::to_vec(&record)?.into()).await?;
        assert!(TimeSeriesTable::open(object_table(&store)).await.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn history_reads_only_requested_commits_from_the_handle_snapshot() -> TestResult {
    use crate::transaction_log::TransactionLogStore;
    let store = Arc::new(InMemory::new());
    let table = TimeSeriesTable::create(object_table(&store), make_basic_table_meta()).await?;
    let log = TransactionLogStore::new(object_table(&store));
    log.commit_with_expected_version(1, vec![]).await?;
    // A newer version and CURRENT may be unavailable to the old handle.
    store.delete(&Key::from("_timeseries_log/CURRENT")).await?;
    assert_eq!(table.history(Some(1)).await?[0].version, 1);
    Ok(())
}

#[cfg(feature = "datafusion")]
#[tokio::test]
async fn query_plan_keeps_its_own_store_until_it_is_dropped() -> TestResult {
    use datafusion::{physical_plan::collect, prelude::SessionContext};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let session = SessionContext::new();
    let tmp = TempDir::new()?;
    let file = tmp.path().join("input.parquet");
    let mut plans = Vec::new();
    for price in [10.0, 20.0] {
        let store = Arc::new(InMemory::new());
        let mut table =
            TimeSeriesTable::create(object_table(&store), make_basic_table_meta()).await?;
        write_test_parquet(
            &file,
            true,
            false,
            &[TestRow {
                ts_millis: 1000,
                symbol: "ABC",
                price,
            }],
        )?;
        table
            .append(ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&file)?)?.build()?)
            .await?;
        let provider = crate::TsTableProvider::try_new(Arc::new(table))?;
        session.register_table("events", Arc::new(provider))?;
        let plan = session
            .sql("select price from events")
            .await?
            .create_physical_plan()
            .await?;
        session.deregister_table("events")?;
        plans.push((price, plan, Arc::downgrade(&store)));
    }
    for (price, plan, store) in plans {
        let batches = collect(plan, session.task_ctx()).await?;
        let values = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .unwrap();
        assert_eq!(values.value(0), price);
        assert!(
            store.upgrade().is_none(),
            "session retained a dropped scan's store"
        );
    }
    Ok(())
}

#[cfg(feature = "cli")]
#[tokio::test]
async fn remote_export_rejects_directly_constructed_output_locations() -> TestResult {
    let store = Arc::new(InMemory::new());
    let output = storage::OutputLocation {
        storage: object_table(&store).into(),
        rel_path: "report.csv".into(),
    };
    assert!(output.open_export_sink().await.is_err());
    assert!(
        storage::open_output_sink(&output.storage, &output.rel_path)
            .await
            .is_err()
    );
    assert!(storage::OutputLocation::parse("s3://test-bucket/report.csv").is_err());
    Ok(())
}

#[tokio::test]
async fn s3_time_travel_follows_published_parents_across_replacements() -> TestResult {
    use crate::{TableError, TableStateAccessError, VacuumMode};
    use futures::TryStreamExt;

    let store = Arc::new(InMemory::new());
    let mut table = TimeSeriesTable::create(object_table(&store), make_basic_table_meta()).await?;
    table
        .append(sample_batch(vec![0, 60_000], vec![1., 2.])?)
        .await?;
    // A competing writer left a file for the same version. It is not an ancestor.
    store
        .put(
            &Key::from(
                "_timeseries_log/commits/0000000002-00000000-0000-4000-8000-000000000001.json",
            ),
            "orphan".into(),
        )
        .await?;
    table
        .append_keep_new(sample_batch(vec![0], vec![3.])?)
        .await?;
    assert!(
        table
            .state()
            .segments
            .values()
            .any(|s| s.deletion_vector.is_some())
    );
    table.write_checkpoint().await?;
    table.optimize().await?;
    let start = utc_datetime(1970, 1, 1, 0, 0, 0);
    let end = utc_datetime(1970, 1, 1, 0, 2, 0);
    for (version, price) in [(2, 1.), (3, 3.), (4, 3.)] {
        let snapshot = TimeSeriesTable::open_at_version(object_table(&store), version).await?;
        let batches: Vec<_> = snapshot.scan_range(start, end).await?.try_collect().await?;
        let mut prices = Vec::new();
        for batch in batches {
            let column = batch
                .column(2)
                .as_any()
                .downcast_ref::<arrow::array::Float64Array>()
                .ok_or("price")?;
            prices.extend_from_slice(column.values());
        }
        prices.sort_by(f64::total_cmp);
        let mut expected = [price, 2.];
        expected.sort_by(f64::total_cmp);
        assert_eq!(prices, expected);
        assert_eq!(snapshot.history(None).await?.len() as u64, version);
    }
    table.vacuum(chrono::Utc::now(), VacuumMode::Apply).await?;
    assert!(
        matches!(TimeSeriesTable::open_at_version(object_table(&store), 2).await,
        Err(TableError::StateAccess { source }) if matches!(*source, TableStateAccessError::SnapshotExpired { .. }))
    );
    Ok(())
}
