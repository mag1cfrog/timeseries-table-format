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
        #[cfg(feature = "datafusion")]
        registration: uuid::Uuid::new_v4(),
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
