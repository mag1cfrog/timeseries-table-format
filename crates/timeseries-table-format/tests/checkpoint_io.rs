//! Keep this test in its own process because Linux counts reads across all threads.
#![cfg(target_os = "linux")]

use std::{
    fs,
    io::{Seek, SeekFrom, Write},
    num::NonZeroU64,
};
use timeseries_table_format::{IndexKind, IndexSpec, TableLocation, TableMeta, TimeSeriesTable};

fn bytes_read() -> Result<u64, Box<dyn std::error::Error>> {
    Ok(fs::read_to_string("/proc/self/io")?
        .lines()
        .find_map(|line| line.strip_prefix("rchar: "))
        .ok_or("missing rchar counter in /proc/self/io")?
        .parse()?)
}

#[tokio::test]
async fn open_and_retry_bound_checkpoint_and_pointer_reads()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let location = TableLocation::local(root.path());
    let meta = TableMeta::new_time_series(IndexSpec {
        column: "ts".into(),
        entity_columns: vec![],
        kind: IndexKind::Int64 {
            index_granularity: NonZeroU64::MIN,
        },
    });
    let table = TimeSeriesTable::create(location.clone(), meta).await?;
    assert_eq!(table.write_checkpoint().await?, 1);
    let path = root
        .path()
        .join("_timeseries_log/checkpoints/0000000001.checkpoint.parquet");
    let bytes = fs::read(&path)?;
    // This empty checkpoint contains only a magic header and a footer. Move
    // its footer past a sparse gap without changing the represented table.
    const GAP: u64 = 16 * 1024 * 1024;
    let mut file = fs::OpenOptions::new().write(true).open(path)?;
    file.set_len(4)?;
    file.seek(SeekFrom::Start(4 + GAP))?;
    file.write_all(&bytes[4..])?;
    drop(file);

    let before = bytes_read()?;
    let reopened = TimeSeriesTable::open(location.clone()).await?;
    assert_eq!(reopened.state(), table.state());
    assert_eq!(reopened.write_checkpoint().await?, 1);
    let read = bytes_read()? - before;
    assert!(
        read < GAP,
        "open and retry read {read} bytes across a {GAP}-byte gap"
    );

    let latest = root.path().join("_timeseries_log/checkpoints/LATEST");
    let mut pointer = fs::OpenOptions::new().write(true).open(latest)?;
    // A valid version at the start must not hide an oversized remainder.
    pointer.write_all(b"1 ")?;
    pointer.set_len(GAP)?;
    let before = bytes_read()?;
    let open_error = TimeSeriesTable::open(location)
        .await
        .err()
        .ok_or("opened oversized LATEST")?;
    let retry_error = table
        .write_checkpoint()
        .await
        .expect_err("published over oversized LATEST");
    let read = bytes_read()? - before;
    assert!(
        read < 64 * 1024,
        "read {read} bytes to reject oversized LATEST"
    );
    for error in [open_error, retry_error] {
        let message = error.to_string();
        assert!(message.contains("LATEST"));
        assert!(
            message.len() < 1024,
            "oversized pointer leaked into the diagnostic"
        );
    }
    Ok(())
}
