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
async fn open_and_retry_skip_unreferenced_checkpoint_bytes()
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
    let reopened = TimeSeriesTable::open(location).await?;
    assert_eq!(reopened.state(), table.state());
    assert_eq!(reopened.write_checkpoint().await?, 1);
    let read = bytes_read()? - before;
    assert!(
        read < GAP,
        "open and retry read {read} bytes across a {GAP}-byte gap"
    );
    Ok(())
}
