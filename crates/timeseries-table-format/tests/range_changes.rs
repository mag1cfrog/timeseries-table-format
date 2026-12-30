//! Concurrent corrections through the public API. Set TTF_S3_TEST_ROOT to
//! include an isolated prefix on an S3 endpoint in addition to local files.
use std::{num::NonZeroU64, sync::Arc};

use arrow::array::{ArrayRef, Int64Array, RecordBatch};
use futures::TryStreamExt;
use timeseries_table_format::{prelude::*, storage::StorageLocation, transaction_log::CommitError};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn ticks(values: Vec<i64>) -> arrow::error::Result<RecordBatch> {
    RecordBatch::try_from_iter([("tick", Arc::new(Int64Array::from(values)) as ArrayRef)])
}

async fn compete(location: TableLocation) -> TestResult {
    let meta = TableMeta::new_time_series(IndexSpec {
        column: "tick".into(),
        entity_columns: vec![],
        kind: IndexKind::Int64 {
            index_granularity: NonZeroU64::MIN,
        },
    });
    let mut table = TimeSeriesTable::create(location.clone(), meta).await?;
    table.append(ticks(vec![0, 1, 3, 4])?).await?;
    let mut other = TimeSeriesTable::open(location.clone()).await?;
    let (deletion, replacement) = tokio::join!(
        table.delete_range(&[], 1_i64, 4_i64, 2),
        other.replace_range(ticks(vec![2])?, &[], 1_i64, 4_i64, 2),
    );
    let (winner, loser, expected) = match (deletion, replacement) {
        (Ok(report), Err(err)) => (report, err, vec![0, 4]),
        (Err(err), Ok(report)) => (report, err, vec![0, 2, 4]),
        result => return Err(format!("expected one winner, got {result:?}").into()),
    };
    assert_eq!((winner.rows_removed, winner.committed_version), (2, 3));
    let mut cause: &(dyn std::error::Error + 'static) = &loser;
    while let Some(next) = cause.source() {
        cause = next;
    }
    // A local writer can find the publication lock occupied before
    // CURRENT advances. S3 resolves the race with a conditional update.
    match cause.downcast_ref::<CommitError>() {
        Some(CommitError::Conflict {
            expected: 2,
            found: 3,
            ..
        }) => {}
        Some(CommitError::CommitInProgress { .. })
            if matches!(location.storage(), StorageLocation::Local(_)) => {}
        _ => return Err(loser.into()),
    }
    let mut fresh = TimeSeriesTable::open(location.clone()).await?;
    assert_eq!(fresh.state().version, 3);
    assert_eq!(
        fresh.coverage_ratio_for_range(0_i64, 5_i64).await?,
        expected.len() as f64 / 5.
    );
    let mut values = Vec::new();
    let mut stream = fresh.scan_range(0_i64, 5_i64).await?;
    while let Some(batch) = stream.try_next().await? {
        values.extend_from_slice(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("missing Int64 tick column")?
                .values(),
        );
    }
    values.sort_unstable();
    assert_eq!(values, expected);
    let baseline = TimeSeriesTable::open_at_version(location, 2).await?;
    assert_eq!(
        baseline
            .scan_range(0_i64, 5_i64)
            .await?
            .try_collect::<Vec<_>>()
            .await?,
        [ticks(vec![0, 1, 3, 4])?]
    );
    fresh
        .replace_range(ticks(vec![1, 2, 3])?, &[], 1_i64, 4_i64, 3)
        .await?;
    assert_eq!(fresh.coverage_ratio_for_range(0_i64, 5_i64).await?, 1.);
    fresh.delete_range(&[], 0_i64, 5_i64, 4).await?;
    assert_eq!(fresh.coverage_ratio_for_range(0_i64, 5_i64).await?, 0.);
    Ok(())
}

#[tokio::test]
async fn range_changes_have_one_winner() -> TestResult {
    let dir = tempfile::TempDir::new()?;
    compete(TableLocation::local(dir.path())).await?;
    #[cfg(feature = "s3")]
    if let Ok(prefix) = std::env::var("TTF_S3_TEST_ROOT") {
        assert!(prefix.starts_with("s3://"));
        let path = format!("{}/{}", prefix.trim_end_matches('/'), uuid::Uuid::new_v4());
        compete(TableLocation::parse(&path)?).await?;
    }
    Ok(())
}
