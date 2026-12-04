use super::*;
use futures::TryStreamExt;

#[tokio::test]
async fn keep_new_publishes_replacements_and_new_keys_in_one_commit() -> TestResult {
    let temp = TempDir::new()?;
    let location = TableLocation::local(temp.path());
    let mut index = timestamp_only_index();
    index.entity_columns = vec!["symbol".into(), "venue".into()];
    let mut table =
        TimeSeriesTable::create(location.clone(), TableMeta::new_time_series(index)).await?;
    let original = composite_entity_batch(&[(0, "A", "X", 1.0), (0, "A", "Y", 2.0)])?;
    let first = table.append(original.clone()).await?;
    let second = table
        .append(composite_entity_batch(&[(10, "B", "X", 3.0)])?)
        .await?;
    let untouched = table
        .append(composite_entity_batch(&[(120_000, "A", "X", 4.0)])?)
        .await?;
    let before = table.clone();

    // Incoming raw bounds are disjoint from both replaced files but share their minute.
    let incoming = composite_entity_batch(&[
        (900, "A", "Y", 10.0),
        (800, "B", "X", 20.0),
        (700, "A", "X", 30.0),
        (60_000, "A", "Y", 40.0),
    ])?;
    let report = table
        .append_keep_new(
            AppendRequest::new(incoming.clone())
                .commit_metadata(BTreeMap::from([("job".into(), "replay".into())])),
        )
        .await?;
    assert_eq!(report.row_count, 4);
    assert_eq!(report.committed_version, before.state().version + 1);
    let reopened = TimeSeriesTable::open(location).await?;
    assert_eq!(reopened.state(), table.state());
    assert_eq!(table.state().segments.len(), 2);
    assert!(table.state().segments.contains_key(&untouched.segment_path));
    assert!(table.state().segments.contains_key(&report.segment_path));
    let log = table.log.load_commit(report.committed_version).await?;
    assert_eq!(
        log.commit_metadata.get("job").map(String::as_str),
        Some("replay")
    );
    for path in [first.segment_path, second.segment_path] {
        assert!(log.actions.contains(&LogAction::RemoveSegment { path }));
    }

    let start = chrono::DateTime::from_timestamp_millis(0).unwrap();
    let end = chrono::DateTime::from_timestamp_millis(120_000).unwrap();
    let live = reopened
        .scan_range(start, end)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(
        arrow::compute::concat_batches(&incoming.schema(), &live)?,
        incoming
    );
    let old = before
        .scan_range(start, end)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(old.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    assert!(old.contains(&original));
    let coverage = table
        .load_entity_coverage_with_recovery::<AppendError>()
        .await?;
    assert_eq!(coverage.cardinality(), 5);
    Ok(())
}

#[tokio::test]
async fn keep_new_rejects_partial_global_segment_without_leaving_artifacts() -> TestResult {
    let temp = TempDir::new()?;
    let location = TableLocation::local(temp.path());
    let mut table = TimeSeriesTable::create(location.clone(), timestamp_only_meta()).await?;
    table
        .append_keep_new(timestamp_only_batch_with_millis([0])?)
        .await?;
    let partial = table
        .append(timestamp_only_batch_with_millis([60_000, 120_000])?)
        .await?;
    let original = table.state().clone();
    let data = data_files(temp.path())?;
    let coverage = coverage_files(temp.path())?;
    let error = table
        .append_keep_new(timestamp_only_batch_with_millis([1, 60_001, 180_000])?)
        .await
        .unwrap_err();
    assert!(matches!(error, TableError::Append {
        source: AppendError::PartialSegmentReplacement { segment_path, matched_rows: 1, segment_rows: 2 }
    } if segment_path == partial.segment_path));
    assert_eq!(table.state(), &original);
    assert_eq!(TimeSeriesTable::open(location).await?.state(), &original);
    assert_eq!(data_files(temp.path())?, data);
    assert_eq!(coverage_files(temp.path())?, coverage);
    Ok(())
}

#[tokio::test]
async fn keep_new_recomputes_replacements_after_a_concurrent_append() -> TestResult {
    let temp = TempDir::new()?;
    let location = TableLocation::local(temp.path());
    let mut winner = TimeSeriesTable::create(location, timestamp_only_meta()).await?;
    let mut stale = winner.clone();
    let original = winner.append(timestamp_only_batch(1)?).await?;
    let incoming = timestamp_only_batch_with_millis([1, 60_001])?;
    let strict = AppendRequest::new(incoming.clone()).commit_retries(0);
    assert!(matches!(
        stale.append_keep_new(strict).await,
        Err(TableError::Append {
            source: AppendError::Commit {
                source: CommitError::Conflict { .. }
            }
        })
    ));
    let report = stale.append_keep_new(incoming).await?;
    assert_eq!(report.starting_version, original.committed_version);
    assert_eq!(stale.state().segments.len(), 1);
    assert!(stale.state().segments.contains_key(&report.segment_path));
    Ok(())
}

#[tokio::test]
async fn keep_new_cannot_replace_a_different_entity_in_the_same_interval() -> TestResult {
    let temp = TempDir::new()?;
    let mut index = timestamp_only_index();
    index.entity_columns = vec!["symbol".into(), "venue".into()];
    let mut table = TimeSeriesTable::create(
        TableLocation::local(temp.path()),
        TableMeta::new_time_series(index),
    )
    .await?;
    let old = table
        .append(composite_entity_batch(&[
            (0, "A", "X", 1.0),
            (0, "A", "Y", 2.0),
        ])?)
        .await?;
    let incoming = composite_entity_batch(&[(1, "A", "X", 10.0), (1, "A", "Z", 20.0)])?;
    assert!(matches!(
        table.append_keep_new(incoming).await,
        Err(TableError::Append {
            source: AppendError::PartialSegmentReplacement {
                matched_rows: 1,
                segment_rows: 2,
                ..
            }
        })
    ));
    assert_eq!(table.current_version().await?, old.committed_version);
    assert!(table.state().segments.contains_key(&old.segment_path));
    Ok(())
}

#[tokio::test]
async fn keep_new_rejects_missing_input_keys_and_preserves_old_rows_without_keys() -> TestResult {
    let temp = TempDir::new()?;
    let mut table = TimeSeriesTable::create(
        TableLocation::local(temp.path()),
        TableMeta::new_time_series(timestamp_only_index()),
    )
    .await?;
    let schema = Arc::new(Schema::new(vec![Field::new(
        "ts",
        DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
        true,
    )]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(TimestampMillisecondArray::from(vec![
            Some(0),
            None,
        ]))],
    )?;
    assert!(matches!(
        table.append_keep_new(batch.clone()).await,
        Err(TableError::Append {
            source: AppendError::NullKeepNewIndex { .. }
        })
    ));
    table.append(batch.clone()).await?;
    let old = table.state().clone();
    let duplicate = vec![batch.slice(0, 1), batch.slice(0, 1)];
    assert!(
        matches!(table.append_keep_new(duplicate).await, Err(TableError::Append {
        source: AppendError::GeneratedSegmentCoverage { source, .. }
    }) if matches!(*source, SegmentCoverageError::DuplicateIndexInterval { .. }))
    );
    assert!(matches!(
        table.append_keep_new(batch.slice(0, 1)).await,
        Err(TableError::Append {
            source: AppendError::PartialSegmentReplacement {
                matched_rows: 1,
                segment_rows: 2,
                ..
            }
        })
    ));
    assert_eq!(table.state(), &old);
    Ok(())
}
