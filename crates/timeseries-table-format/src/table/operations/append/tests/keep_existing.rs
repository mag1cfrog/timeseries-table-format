use super::*;

#[tokio::test]
async fn keep_existing_full_replay_publishes_nothing() -> TestResult {
    let temp = TempDir::new()?;
    let location = TableLocation::local(temp.path());
    let mut table = TimeSeriesTable::create(location.clone(), timestamp_only_meta()).await?;
    let original = table.append(timestamp_only_batch(2)?).await?;
    let data_before = data_files(temp.path())?;
    let coverage_before = coverage_files(temp.path())?;

    let replay = AppendRequest::new(timestamp_only_batch_with_millis([1, 60_001])?)
        .commit_metadata(BTreeMap::from([("job".into(), "retry".into())]));
    let report = table.append_keep_existing(replay).await?;
    assert_eq!(report.rows_skipped, 2);
    assert!(report.appended_segment.is_none());
    let reopened = TimeSeriesTable::open(location).await?;
    assert_eq!(reopened.state().version, original.committed_version);
    assert_eq!(data_files(temp.path())?, data_before);
    assert_eq!(coverage_files(temp.path())?, coverage_before);

    assert!(
        matches!(table.append_keep_existing(timestamp_only_batch(0)?).await, Err(TableError::Append {
            source: boxed_source
        }) if matches!(*boxed_source, AppendError::EmptyInput))
    );
    Ok(())
}

#[tokio::test]
async fn keep_existing_writes_only_uncovered_composite_keys() -> TestResult {
    let temp = TempDir::new()?;
    let mut index = timestamp_only_index();
    index.entity_columns = vec!["symbol".into(), "venue".into()];
    let mut table = TimeSeriesTable::create(
        TableLocation::local(temp.path()),
        TableMeta::new_time_series(index),
    )
    .await?;
    let original = composite_entity_batch(&[(0, "A", "X", 1.0)])?;
    let first = table.append_keep_existing(original.clone()).await?;
    assert_eq!(first.rows_skipped, 0);
    let first_segment = first.appended_segment.unwrap();

    let expected = composite_entity_batch(&[
        (2, "A", "Y", 2.0),
        (60_000, "A", "X", 3.0),
        (120_000, "A", "X", 4.0),
    ])?;
    let mixed = composite_entity_batch(&[
        (2, "A", "Y", 2.0),
        (999, "A", "X", 9.0),
        (60_000, "A", "X", 3.0),
    ])?;
    let report = table
        .append_keep_existing(vec![mixed, expected.slice(2, 1)])
        .await?;
    assert_eq!(report.rows_skipped, 1);
    let segment = report.appended_segment.unwrap();
    assert_eq!(segment.row_count, 3);
    assert_eq!(
        segment.committed_version,
        first_segment.committed_version + 1
    );
    for (path, expected) in [
        (first_segment.segment_path, original),
        (segment.segment_path, expected),
    ] {
        let batches =
            ParquetRecordBatchReaderBuilder::try_new(File::open(temp.path().join(path))?)?
                .build()?
                .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(
            arrow::compute::concat_batches(&expected.schema(), &batches)?,
            expected
        );
    }
    Ok(())
}

#[tokio::test]
async fn full_entity_replay_tracks_no_new_keys() -> TestResult {
    let temp = TempDir::new()?;
    let mut index = timestamp_only_index();
    index.entity_columns = vec!["symbol".into(), "venue".into()];
    let mut table = TimeSeriesTable::create(
        TableLocation::local(temp.path()),
        TableMeta::new_time_series(index),
    )
    .await?;
    let batch = composite_entity_batch(&[(0, "A", "X", 1.0), (0, "B", "Y", 2.0)])?;
    table.append(batch.clone()).await?;
    let mut filter = KeepExistingFilter::load(&table).await?;
    assert_eq!(
        filter
            .retain_uncovered(batch, table.index_spec())?
            .num_rows(),
        0
    );
    assert!(matches!(filter, KeepExistingFilter::ByEntity { seen, .. } if seen.is_empty()));
    Ok(())
}

#[tokio::test]
async fn keep_existing_counts_every_occurrence_of_a_stored_key() -> TestResult {
    let temp = TempDir::new()?;
    let mut table =
        TimeSeriesTable::create(TableLocation::local(temp.path()), timestamp_only_meta()).await?;
    table.append(timestamp_only_batch(1)?).await?;
    let data_before = data_files(temp.path())?;
    let input = vec![
        timestamp_only_batch_with_millis([0, 1])?,
        timestamp_only_batch_with_millis([2])?,
    ];
    let report = table.append_keep_existing(input).await?;
    assert_eq!(report.rows_skipped, 3);
    assert!(report.appended_segment.is_none());
    assert_eq!(table.current_version().await?, 2);
    assert_eq!(data_files(temp.path())?, data_before);
    Ok(())
}

#[tokio::test]
async fn keep_existing_rejects_null_index_before_publishing() -> TestResult {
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
    assert!(
        matches!(table.append_keep_existing(batch).await, Err(TableError::Append {
            source: boxed_source
        }) if matches!(*boxed_source, AppendError::NullKeepExistingIndex { .. }))
    );
    assert_eq!(table.current_version().await?, 1);
    assert!(data_files(temp.path())?.is_empty());
    Ok(())
}

#[tokio::test]
async fn keep_existing_checks_snapshot_before_reporting_full_replay() -> TestResult {
    let temp = TempDir::new()?;
    let location = TableLocation::local(temp.path());
    let mut table = TimeSeriesTable::create(location.clone(), timestamp_only_meta()).await?;
    table.append(timestamp_only_batch(1)?).await?;
    let mut stale = TimeSeriesTable::open(location).await?;
    table
        .append(timestamp_only_batch_with_millis([60_000])?)
        .await?;
    assert!(
        matches!(stale.append_keep_existing(timestamp_only_batch(1)?).await, Err(TableError::Append {
            source: boxed_source
        }) if matches!(*boxed_source, AppendError::Commit {
                source: CommitError::Conflict {
                    expected: 2,
                    found: 3,
                    ..
                }
            }))
    );
    Ok(())
}

#[tokio::test]
async fn contiguous_uncovered_rows_share_the_input_price_buffer() -> TestResult {
    let temp = TempDir::new()?;
    let mut table = TimeSeriesTable::create(
        TableLocation::local(temp.path()),
        TableMeta::new_time_series(timestamp_only_index()),
    )
    .await?;
    let input = time_series_batch(
        vec![0, 120_000, 60_000, 180_000],
        vec!["A"; 4],
        vec![10.0, 12.0, 11.0, 13.0],
    )?;
    table
        .append(vec![input.slice(0, 1), input.slice(3, 1)])
        .await?;
    let expected = input.slice(1, 2);
    let mut filter = KeepExistingFilter::load(&table).await?;
    let retained = filter.retain_uncovered(input, table.index_spec())?;
    assert_eq!(retained, expected);
    let price_buffer =
        |batch: &RecordBatch| batch.column_by_name("price").unwrap().to_data().buffers()[0].clone();
    assert!(price_buffer(&retained).ptr_eq(&price_buffer(&expected)));
    Ok(())
}
