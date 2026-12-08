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
    // A full-segment replacement uses ordinary log actions supported by older readers.
    let reopened = crate::metadata::protocol::TEST_READER_FEATURES
        .scope(&[], TimeSeriesTable::open(location))
        .await?;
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
async fn partial_replacements_accumulate_physical_positions_and_preserve_snapshots() -> TestResult {
    let temp = TempDir::new()?;
    let location = TableLocation::local(temp.path());
    let mut table = TimeSeriesTable::create(location.clone(), timestamp_only_meta()).await?;
    let old = table
        .append(
            AppendRequest::new(timestamp_only_batch_with_millis([
                120_000, 0, 60_000, 180_000,
            ])?)
            .max_rows_per_row_group(1),
        )
        .await?;
    let original = table.clone();
    let parquet = temp.path().join(&old.segment_path);
    let bytes = std::fs::read(&parquet)?;
    table
        .append_keep_new(timestamp_only_batch_with_millis([1])?)
        .await?;
    let first_replace = table.clone();
    table
        .append_keep_new(timestamp_only_batch_with_millis([60_001, 2])?)
        .await?;
    let reopened = TimeSeriesTable::open(location.clone()).await?;
    assert_eq!(table.state(), reopened.state());
    assert_eq!(std::fs::read(parquet)?, bytes);
    for (handle, expected) in [
        (&original, vec![0, 60_000, 120_000, 180_000]),
        (&first_replace, vec![1, 60_000, 120_000, 180_000]),
        (&reopened, vec![2, 60_001, 120_000, 180_000]),
    ] {
        let stream = handle
            .scan_range(
                chrono::DateTime::from_timestamp_millis(0).unwrap(),
                chrono::DateTime::from_timestamp_millis(240_000).unwrap(),
            )
            .await?;
        let mut values = Vec::new();
        for batch in stream.try_collect::<Vec<_>>().await? {
            let times = batch
                .column(0)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            values.extend_from_slice(times.values());
        }
        values.sort_unstable();
        assert_eq!(values, expected);
    }
    let masked = &table.state().segments[&old.segment_path];
    assert_eq!(masked.row_count, 2);
    let deleted = masked
        .deletion_vector
        .as_ref()
        .unwrap()
        .read(&location, 2)
        .await?;
    assert_eq!(deleted.present().iter().collect::<Vec<_>>(), vec![1, 2]);
    let replacement_time = chrono::Utc::now() - chrono::Duration::days(1);
    for version in 1..=reopened.state().version {
        crate::table::test_util::set_commit_timestamp(
            temp.path(),
            version,
            replacement_time
                - chrono::Duration::seconds((reopened.state().version - version) as i64),
        )?;
    }
    let historical_vector = first_replace.state().segments[&old.segment_path]
        .deletion_vector
        .as_ref()
        .unwrap();
    let current_vector = masked.deletion_vector.as_ref().unwrap();
    for vector in [historical_vector, current_vector] {
        std::fs::File::options()
            .write(true)
            .open(temp.path().join(&vector.path))?
            .set_times(std::fs::FileTimes::new().set_modified(std::time::SystemTime::UNIX_EPOCH))?;
    }
    let vacuum = reopened
        .vacuum(replacement_time, crate::VacuumMode::Apply)
        .await?;
    assert_eq!(
        vacuum.oldest_retained_version_after,
        first_replace.state().version
    );
    for (vector, version) in [
        (historical_vector, first_replace.state().version),
        (current_vector, reopened.state().version),
    ] {
        assert!(vacuum.artifacts.iter().any(|file| file.path == vector.path
            && file.reason == crate::VacuumArtifactReason::ReferencedByCommit { version }));
    }

    let expired = reopened
        .vacuum(
            replacement_time + chrono::Duration::nanoseconds(1),
            crate::VacuumMode::Apply,
        )
        .await?;
    assert_eq!(
        expired.oldest_retained_version_after,
        reopened.state().version
    );
    assert!(!temp.path().join(&historical_vector.path).exists());
    current_vector.read(&location, masked.row_count).await?;
    let legacy_open = crate::metadata::protocol::TEST_READER_FEATURES
        .scope(&[], TimeSeriesTable::open(location))
        .await;
    assert!(
        legacy_open
            .unwrap_err()
            .to_string()
            .contains("deletion_vectors")
    );
    Ok(())
}

#[tokio::test]
async fn short_deletion_vectors_fail_native_scans_and_legacy_coverage_recovery() -> TestResult {
    for by_entity in [false, true] {
        let temp = TempDir::new()?;
        let mut index = timestamp_only_index();
        if by_entity {
            index.entity_columns = vec!["symbol".into()];
        }
        let mut table = TimeSeriesTable::create(
            TableLocation::local(temp.path()),
            TableMeta::new_time_series(index),
        )
        .await?;
        let batch = time_series_batch(vec![0, 60_000, 120_000], vec!["A"; 3], vec![1.0, 2.0, 3.0])?;
        let old = table.append(batch.clone()).await?;
        table.append_keep_new(batch.slice(0, 1)).await?;

        // Both log counts agree with the deletion bitmap, but omit the final physical row.
        let segment = table
            .state_mut()
            .segments
            .get_mut(&old.segment_path)
            .unwrap();
        segment.row_count = 1;
        segment.deletion_vector.as_mut().unwrap().physical_row_count = 2;
        segment.coverage_path = Some("_coverage/legacy.roar".into());
        let rows = table
            .scan_range(
                chrono::DateTime::from_timestamp_millis(0).unwrap(),
                chrono::DateTime::from_timestamp_millis(180_000).unwrap(),
            )
            .await?
            .try_collect::<Vec<_>>()
            .await;
        let mismatch = "deletion vector specifies 2 rows, Parquet file has 3";
        assert!(rows.unwrap_err().to_string().contains(mismatch));

        table.state_mut().table_coverage = None;
        let err = if by_entity {
            table
                .load_entity_coverage_with_recovery::<AppendError>()
                .await
                .unwrap_err()
        } else {
            table
                .load_global_coverage_with_recovery::<AppendError>()
                .await
                .unwrap_err()
        };
        assert!(err.to_string().contains(mismatch), "{err}");
    }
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
    assert!(
        matches!(stale.append_keep_new(strict).await, Err(TableError::Append {
            source: boxed_source
        }) if matches!(*boxed_source, AppendError::Commit {
                source: CommitError::Conflict { .. }
            }))
    );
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
    table.append_keep_new(incoming).await?;
    let masked = &table.state().segments[&old.segment_path];
    assert_eq!(masked.row_count, 1);
    assert_eq!(
        masked
            .deletion_vector
            .as_ref()
            .unwrap()
            .read(table.location(), 1)
            .await?
            .present()
            .iter()
            .collect::<Vec<_>>(),
        vec![0]
    );
    assert!(
        matches!(&masked.entity_layout, SegmentEntityLayout::Single(identity)
            if identity.components() == [EntityValue::from("A"), EntityValue::from("Y")])
    );
    Ok(())
}

#[tokio::test]
async fn optimize_materializes_visible_rows_with_and_without_entity_columns() -> TestResult {
    for by_entity in [false, true] {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let mut index = timestamp_only_index();
        if by_entity {
            index.entity_columns.push("symbol".into());
        }
        let mut table =
            TimeSeriesTable::create(location.clone(), TableMeta::new_time_series(index)).await?;
        let batch = time_series_batch(vec![120_000, 0, 60_000], vec!["A"; 3], vec![3.0, 1.0, 2.0])?;
        let old = table
            .append(AppendRequest::new(batch.clone()).max_rows_per_row_group(1))
            .await?;
        let original = table.clone();
        let incoming = table
            .append_keep_new(time_series_batch(vec![500], vec!["A"], vec![99.0])?)
            .await?;
        let masked = table.clone();
        let files = coverage_files(temp.path())?;

        let report = table.optimize().await?;
        assert_eq!(
            report.source_segments_replaced,
            if by_entity { 2 } else { 1 }
        );
        assert_eq!(report.replacement_segments_written, 1);
        assert_eq!(
            report.distinct_identities_materialized,
            u64::from(by_entity)
        );
        let rows = if by_entity { 3 } else { 2 };
        assert_eq!((report.rows_read, report.rows_written), (rows, rows));
        assert_eq!(report.committed_version, incoming.committed_version + 1);
        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state(), table.state());
        assert_eq!(
            reopened.state().table_coverage,
            masked.state().table_coverage
        );
        assert!(!reopened.state().segments.contains_key(&old.segment_path));
        let replacement = reopened
            .state()
            .segments
            .values()
            .find(|s| s.path != incoming.segment_path)
            .unwrap();
        assert!(replacement.deletion_vector.is_none());
        if by_entity {
            assert_eq!(reopened.state().segments.len(), 1);
        } else {
            assert_eq!(
                replacement.coverage_path,
                masked.state().segments[&old.segment_path].coverage_path
            );
            assert_eq!(coverage_files(temp.path())?, files);
        }
        let physical = ParquetRecordBatchReaderBuilder::try_new(File::open(
            temp.path().join(&replacement.path),
        )?)?
        .build()?
        .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(
            arrow::compute::concat_batches(&batch.schema(), &physical)?,
            if by_entity {
                time_series_batch(
                    vec![120_000, 60_000, 500],
                    vec!["A"; 3],
                    vec![3.0, 2.0, 99.0],
                )?
            } else {
                time_series_batch(vec![120_000, 60_000], vec!["A"; 2], vec![3.0, 2.0])?
            }
        );

        let start = chrono::DateTime::from_timestamp_millis(0).unwrap();
        let end = chrono::DateTime::from_timestamp_millis(60_000).unwrap();
        for (handle, price) in [(&original, 1.0), (&masked, 99.0), (&reopened, 99.0)] {
            let rows = handle
                .scan_range(start, end)
                .await?
                .try_collect::<Vec<_>>()
                .await?;
            let rows = arrow::compute::concat_batches(&batch.schema(), &rows)?;
            assert_eq!(rows.num_rows(), 1);
            assert_eq!(
                rows.column(2)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .value(0),
                price
            );
        }
        let again = table.optimize().await?;
        assert!(again.no_op);
        assert_eq!(again.committed_version, report.committed_version);
    }
    Ok(())
}

#[tokio::test]
async fn failed_masked_optimization_preserves_shared_coverage_and_removes_new_files() -> TestResult
{
    let temp = TempDir::new()?;
    let location = TableLocation::local(temp.path());
    let mut table = TimeSeriesTable::create(location.clone(), timestamp_only_meta()).await?;
    let old = table.append(timestamp_only_batch(2)?).await?;
    table
        .append_keep_new(timestamp_only_batch_with_millis([1])?)
        .await?;
    let before = table.state().clone();
    let files = data_files(temp.path())?;
    let sidecar = before.segments[&old.segment_path]
        .coverage_path
        .as_deref()
        .unwrap();
    std::fs::write(temp.path().join(sidecar), b"corrupt")?;
    let sidecars = coverage_files(temp.path())?;
    assert!(table.optimize().await.is_err());
    assert_eq!(TimeSeriesTable::open(location).await?.state(), &before);
    assert_eq!(data_files(temp.path())?, files);
    assert_eq!(coverage_files(temp.path())?, sidecars);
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
    assert!(
        matches!(table.append_keep_new(batch.clone()).await, Err(TableError::Append {
            source: boxed_source
        }) if matches!(*boxed_source, AppendError::NullKeepNewIndex { .. }))
    );
    table.append(batch.clone()).await?;
    let old = table.state().clone();
    let duplicate = vec![batch.slice(0, 1), batch.slice(0, 1)];
    assert!(match table.append_keep_new(duplicate).await {
        Err(TableError::Append {
            source: boxed_source,
        }) =>
            matches!(*boxed_source, AppendError::GeneratedSegmentCoverage { source, .. } if matches!(*source, SegmentCoverageError::DuplicateIndexInterval { .. })),
        _ => false,
    });
    assert_eq!(table.state(), &old);
    table.append_keep_new(batch.slice(0, 1)).await?;
    let path = old.segments.keys().next().unwrap();
    let masked = &table.state().segments[path];
    assert_eq!(masked.row_count, 1);
    assert_eq!(
        masked
            .deletion_vector
            .as_ref()
            .unwrap()
            .read(table.location(), 1)
            .await?
            .present()
            .iter()
            .collect::<Vec<_>>(),
        vec![0]
    );
    let live_coverage = masked.coverage_path.clone();
    table.optimize().await?;
    let null_segment = table
        .state()
        .segments
        .values()
        .find(|segment| segment.coverage_path == live_coverage)
        .unwrap();
    assert!(null_segment.deletion_vector.is_none());
    let rows = ParquetRecordBatchReaderBuilder::try_new(File::open(
        temp.path().join(&null_segment.path),
    )?)?
    .build()?
    .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(
        arrow::compute::concat_batches(&batch.schema(), &rows)?,
        batch.slice(1, 1)
    );
    Ok(())
}

#[cfg(feature = "datafusion")]
#[tokio::test]
async fn sql_updates_and_optimize_respect_deletion_vectors() -> TestResult {
    use crate::datafusion::TsTableProvider;
    use datafusion::prelude::SessionContext;
    let temp = TempDir::new()?;
    let mut index = timestamp_only_index();
    index.entity_columns = vec!["symbol".into(), "venue".into()];
    let mut table = TimeSeriesTable::create(
        TableLocation::local(temp.path()),
        TableMeta::new_time_series(index),
    )
    .await?;
    let old = composite_entity_batch(&[
        (0, "A", "X", 1.0),
        (60_000, "A", "X", 2.0),
        (0, "B", "Y", 3.0),
    ])?;
    let original = table
        .append(AppendRequest::new(old).max_rows_per_row_group(1))
        .await?;
    let ctx = SessionContext::new();
    ctx.register_table(
        "prices",
        Arc::new(TsTableProvider::try_new(Arc::new(table.clone()))?),
    )?;
    table
        .append_keep_new(composite_entity_batch(&[(0, "A", "X", 10.0)])?)
        .await?;
    for sql in [
        "SELECT price FROM prices ORDER BY price",
        "SELECT price FROM prices WHERE symbol IN ('A','B') AND price > 0 ORDER BY price LIMIT 3",
    ] {
        let rows = ctx.sql(sql).await?.collect().await?;
        let prices = rows
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect::<Vec<_>>();
        assert_eq!(prices, [2.0, 3.0, 10.0]);
    }
    let counts = ctx
        .sql("SELECT count(*) FROM prices")
        .await?
        .collect()
        .await?;
    assert_eq!(
        counts[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        3
    );
    let update = composite_entity_batch(&[(60_000, "A", "X", 22.0)])?;
    table
        .update_rows(
            RecordBatchIterator::new([Ok(update.clone())], update.schema()),
            vec!["price".into()],
            table.state().version,
        )
        .await?;
    assert!(!table.state().segments.contains_key(&original.segment_path));
    table
        .append_keep_new(composite_entity_batch(&[(60_000, "A", "X", 222.0)])?)
        .await?;
    let mixed = composite_entity_batch(&[
        (120_000, "A", "X", 5.0),
        (180_000, "B", "Y", 6.0),
        (240_000, "C", "Z", 7.0),
    ])?;
    let mixed_report = table.append(mixed).await?;
    table
        .append_keep_new(composite_entity_batch(&[(240_000, "C", "Z", 77.0)])?)
        .await?;
    assert!(
        table.state().segments[&mixed_report.segment_path]
            .deletion_vector
            .is_some()
    );
    table.optimize().await?;
    assert!(
        !table
            .state()
            .segments
            .contains_key(&mixed_report.segment_path)
    );
    let rows = ctx
        .sql("SELECT price FROM prices ORDER BY price")
        .await?
        .collect()
        .await?;
    let prices = rows
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect::<Vec<_>>();
    assert_eq!(prices, [3.0, 5.0, 6.0, 10.0, 77.0, 222.0]);
    Ok(())
}

#[tokio::test]
async fn masked_append_conflict_cleans_sidecars_and_corrupt_masks_fail_closed() -> TestResult {
    let temp = TempDir::new()?;
    let location = TableLocation::local(temp.path());
    let mut table = TimeSeriesTable::create(location.clone(), timestamp_only_meta()).await?;
    let original = table.append(timestamp_only_batch(3)?).await?;
    let mut stale = table.clone();
    table
        .append(timestamp_only_batch_with_millis([180_000])?)
        .await?;
    let files = coverage_files(temp.path())?;
    let data = data_files(temp.path())?;
    let batch = timestamp_only_batch_with_millis([1])?;
    assert!(matches!(stale
        .append_keep_new(AppendRequest::new(batch.clone()).commit_retries(0))
        .await, Err(TableError::Append {
        source: boxed_source
    }) if matches!(*boxed_source, AppendError::Commit {
            source: CommitError::Conflict { .. }
        })));
    assert_eq!(coverage_files(temp.path())?, files);
    assert_eq!(data_files(temp.path())?, data);
    table.append_keep_new(batch).await?;
    let vector = table.state().segments[&original.segment_path]
        .deletion_vector
        .as_ref()
        .unwrap();
    std::fs::write(temp.path().join(&vector.path), b"bad mask")?;
    let reopened = TimeSeriesTable::open(location).await?;
    let scan = reopened
        .scan_range(
            chrono::DateTime::from_timestamp_millis(0).unwrap(),
            chrono::DateTime::from_timestamp_millis(240_000).unwrap(),
        )
        .await?;
    assert!(
        scan.try_collect::<Vec<_>>()
            .await
            .unwrap_err()
            .to_string()
            .contains("checksum mismatch")
    );
    Ok(())
}
