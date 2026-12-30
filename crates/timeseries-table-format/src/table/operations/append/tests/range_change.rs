use super::*;
use futures::TryStreamExt;

fn ints(values: &[i64]) -> Result<RecordBatch, arrow::error::ArrowError> {
    RecordBatch::try_from_iter([(
        "ts",
        Arc::new(Int64Array::from(values.to_vec())) as ArrayRef,
    )])
}

#[tokio::test]
async fn schema_failure_events_distinguish_replacement_from_append() -> TestResult {
    let temp = TempDir::new()?;
    let location = TableLocation::local(temp.path());
    let mut table = TimeSeriesTable::create(location, timestamp_only_meta()).await?;
    table.append(timestamp_only_batch_with_millis([0])?).await?;
    let capture = TraceCapture::default();
    let start = IndexValue::timestamp_nanos(0);
    let end = IndexValue::timestamp_nanos(1);
    assert!(capture.run(table.append(ints(&[0])?)).await.is_err());
    assert!(
        capture
            .run(table.replace_range(ints(&[0])?, &[], start, end, 2))
            .await
            .is_err()
    );

    let events = capture.events();
    let operations = events
        .iter()
        .filter(|event| {
            event.name == "table.append"
                && event.fields.get("outcome").map(String::as_str) == Some("failed")
        })
        .map(|event| event.fields["operation"].as_str())
        .collect::<Vec<_>>();
    assert_eq!(operations, ["append", "replace_range"]);
    Ok(())
}

#[tokio::test]
async fn range_changes_do_not_record_write_diagnostics_on_the_caller() -> TestResult {
    use tracing::{Instrument, field::Empty};

    let temp = TempDir::new()?;
    let location = TableLocation::local(temp.path());
    let index = registered_index(IndexKind::Int64 {
        index_granularity: NonZeroU64::MIN,
    });
    let mut table =
        TimeSeriesTable::create(location.clone(), TableMeta::new_time_series(index)).await?;
    let mut stale = TimeSeriesTable::open(location).await?;
    let capture = TraceCapture::default();
    let input = ints(&[1, 2])?;
    capture
        .run(async {
            let caller = tracing::info_span!(
                target: "timeseries_table_format::table::append",
                "table.append",
                row_count = 900,
                observed_version = Empty,
                committed_version = Empty,
                segment_path = Empty,
                compression = Empty,
                outcome = Empty,
                failure_stage = Empty,
            );
            async {
                table.replace_range(input, &[], 1_i64, 3_i64, 1).await?;
                assert!(stale.delete_range(&[], 1_i64, 3_i64, 1).await.is_err());
                Ok::<_, TableError>(())
            }
            .instrument(caller)
            .await
        })
        .await?;
    let caller = captured_span(&capture, "table.append");
    assert_eq!(
        caller.fields,
        BTreeMap::from([("row_count", "900".to_owned())])
    );
    Ok(())
}

#[tokio::test]
async fn duplicate_intervals_across_whole_or_partial_segments_abort_the_change() -> TestResult {
    let temp = TempDir::new()?;
    let location = TableLocation::local(temp.path());
    let index = registered_index(IndexKind::Int64 {
        index_granularity: NonZeroU64::MIN,
    });
    let mut table =
        TimeSeriesTable::create(location.clone(), TableMeta::new_time_series(index)).await?;
    table.append(ints(&[1, 2])?).await?;
    let published = table.state.clone();
    // Simulate a corrupt snapshot with two physical files covering the same keys.
    let mut duplicate = published.segments.values().next().unwrap().clone();
    let copy = "data/duplicate.parquet";
    std::fs::copy(temp.path().join(&duplicate.path), temp.path().join(copy))?;
    duplicate.path = copy.to_owned();
    table.state.segments.insert(copy.to_owned(), duplicate);
    for end in [2_i64, 3] {
        let err = table.delete_range(&[], 1_i64, end, 2).await.unwrap_err();
        let TableError::RangeChange { source } = err else {
            return Err(err.into());
        };
        let RangeChangeError::Write { source } = *source else {
            return Err((*source).into());
        };
        let keys = u64::try_from(end - 1)?;
        assert!(
            matches!(*source, AppendError::DuplicateRangeKeys { rows, keys: found }
            if found == keys && rows == 2 * u128::from(keys))
        );
    }
    assert_eq!(TimeSeriesTable::open(location).await?.state, published);
    Ok(())
}

#[tokio::test]
async fn raw_bounds_keep_neighboring_rows_and_protect_their_intervals() -> TestResult {
    let temp = TempDir::new()?;
    let location = TableLocation::local(temp.path());
    let index = registered_index(IndexKind::Int64 {
        index_granularity: NonZeroU64::new(10).unwrap(),
    });
    let mut table =
        TimeSeriesTable::create(location.clone(), TableMeta::new_time_series(index)).await?;
    let err = table.delete_range(&[], 0_i64, 1_i64, 0).await.unwrap_err();
    assert!(
        matches!(err, TableError::RangeChange { source } if matches!(*source, RangeChangeError::ZeroVersion))
    );
    let first = table
        .replace_range(ints(&[15, -15, 5, -5])?, &[], -20_i64, 20_i64, 1)
        .await?;
    assert_eq!((first.rows_removed, first.rows_written), (0, 4));
    let before = table.state.clone();
    let data = data_files(temp.path())?;
    let coverage = coverage_files(temp.path())?;
    // -15 is outside [-14, 15), so its interval is still taken.
    let err = table
        .replace_range(ints(&[-14])?, &[], -14_i64, 15_i64, 2)
        .await
        .unwrap_err();
    let TableError::RangeChange { source } = err else {
        return Err(err.into());
    };
    let RangeChangeError::Write { source } = *source else {
        return Err((*source).into());
    };
    assert!(matches!(
        *source,
        AppendError::PersistedIndexIntervalOverlap { .. }
    ));
    let empty = table
        .replace_range(Vec::<RecordBatch>::new(), &[], -14_i64, 15_i64, 2)
        .await
        .unwrap_err();
    assert!(
        matches!(empty, TableError::RangeChange { source } if matches!(*source, RangeChangeError::EmptyReplacement))
    );
    for values in [&[][..], &[15], &[-16], &[1, 2]] {
        assert!(
            table
                .replace_range(ints(values)?, &[], -14_i64, 15_i64, 2)
                .await
                .is_err()
        );
    }
    assert_eq!(table.state, before);
    assert_eq!(coverage_files(temp.path())?, coverage);
    assert_eq!(data_files(temp.path())?, data);
    let change = table
        .replace_range(
            AppendRequest::new(ints(&[1])?)
                .commit_metadata(BTreeMap::from([("why".into(), "fix".into())])),
            &[],
            -14_i64,
            15_i64,
            2,
        )
        .await?;
    assert_eq!(
        (
            change.rows_removed,
            change.rows_written,
            change.committed_version
        ),
        (2, 1, 3)
    );
    assert_eq!(
        table.log.load_commit(3).await?.commit_metadata["why"],
        "fix"
    );
    let deletion = table.delete_range(&[], -15_i64, 1_i64, 3).await?;
    assert_eq!(
        (deletion.rows_removed, deletion.rows_written, deletion.no_op),
        (1, 0, false)
    );
    let empty = table.delete_range(&[], -15_i64, 1_i64, 4).await?;
    assert!(empty.no_op);
    assert_eq!(empty.committed_version, 4);
    let mut current = TimeSeriesTable::open(location.clone()).await?;
    assert_eq!(current.state, table.state);
    let batches = current
        .scan_range(-20_i64, 20_i64)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let mut actual: Vec<_> = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    actual.sort_unstable();
    assert_eq!(actual, [1, 15]);
    let all = current.delete_range(&[], -20_i64, 20_i64, 4).await?;
    assert_eq!(all.rows_removed, 2);
    assert!(current.state.segments.is_empty());
    assert_eq!(
        TimeSeriesTable::open(location.clone()).await?.state,
        current.state
    );
    let old = TimeSeriesTable::open_at_version(location, 2).await?;
    assert_eq!(
        old.scan_range(-20_i64, 20_i64)
            .await?
            .try_collect::<Vec<_>>()
            .await?,
        [ints(&[15, -15, 5, -5])?]
    );
    current.append(ints(&[15, -15, 5, -5])?).await?;
    Ok(())
}

#[tokio::test]
async fn correction_spans_mixed_and_single_segments_and_reuses_physical_positions() -> TestResult {
    let temp = TempDir::new()?;
    let location = TableLocation::local(temp.path());
    let mut index = timestamp_only_index();
    index.entity_columns = vec!["symbol".into(), "venue".into()];
    let mut table =
        TimeSeriesTable::create(location.clone(), TableMeta::new_time_series(index)).await?;
    let first = table
        .append(
            AppendRequest::new(composite_entity_batch(&[
                (120_000, "A", "X", 3.),
                (0, "A", "Y", 10.),
                (0, "A", "X", 1.),
                (60_000, "A", "X", 2.),
            ])?)
            .max_rows_per_row_group(1),
        )
        .await?;
    let second = table
        .append(composite_entity_batch(&[(180_000, "A", "X", 4.)])?)
        .await?;
    let entity = [("venue", "X".into()), ("symbol", "A".into())];
    let at = IndexValue::timestamp_millis;
    for invalid in [
        &entity[..1],
        &[],
        &[("symbol", "A".into()), ("symbol", "X".into())],
        &[("symbol", "A".into()), ("venue", 1_i32.into())],
    ] {
        assert!(
            table
                .delete_range(invalid, at(0)?, at(1)?, 3)
                .await
                .is_err()
        );
    }
    assert!(
        table
            .replace_range(
                composite_entity_batch(&[(0, "A", "Y", 10.)])?,
                &entity,
                at(0)?,
                at(1)?,
                3
            )
            .await
            .is_err()
    );
    let mut stale = table.clone();
    table.delete_range(&entity, at(0)?, at(1)?, 3).await?;
    let outdated = stale
        .delete_range(&entity, at(1)?, at(2)?, 3)
        .await
        .unwrap_err();
    let TableError::RangeChange { source } = outdated else {
        return Err(outdated.into());
    };
    assert!(matches!(
        *source,
        RangeChangeError::Transaction {
            source: CommitError::Conflict {
                expected: 3,
                found: 4,
                ..
            }
        }
    ));
    let mismatch = stale
        .delete_range(&entity, at(1)?, at(2)?, 4)
        .await
        .unwrap_err();
    let TableError::RangeChange { source } = mismatch else {
        return Err(mismatch.into());
    };
    assert!(matches!(
        *source,
        RangeChangeError::SnapshotMismatch {
            expected: 4,
            found: 3
        }
    ));
    let change = table
        .replace_range(
            composite_entity_batch(&[(125_000, "A", "X", 12.)])?,
            &entity,
            at(60_000)?,
            at(180_001)?,
            4,
        )
        .await?;
    assert_eq!((change.rows_removed, change.rows_written), (3, 1));
    assert!(!table.state.segments.contains_key(&second.segment_path));
    let masked = &table.state.segments[&first.segment_path];
    assert_eq!(masked.row_count, 1);
    assert_eq!(
        masked.deletion_vector.as_ref().unwrap().physical_row_count,
        4
    );
    assert_eq!(
        table
            .load_entity_coverage_with_recovery::<AppendError>()
            .await?
            .cardinality(),
        2
    );
    let reopened = TimeSeriesTable::open(location).await?;
    let batches = reopened
        .scan_range(at(0)?, at(240_000)?)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(batches.len(), 2);
    assert!(batches.contains(&composite_entity_batch(&[(0, "A", "Y", 10.)])?));
    assert!(batches.contains(&composite_entity_batch(&[(125_000, "A", "X", 12.)])?));
    Ok(())
}

#[tokio::test]
async fn publication_failure_preserves_previous_snapshot_and_cleans_staged_files() -> TestResult {
    for replace in [false, true] {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let mut table = TimeSeriesTable::create(location.clone(), timestamp_only_meta()).await?;
        table
            .append(timestamp_only_batch_with_millis([0, 60_000])?)
            .await?;
        let coverage = coverage_files(temp.path())?;
        let data = data_files(temp.path())?;
        let commit = temp.path().join(layout::commit_rel_path(3));
        crate::storage::inject_write_new_failure(commit, false);
        let start = IndexValue::timestamp_nanos(0);
        let end = IndexValue::timestamp_nanos(1);
        let result = if replace {
            table
                .replace_range(timestamp_only_batch_with_millis([0])?, &[], start, end, 2)
                .await
        } else {
            table.delete_range(&[], start, end, 2).await
        };
        assert!(result.is_err());
        assert_eq!(table.state.version, 2);
        assert_eq!(TimeSeriesTable::open(location).await?.state, table.state);
        assert_eq!(coverage_files(temp.path())?, coverage);
        assert_eq!(data_files(temp.path())?, data);
    }
    Ok(())
}

#[tokio::test]
async fn table_snapshot_preserves_entities_with_only_null_index_rows() -> TestResult {
    let temp = TempDir::new()?;
    let location = TableLocation::local(temp.path());
    let mut index = registered_index(IndexKind::Int64 {
        index_granularity: NonZeroU64::MIN,
    });
    index.entity_columns = vec!["symbol".into()];
    let mut table =
        TimeSeriesTable::create(location.clone(), TableMeta::new_time_series(index)).await?;
    let batch = |times: Vec<Option<i64>>, symbols: Vec<&str>| {
        RecordBatch::try_from_iter_with_nullable([
            ("ts", Arc::new(Int64Array::from(times)) as ArrayRef, true),
            (
                "symbol",
                Arc::new(StringArray::from(symbols)) as ArrayRef,
                false,
            ),
        ])
    };
    table
        .append(batch(
            vec![Some(1), None, Some(1), Some(1)],
            vec!["A", "A", "B", "C"],
        )?)
        .await?;
    let identity = EntityIdentity::try_new(vec!["A".into()])?;
    // First leave A's null row in a mixed segment. Later delete A's last
    // indexed row from another segment, outside the original segment's bounds.
    for start in [1_i64, 100] {
        if start == 100 {
            table.append(batch(vec![Some(start)], vec!["A"])?).await?;
        }
        let report = table
            .delete_range(
                &[("symbol", "A".into())],
                start,
                start + 1,
                table.state.version,
            )
            .await?;
        assert_eq!(report.rows_removed, 1);
        let fresh = TimeSeriesTable::open(location.clone()).await?;
        let snapshot = fresh
            .load_entity_coverage_with_recovery::<AppendError>()
            .await?;
        let rebuilt = fresh
            .recover_entity_coverage_from_segments::<AppendError>()
            .await?;
        assert_eq!(snapshot, rebuilt);
        assert!(snapshot.get(&identity).is_some_and(Coverage::is_empty));
    }
    table
        .delete_range(&[("symbol", "B".into())], 1_i64, 2_i64, table.state.version)
        .await?;
    let snapshot = table
        .load_entity_coverage_with_recovery::<AppendError>()
        .await?;
    assert_eq!(
        snapshot,
        table
            .recover_entity_coverage_from_segments::<AppendError>()
            .await?
    );
    assert_eq!(snapshot.identity_count(), 2);
    Ok(())
}

#[tokio::test]
async fn local_lock_contention_discards_both_kinds_of_range_changes() -> TestResult {
    let temp = TempDir::new()?;
    let location = TableLocation::local(temp.path());
    let mut table = TimeSeriesTable::create(location.clone(), timestamp_only_meta()).await?;
    table
        .append(timestamp_only_batch_with_millis([0, 60_000])?)
        .await?;
    let data = data_files(temp.path())?;
    let coverage = coverage_files(temp.path())?;
    let start = IndexValue::timestamp_nanos(0);
    let end = IndexValue::timestamp_nanos(1);
    let _lock = table.log.acquire_commit_lock().await?;
    let deletion = table.delete_range(&[], start.clone(), end.clone(), 2).await;
    let replacement = table
        .replace_range(timestamp_only_batch_with_millis([0])?, &[], start, end, 2)
        .await;
    for result in [deletion, replacement] {
        let err = result.unwrap_err();
        let TableError::RangeChange { source } = err else {
            return Err(err.into());
        };
        let RangeChangeError::Write { source } = *source else {
            return Err((*source).into());
        };
        assert!(matches!(
            *source,
            AppendError::Commit {
                source: CommitError::CommitInProgress { .. }
            }
        ));
    }
    assert_eq!(table.state.version, 2);
    assert_eq!(TimeSeriesTable::open(location).await?.state, table.state);
    assert_eq!(data_files(temp.path())?, data);
    assert_eq!(coverage_files(temp.path())?, coverage);
    Ok(())
}
