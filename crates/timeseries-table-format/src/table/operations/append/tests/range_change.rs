use super::*;
use futures::TryStreamExt;

fn ints(values: &[i64]) -> Result<RecordBatch, arrow::error::ArrowError> {
    RecordBatch::try_from_iter([(
        "ts",
        Arc::new(Int64Array::from(values.to_vec())) as ArrayRef,
    )])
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
    assert!(
        stale
            .delete_range(&entity, at(1)?, at(2)?, 3)
            .await
            .is_err()
    );
    assert!(
        table
            .delete_range(&entity, at(1)?, at(2)?, 3)
            .await
            .is_err()
    );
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
