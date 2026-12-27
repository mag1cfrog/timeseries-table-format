use super::*;

fn denied_limits(plan: &OptimizePlan) -> [OptimizeBudget; 3] {
    [
        OptimizeBudget {
            max_rewrite_bytes: Some(plan.estimated_rewrite_bytes - 1),
            ..Default::default()
        },
        OptimizeBudget {
            max_temporary_bytes: Some(plan.estimated_temporary_bytes - 1),
            ..Default::default()
        },
        OptimizeBudget {
            max_rewrite_amplification: Some(2),
            ..Default::default()
        },
    ]
}

#[tokio::test]
async fn later_days_across_the_key_range_wait_for_the_rewrite_budget() -> TestResult {
    use parquet::file::reader::{FileReader, SerializedFileReader};

    let temp = TempDir::new()?;
    let root = temp.path();
    let location = TableLocation::local(root);
    let mut table = TimeSeriesTable::create(
        location.clone(),
        make_table_meta_with_unit(LogicalTimestampUnit::Millis),
    )
    .await?;
    for day in 0..2 {
        append_mixed_source(
            &mut table,
            root,
            &format!("data/{day}.parquet"),
            day * 86_400_000,
        )
        .await?;
    }
    let original = table.optimize_sorted().await?;
    assert_eq!(original.replacement_segments_written, 1);
    let old = table.state().segments.values().next().unwrap().path.clone();
    let mut stale = table.clone();
    let incoming = append_mixed_source(&mut table, root, "data/2.parquet", 2 * 86_400_000).await?;
    let snapshot = table.state().clone();
    let before = files_below(root)?;
    // The output failure must still be armed after preview and all deferrals.
    crate::storage::inject_output_finish_failure(root.join(layout::SORTED_ENTITY_REWRITE_DATA_DIR));
    let plan = table.plan_optimize_sorted().await?;
    assert_eq!(plan.starting_version, snapshot.version);
    assert_eq!(plan.source_files, [incoming, old]);
    assert_eq!((plan.rows_to_rewrite, plan.pending_rows), (12, 4));
    let mut bytes = 0;
    let mut uncompressed = 0;
    for path in snapshot.segments.keys() {
        let file = std::fs::File::open(root.join(path))?;
        bytes += file.metadata()?.len();
        let reader = SerializedFileReader::new(file)?;
        for group in reader.metadata().row_groups() {
            uncompressed += u64::try_from(group.total_byte_size())?;
        }
    }
    assert_eq!(plan.estimated_rewrite_bytes, bytes);
    assert_eq!(plan.estimated_temporary_bytes, bytes + 2 * uncompressed);

    for budget in denied_limits(&plan) {
        assert_eq!(
            table.optimize_sorted_with_budget(budget).await?,
            OptimizeOutcome::Deferred(plan.clone())
        );
        assert_eq!(table.state(), &snapshot);
        assert_eq!(files_below(root)?, before);
    }
    let exact = OptimizeBudget {
        max_rewrite_bytes: Some(bytes),
        max_temporary_bytes: Some(plan.estimated_temporary_bytes),
        max_rewrite_amplification: Some(3),
    };
    assert!(table.optimize_sorted_with_budget(exact).await.is_err());
    assert_eq!(table.state(), &snapshot);
    assert_eq!(files_below(root)?, before);

    for result in [
        stale.plan_optimize_sorted().await.map(|_| ()),
        stale
            .optimize_sorted_with_budget(denied_limits(&plan)[0])
            .await
            .map(|_| ()),
    ] {
        assert!(matches!(result, Err(TableError::Optimize { source })
            if matches!(source.as_ref(), OptimizeError::Commit { source: CommitError::Conflict { .. } })));
    }
    let OptimizeOutcome::Completed(report) = table.optimize_sorted_with_budget(exact).await? else {
        panic!("inclusive limits must admit the rewrite");
    };
    assert_eq!(report.source_segments_replaced, 2);
    assert_eq!(report.rows_written, plan.rows_to_rewrite);
    assert_eq!(report.committed_version, plan.starting_version + 1);
    let mut reopened = TimeSeriesTable::open(location).await?;
    assert_eq!(reopened.state(), table.state());
    let empty = reopened.plan_optimize_sorted().await?;
    assert!(empty.source_files.is_empty());
    assert_eq!(
        (
            empty.estimated_rewrite_bytes,
            empty.estimated_temporary_bytes
        ),
        (0, 0)
    );
    let zero = OptimizeBudget {
        max_rewrite_bytes: Some(0),
        max_temporary_bytes: Some(0),
        max_rewrite_amplification: Some(0),
    };
    assert_eq!(
        reopened.optimize_sorted_with_budget(zero).await?,
        OptimizeOutcome::Completed(OptimizeReport::no_op(report.committed_version))
    );
    Ok(())
}

#[tokio::test]
async fn preview_counts_unknown_sizes_and_never_reads_distant_files() -> TestResult {
    let temp = TempDir::new()?;
    let root = temp.path();
    let mut table = TimeSeriesTable::create(
        TableLocation::local(root),
        make_table_meta_with_unit(LogicalTimestampUnit::Millis),
    )
    .await?;
    append_mixed_source(&mut table, root, "data/ab.parquet", 0).await?;
    table.optimize_sorted().await?;
    let old = table.state().segments.keys().next().unwrap().clone();
    std::fs::remove_file(root.join(old))?;
    let path = "data/yz.parquet";
    write_arrow_parquet_with_unit(
        &root.join(path),
        TimeUnit::Millisecond,
        &[Some(120_000), Some(120_000)],
        &["Y", "Z"],
        &[1.0, 2.0],
    )?;
    append_parquet_fixture(&mut table, path).await?;
    let mixed = table
        .state
        .segments
        .values_mut()
        .find(|s| s.entity_layout == SegmentEntityLayout::Mixed)
        .unwrap();
    let bytes = std::fs::metadata(root.join(&mixed.path))?.len();
    mixed.file_size = None;
    let path = mixed.path.clone();
    let plan = table.plan_optimize_sorted().await?;
    assert_eq!(plan.source_files, [path]);
    assert_eq!(plan.estimated_rewrite_bytes, bytes);
    assert!(matches!(
        table
            .optimize_sorted_with_budget(OptimizeBudget {
                max_rewrite_bytes: Some(bytes - 1),
                ..Default::default()
            })
            .await?,
        OptimizeOutcome::Deferred(_)
    ));
    Ok(())
}
