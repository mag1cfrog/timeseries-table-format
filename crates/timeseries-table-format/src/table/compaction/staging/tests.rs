use super::*;
use crate::{
    LogicalDataType, LogicalField, TableLocation,
    coverage::layout::SEGMENT_COVERAGE_DIR,
    metadata::logical_schema::LogicalTimestampUnit,
    table::{
        compaction::plan_compaction,
        test_util::{TestResult, make_table_meta_with_unit},
    },
};
use arrow::{
    array::{
        ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray,
    },
    compute::concat_batches,
};
use std::sync::Arc;
use tempfile::TempDir;

async fn fixture(
    root: &Path,
) -> Result<(TimeSeriesTable, RecordBatch), Box<dyn std::error::Error>> {
    let mut table = TimeSeriesTable::create(
        TableLocation::local(root),
        make_table_meta_with_unit(LogicalTimestampUnit::Millis),
    )
    .await?;
    let old_columns: Vec<ArrayRef> = vec![
        Arc::new(TimestampMillisecondArray::from(vec![Some(60_000), None])),
        Arc::new(StringArray::from(vec!["AAPL"; 2])),
        Arc::new(Float64Array::from(vec![12.5, 10.0])),
    ];
    table
        .append(RecordBatch::try_new(
            table.state().table_meta.arrow_schema_ref()?,
            old_columns.clone(),
        )?)
        .await?;
    table
        .add_columns(vec![LogicalField {
            name: "volume".into(),
            data_type: LogicalDataType::Int64,
            nullable: true,
            metadata: Default::default(),
        }])
        .await?;
    let schema = table.state().table_meta.arrow_schema_ref()?;
    let new = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(TimestampMillisecondArray::from(vec![180_000, 120_000])),
            Arc::new(StringArray::from(vec!["AAPL"; 2])),
            Arc::new(Float64Array::from(vec![14.5, 13.5])),
            Arc::new(Int64Array::from(vec![Some(23), None])),
        ],
    )?;
    table.append(new.clone()).await?;
    let mut old_columns = old_columns;
    old_columns.push(Arc::new(Int64Array::from(vec![None, None])));
    let old = RecordBatch::try_new(schema.clone(), old_columns)?;
    Ok((table, concat_batches(&schema, [&old, &new])?))
}

#[tokio::test]
async fn planner_merge_preserves_payload_schema_coverage_and_live_snapshot() -> TestResult {
    let temp = TempDir::new()?;
    let (table, expected) = fixture(temp.path()).await?;
    let plan = plan_compaction(table.state(), None)?;
    assert_eq!(plan.len(), 1);
    let staged = stage_plan(&table, &plan, None).await?;
    assert_eq!(staged.groups[0].inputs, plan[0].inputs);
    let meta = &staged.groups[0].outputs[0];
    assert_eq!(meta.row_count, 4);
    assert_eq!(meta.entity_layout, plan[0].inputs[0].entity_layout);
    let sidecar = meta.coverage_path.as_ref().unwrap();
    let coverage = read_entity_coverage_sidecar(table.location(), Path::new(sidecar)).await?;
    assert_eq!(coverage.cardinality(), 3);
    let builder = ParquetRecordBatchStreamBuilder::new(
        storage::open_parquet_reader(table.location().as_ref(), Path::new(&meta.path)).await?,
    )
    .await?;
    assert_eq!(builder.schema(), &expected.schema());
    let batches: Vec<_> = builder.build()?.try_collect().await?;
    assert_eq!(concat_batches(&expected.schema(), &batches)?, expected);
    let output = temp.path().join(&meta.path);
    let sidecar = temp.path().join(sidecar);
    let reopened = TimeSeriesTable::open(table.location().clone()).await?;
    assert_eq!(reopened.state(), table.state());
    drop(staged);
    assert!(!output.exists() && !sidecar.exists());
    Ok(())
}

#[tokio::test]
async fn failed_sidecar_write_cleans_only_attempt_outputs_and_can_retry() -> TestResult {
    let temp = TempDir::new()?;
    let (table, _) = fixture(temp.path()).await?;
    let plan = plan_compaction(table.state(), None)?;
    let location = table.location().as_ref();
    let before = storage::list_files(location, Path::new(SEGMENT_COVERAGE_DIR)).await?;
    storage::inject_write_new_failure(temp.path().join(SEGMENT_COVERAGE_DIR), false);
    assert!(matches!(
        stage_plan(&table, &plan, None).await,
        Err(CompactError::Sidecar { .. })
    ));
    assert_eq!(
        before,
        storage::list_files(location, Path::new(SEGMENT_COVERAGE_DIR)).await?
    );
    assert!(
        storage::list_files(location, Path::new(ENTITY_REWRITE_DATA_DIR))
            .await?
            .is_empty()
    );
    let retry = stage_plan(&table, &plan, None).await?;
    assert_eq!(retry.groups[0].outputs[0].row_count, 4);
    Ok(())
}

#[tokio::test]
async fn rejects_duplicate_stale_and_invalid_counts_before_writing() -> TestResult {
    let temp = TempDir::new()?;
    let (table, _) = fixture(temp.path()).await?;
    let plan = plan_compaction(table.state(), None)?;
    let inputs = &plan[0].inputs;
    let mut stale = inputs[1].clone();
    stale.row_count += 1;
    for group in [
        CompactionGroup {
            inputs: vec![inputs[0]; 2],
            planned_output_count: 1,
        },
        CompactionGroup {
            inputs: vec![inputs[0], &stale],
            planned_output_count: 1,
        },
        CompactionGroup {
            inputs: inputs.clone(),
            planned_output_count: 0,
        },
    ] {
        assert!(matches!(
            stage_plan(&table, &[group], None).await,
            Err(CompactError::Invalid { .. })
        ));
    }
    assert!(!temp.path().join(ENTITY_REWRITE_DATA_DIR).exists());
    Ok(())
}

async fn append_series(
    table: &mut TimeSeriesTable,
    symbol: &str,
    times: Vec<Option<i64>>,
) -> TestResult {
    let rows = times.len();
    let batch = RecordBatch::try_new(
        table.state().table_meta.arrow_schema_ref()?,
        vec![
            Arc::new(TimestampMillisecondArray::from(times)),
            Arc::new(StringArray::from(vec![symbol; rows])),
            Arc::new(Float64Array::from_iter_values((0..rows).map(|i| i as f64))),
        ],
    )?;
    table.append(batch).await?;
    Ok(())
}

#[tokio::test]
async fn planner_split_preserves_null_rows_and_one_key_per_output() -> TestResult {
    let temp = TempDir::new()?;
    let table_meta = make_table_meta_with_unit(LogicalTimestampUnit::Millis);
    let mut table = TimeSeriesTable::create(TableLocation::local(temp.path()), table_meta).await?;
    let times = vec![None, Some(0), Some(60_000), None, None, None];
    append_series(&mut table, "A", times.clone()).await?;
    append_series(&mut table, "B", vec![None, Some(0), None]).await?;
    let target = std::num::NonZeroU64::new(1);
    let plan = plan_compaction(table.state(), target)?;
    assert_eq!(
        plan.iter()
            .map(|g| g.planned_output_count)
            .collect::<Vec<_>>(),
        [6, 3]
    );
    let staged = stage_plan(&table, &plan, target).await?;
    // B has only one non-null index value and cannot form two valid segments.
    assert_eq!(staged.groups.len(), 1);
    let outputs = &staged.groups[0].outputs;
    assert_eq!(
        outputs.iter().map(|o| o.row_count).collect::<Vec<_>>(),
        [2, 4]
    );
    let mut decoded = Vec::new();
    for output in outputs {
        let path = Path::new(&output.path);
        let reader = storage::open_parquet_reader(table.location().as_ref(), path).await?;
        let batches: Vec<_> = ParquetRecordBatchStreamBuilder::new(reader)
            .await?
            .build()?
            .try_collect()
            .await?;
        for batch in batches {
            decoded.extend(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .unwrap()
                    .iter(),
            );
        }
        let sidecar = output.coverage_path.as_ref().unwrap();
        assert_eq!(
            read_entity_coverage_sidecar(table.location(), Path::new(sidecar))
                .await?
                .cardinality(),
            1
        );
    }
    assert_eq!(decoded, times);
    Ok(())
}

#[tokio::test]
async fn stages_many_to_many_and_rolls_back_an_earlier_group_on_late_failure() -> TestResult {
    use std::num::NonZeroU64;
    let temp = TempDir::new()?;
    let mut table = TimeSeriesTable::create(
        TableLocation::local(temp.path()),
        make_table_meta_with_unit(LogicalTimestampUnit::Millis),
    )
    .await?;
    for symbol in ["A", "B"] {
        for i in 0..5 {
            append_series(
                &mut table,
                symbol,
                (0..128).map(|j| Some((i * 128 + j) * 60_000)).collect(),
            )
            .await?;
        }
    }
    let max_size = table
        .state()
        .segments
        .values()
        .filter_map(|s| s.file_size)
        .max()
        .unwrap();
    let target = NonZeroU64::new(max_size * 2);
    let plan = plan_compaction(table.state(), target)?;
    assert_eq!(plan.len(), 2);
    let before =
        storage::list_files(table.location().as_ref(), Path::new(SEGMENT_COVERAGE_DIR)).await?;
    let staged = stage_plan(&table, &plan, target).await?;
    for (group, planned) in staged.groups.iter().zip(&plan) {
        assert_eq!(group.inputs.len(), 5);
        assert_eq!(group.outputs.len() as u64, planned.planned_output_count);
        assert!(group.outputs.len() > 1);
        let sizes: Vec<_> = group.outputs.iter().map(|o| o.row_count).collect();
        assert_eq!(sizes.iter().sum::<u64>(), 640);
        assert!(sizes.iter().max().unwrap() - sizes.iter().min().unwrap() < 20);
    }
    drop(staged);
    let source = temp.path().join(&plan[1].inputs[0].path);
    let contents = std::fs::read(&source)?;
    std::fs::write(&source, b"broken footer")?;
    storage::inject_cleanup_failure(temp.path().join(ENTITY_REWRITE_DATA_DIR));
    storage::inject_cleanup_failure(temp.path().join(SEGMENT_COVERAGE_DIR));
    let Err(CompactError::Cleanup {
        source: cause,
        failures,
    }) = stage_plan(&table, &plan, target).await
    else {
        panic!("expected the staging failure and both cleanup failures");
    };
    assert!(matches!(*cause, CompactError::Inspection { .. }));
    assert_eq!(failures.len(), 2);
    assert!(failures[0].to_string().contains(ENTITY_REWRITE_DATA_DIR));
    assert!(failures[1].to_string().contains(SEGMENT_COVERAGE_DIR));
    assert!(
        storage::list_files(
            table.location().as_ref(),
            Path::new(ENTITY_REWRITE_DATA_DIR)
        )
        .await?
        .is_empty()
    );
    assert_eq!(
        before,
        storage::list_files(table.location().as_ref(), Path::new(SEGMENT_COVERAGE_DIR)).await?
    );
    std::fs::write(source, contents)?;
    assert_eq!(stage_plan(&table, &plan, target).await?.groups.len(), 2);
    Ok(())
}

#[tokio::test]
async fn split_uses_compressed_row_group_sizes_and_outputs_need_no_second_pass() -> TestResult {
    let temp = TempDir::new()?;
    let mut table = TimeSeriesTable::create(
        TableLocation::local(temp.path()),
        make_table_meta_with_unit(LogicalTimestampUnit::Millis),
    )
    .await?;
    // Same row count, but the second row group's prices compress much less.
    const HALF: usize = 8192;
    let mut random = 42u64;
    let prices = (0..2 * HALF).map(|i| {
        if i < HALF {
            return 1.0;
        }
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        random as f64
    });
    let batch = RecordBatch::try_new(
        table.state().table_meta.arrow_schema_ref()?,
        vec![
            Arc::new(TimestampMillisecondArray::from_iter_values(
                (0..2 * HALF).map(|i| i as i64 * 60_000),
            )),
            Arc::new(StringArray::from(vec!["A"; 2 * HALF])),
            Arc::new(Float64Array::from_iter_values(prices)),
        ],
    )?;
    table
        .append(crate::AppendRequest::new(batch).max_rows_per_row_group(HALF))
        .await?;
    let source = table.state().segments.values().next().unwrap();
    let target = std::num::NonZeroU64::new(source.file_size.unwrap().div_ceil(2));
    let plan = plan_compaction(table.state(), target)?;
    assert_eq!(plan[0].planned_output_count, 2);
    let staged = stage_plan(&table, &plan, target).await?;
    let outputs = &staged.groups[0].outputs;
    assert_eq!(outputs.len(), 2);
    assert!(outputs[0].row_count > HALF as u64);
    let mut after = table.state().clone();
    after.segments = outputs
        .iter()
        .map(|o| (o.path.clone(), o.clone()))
        .collect();
    assert!(plan_compaction(&after, target)?.is_empty());
    Ok(())
}
