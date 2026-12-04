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
    let staged = stage_merge(&table, &plan[0]).await?;
    let meta = &staged.replacement;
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
        stage_merge(&table, &plan[0]).await,
        Err(MergeError::Sidecar { .. })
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
    let retry = stage_merge(&table, &plan[0]).await?;
    assert_eq!(retry.replacement.row_count, 4);
    Ok(())
}

#[tokio::test]
async fn rejects_duplicate_stale_and_multi_output_groups_before_writing() -> TestResult {
    let temp = TempDir::new()?;
    let (table, _) = fixture(temp.path()).await?;
    let plan = plan_compaction(table.state(), None)?;
    let inputs = &plan[0].inputs;
    let mut stale = inputs[1].clone();
    stale.row_count += 1;
    for group in [
        CompactionGroup {
            inputs: vec![inputs[0]; 2],
            output_files: 1,
        },
        CompactionGroup {
            inputs: vec![inputs[0], &stale],
            output_files: 1,
        },
        CompactionGroup {
            inputs: inputs.clone(),
            output_files: 2,
        },
    ] {
        assert!(matches!(
            stage_merge(&table, &group).await,
            Err(MergeError::Invalid { .. })
        ));
    }
    assert!(!temp.path().join(ENTITY_REWRITE_DATA_DIR).exists());
    Ok(())
}
