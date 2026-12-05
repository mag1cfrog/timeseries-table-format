//! DataFusion 55 expands file-level Parquet row selections into runs. For
//! fragmented masks, gather visibility by Parquet's physical row numbers one
//! decoded batch at a time. Keep the regular Parquet reader and its pruning.
use std::{fmt, sync::Arc};

use arrow::{
    array::{Array, BooleanArray, Int64Array, RecordBatch},
    buffer::BooleanBuffer,
    compute::filter_record_batch,
    datatypes::SchemaRef,
};
use datafusion::{
    catalog::Session,
    common::{DFSchema, DataFusionError, Result, Statistics, tree_node::TreeNodeRecursion},
    datasource::{
        physical_plan::{FileScanConfig, FileStreamBuilder},
        source::{DataSource, DataSourceExec},
    },
    execution::TaskContext,
    functions::core::{
        expr_fn::file_row_index, file_row_index::FileRowIndexFunc,
        input_file_name::InputFileNameFunc,
    },
    physical_expr::{
        EquivalenceProperties, Partitioning, PhysicalExpr,
        projection::{ProjectionExpr, ProjectionExprs},
    },
    physical_expr_adapter::rewrite::{
        expr_references_scalar_udf, rewrite_file_row_index_expr,
        rewrite_input_file_name_in_projection,
    },
    physical_plan::{
        DisplayFormatType, ExecutionPlan, SendableRecordBatchStream, apply_expression_roots,
        coop::cooperative,
        limit::LimitStream,
        metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricValue},
        stream::RecordBatchStreamAdapter,
    },
};
use futures::StreamExt;

#[derive(Debug, Clone)]
pub(super) struct VisibilityMask(pub(super) BooleanBuffer);

#[derive(Debug, Clone)]
struct BitmapScan {
    parquet: Arc<FileScanConfig>,
    row_number_name: String,
    row_number_index: usize,
    projection: ProjectionExprs,
    schema: SchemaRef,
    limit: Option<usize>,
}

pub(super) fn plan(
    mut parquet: FileScanConfig,
    session: &dyn Session,
    limit: Option<usize>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = parquet.projected_schema()?;
    let row_number_index = schema.fields().len();
    let mut row_number_name = "__physical_row_number".to_owned();
    while schema.column_with_name(&row_number_name).is_some() {
        row_number_name.push('_');
    }
    let projection =
        ProjectionExprs::from_indices(&(0..row_number_index).collect::<Vec<_>>(), &schema);
    let row_number = session.create_physical_expr(
        file_row_index(),
        &DFSchema::try_from(schema.as_ref().clone())?,
    )?;
    let read_projection = ProjectionExprs::new(
        projection
            .iter()
            .cloned()
            .chain([ProjectionExpr::new(row_number, &row_number_name)]),
    );
    parquet.file_source = parquet
        .file_source()
        .try_pushdown_projection(&read_projection)?
        .ok_or_else(|| {
            DataFusionError::Internal(
                "Parquet scan requires physical row numbers for deletion vectors".into(),
            )
        })?;
    Ok(DataSourceExec::from_data_source(BitmapScan {
        parquet: Arc::new(parquet),
        row_number_name,
        row_number_index,
        projection,
        schema,
        limit,
    }))
}

impl VisibilityMask {
    fn filter(&self, batch: RecordBatch, row_number_index: usize) -> Result<RecordBatch> {
        let rows = batch
            .column(row_number_index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                DataFusionError::Internal("expected Int64 Parquet row numbers".into())
            })?;
        let keep = rows
            .values()
            .iter()
            .map(|&row| {
                let pos = usize::try_from(row)
                    .ok()
                    .filter(|&pos| pos < self.0.len())
                    .ok_or_else(|| {
                        DataFusionError::Execution(
                            "Parquet row number exceeds deletion vector bounds".into(),
                        )
                    })?;
                Ok(self.0.value(pos))
            })
            .collect::<Result<BooleanBuffer>>()?;
        Ok(filter_record_batch(&batch, &BooleanArray::new(keep, None))?)
    }
}

pub(super) fn projects_file_name_or_row_index(projection: &ProjectionExprs) -> bool {
    projection.iter().any(|p| {
        expr_references_scalar_udf::<FileRowIndexFunc>(&p.expr)
            || expr_references_scalar_udf::<InputFileNameFunc>(&p.expr)
    })
}

impl BitmapScan {
    fn open_parquet(
        &self,
        partition: usize,
        ctx: &TaskContext,
    ) -> Result<SendableRecordBatchStream> {
        let config = &self.parquet;
        let store = ctx.runtime_env().object_store(&config.object_store_url)?;
        let batch_size = config
            .batch_size
            .unwrap_or_else(|| ctx.session_config().batch_size());
        let source = config.file_source().with_batch_size(batch_size);
        let morselizer = source.create_morselizer(store, config, partition)?;

        // FileStream measures batches before masking and projection. Keep its
        // scan timings and let the visible stream report its own output.
        let file_metrics = ExecutionPlanMetricsSet::new();
        let stream = FileStreamBuilder::new(config)
            .with_partition(partition)
            .with_morselizer(morselizer)
            .with_metrics(&file_metrics)
            .build()?;
        for metric in file_metrics.clone_inner().iter() {
            if !matches!(
                metric.value(),
                MetricValue::OutputRows(_)
                    | MetricValue::OutputBatches(_)
                    | MetricValue::OutputBytes(_)
            ) {
                source.metrics().register(Arc::clone(metric));
            }
        }
        Ok(Box::pin(cooperative(stream)))
    }
}

impl DataSource for BitmapScan {
    fn open(&self, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        // The provider creates one partition per segment. Keep that assignment so
        // the mask and physical row numbers always belong to the same file.
        let file = self
            .parquet
            .file_groups
            .get(partition)
            .and_then(|group| group.files().first())
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "missing segment for bitmap scan partition {partition}"
                ))
            })?;
        let mask = file
            .extensions
            .get::<VisibilityMask>()
            .cloned()
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "missing visibility mask for {}",
                    file.object_meta.location
                ))
            })?;
        let stream = self.open_parquet(partition, &ctx)?;
        let projection = rewrite_input_file_name_in_projection(
            self.projection.clone(),
            file.object_meta.location.as_ref(),
        )?;
        let projector =
            projection.make_projector_with_schema_metadata(&stream.schema(), &self.schema)?;
        let row_number_index = self.row_number_index;
        let metrics = BaselineMetrics::new(&self.metrics(), partition);
        let elapsed_compute = metrics.elapsed_compute().clone();
        let batches = stream.map(move |result| {
            let batch = result?;
            let _timer = elapsed_compute.timer();
            let visible = mask.filter(batch, row_number_index)?;
            projector.project_batch(&visible)
        });
        let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches,
        ));
        Ok(Box::pin(LimitStream::new(stream, 0, self.limit, metrics)))
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn DataSource>>> {
        // Source-dependent expressions need the original path and row number.
        // Ordinary computed expressions can stay above the visibility filter.
        if !projects_file_name_or_row_index(projection) {
            return Ok(None);
        }
        let schema = Arc::new(projection.project_schema(&self.schema)?);
        let projection = self
            .projection
            .try_merge(projection)?
            .try_map_exprs(|expr| {
                rewrite_file_row_index_expr(expr, &self.row_number_name, self.row_number_index)
            })?;
        Ok(Some(Arc::new(Self {
            schema,
            projection,
            ..self.clone()
        })))
    }

    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let separator = match t {
            DisplayFormatType::TreeRender => "\n",
            DisplayFormatType::Default | DisplayFormatType::Verbose => ", ",
        };
        write!(
            f,
            "Bitmap visibility{separator}output={}{separator}",
            self.projection
        )?;
        if let Some(limit) = self.limit {
            write!(f, "limit={limit}{separator}")?;
        }
        self.parquet.fmt_as(t, f)
    }

    fn output_partitioning(&self) -> Partitioning {
        self.parquet.output_partitioning()
    }

    fn eq_properties(&self) -> EquivalenceProperties {
        EquivalenceProperties::new(Arc::clone(&self.schema))
    }

    fn partition_statistics(&self, _: Option<usize>) -> Result<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema)))
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn DataSource>> {
        Some(Arc::new(Self {
            limit,
            ..self.clone()
        }))
    }

    fn fetch(&self) -> Option<usize> {
        self.limit
    }

    fn metrics(&self) -> ExecutionPlanMetricsSet {
        self.parquet.metrics()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        if self.parquet.apply_expressions(f)? == TreeNodeRecursion::Stop {
            return Ok(TreeNodeRecursion::Stop);
        }
        apply_expression_roots(self.projection.iter().map(|p| &p.expr), f)
    }
}
