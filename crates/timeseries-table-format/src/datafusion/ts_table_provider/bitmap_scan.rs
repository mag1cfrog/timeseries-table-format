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
    common::{
        DFSchema, DataFusionError, Result, Statistics, config::ConfigOptions,
        tree_node::TreeNodeRecursion,
    },
    datasource::{
        physical_plan::{FileScanConfig, FileSource, ParquetSource},
        source::{DataSource, DataSourceExec},
    },
    execution::TaskContext,
    functions::core::{
        expr_fn::file_row_index, file_row_index::FileRowIndexFunc,
        input_file_name::InputFileNameFunc,
    },
    logical_expr::Operator,
    physical_expr::{
        EquivalenceProperties, Partitioning, PhysicalExpr,
        expressions::{BinaryExpr, Column, IsNotNullExpr, IsNullExpr, Literal, NotExpr},
        projection::{ProjectionExpr, ProjectionExprs},
        split_conjunction,
    },
    physical_expr_adapter::rewrite::{
        expr_references_scalar_udf, rewrite_file_row_index_expr,
        rewrite_input_file_name_in_projection,
    },
    physical_plan::{
        DisplayFormatType, ExecutionPlan, SendableRecordBatchStream, apply_expression_roots,
        limit::LimitStream,
        metrics::{BaselineMetrics, ExecutionPlanMetricsSet},
        stream::RecordBatchStreamAdapter,
    },
};
use futures::StreamExt;

#[derive(Debug, Clone)]
pub(super) struct VisibilityMask(pub(super) BooleanBuffer);

#[derive(Debug, Clone)]
struct BitmapScan {
    files: Arc<FileScanConfig>,
    parquet: Arc<dyn DataSource>,
    row_number_name: String,
    row_number_index: usize,
    projection: ProjectionExprs,
    schema: SchemaRef,
    limit: Option<usize>,
}

pub(super) fn with_predicate(
    source: ParquetSource,
    predicate: Arc<dyn PhysicalExpr>,
    config: &ConfigOptions,
) -> Result<Arc<dyn FileSource>> {
    if config.execution.parquet.pushdown_filters {
        // Both readers inherit this predicate before their projections diverge.
        // The provider reports Inexact, so the full filter still runs on visible rows.
        let filters = split_conjunction(&predicate)
            .into_iter()
            .filter(|expr| safe_on_deleted_rows(expr.as_ref()))
            .cloned()
            .collect();
        if let Some(source) = source.try_pushdown_filters(filters, config)?.updated_node {
            return Ok(source);
        }
    }
    // With no decode filter, Parquet can still prune by statistics.
    Ok(Arc::new(source.with_predicate(predicate)))
}

fn safe_on_deleted_rows(expr: &dyn PhysicalExpr) -> bool {
    if expr.is::<Column>() || expr.is::<Literal>() {
        return true;
    }
    // Arithmetic, casts and UDFs can fail or have side effects on a hidden row.
    let supported = if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
        matches!(
            binary.op(),
            Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
                | Operator::And
                | Operator::Or
                | Operator::IsDistinctFrom
                | Operator::IsNotDistinctFrom
        )
    } else {
        expr.is::<IsNullExpr>() || expr.is::<IsNotNullExpr>() || expr.is::<NotExpr>()
    };
    supported
        && expr
            .children()
            .iter()
            .all(|child| safe_on_deleted_rows(child.as_ref()))
}

pub(super) fn plan(
    files: FileScanConfig,
    session: &dyn Session,
    limit: Option<usize>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = files.projected_schema()?;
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
    let parquet = files
        .try_swapping_with_projection(&read_projection)?
        .ok_or_else(|| {
            DataFusionError::Internal(
                "Parquet scan requires physical row numbers for deletion vectors".into(),
            )
        })?;
    Ok(DataSourceExec::from_data_source(BitmapScan {
        files: Arc::new(files),
        parquet,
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

impl DataSource for BitmapScan {
    fn open(&self, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        // The provider creates one partition per segment. Keep that assignment so
        // the mask and physical row numbers always belong to the same file.
        let file = self
            .files
            .file_groups
            .get(partition)
            .and_then(|group| group.files().first())
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "missing segment for bitmap scan partition {partition}"
                ))
            })?;
        let mask = file.extensions.get::<VisibilityMask>().cloned();
        let needs_row_numbers = mask.is_some()
            || self
                .projection
                .column_indices()
                .contains(&self.row_number_index);
        let stream = if needs_row_numbers {
            self.parquet.open(partition, ctx)?
        } else {
            self.files.open(partition, ctx)?
        };
        let projection = rewrite_input_file_name_in_projection(
            self.projection.clone(),
            file.object_meta.location.as_ref(),
        )?;
        let projector =
            projection.make_projector_with_schema_metadata(&stream.schema(), &self.schema)?;
        let row_number_index = self.row_number_index;
        let batches = stream.map(move |result| {
            let batch = result?;
            let visible = match &mask {
                Some(mask) => mask.filter(batch, row_number_index)?,
                None => batch,
            };
            projector.project_batch(&visible)
        });
        let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches,
        ));
        Ok(match self.limit {
            Some(limit) => Box::pin(LimitStream::new(
                stream,
                0,
                Some(limit),
                BaselineMetrics::new(&self.metrics(), partition),
            )),
            None => stream,
        })
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn DataSource>>> {
        // Source-dependent expressions need the original path and row number.
        // Ordinary computed expressions can stay above the visibility filter.
        if !projection.iter().any(|p| {
            expr_references_scalar_udf::<FileRowIndexFunc>(&p.expr)
                || expr_references_scalar_udf::<InputFileNameFunc>(&p.expr)
        }) {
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
        write!(f, "Bitmap visibility, ")?;
        self.files.fmt_as(t, f)
    }

    fn output_partitioning(&self) -> Partitioning {
        self.files.output_partitioning()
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
