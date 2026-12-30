mod bitmap_scan;
mod scan_union;
mod segment_pruning;
#[cfg(test)]
mod tests;
mod timestamp_pruning;

use crate::storage::{file_size, normalize_relative_storage_path};

use std::collections::HashSet;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use arrow::datatypes::{DataType, SchemaRef};
use async_trait::async_trait;
use bytes::Bytes;
use futures::{FutureExt, future::BoxFuture};
use parquet::{
    arrow::{
        arrow_reader::ArrowReaderOptions, async_reader::AsyncFileReader, parquet_to_arrow_schema,
    },
    errors::{ParquetError, Result as ParquetResult},
    file::metadata::ParquetMetaData,
};

use datafusion::catalog::Session;
use datafusion::catalog::TableProvider;
use datafusion::common::DFSchema;

use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{
    DefaultParquetFileReaderFactory, ParquetFileReaderFactory, ParquetRowSelection,
};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::{DataFusionError, Result as DFResult};
use object_store::path::Path as ObjectStorePath;

use datafusion::logical_expr::{Expr, Operator};

use datafusion::logical_expr::TableProviderFilterPushDown;

use crate::metadata::index::{IndexKind, IndexSpec};
use crate::metadata::schema_compat::validate_file_metadata;
use crate::table::{TableSnapshot, TimeSeriesTable};
use crate::transaction_log::SegmentMeta;
use crate::transaction_log::TableState;
use datafusion::logical_expr::utils::{conjunction, expr_to_columns};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::expressions::lit;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::scalar::ScalarValue;
use tokio::sync::RwLock;

/// DataFusion table provider for a timeseries table schema.
///
/// The schema is captured when the provider is constructed. If the table schema
/// evolves, re-register a new provider to pick up the updated schema.
#[derive(Debug)]
pub struct TsTableProvider {
    table: Arc<TimeSeriesTable>,
    schema: SchemaRef,
    mode: SnapshotMode,
}

#[derive(Debug)]
enum SnapshotMode {
    Latest(RwLock<Arc<TableState>>),
    Fixed,
}

/// Creates Parquet readers that validate stored metadata against the table schema.
#[derive(Debug)]
struct TableReaderFactory {
    inner: DefaultParquetFileReaderFactory,
    table_schema: Option<SchemaRef>,
    _scan_store: Arc<crate::storage::ScanStore>,
}

impl ParquetFileReaderFactory for TableReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> DFResult<Box<dyn AsyncFileReader + Send>> {
        let Some(schema) = &self.table_schema else {
            return self
                .inner
                .create_reader(partition_index, file, metadata_size_hint, metrics);
        };
        let path = file.object_meta.location.to_string();
        let expected_rows = file
            .extensions
            .get::<bitmap_scan::VisibilityMask>()
            .map(|mask| mask.0.len());
        let inner = self
            .inner
            .create_reader(partition_index, file, metadata_size_hint, metrics)?;
        Ok(Box::new(TableReader {
            inner,
            table_schema: Arc::clone(schema),
            path,
            expected_rows,
        }))
    }
}

struct TableReader {
    inner: Box<dyn AsyncFileReader + Send>,
    table_schema: SchemaRef,
    path: String,
    expected_rows: Option<usize>,
}

impl AsyncFileReader for TableReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        self.inner.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        self.inner.get_byte_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        async move {
            let metadata = self.inner.get_metadata(options).await?;
            let footer = metadata.file_metadata();
            if let Some(rows) = self.expected_rows {
                crate::formats::parquet::deletion_vector::validate_physical_row_count(
                    rows,
                    footer.num_rows(),
                )
                .map_err(|error| ParquetError::General(format!("{}: {error}", self.path)))?;
            }
            let file_schema =
                parquet_to_arrow_schema(footer.schema_descr(), footer.key_value_metadata())?;
            validate_file_metadata(&self.table_schema, &file_schema)
                .map_err(|error| ParquetError::General(format!("{}: {error}", self.path)))?;
            Ok(metadata)
        }
        .boxed()
    }
}

/// Wrap a generic error for DataFusion APIs.
fn df_external<E>(e: E) -> DataFusionError
where
    E: std::error::Error + Send + Sync + 'static,
{
    DataFusionError::External(Box::new(e))
}

fn metadata_pruning_expr(
    expr: &Expr,
    index: &IndexSpec,
    schema: &SchemaRef,
) -> DFResult<Option<Expr>> {
    if is_exact_entity_equality(expr, index, schema) {
        return Ok(Some(expr.clone()));
    }

    if let Expr::BinaryExpr(binary) = expr
        && matches!(binary.op, Operator::And | Operator::Or)
    {
        let left = metadata_pruning_expr(&binary.left, index, schema)?;
        let right = metadata_pruning_expr(&binary.right, index, schema)?;
        return Ok(if binary.op == Operator::And {
            match (left, right) {
                (Some(left), Some(right)) => Some(left.and(right)),
                (left @ Some(_), None) | (None, left @ Some(_)) => left,
                (None, None) => None,
            }
        } else {
            left.zip(right).map(|(left, right)| left.or(right))
        });
    }

    let mut columns = HashSet::new();
    expr_to_columns(expr, &mut columns)?;
    Ok(
        (!columns.is_empty() && columns.iter().all(|column| column.name == index.column))
            .then(|| expr.clone()),
    )
}

fn is_exact_entity_equality(expr: &Expr, index: &IndexSpec, schema: &SchemaRef) -> bool {
    let Expr::BinaryExpr(binary) = expr else {
        return false;
    };
    if binary.op != Operator::Eq {
        return false;
    }
    let (column, literal) = match (&*binary.left, &*binary.right) {
        (Expr::Column(column), Expr::Literal(literal, _))
        | (Expr::Literal(literal, _), Expr::Column(column)) => (column, literal),
        _ => return false,
    };
    entity_literal_matches(column.name.as_str(), literal, index, schema)
}

fn entity_literal_matches(
    column: &str,
    literal: &ScalarValue,
    index: &IndexSpec,
    schema: &SchemaRef,
) -> bool {
    if !index.entity_columns.iter().any(|entity| entity == column) {
        return false;
    }
    let Ok(field) = schema.field_with_name(column) else {
        return false;
    };
    matches!(
        (field.data_type(), literal),
        (DataType::Utf8, ScalarValue::Utf8(Some(_)))
            | (DataType::LargeUtf8, ScalarValue::LargeUtf8(Some(_)))
            | (DataType::Int32, ScalarValue::Int32(Some(_)))
            | (DataType::Int64, ScalarValue::Int64(Some(_)))
            | (DataType::UInt64, ScalarValue::UInt64(Some(_)))
    )
}

impl TsTableProvider {
    /// Creates a new provider backed by the given `TimeSeriesTable`.
    pub fn try_new(table: Arc<TimeSeriesTable>) -> DFResult<Self> {
        let cached = Arc::new(table.state().clone());
        Self::with_mode(table, SnapshotMode::Latest(RwLock::new(cached)))
    }

    /// Register a fixed version. Every new scan checks retention and uses the
    /// original schema and files, even when a writer advances the table.
    pub fn try_from_snapshot(snapshot: TableSnapshot) -> DFResult<Self> {
        Self::with_mode(Arc::new(snapshot.0), SnapshotMode::Fixed)
    }

    fn with_mode(table: Arc<TimeSeriesTable>, mode: SnapshotMode) -> DFResult<Self> {
        table
            .state()
            .table_meta
            .ensure_read_compatible()
            .map_err(df_external)?;
        let schema = table
            .state()
            .table_meta
            .arrow_schema_ref()
            .map_err(df_external)?;

        Ok(Self {
            table,
            schema,
            mode,
        })
    }

    async fn latest_state(&self, cache: &RwLock<Arc<TableState>>) -> DFResult<Arc<TableState>> {
        let current_version = self.table.current_version().await.map_err(df_external)?;
        {
            let cached = cache.read().await;
            if cached.version == current_version {
                return Ok(Arc::clone(&cached));
            }
        }
        let state = Arc::new(self.table.load_latest_state().await.map_err(df_external)?);
        *cache.write().await = Arc::clone(&state);
        Ok(state)
    }

    async fn segment_file_size(&self, seg: &SegmentMeta) -> datafusion::error::Result<u64> {
        if let Some(sz) = seg.file_size {
            return Ok(sz);
        }

        let sz = file_size(self.table.location().storage(), Path::new(&seg.path))
            .await
            .map_err(|source| {
                df_external(source).context(format!(
                    "missing segment file size; failed to inspect {}",
                    seg.path
                ))
            })?;
        Ok(sz)
    }

    /// Return the ordered-index column name from the table's index spec.
    fn index_column_name(&self) -> &str {
        self.table.index_spec().column.as_str()
    }

    fn prune_segments_by_metadata<'a>(
        &self,
        segments: Vec<&'a SegmentMeta>,
        metadata_filters: &[Expr],
        pruning_predicate: &Arc<dyn PhysicalExpr>,
    ) -> DFResult<Vec<&'a SegmentMeta>> {
        if metadata_filters.is_empty() {
            return Ok(segments);
        }

        segment_pruning::prune_segments(
            &self.schema,
            self.table.index_spec(),
            segments,
            pruning_predicate,
        )
    }
}

#[async_trait]
impl TableProvider for TsTableProvider {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> datafusion::datasource::TableType {
        datafusion::datasource::TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        // Inexact: we may prune files, and Parquet may prune row groups/pages,
        // but DataFusion will still apply the filter for correctness.
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    #[tracing::instrument(
        name = "table.scan.plan",
        level = "debug",
        skip_all,
        fields(
            snapshot_version = tracing::field::Empty,
            total_candidate_segments = tracing::field::Empty,
            selected_segments = tracing::field::Empty,
            pruned_segments = tracing::field::Empty,
            filter_count = filters.len(),
            projection_column_count = tracing::field::Empty,
            limit = tracing::field::Empty
        )
    )]
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr], // may include all WHERE predicates
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let span = tracing::Span::current();
        if let Some(projection) = projection {
            span.record("projection_column_count", projection.len());
        }
        if let Some(limit) = limit {
            span.record("limit", limit);
        }

        // 1) Get a snapshot (TableState) from core table
        let latest;
        let snapshot = match &self.mode {
            SnapshotMode::Latest(cache) => {
                latest = self.latest_state(cache).await?;
                latest.as_ref()
            }
            SnapshotMode::Fixed => {
                self.table
                    .ensure_snapshot_retained()
                    .await
                    .map_err(df_external)?;
                self.table.state()
            }
        };
        snapshot
            .table_meta
            .ensure_read_compatible()
            .map_err(df_external)?;
        if snapshot
            .table_meta
            .arrow_schema_ref()
            .map_err(df_external)?
            != self.schema
        {
            return Err(DataFusionError::Plan(
                "Table schema changed; re-register the table with a new TsTableProvider before planning another scan".to_string()
            ));
        }
        span.record("snapshot_version", snapshot.version);

        for segment in snapshot.segments.values() {
            segment
                .validate_bounds(&self.table.index_spec().kind)
                .map_err(df_external)?;
        }

        let segments = snapshot.segments_sorted_by_index().map_err(df_external)?;
        let total_candidate_segments = segments.len();
        span.record("total_candidate_segments", total_candidate_segments);

        let df_schema = DFSchema::try_from(self.schema().as_ref().clone())?;
        let exact_predicate = conjunction(filters.to_vec())
            .map(|p| state.create_physical_expr(p, &df_schema))
            .transpose()?
            .unwrap_or_else(|| lit(true));

        let metadata_filters = filters
            .iter()
            .map(|filter| metadata_pruning_expr(filter, self.table.index_spec(), &self.schema))
            .collect::<DFResult<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();

        let pruning_filters = if matches!(self.table.index_spec().kind, IndexKind::Timestamp { .. })
        {
            let index_column = self.index_column_name();
            let index_type = self.schema.field_with_name(index_column)?.data_type();
            metadata_filters
                .iter()
                .cloned()
                .map(|filter| {
                    timestamp_pruning::normalize_timestamp_predicate(
                        filter,
                        index_column,
                        index_type,
                    )
                })
                .collect::<DFResult<Vec<_>>>()?
        } else {
            metadata_filters.clone()
        };
        let pruning_predicate = if pruning_filters.as_slice() == filters {
            Arc::clone(&exact_predicate)
        } else {
            conjunction(pruning_filters)
                .map(|p| state.create_physical_expr(p, &df_schema))
                .transpose()?
                .unwrap_or_else(|| lit(true))
        };

        // Build Parquet scan plan (DataSourceExec + ParquetSource)
        let scan_store = Arc::new(
            self.table
                .location()
                .scan_object_store(state.runtime_env())?,
        );
        let table_prefix = &scan_store.prefix;
        let selected =
            self.prune_segments_by_metadata(segments, &metadata_filters, &pruning_predicate)?;
        span.record("selected_segments", selected.len());
        span.record(
            "pruned_segments",
            total_candidate_segments.saturating_sub(selected.len()),
        );
        let mut parquet_groups = Vec::new();
        let mut bitmap_groups = Vec::new();
        for seg in selected {
            let file_size = self.segment_file_size(seg).await?;
            let (key, _) =
                normalize_relative_storage_path(Path::new(&seg.path)).map_err(df_external)?;
            let location = ObjectStorePath::parse(format!("{table_prefix}/{key}"))?;
            // Preserve the filesystem path; the string constructor percent-encodes it.
            let pf = PartitionedFile::new_from_meta(object_store::ObjectMeta {
                location,
                last_modified: chrono::DateTime::UNIX_EPOCH,
                size: file_size,
                e_tag: None,
                version: None,
            });

            let selection = seg
                .visible_row_selection(self.table.location())
                .await
                .map_err(df_external)?;
            let file = if let Some(selection) = selection {
                if let Some(mask) = selection.as_mask() {
                    let file = pf.with_extension(bitmap_scan::VisibilityMask(mask.clone()));
                    bitmap_groups.push(FileGroup::new(vec![file]));
                    continue;
                }
                pf.with_extension(ParquetRowSelection::new(selection))
            } else {
                pf
            };
            parquet_groups.push(FileGroup::new(vec![file]));
        }

        let schema_has_metadata = !self.schema.metadata().is_empty()
            || self
                .schema
                .flattened_fields()
                .iter()
                .any(|field| !field.metadata().is_empty());
        let scan_config = |groups, validate_footer, limit| -> DFResult<_> {
            let mut source = ParquetSource::new(Arc::clone(&self.schema))
                .with_predicate(Arc::clone(&exact_predicate));
            let validate = validate_footer || schema_has_metadata;
            if validate || scan_store.is_private() {
                let store = state.runtime_env().object_store(&scan_store.url)?;
                source = source.with_parquet_file_reader_factory(Arc::new(TableReaderFactory {
                    inner: DefaultParquetFileReaderFactory::new(store),
                    table_schema: validate.then(|| Arc::clone(&self.schema)),
                    _scan_store: scan_store.clone(),
                }));
            }
            Ok(
                FileScanConfigBuilder::new(scan_store.url.clone(), Arc::new(source))
                    .with_projection_indices(projection.cloned())?
                    .with_file_groups(groups)
                    .with_limit(limit)
                    .build(),
            )
        };

        let mut scans: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
        let limit = limit.filter(|_| filters.is_empty());
        if parquet_groups.is_empty() && bitmap_groups.is_empty() {
            // Downstream sort and aggregate plans need at least one partition.
            parquet_groups.push(FileGroup::new(vec![]));
        }
        if !parquet_groups.is_empty() {
            let config = scan_config(parquet_groups, false, limit)?;
            scans.push(DataSourceExec::from_data_source(config));
        }
        if !bitmap_groups.is_empty() {
            // Parquet uses the full predicate for pruning. Row filters and limits
            // must see only the rows that survive the visibility bitmap.
            let config = scan_config(bitmap_groups, true, None)?;
            scans.push(bitmap_scan::plan(config, state, limit)?);
        }
        scan_union::combine(scans)
    }
}
