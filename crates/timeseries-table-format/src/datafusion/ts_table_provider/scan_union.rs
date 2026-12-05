//! DataFusion 55 pushes only narrowing projections through UnionExec. File
//! names and row numbers must reach the individual scans even in a wide SELECT.
use std::{fmt, sync::Arc};

use datafusion::{
    common::{Result, config::ConfigOptions, tree_node::TreeNodeRecursion},
    execution::TaskContext,
    physical_expr::PhysicalExpr,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
        filter_pushdown::{FilterDescription, FilterPushdownPhase},
        projection::{ProjectionExec, make_with_child},
        union::UnionExec,
    },
};

use super::bitmap_scan::projects_file_name_or_row_index;

#[derive(Debug)]
struct FileScanUnion(Arc<dyn ExecutionPlan>);

pub(super) fn combine(scans: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
    let multiple = scans.len() > 1;
    let plan = UnionExec::try_new(scans)?;
    Ok(if multiple {
        Arc::new(FileScanUnion(plan))
    } else {
        plan
    })
}

impl DisplayAs for FileScanUnion {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "FileScanUnion")
    }
}

impl ExecutionPlan for FileScanUnion {
    fn name(&self) -> &str {
        "FileScanUnion"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.0.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.0.children()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        combine(children)
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.0.apply_expressions(f)
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.0.execute(partition, ctx)
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        self.0.benefits_from_input_partitioning()
    }

    fn supports_limit_pushdown(&self) -> bool {
        true
    }

    // Keep the residual filter above the union when only the plain scan accepts
    // it. File-dependent projections can then reach both scans before filtering.
    fn gather_filters_for_pushdown(
        &self,
        phase: FilterPushdownPhase,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        self.0.gather_filters_for_pushdown(phase, filters, config)
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if !projects_file_name_or_row_index(projection.projection_expr()) {
            return self.0.try_swapping_with_projection(projection);
        }
        let inputs = self
            .children()
            .into_iter()
            .map(|child| make_with_child(projection, child))
            .collect::<Result<_>>()?;
        UnionExec::try_new(inputs).map(Some)
    }
}
