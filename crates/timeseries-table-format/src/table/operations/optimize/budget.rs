//! Cost estimates and admission checks for a sorted rewrite.

use super::optimize_error::EstimateSnafu;
use super::{
    OptimizeError, OptimizeReport, RewritePlan, TimeSeriesTable, add, is_sorted_rewrite_output,
};
use crate::{
    formats::parquet::{EntityRewriteError, rewrite_spill_estimate},
    metadata::schema_compat::{SchemaCompatibilityError, require_table_schema},
    storage,
};
use snafu::ResultExt;
use std::path::Path;

/// A preview of all files selected for one sorted optimization.
///
/// The preview refers to one snapshot. It does not reserve space or lock the table.
/// Re-encoding, dictionary expansion, Arrow IPC overhead and sidecars can change
/// actual disk use. Leave headroom when setting a budget.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OptimizePlan {
    /// Snapshot used to choose the inputs.
    pub starting_version: u64,
    /// Table-relative Parquet paths including compaction and masked inputs.
    pub source_files: Vec<String>,
    /// Visible rows in all selected inputs.
    pub rows_to_rewrite: u64,
    /// Visible rows in mixed files and small single-entity files entering the
    /// sorted layout. Prior sorted outputs remain history even after masking.
    pub pending_rows: u64,
    /// Sum of source Parquet file sizes as a proxy for replacement bytes.
    pub estimated_rewrite_bytes: u64,
    /// Estimated additional disk space for replacements and two generations
    /// of spill files. Excludes existing files, sidecars and the transaction log.
    pub estimated_temporary_bytes: u64,
}

/// Inclusive limits for [sorted optimization](TimeSeriesTable::optimize_sorted_with_budget).
/// A missing limit is unrestricted. These checks apply to estimates before
/// staging, so they cannot guarantee a hard ceiling on disk use.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OptimizeBudget {
    /// Maximum combined size of the source Parquet files.
    pub max_rewrite_bytes: Option<u64>,
    /// Maximum estimated additional space including spill files.
    pub max_temporary_bytes: Option<u64>,
    /// Maximum total visible rows rewritten per pending row. For example,
    /// 10 lets pending rows accumulate until they account for at least 10%
    /// of the rewrite. Skipped for maintenance with no pending rows.
    pub max_rewrite_amplification: Option<u64>,
}

impl OptimizeBudget {
    pub(super) fn exceeded_by(&self, plan: &OptimizePlan) -> bool {
        self.max_rewrite_bytes
            .is_some_and(|limit| plan.estimated_rewrite_bytes > limit)
            || self
                .max_temporary_bytes
                .is_some_and(|limit| plan.estimated_temporary_bytes > limit)
            || self.max_rewrite_amplification.is_some_and(|limit| {
                plan.pending_rows != 0
                    && u128::from(plan.rows_to_rewrite)
                        > u128::from(plan.pending_rows) * u128::from(limit)
            })
    }
}

/// Result of a budgeted optimization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OptimizeOutcome {
    /// The operation committed or had no work to do.
    Completed(OptimizeReport),
    /// A limit was exceeded. No files were staged and no commit was made.
    Deferred(OptimizePlan),
}

impl RewritePlan<'_> {
    pub(super) async fn estimate(
        &self,
        table: &TimeSeriesTable,
    ) -> Result<OptimizePlan, OptimizeError> {
        let mut plan = OptimizePlan {
            starting_version: table.state.version,
            source_files: Vec::new(),
            rows_to_rewrite: 0,
            pending_rows: 0,
            estimated_rewrite_bytes: 0,
            estimated_temporary_bytes: 0,
        };
        for source in self.sources().collect::<Vec<_>>() {
            let bytes = match source.file_size {
                Some(bytes) => bytes,
                None => storage::file_size(table.location().as_ref(), Path::new(&source.path))
                    .await
                    .map_err(|source| EntityRewriteError::Storage { source })
                    .context(EstimateSnafu)?,
            };
            add(
                "estimated_rewrite_bytes",
                &mut plan.estimated_rewrite_bytes,
                bytes,
            )?;
            add(
                "rows_to_rewrite",
                &mut plan.rows_to_rewrite,
                source.row_count,
            )?;
            plan.source_files.push(source.path.clone());
        }
        plan.estimated_temporary_bytes = plan.estimated_rewrite_bytes;
        if let Some(entities) = &self.entities {
            for source in entities.mixed.iter().map(|item| item.source).chain(
                entities
                    .singles
                    .iter()
                    .copied()
                    .filter(|source| !is_sorted_rewrite_output(source)),
            ) {
                add("pending_rows", &mut plan.pending_rows, source.row_count)?;
            }
            let schema = require_table_schema(&table.state.table_meta)?
                .to_arrow_schema()
                .map_err(
                    |source| SchemaCompatibilityError::RegisteredSchemaConversion {
                        source: Box::new(source),
                    },
                )?;
            for source in entities.sources().collect::<Vec<_>>() {
                let spill = rewrite_spill_estimate(table.location(), &source.path, &schema)
                    .await
                    .context(EstimateSnafu)?;
                add(
                    "estimated_temporary_bytes",
                    &mut plan.estimated_temporary_bytes,
                    spill,
                )?;
            }
        }
        table
            .log
            .check_current_version(plan.starting_version)
            .await?;
        Ok(plan)
    }
}
