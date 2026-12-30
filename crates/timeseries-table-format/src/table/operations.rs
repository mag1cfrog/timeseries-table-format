//! High-level operations on [`TimeSeriesTable`](super::TimeSeriesTable).

mod add_columns;
pub mod append;
mod compact;
mod coverage;
mod create;
mod open;
mod optimize;
mod scan;
mod state_access;
pub(crate) mod update_prepare;
pub(crate) mod update_rewrite;
mod update_rows;
mod vacuum;

pub use crate::transaction_log::CheckpointError;
pub use add_columns::AddColumnsError;
pub use append::{
    AppendCommitReport, AppendReport, AppendWriter, AppendWriterOptions, ExistingRowPolicy,
    KeepExistingAppendReport, RangeChangeError, RangeChangeReport, error::AppendError,
};
pub use compact::CompactReport;
pub use coverage::CoverageQueryError;
pub use create::CreateTableError;
pub use open::OpenTableError;
pub use optimize::{OptimizeBudget, OptimizeError, OptimizeOutcome, OptimizePlan, OptimizeReport};
pub use scan::ScanError;
pub use state_access::TableStateAccessError;
pub use update_prepare::{
    KeyValue as UpdateKeyValue, KeyViolation as UpdateKeyViolation,
    PrepareError as UpdatePreparationError, UpdateKey,
};
pub use update_rewrite::RewriteError as UpdateRewriteError;
pub use update_rows::{UpdateRowsError, UpdateRowsReport};
pub use vacuum::{
    VacuumArtifact, VacuumArtifactDisposition, VacuumArtifactReason, VacuumError, VacuumMode,
    VacuumReport,
};
