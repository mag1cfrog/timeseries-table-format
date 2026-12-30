//! Convenience prelude.
//!
//! The `timeseries-table-format` crate is the supported public entry point.
//! Downstream code can import its common types from this module.

pub use crate::coverage;
pub use crate::{
    AddColumnsError, AppendCommitReport, AppendError, AppendReport, AppendRequest, AppendWriter,
    AppendWriterOptions, CompactError, CompactReport, CoverageQueryError, CreateTableError,
    ExistingRowPolicy, IndexKind, IndexSpec, IndexSpecError, IndexValue, IndexValueError,
    IntoRecordBatchReader, KeepExistingAppendReport, LogicalDataType, LogicalField, LogicalSchema,
    OpenTableError, OptimizeBudget, OptimizeError, OptimizeOutcome, OptimizePlan, OptimizeReport,
    ParquetCompression, ParseTimeIndexGranularityError, RangeChangeError, RangeChangeReport,
    ScanError, SchemaEvolutionError, TableError, TableLocation, TableMeta, TableProtocolError,
    TableSnapshot, TableStateAccessError, TimeIndexGranularity, TimeSeriesTable, UpdateKey,
    UpdateKeyValue, UpdateKeyViolation, UpdatePreparationError, UpdateRewriteError,
    UpdateRowsError, UpdateRowsReport, VacuumArtifact, VacuumArtifactDisposition,
    VacuumArtifactReason, VacuumError, VacuumMode, VacuumReport, validate_index_range,
};
