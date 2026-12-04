from ._native import (
    __version__,
    AppendReport,
    CommitHistoryEntry,
    UpdateRowsReport,
    ConflictError,
    DataFusionError,
    DuplicateIndexIntervalError,
    IndexIntervalOverlapError,
    OptimizeReport,
    refresh_logging_cache,
    SchemaMismatchError,
    Session,
    StorageError,
    TimeSeriesTable,
    TimeseriesTableError,
    VacuumArtifact,
    VacuumApplyError,
    VacuumReport,
)

def enable_notebook_display(
    *,
    max_rows: int = 20,
    max_cols: int = 50,
    max_cell_chars: int = 2000,
    align: str = "right",
) -> bool: ...
def disable_notebook_display() -> bool: ...
def load_notebook_display_config(path: str) -> bool: ...

__all__ = [
    "__version__",
    "AppendReport",
    "CommitHistoryEntry",
    "UpdateRowsReport",
    "TimeseriesTableError",
    "StorageError",
    "ConflictError",
    "IndexIntervalOverlapError",
    "DuplicateIndexIntervalError",
    "SchemaMismatchError",
    "DataFusionError",
    "OptimizeReport",
    "VacuumArtifact",
    "VacuumApplyError",
    "VacuumReport",
    "refresh_logging_cache",
    "Session",
    "TimeSeriesTable",
    "enable_notebook_display",
    "disable_notebook_display",
    "load_notebook_display_config",
]
