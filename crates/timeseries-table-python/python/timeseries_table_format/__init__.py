from timeseries_table_format.notebook_display import _auto_enable_notebook_display
from timeseries_table_format.notebook_display import (
    disable_notebook_display,
    enable_notebook_display,
    load_notebook_display_config,
)
from . import _native as _native
from ._native import (
    __version__,
    AppendReport,
    KeepExistingAppendReport,
    CommitHistoryEntry,
    RangeChangeReport,
    UpdateRowsReport,
    ConflictError,
    DataFusionError,
    DuplicateIndexIntervalError,
    IndexIntervalOverlapError,
    CompactReport,
    OptimizePlan,
    OptimizeReport,
    refresh_logging_cache,
    SchemaMismatchError,
    Session,
    StorageError,
    TableSnapshot,
    SnapshotExpiredError,
    VersionNotFoundError,
    TimeSeriesTable,
    TimeseriesTableError,
    VacuumArtifact,
    VacuumApplyError,
    VacuumReport,
)

__doc__ = _native.__doc__

_auto_enable_notebook_display()
del _auto_enable_notebook_display

__all__ = [
    "__version__",
    "AppendReport",
    "KeepExistingAppendReport",
    "CommitHistoryEntry",
    "RangeChangeReport",
    "UpdateRowsReport",
    "TimeseriesTableError",
    "StorageError",
    "ConflictError",
    "IndexIntervalOverlapError",
    "DuplicateIndexIntervalError",
    "SchemaMismatchError",
    "DataFusionError",
    "CompactReport",
    "OptimizePlan",
    "OptimizeReport",
    "VacuumArtifact",
    "VacuumApplyError",
    "VacuumReport",
    "refresh_logging_cache",
    "Session",
    "TableSnapshot",
    "SnapshotExpiredError",
    "VersionNotFoundError",
    "TimeSeriesTable",
    "enable_notebook_display",
    "disable_notebook_display",
    "load_notebook_display_config",
]
