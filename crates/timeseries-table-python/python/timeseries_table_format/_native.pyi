from collections.abc import Sequence
from datetime import datetime
from types import ModuleType
from typing import Literal, Protocol, TypeVar, overload

import pyarrow

_EntityValue = TypeVar("_EntityValue", bound=str | int)

class _ArrowStreamExportable(Protocol):
    def __arrow_c_stream__(
        self, requested_schema: object | None = None, /
    ) -> object: ...

__version__: str

def refresh_logging_cache() -> None:
    """Refresh native logging levels after changing Python logging configuration."""
    ...

class TimeseriesTableError(Exception):
    """Base library error.

    Structured update key failures carry reason, input_rows_seen, observed_violations,
    and example_key. The example uses actual column names and Python str/int/None
    values, or pyarrow.TimestampScalar for exact timestamps. These attributes are
    conditional; use getattr when handling arbitrary library errors.
    """

    ...

class StorageError(TimeseriesTableError): ...

class SnapshotExpiredError(TimeseriesTableError):
    version: int
    oldest: int

class VersionNotFoundError(TimeseriesTableError):
    version: int
    current: int

class ConflictError(TimeseriesTableError):
    expected: int
    found: int

class IndexIntervalOverlapError(TimeseriesTableError):
    segment_path: str
    """Path to the Parquet segment that triggered the overlap."""
    conflict_count: int
    """Number of conflicting intervals, or identity and interval pairs."""
    example_identity: dict[str, str | int] | None
    """One complete identity, or `None` for a table without entity columns."""
    example_index_interval: str
    """One conflicting logical ordered-index interval."""

class DuplicateIndexIntervalError(TimeseriesTableError):
    segment_path: str
    """Generated segment path, or "append input" for a duplicate found during filtering."""
    example_identity: dict[str, str | int] | None
    """One complete identity, or `None` for a table without entity columns."""
    example_index_interval: str
    """One duplicated logical ordered-index interval."""

class SchemaMismatchError(TimeseriesTableError): ...
class DataFusionError(TimeseriesTableError): ...

class CommitHistoryEntry:
    """Provenance for one published table version."""

    @property
    def version(self) -> int: ...
    @property
    def timestamp(self) -> datetime:
        """UTC commit creation time."""
        ...
    @property
    def operation(self) -> str | None:
        """Writer-recorded operation name, or None if absent from the log."""
        ...
    @property
    def commit_metadata(self) -> dict[str, str]:
        """User metadata supplied for this version. Defaults to an empty dict."""
        ...

class AppendReport:
    """Result of one successfully committed append operation."""

    @property
    def starting_version(self) -> int:
        """Table version used as the optimistic commit base."""
        ...

    @property
    def committed_version(self) -> int:
        """Version created by the successful append commit."""
        ...

    @property
    def segment_path(self) -> str:
        """Canonical table-relative path of the committed Parquet segment."""
        ...

    @property
    def row_count(self) -> int:
        """Logical rows recorded in the committed segment metadata."""
        ...

    @property
    def row_group_count(self) -> int:
        """Row groups recorded in the completed Parquet footer."""
        ...

    @property
    def file_size_bytes(self) -> int:
        """Completed Parquet segment size in bytes."""
        ...

    @property
    def compression(self) -> Literal["uncompressed", "snappy", "zstd"]:
        """Parquet compression used by this append."""
        ...

    @property
    def max_rows_per_row_group(self) -> int:
        """Effective maximum rows per output row group."""
        ...

    @property
    def max_bytes_per_row_group(self) -> int:
        """Effective maximum estimated encoded bytes per output row group."""
        ...

class KeepExistingAppendReport:
    """Outcome of append with on_existing="keep_existing"."""

    @property
    def rows_skipped(self) -> int:
        """Number of input rows whose keys were already present."""
        ...
    @property
    def appended_segment(self) -> AppendReport | None:
        """Committed segment, or None when every input key was already present."""
        ...

class RangeChangeReport:
    """Counts visible rows removed and replacement rows written."""

    @property
    def starting_version(self) -> int: ...
    @property
    def committed_version(self) -> int: ...
    @property
    def rows_removed(self) -> int: ...
    @property
    def rows_written(self) -> int: ...
    @property
    def no_op(self) -> bool: ...

class UpdateRowsReport:
    """Result of assigning selected payload columns by complete row keys."""

    @property
    def starting_version(self) -> int:
        """Snapshot used to compute the assignments."""
        ...

    @property
    def committed_version(self) -> int:
        """Published version, or starting_version for empty input."""
        ...

    @property
    def rows_updated(self) -> int:
        """Addressed rows, including equal-value assignments."""
        ...

    @property
    def segments_rewritten(self) -> int:
        """Affected source segments replaced."""
        ...

    @property
    def source_file_bytes(self) -> int:
        """Affected source Parquet file sizes, excluding scratch and sidecars."""
        ...

    @property
    def replacement_file_bytes(self) -> int:
        """Completed replacement Parquet file sizes, not total IO."""
        ...

    @property
    def no_op(self) -> bool:
        """True only for a fully validated source containing zero rows."""
        ...

class CompactReport:
    """Versions and segment counts from one compaction."""

    @property
    def starting_version(self) -> int: ...
    @property
    def committed_version(self) -> int: ...
    @property
    def source_segments_replaced(self) -> int: ...
    @property
    def replacement_segments_written(self) -> int: ...
    @property
    def no_op(self) -> bool: ...

class OptimizePlan:
    """Selected Parquet files and cost estimates for one sorted optimization."""

    @property
    def starting_version(self) -> int: ...
    @property
    def source_files(self) -> list[str]: ...
    @property
    def rows_to_rewrite(self) -> int: ...
    @property
    def pending_rows(self) -> int: ...
    @property
    def estimated_rewrite_bytes(self) -> int: ...
    @property
    def estimated_temporary_bytes(self) -> int: ...

class OptimizeReport:
    """Result of one entity-layout optimization operation."""

    @property
    def starting_version(self) -> int:
        """Table version used to select optimization candidates."""
        ...

    @property
    def committed_version(self) -> int:
        """Committed replacement version, or `starting_version` for a no-op."""
        ...

    @property
    def candidate_source_segments(self) -> int:
        """Mixed or deletion-marked source segments selected from the starting snapshot."""
        ...

    @property
    def source_segments_replaced(self) -> int:
        """Selected source segments removed by the committed rewrite."""
        ...

    @property
    def replacement_segments_written(self) -> int:
        """Verified replacement segments written."""
        ...

    @property
    def distinct_identities_materialized(self) -> int:
        """Unique complete identities represented by the replacements."""
        ...

    @property
    def rows_read(self) -> int:
        """Logical rows read from selected source segments."""
        ...

    @property
    def rows_written(self) -> int:
        """Logical rows written to committed replacement segments."""
        ...

    @property
    def no_op(self) -> bool:
        """Whether no live segments required rewriting."""
        ...

class VacuumArtifact:
    """Vacuum classification for one file below a scanned directory."""

    @property
    def path(self) -> str: ...
    @property
    def size_bytes(self) -> int: ...
    @property
    def modified_at(self) -> datetime: ...
    @property
    def disposition(
        self,
    ) -> Literal["retained", "removable", "deleted", "already_absent"]: ...
    @property
    def reason(
        self,
    ) -> Literal[
        "referenced_by_commit",
        "within_retention",
        "changed_since_planning",
        "unrecognized_artifact",
        "unreferenced",
        "invalid_or_unreadable_parquet",
    ]: ...
    @property
    def referenced_by_commit_version(self) -> int | None: ...

class VacuumReport:
    """Structured result of one vacuum invocation."""

    @property
    def table_version(self) -> int: ...
    @property
    def oldest_retained_version_before(self) -> int: ...
    @property
    def oldest_retained_version_after(self) -> int: ...
    @property
    def older_than(self) -> datetime: ...
    @property
    def mode(self) -> Literal["dry_run", "apply"]: ...
    @property
    def artifacts(self) -> list[VacuumArtifact]: ...
    @property
    def considered_files(self) -> int: ...
    @property
    def retained_files(self) -> int: ...
    @property
    def removable_files(self) -> int: ...
    @property
    def deleted_files(self) -> int: ...
    @property
    def already_absent_files(self) -> int: ...
    @property
    def considered_bytes(self) -> int: ...
    @property
    def retained_bytes(self) -> int: ...
    @property
    def removable_bytes(self) -> int: ...
    @property
    def deleted_bytes(self) -> int: ...
    @property
    def already_absent_bytes(self) -> int: ...

class VacuumApplyError(StorageError):
    """Vacuum apply failure with the completed portion of the report."""

    path: str
    partial_report: VacuumReport

class Session:
    def __init__(self) -> None:
        """Create a new DataFusion-backed SQL session.

        The session runs async Rust internals on an internal Tokio runtime and releases the GIL
        while executing queries.
        """
        ...

    def register_tstable(
        self, name: str, table_root: str, *, version: int | None = None
    ) -> None:
        """Register a time-series table under a name for SQL queries.

        Parameters
        ----------
        name:
            SQL table name to register under.
        table_root:
            Local directory or S3 URI containing the table.
        version:
            Keep queries on this retained version. Omit to track new commits.
            A boolean or non-integer version raises TypeError. An integer
            outside 1 through 2**64 - 1 raises ValueError.

        Notes
        -----
        If `name` is already registered, it is replaced atomically (with rollback on failure).
        An expired version raises SnapshotExpiredError. A version above the
        latest commit raises VersionNotFoundError. A retained version without
        a schema raises DataFusionError.
        """
        ...

    def register_parquet(self, name: str, path: str) -> None:
        """Register a Parquet file or directory under a name for SQL queries.

        Parameters
        ----------
        name:
            SQL table name to register under.
        path:
            Path to a Parquet file or a directory of Parquet files.

        Notes
        -----
        If `name` is already registered, it is replaced atomically (with rollback on failure).
        """
        ...

    def sql(self, query: str, *, params: object | None = None) -> pyarrow.Table:
        """Run a SQL query and return the results as a `pyarrow.Table`.

        Parameters
        ----------
        query:
            SQL query string.
        params:
            Optional query parameter values for DataFusion SQL placeholders:

            - Positional: pass a list/tuple to bind `$1`, `$2`, ...
              Example: `sess.sql("select * from t where x = $1", params=[1])`
            - Named: pass a dict to bind `$name` placeholders (keys may optionally start with `$`).
              Example: `sess.sql("select * from t where x = $a", params={"a": 1})`

            Supported Python value types: `None`, `bool`, `int` (i64 range), `float`, `str`,
            `bytes`, `datetime.date`, and `datetime.datetime`. Dates bind as Date32.
            Datetimes bind as microsecond timestamps: naive values retain their wall time
            without a timezone, and aware values are normalized to UTC. A non-None tzinfo
            must supply a UTC offset. UTC conversion outside Python's date range raises
            OverflowError. Bind a one-dimensional list or tuple as one array parameter
            for `= ANY($symbols)`. All non-null elements must bind to the same Arrow type.

        Notes
        -----
        DataFusion infers placeholder types from context when possible (e.g. in `WHERE` clauses).
        If you use placeholders in a `SELECT` projection without type context, you may need an
        explicit cast, e.g. `SELECT CAST($1 AS BIGINT) AS x`.
        Planning a scan of an expired fixed version raises SnapshotExpiredError.
        """
        ...

    def sql_reader(
        self,
        query: str,
        *,
        params: object | None = None,
    ) -> pyarrow.RecordBatchReader:
        """Run a SQL query and return a streaming `pyarrow.RecordBatchReader`.

        Parameters
        ----------
        query:
            SQL query string.
        params:
            Optional query parameter values for DataFusion SQL placeholders. Accepts the
            same positional/named containers and value types as `sql`, including dates and
            datetimes with the same timezone and precision rules.

        Notes
        -----
        Unlike `Session.sql(...)`, this does not materialize the full result eagerly.
        Iterate batches incrementally or call `reader.read_all()` if you want a
        `pyarrow.Table`.
        Planning a scan of an expired fixed version raises SnapshotExpiredError.
        """
        ...

    def tables(self) -> list[str]:
        """Return the list of currently registered table names (sorted)."""
        ...

    def deregister(self, name: str) -> None:
        """Deregister a previously registered table name.

        Raises
        ------
        ValueError:
            If `name` is empty.
        KeyError:
            If `name` is not registered.
        """
        ...

class TableSnapshot:
    """Read-only view of a retained table version."""

    def root(self) -> str: ...
    def version(self) -> int: ...
    def history(self, limit: int | None = None) -> list[CommitHistoryEntry]: ...
    def index_spec(self) -> dict[str, object]: ...

class TimeSeriesTable:
    @classmethod
    def create(
        cls,
        *,
        table_root: str,
        index_column: str,
        index_type: Literal["timestamp", "int64", "uint64"],
        index_granularity: str | int,
        entity_columns: list[str] | None = None,
        timezone: str | None = None,
    ) -> TimeSeriesTable:
        """Create a new time-series table at `table_root`.

        Parameters
        ----------
        table_root:
            Local directory or S3 URI where the table will be created.
        index_column:
            Name of the ascending ordered-index column.
        index_type:
            One of `"timestamp"`, `"int64"`, or `"uint64"`.
        index_granularity:
            Timestamp interval string such as `"1us"` or `"1h"`, or a positive integer for `"int64"`
            and `"uint64"` indexes.
        entity_columns:
            Ordered column names that define independent identities within the table. One
            Parquet segment may contain multiple identities.
        timezone:
            Optional timestamp timezone; rejected for integer indexes.

        Notes
        -----
        The first successful `append` or `replace_range` establishes the canonical schema.
        """
        ...

    @overload
    @classmethod
    def open(cls, table_root: str, *, version: None = None) -> TimeSeriesTable:
        """Open the latest published table."""
        ...

    @overload
    @classmethod
    def open(cls, table_root: str, *, version: int) -> TableSnapshot:
        """Open a read-only snapshot at a retained version, starting at 1."""
        ...

    @overload
    def append(
        self,
        source: pyarrow.RecordBatch
        | pyarrow.Table
        | pyarrow.RecordBatchReader
        | _ArrowStreamExportable,
        *,
        compression: Literal["uncompressed", "snappy", "zstd"] | None = None,
        max_rows_per_row_group: int | None = None,
        max_bytes_per_row_group: int | None = None,
        commit_retries: int | None = None,
        commit_metadata: dict[str, str] | None = None,
        on_existing: Literal["reject", "keep_new"] = "reject",
    ) -> AppendReport:
        """Append Arrow data and return its commit report.

        Parameters
        ----------
        source:
            A `pyarrow.RecordBatch`, `pyarrow.Table`, `pyarrow.RecordBatchReader`, or another
            object implementing `__arrow_c_stream__`. File paths, pandas objects, NumPy arrays,
            mappings, row iterables, and arbitrary batch iterables are not converted implicitly.
        compression:
            Parquet compression for this append. `None` uses the Zstd default.
        max_rows_per_row_group:
            Maximum rows per output Parquet row group. `None` uses 1,048,576 rows.
        max_bytes_per_row_group:
            Maximum estimated encoded bytes per output Parquet row group. `None` uses 128 MiB.
        commit_retries:
            Maximum additional commit attempts across compatible concurrent appends. `None` uses
            three retries. Zero requires the version held by this handle. The value must be
            between zero and 2**32 - 1.
        commit_metadata:
            String keys and values to record with the successful commit, for example
            `{"source": "alpaca", "feed": "sip"}`. Their combined UTF-8 size may be at
            most 64 KiB. Omit this argument or pass an empty dict to leave the commit
            unannotated.
        on_existing:
            "reject" raises an error for an existing key. "keep_new" replaces stored rows
            with the same entity and index interval and appends new keys in the same commit.
            "keep_new" requires a non-null index and unique input keys across all batches.

        Returns
        -------
        AppendReport
            Metadata for the segment and table version committed by this call.

        Notes
        -----
        Arrow streams are consumed lazily without staging or collecting the complete input in
        Python. `RecordBatch` and `Table` sources remain usable after append; readers and other
        single-use streams are consumed. After importing the stream, append releases the GIL.
        A single oversized value may exceed the Parquet row-group byte limit. Writer settings
        apply only to this append.
        Successful retries include intervening appends in this handle and report the successful
        base in `starting_version`. Each append keeps its own `commit_metadata` across retries.
        Changes to table metadata or schema, rewrites, active publishers and uncertain outcomes
        stop retrying. On retry, "reject" fails on overlapping keys and "keep_new" checks the
        latest snapshot for rows to replace. Input is consumed once and is not recomputed;
        use `commit_retries=0` when it depends on values read from this snapshot.

        Raises
        ------
        TypeError
            If the source is unsupported or the metadata is not a dict of strings.
        ValueError
            If the commit metadata exceeds 64 KiB, or a writer setting, Arrow C Stream
            exporter, or capsule is invalid.
        OverflowError
            If `commit_retries` is negative or exceeds 2**32 - 1.
        IndexIntervalOverlapError
            If on_existing is "reject" and incoming coverage overlaps stored keys.
        DuplicateIndexIntervalError
            If two incoming rows for one entity occupy the same index interval.
        SchemaMismatchError
            If the Arrow schema does not match the table's established schema.
        TimeseriesTableError
            For other table, storage, transaction, or stream failures. The exception includes a
            `table_root` attribute.
        """
        ...

    @overload
    def append(
        self,
        source: pyarrow.RecordBatch
        | pyarrow.Table
        | pyarrow.RecordBatchReader
        | _ArrowStreamExportable,
        *,
        compression: Literal["uncompressed", "snappy", "zstd"] | None = None,
        max_rows_per_row_group: int | None = None,
        max_bytes_per_row_group: int | None = None,
        commit_retries: int | None = None,
        commit_metadata: dict[str, str] | None = None,
        on_existing: Literal["keep_existing"],
    ) -> KeepExistingAppendReport:
        """Skip keys already covered by their entity and index interval, even if payloads differ.

        Every occurrence of a stored key counts as skipped. New keys must be unique
        across all input batches, and the index must be non-null.
        If a concurrent append adds a key retained for this commit, a retry raises
        `IndexIntervalOverlapError`. Reopen the table and replay the full input
        with `keep_existing`, using a fresh reader for a stream.
        If every row was skipped, append checks the handle's version once. It returns
        the skipped count if the version is current or raises `ConflictError` if the
        table has advanced, regardless of `commit_retries`.
        A full replay publishes no commit.
        """
        ...

    def delete_range(
        self,
        *,
        start: int | datetime | pyarrow.TimestampScalar,
        end: int | datetime | pyarrow.TimestampScalar,
        expected_version: int,
        entity: dict[str, _EntityValue] | None = None,
    ) -> RangeChangeReport:
        """Remove visible rows in [start, end) for one complete entity.

        Use raw integer values, aware datetimes or exact Arrow timestamp scalars.
        Omit entity for a global index. A miss checks the version without a commit.
        """
        ...

    def replace_range(
        self,
        source: pyarrow.RecordBatch
        | pyarrow.Table
        | pyarrow.RecordBatchReader
        | _ArrowStreamExportable,
        *,
        start: int | datetime | pyarrow.TimestampScalar,
        end: int | datetime | pyarrow.TimestampScalar,
        expected_version: int,
        entity: dict[str, _EntityValue] | None = None,
    ) -> RangeChangeReport:
        """Replace the entire [start, end) range in one version-checked commit.

        Bounds and entity follow delete_range. All input rows must belong to the
        range. Omitted rows disappear. Empty input and null indexes are rejected.
        A conflict can occur after export. Use a fresh stream for each attempt.
        """
        ...

    def update_rows(
        self,
        source: pyarrow.RecordBatch
        | pyarrow.Table
        | pyarrow.RecordBatchReader
        | _ArrowStreamExportable,
        *,
        columns: Sequence[str],
        expected_version: int,
    ) -> UpdateRowsReport:
        """Atomically assign existing payload columns using complete entity/index keys.

        Capture expected_version before reading and computing assignments. Any intervening
        commit conflicts; the operation never refreshes or retries. Source fields contain
        exactly all configured keys and selected columns, with compatible types/nullability.
        Explicit null clears a nullable destination; unselected fields remain unchanged.
        Nested destinations are assigned as whole values. The source is consumed once
        with the GIL released, using the same Arrow C Stream boundary as append.

        Empty valid input is a version-checked no-op. Nonempty equal-value assignments
        still commit. Errors leave this handle unchanged. Reopen and reconcile ambiguous
        outcomes before retrying. An ambiguous outcome does not guarantee rollback.
        SQL registrations that follow new commits see updates on the next scan.
        Fixed versions keep their original values. Vacuum keeps the original files
        while their snapshot is retained.
        """
        ...

    def add_columns(self, columns: pyarrow.Schema) -> int:
        """Add new nullable top-level fields and return the committed version.

        `columns` describes only the new fields and must not contain schema-level
        metadata. Names, order, types, nullability, and field metadata (including
        supported nested fields) are preserved. Metadata keys and values must be
        valid UTF-8. The table must already have a canonical schema, which either
        `append` or `replace_range` can establish.

        Historical rows read as null without rewriting data or coverage. Later appends
        may omit nullable payload fields; all keys and the types/nullability of supplied
        fields remain required. Re-register with `Session.register_tstable` to query
        the new columns. Fixed versions keep their original schema.

        Uses this handle's version without refreshing or retrying. Reopen and reconcile
        before retrying a stale or ambiguous operation. An ambiguous outcome does not
        guarantee rollback. The GIL is released during the Rust operation.

        Raises
        ------
        TypeError
            If `columns` is not a `pyarrow.Schema`.
        ValueError
            If schema-level metadata is present or the schema cannot be imported,
            including metadata containing invalid UTF-8.
        SchemaMismatchError
            If fields violate the core nullable-addition contract.
        ConflictError
            If the selected version is stale; includes `expected` and `found`.
        TimeseriesTableError
            For protocol, storage, or publication failures. Table errors include
            `table_root`; storage errors also preserve path context.
        """
        ...

    def compact(self, *, target_file_size_bytes: int | None = None) -> CompactReport:
        """Merge small files in one commit, per entity or table-wide if there are no entity columns.
        The target defaults to 1 GiB."""
        ...

    def optimize(self) -> OptimizeReport:
        """Remove masked rows and rewrite or merge files by entity in one commit (1 GiB target).

        Tables that use sorted multi-entity segments continue using that layout.

        Returns
        -------
        OptimizeReport
            Complete counts and versions for the operation. A successful no-op returns a
            report with `no_op=True` and equal starting and committed versions.

        Raises
        ------
        TimeseriesTableError
            If optimization is not applicable or rewriting, validation, commit, or cleanup
            fails. The exception includes a `table_root` attribute.
        """
        ...

    def optimize_sorted(self) -> OptimizeReport:
        """Optimize and let small entities share Parquet files (1 GiB target).

        Rows are sorted by complete entity key, then by index within each entity.
        The first shared file enables the sorted segment protocol in the same commit.
        Later `optimize()` calls use the enabled layout.

        Returns
        -------
        OptimizeReport
            Counts and versions for the operation, including no-ops.

        Raises
        ------
        TimeseriesTableError
            If optimization is not applicable or rewriting, validation, commit, or cleanup
            fails. The exception includes a `table_root` attribute.
        """
        ...

    def plan_optimize_sorted(self) -> OptimizePlan:
        """Preview the current snapshot without staging or committing."""
        ...

    def optimize_sorted_with_budget(
        self,
        *,
        max_rewrite_bytes: int | None = None,
        max_temporary_bytes: int | None = None,
        max_rewrite_amplification: int | None = None,
    ) -> OptimizeReport | OptimizePlan:
        """Replan and return the plan if deferred, or a report for a rewrite or no-op.

        Limits are inclusive nonnegative integers. Omitted limits are unrestricted.
        Byte limits apply to estimates. Amplification is the number of selected rows
        per pending row and is checked only when pending rows exist.
        """
        ...

    def vacuum(
        self, older_than: datetime | None = None, *, apply: bool = False
    ) -> VacuumReport:
        """Inspect or delete expired files unreachable from retained table history.

        Vacuum protects the latest snapshot and any snapshot whose successor was prepared
        or published at or after the cutoff.
        With `apply=True`, old snapshots can expire permanently even when zero files are
        deleted. Apply can remove older files still needed by a stale handle or scan.

        Omit `older_than` or pass None to use the default seven-day retention window.
        An explicit cutoff must be timezone-aware, must not be in the future, and should be older
        than the longest expected reader or writer duration. The default is a non-mutating dry-run.
        Vacuum preserves published history. On S3 it can remove expired, unpublished commit attempts.

        A deletion failure raises `VacuumApplyError`. Its `partial_report` records confirmed
        deletions, including successes in a partially failed S3 batch.
        """
        ...

    def root(self) -> str:
        """Return the absolute local directory resolved at create or open, or the S3 URI."""
        ...

    def version(self) -> int:
        """Return the current table version."""
        ...

    def history(self, limit: int | None = None) -> list[CommitHistoryEntry]:
        """Return this handle's published commits, newest first.

        Reopen the table to include later commits by other writers. Vacuum retains
        these entries. A nonnegative limit caps the number of commits read.
        The default, None, returns the full history.
        """
        ...

    def index_spec(self) -> dict[str, object]:
        """Return exactly one variant-specific ordered-index specification.

        Timestamp:

            {
                "index_column": str,
                "entity_columns": list[str],
                "index_type": "timestamp",
                "index_granularity": str,
                "timezone": str | None,
            }

        Int64:

            {
                "index_column": str,
                "entity_columns": list[str],
                "index_type": "int64",
                "index_granularity": int,
            }

        UInt64:

            {
                "index_column": str,
                "entity_columns": list[str],
                "index_type": "uint64",
                "index_granularity": int,
            }
        """
        ...

class _TestingModule(ModuleType):
    class _AppendStreamReleaseCounter:
        @property
        def count(self) -> int: ...

    def _test_sleep_without_gil(self, millis: int) -> None: ...
    def _test_session_table_exists(self, session: Session, name: str) -> bool: ...
    def _test_sql_reader_unsupported_schema(self) -> None: ...
    def _test_sql_reader_midstream_error(self) -> pyarrow.RecordBatchReader: ...
    def _test_append_stream_with_release_counter(
        self,
        *,
        fail_after_first: bool,
        with_error_details: bool = True,
        with_payload: bool = False,
    ) -> tuple[object, _AppendStreamReleaseCounter]: ...
    def _test_append_stream_with_schema_import_error(
        self,
    ) -> tuple[object, _AppendStreamReleaseCounter]: ...
    def _test_sql_reader_pending_after_first_batch(
        self,
    ) -> pyarrow.RecordBatchReader: ...
    def _test_sql_reader_delayed_batches(
        self,
        *,
        batch_count: int,
        rows_per_batch: int,
        delay_millis: int,
    ) -> pyarrow.RecordBatchReader: ...
    def _bench_sql_ipc(
        self,
        session: Session,
        query: str,
        *,
        ipc_compression: str = "none",
    ) -> tuple[bytes, dict[str, object]]: ...
    def _bench_sql_c_stream(
        self,
        session: Session,
        query: str,
    ) -> tuple[object, dict[str, object]]: ...

# Feature-gated: present only when built with `--features test-utils`.
_testing: _TestingModule | None
