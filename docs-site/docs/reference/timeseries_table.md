# TimeSeriesTable reference

Use `TimeSeriesTable` to create, open, update and maintain tables on the local filesystem
or [Amazon S3](../guides/s3.md).

`entity_columns` is an ordered identity definition. A table may contain many identities, and one
Parquet segment may contain rows for several identities. Different identities may use the same
index interval. Each snapshot contains at most one visible row per identity and interval.

Registered entity column types are Arrow `string`, `large_string`, `int32`, `int64`, and `uint64`.
The first write preserves the Arrow string type. Use the same type for later writes.
A `large_string` field requires a client that supports the
[`large_utf8` reader feature](../concepts/table_protocol.md#protocol-7-metadata).
Actual values must be non-null. Composite identity components follow the configured
`entity_columns` order. Incoming integer columns may use the lossless widenings documented below,
but signedness changes and unsupported domains are rejected. Both string types use the same UTF-8
identity value for the same text. Integer identities keep their registered types and
are compared as integers.

Python exposes one `TimeSeriesTable`, not child tables per identity. After registration, entity
columns remain ordinary SQL columns for filtering and grouping.

## Append Arrow data

`TimeSeriesTable.append(source, *, on_existing="reject", ...)` accepts the following Arrow sources.

| Source | Behavior |
|---|---|
| `pyarrow.RecordBatch` | Appended as one batch without copying its arrays in Python |
| `pyarrow.Table` | Its existing chunks are streamed without calling `combine_chunks()` |
| `pyarrow.RecordBatchReader` | Batches are consumed lazily |
| Object implementing `__arrow_c_stream__` | One schema-bearing Arrow C Stream is requested and consumed |

Convert file paths, pandas or NumPy objects, mappings, and row or batch iterables to a supported
Arrow source before calling `append`.

| `on_existing` | Behavior for a stored key | Return type |
|---|---|---|
| `"reject"` (default) | Fail the append | [`AppendReport`](#appendreport) |
| `"keep_existing"` | Keep the stored row and skip each matching input row | [`KeepExistingAppendReport`](#keepexistingappendreport) |
| `"keep_new"` | Replace the stored row with the incoming row | [`AppendReport`](#appendreport) |

All three modes append new keys. Either keep policy requires a non-null ordered index.
A repeated new key fails the append, including across batches. With `keep_new`, a
repeated stored key in the input also fails. Matching uses the complete entity identity
and index interval regardless of payload values. See [Reconcile overlapping downloads](../guides/reconcile_overlapping_downloads.md).

Use `commit_metadata` to record string key-value pairs with this append and
`commit_retries` to limit retries across compatible concurrent appends (default 3).
On retry, `keep_new` can replace a row another writer just added. Use
`commit_retries=0` if you computed the new values from the handle's original snapshot.

With `keep_existing`, if another writer commits a key this append planned to insert,
the retry raises `IndexIntervalOverlapError`. Reopen the table and replay the full
input with `keep_existing`. Supply a fresh reader if the source was a stream.
If every input row was skipped, append checks the handle's version once.
A stale handle raises `ConflictError` regardless of the retry budget.

The following settings control the physical layout of the new table-owned Parquet segment.

| Setting | Default | Meaning |
|---|---|---|
| `compression` | `"zstd"` | `"uncompressed"`, `"snappy"`, or `"zstd"` |
| `max_rows_per_row_group` | 1,048,576 | Maximum rows per output row group |
| `max_bytes_per_row_group` | 128 MiB | Maximum estimated encoded bytes per output row group |

Both row-group limits apply, and the first one reached closes the active row group. The byte limit
is an estimate, not a strict process-memory ceiling, and a single oversized value may exceed it.
Settings apply only to the current append and are not persisted in table metadata.

After the table has a canonical schema, append matches top-level fields by name and writes them in
canonical order. Nullability must match. Types must match except for these lossless widenings:
`int8` to `int32` or `int64`, `int16` to `int32` or `int64`, `int32` to `int64`, `uint8`, `uint16`,
or `uint32` to `uint64`, and `float32` to `float64`. Signedness changes, timestamp changes, and
nested widening are rejected.

After an explicit `add_columns` operation, append may omit nullable payload fields, including
pre-existing nullable fields. Missing keys and non-nullable fields remain errors. Baseline tables
retain their strict missing-field behavior until the first addition.

The first successful `append` or `replace_range` preserves schema and field metadata, including
supported nested annotations, in the canonical schema. Later writes inherit missing metadata keys.
At each schema or field location with registered annotations, supplied keys must match the
registered values. Extra keys are rejected. Locations with no registered annotations retain legacy behavior and do
not adopt later metadata. Keys and values must be valid UTF-8. See
[Schema and field metadata](../concepts/table_protocol.md#schema-and-field-metadata) for storage
and compatibility rules.

For a materialized source, pass a table or record batch directly. This example assumes the target
table expects the shown schema:

```python
import pyarrow as pa

source = pa.table(
    {
        "ts": pa.array([0, 3_600_000_000], type=pa.timestamp("us")),
        "symbol": pa.array(["A", "A"]),
        "value": pa.array([1.0, 2.0]),
    }
)
report = table.append(source)
new_version = report.committed_version
```

For streaming ingestion, pass a `RecordBatchReader`:

```python
batch = pa.record_batch(
    {
        "ts": pa.array([7_200_000_000], type=pa.timestamp("us")),
        "symbol": pa.array(["A"]),
        "value": pa.array([3.0]),
    }
)
reader = pa.RecordBatchReader.from_batches(batch.schema, [batch])
new_version = table.append(
    reader,
    compression="zstd",
    max_rows_per_row_group=4_096,
    max_bytes_per_row_group=128 * 1024 * 1024,
).committed_version
```

Append imports the source through Arrow C Stream and writes a table-owned Parquet segment. It does
not stage or collect the complete input in Python. A `RecordBatch` or `Table` remains usable after
the call; a reader or other single-use stream is consumed. Once Rust owns the stream, append runs
with the Python GIL released.

Unsupported sources raise `TypeError`. Invalid writer settings, stream exporters, or capsules
raise `ValueError`; writer settings are validated before the source is exported or consumed.
Table failures use the library's existing [exception hierarchy](exceptions.md). Boundary and
mid-stream source failures do not commit a new version.

## Delete or replace a range

```text
table.delete_range(*, start, end, expected_version, entity=None)
table.replace_range(source, *, start, end, expected_version, entity=None)
```

Both methods select visible rows where `start <= index < end`. Null indexes
stay in the table. The bounds must satisfy `start < end`.

| Argument | Accepted values |
|---|---|
| `start`, `end` | For Int64 and UInt64, Python integers in the index domain, excluding bool. For timestamps, timezone-aware datetimes or Arrow timestamp scalars. Use `pyarrow.TimestampScalar` for nanosecond precision. |
| `entity` | A dict with exactly the configured entity columns and their string or integer values. Omit it on tables without entity columns. |
| `expected_version` | The positive integer version used to prepare the correction. Both the handle and the published table must match. |
| `source` | A nonempty [Arrow input](#append-arrow-data) containing all desired rows for this entity and range. Append schema rules apply. |

`replace_range` removes omitted rows and can insert new ones. On a table without
a schema, a successful replacement adopts the input schema. Later calls to
`append` and `replace_range` must match it. Each supplied row
must have a non-null index inside the range and match the entity. Interval
uniqueness still applies. For example, if a row at 10:05 survives a correction
starting at 10:15, an hourly table rejects an incoming 10:20 row for that entity.

Both calls return an immutable `RangeChangeReport` with `starting_version`,
`committed_version`, `rows_removed`, `rows_written` and `no_op`. A deletion with
no matches checks the version and returns `no_op=True` with equal versions.
Every successful replacement commits once, even if the values are unchanged.
In that case the report counts the rows on both sides of the replacement.

A version change raises `ConflictError`. On local storage, a busy commit lock
can raise `TimeseriesTableError` before the version changes. Neither operation
retries automatically. Reopen and check the version before trying again.
Python checks the handle version before opening the Arrow stream. It can
export the stream before it detects a newer published version. If you retry
`replace_range`, prepare a fresh stream from the corrected data.
If publication has an uncertain outcome, reopen and check history before
retrying. History records `delete_range` and `replace_range`. Each commit
publishes the row changes and coverage together on local storage and S3.
See [Replace a complete range](../guides/reconcile_overlapping_downloads.md#replace-a-complete-range).

## Update row values

```python
report = table.update_rows(source, columns=["quality"], expected_version=computed_from_version)
```

Both keyword arguments are required. `columns` accepts a sequence of strings and
`expected_version` accepts an integer in `1..=18446744073709551615`, excluding bool.
The source accepts the same Arrow C Stream inputs as append. It contains exactly all entity
columns, the raw ordered-index column, and the selected payload fields. The core validates
schema compatibility and exact one-to-one key matches.

Schema-level metadata on a partial update describes the table schema and follows the same
inheritance and conflict rules as append. Field metadata is checked for the keys and selected
payload fields. Updates preserve the table's registered metadata.

Capture the version before reading and computing assignments. Both the handle and published
table must still match it. The operation never refreshes or retries. It overwrites selected
values, including explicit nulls in nullable fields; unselected values remain unchanged.
Nested destinations replace complete top-level values. A valid empty stream is a version-checked
no-op; equal-value nonempty input still commits. See the
[workflow guide](../guides/update_rows.md) for provenance, error handling, and resource costs.

`UpdateRowsReport` is read-only. Its seven fields are:

| Field | Meaning |
| --- | --- |
| `starting_version` | Snapshot used to compute assignments |
| `committed_version` | Published version, or starting version for a no-op |
| `rows_updated` | Addressed rows, including equal-value assignments |
| `segments_rewritten` | Affected source segments replaced |
| `source_file_bytes` | Total affected source Parquet file sizes |
| `replacement_file_bytes` | Total completed replacement Parquet file sizes |
| `no_op` | True only for a fully validated source with zero rows |

Byte fields exclude scratch, sidecars, and discovery I/O; they are not total I/O measurements.
All counts are zero for empty input. The successful committed version equals `table.version()`.

::: timeseries_table_format.UpdateRowsReport
    options:
      members: true
      show_source: false

## Add nullable columns

`TimeSeriesTable.add_columns(columns: pyarrow.Schema) -> int` adds the fields in one commit and
updates the handle to that version. Pass only new nullable top-level fields. The table must have
a canonical schema, which either `append` or `replace_range` can establish. Field order, exact
case-sensitive names, types, and nullability are preserved. Dots are literal name characters;
use SQL quoting when needed.

Field metadata is preserved at every supported nesting level. Schema-level metadata on the
argument raises `ValueError`, even if it matches the table: `add_columns` leaves existing schema
annotations unchanged. Metadata containing invalid UTF-8 also raises `ValueError` before
publication. A non-schema argument raises `TypeError`. Core validation failures use
`SchemaMismatchError`, including empty schemas, duplicates, existing/key names, unsupported types,
and non-nullable additions. Existing fields and key definitions cannot change. Addition fills no
historical values and rewrites no data or coverage.

The operation uses the handle's selected version without refreshing or retrying. A stale handle
raises `ConflictError` with `expected` and `found`. A create-only commit race retains `StorageError`
and its `path`; it does not invent a newer observed version. Table failures preserve `table_root`.
Reopen and reconcile before retrying a stale or ambiguous operation. `TimeseriesTableError` with
an ambiguous-commit diagnostic does not guarantee rollback.

After adding fields, re-register with `Session.register_tstable(name, table_root)` to use the new schema.
An existing registration that follows new commits rejects scans when it detects a schema change.
A fixed-version registration continues to read its original schema. See
[Add nullable columns](../guides/add_nullable_columns.md) for a complete runnable workflow and
[Table protocol compatibility](../concepts/table_protocol.md) for unsupported-client rejection.

::: timeseries_table_format.TimeSeriesTable
    options:
      members: true
      show_source: false

<a id="timeseries_table_format.TimeSeriesTable.open"></a>

## TimeSeriesTable.open

`TimeSeriesTable.open(table_root, *, version=None)` accepts a local directory
or an S3 URI. Omit `version` to open the latest published `TimeSeriesTable`.
You can write through this handle if the backend supports writes.

Local handles resolve the table directory once, at creation or open. Changing
the working directory or redirecting the original symlink leaves the handle
pointing at the same directory. Use `table.root()` to get that absolute path
when registering the table for SQL. For S3, `table.root()` returns the S3 URI.

Pass a positive integer to open a read-only [TableSnapshot](#tablesnapshot).
Versions start at 1. An expired version raises `SnapshotExpiredError`.
A version above the latest commit raises `VersionNotFoundError`.
See [Query a historical version](../guides/time_travel.md).

## TableSnapshot

`history()` lists commits through the selected version, newest first.
`root()` returns the absolute local directory resolved at open or the S3 URI.
Pass `root()` and `version()` to `Session.register_tstable` to query that snapshot.

On Unix, the Python API continues to interpret ordinary path strings as UTF-8
even under a different locale. If a filename cannot round-trip that way,
`root()` uses Python's `surrogateescape` convention to preserve the original
bytes. Pass the returned string directly to `open` or `register_tstable`.

::: timeseries_table_format.TableSnapshot
    options:
      members: true
      show_source: false

## CommitHistoryEntry

[`TimeSeriesTable.history`](#timeseries_table_format.TimeSeriesTable.history) returns one entry per
published table version, newest first.

::: timeseries_table_format.CommitHistoryEntry
    options:
      members: true
      show_source: false

## AppendReport

`TimeSeriesTable.append(...)` returns this immutable report for `reject` and `keep_new`. Its segment
path is table-relative. The row count and file size match the committed segment metadata, while the
row-group count comes from the completed Parquet footer.

::: timeseries_table_format.AppendReport
    options:
      members: true
      show_source: false

## KeepExistingAppendReport

`rows_skipped` counts input rows whose keys were already stored. If the append wrote new
rows, `appended_segment` is an `AppendReport` and its `row_count` counts those rows.
When all rows were skipped, `appended_segment` is `None` and no version or history entry
is created. An empty input still raises an error.

::: timeseries_table_format.KeepExistingAppendReport
    options:
      members: true
      show_source: false

## CompactReport

`table.compact()` merges small Parquet files for the same entity.
It skips mixed-entity files. On tables without entity columns, it groups small files across
the whole table. The default target is 1 GiB of compressed input per output file. Re-encoding
can change the output size. To request 512 MiB, call
`table.compact(target_file_size_bytes=512 * 1024**2)`.

The immutable report records the starting and committed versions and how many segments
were replaced and written. When `no_op` is true, both versions are equal.

::: timeseries_table_format.CompactReport
    options:
      members: true
      show_source: false

## OptimizeReport

`TimeSeriesTable.optimize()` and `TimeSeriesTable.optimize_sorted()` return this immutable
report for both rewrites and successful no-ops.

By default, optimization writes index-sorted replacements for mixed files by entity and may combine
those rows with existing small files for the same entity. It also compacts other eligible
single-entity files. Optimize targets 1 GiB per file and publishes all replacements in one
commit. `candidate_source_segments` counts mixed or masked files.
`source_segments_replaced` also counts any existing single-entity and sorted files merged
in the operation.
Optimization preserves logical rows, schema, and per-entity coverage. Masked files are
rewritten with only their visible rows. Physical row order may change. Earlier snapshots can
read their original files until [vacuum expires those snapshots](#vacuum-files-outside-the-retention-window).

Call `table.optimize_sorted()` to let small entities share files. In the CLI, run
`tstable optimize --table <path> --sorted-entities`. Within a shared file, rows are
sorted by complete entity key, then by ordered index. An entity that exceeds the file
target on its own gets one or more files dedicated to it. The first shared file enables the
[sorted entity segments feature](../concepts/table_protocol.md#sorted-entity-segments)
in the same commit. Later `optimize()` calls use the enabled layout and can fold new
rows into existing sorted files. An existing sorted file qualifies when its recorded
entity range contains a key being rewritten, even when the new row has a later index.

::: timeseries_table_format.OptimizeReport
    options:
      members: true
      show_source: false

## Preview and limit sorted rewrites

A daily append can overlap most entity keys even if every timestamp is new.
Use `table.plan_optimize_sorted()` to see the cost before writing files. To
enforce limits, call `table.optimize_sorted_with_budget()` directly. It makes
its own plan, so you can skip the separate preview.

```python
import timeseries_table_format as ttf

plan = table.plan_optimize_sorted()
print(plan.source_files, plan.rows_to_rewrite, plan.estimated_temporary_bytes)

result = table.optimize_sorted_with_budget(
    max_rewrite_bytes=512 * 1024**2,
    max_temporary_bytes=4 * 1024**3,
    max_rewrite_amplification=10,
)
if isinstance(result, ttf.OptimizePlan):
    print("Deferred", result.rows_to_rewrite, "rows")
else:
    print("Completed", result.rows_written, "rows")
```

An `OptimizePlan` describes the snapshot at `starting_version`. Its `source_files`
list contains table-relative Parquet paths, including overlapping sorted files,
compaction inputs and masked files. Each file counts once. Planning reads metadata
and mixed-file coverage. It may scan the index of a mixed file if statistics are missing.
A concurrent commit can make a handle stale. Reopen the table after a conflict.

All limits are optional, inclusive, nonnegative integers. If any limit is exceeded,
the call returns the plan without staging files or committing. A completed rewrite
or a no-op returns an `OptimizeReport`. Existing `optimize()` and `optimize_sorted()`
calls remain unrestricted.

| Limit | How the planner checks it |
|---|---|
| `max_rewrite_bytes` | `estimated_rewrite_bytes` sums the selected Parquet file sizes to estimate replacement bytes. |
| `max_temporary_bytes` | `estimated_temporary_bytes` includes the replacements plus space for two generations of sorting spills for files being packed. |
| `max_rewrite_amplification` | `rows_to_rewrite` counts all selected visible rows. With a limit of 10, the planner waits until `pending_rows` account for at least a tenth of that total. |

Pending rows come from mixed files and small single-entity files entering the sorted
layout. The planner counts whole files, so the total can span several appends.
Sorted outputs count as history even if a deletion mask leaves just one entity.
Row updates and one-for-one rewrites preserve that history. Older writers
may have lost it when replacing a file, in which case the planner counts the
single-entity replacement as pending. If a separate `compact()` call combines
history and new rows into one file, the whole file counts as pending the next
time it enters the sorted layout. Set a byte budget as well if you run both jobs.

The ratio check skips maintenance with no pending rows, such as compaction alone.
Retry after more appends to let small batches accumulate.

For each row group the planner takes the larger of the uncompressed Parquet size
and an estimate of decoded Arrow data from the table schema and available byte-array
statistics. Leave disk headroom. In-memory sorts can avoid spills, while nested
data, missing statistics, IPC overhead and changes in compression can increase disk use. The estimates exclude
sidecars, the log and space already occupied by retained files.

Rust callers can import `timeseries_table_format::prelude::*` and use
`plan_optimize_sorted().await?` and
`optimize_sorted_with_budget(OptimizeBudget { max_rewrite_amplification: Some(10), ..Default::default() }).await?`.
Match `OptimizeOutcome::Deferred(plan)` or `OptimizeOutcome::Completed(report)`.

## Vacuum files outside the retention window

`TimeSeriesTable.vacuum(older_than=None, *, apply=False)` previews snapshot expiration and
cleanup of old segments, coverage files, and scratch files from row updates and optimization.
This includes segments replaced by compaction or row updates and files left by interrupted writes.
Vacuum always keeps the latest snapshot. For a commit
prepared or published at or after the cutoff, it also keeps the preceding snapshot and all later snapshots.
A replaced Parquet file or coverage sidecar can appear as `removable` once its last snapshot
falls outside this range.

If a publication timestamp is missing, a preview keeps the preceding snapshot, even when
later commits exist. `table.vacuum(apply=True)` records any missing observations that still
protect snapshots. The later of the preparation time and the recorded observation starts the predecessor's retention window.
See [Snapshot retention](../concepts/table_root.md#snapshot-retention).

Call `table.vacuum()` to preview candidates using the default seven-day retention window.
To choose an explicit cutoff, pass a timezone-aware timestamp:

```python
from datetime import datetime, timedelta, timezone

cutoff = datetime.now(timezone.utc) - timedelta(days=7)
plan = table.vacuum(cutoff)

for artifact in plan.artifacts:
    if artifact.disposition == "removable":
        print(artifact.path, artifact.size_bytes, artifact.reason)
```

Use `apply=True` to delete eligible files, including compaction inputs outside the window.

```python
report = table.vacuum(cutoff, apply=True)
print(report.deleted_files, report.deleted_bytes)
```

The cutoff is exclusive. Files modified at or after it are retained, and a future cutoff raises
`ValueError`. Both modes retain unrecognized files. Local apply holds the commit lock through deletion.
[S3 apply](../guides/s3.md#reclaim-storage) conditionally updates `CURRENT` before deletion.
Apply rechecks file size and modification time, plus the ETag on S3.
Choose a window long enough for active readers and writers to finish.
A handle or scan that still uses an older snapshot can lose access to its files after vacuum.

The table layout lists the [reserved paths](../concepts/table_root.md#files-vacuum-can-remove)
eligible for cleanup. Keep your own append sources outside those paths.

The report's `oldest_retained_version_before` and `oldest_retained_version_after` give the
earliest retained snapshot before and after vacuum. Dry-run previews the change. Apply
reports the actual boundary, including in a partial report if a later file deletion fails.
A change from 5 to 8 expires versions 5 through 7, even when vacuum deletes zero files.

`VacuumReport.artifacts` lists regular files under `data/` and `_coverage/`. If both scans reach
the same directory entry, vacuum counts it once and reports its table-managed path when available.
Separate hard links count as separate entries. S3 reports also include unpublished commit attempts.
Each artifact has a disposition (`retained`, `removable`, `deleted`, or `already_absent`) and a
reason. `already_absent` means vacuum found a candidate missing before deletion; its last observed
size is counted in `already_absent_bytes`, not `deleted_bytes`. The report also provides matching
file and byte totals.

For `reason == "referenced_by_commit"`, `referenced_by_commit_version` is the first retained
snapshot with a matching file reference. For example, if version 2 added the file and version 3
still uses it, the field reports 3 once version 3 is the oldest retained snapshot.
If vacuum cannot tell which hard link a snapshot uses, it keeps each possible match.
The reported version may use a different name for the same file.

If deletion fails, [`VacuumApplyError`](exceptions.md) includes a partial report.
After a lost S3 response, run a new preview with the same cutoff to see what remains.

**Recovering from a directory sync failure on Unix.** If apply publishes `OLDEST_RETAINED`
and then fails to sync the log directory, Python raises
a `StorageError` without a partial report. Earlier snapshots may already be unavailable even
though this attempt has not deleted any files.

Use the cutoff from the failed call. If you started with a default preview, save
`cutoff = plan.older_than` before the first apply and pass it to both attempts.
Run a dry-run to read the oldest snapshot version currently visible.

```python
preview = table.vacuum(cutoff, apply=False)
print(preview.oldest_retained_version_before)
```

The `before` field shows the boundary the dry-run observed. The `after` field shows what
apply would retain. Once storage is healthy, retry with the same cutoff. On Unix, apply
syncs the log directory before deleting eligible files. On non-Unix systems, including
Windows, apply skips directory sync, so a successful retry cannot confirm that the
boundary will survive a power loss.

```python
report = table.vacuum(cutoff, apply=True)
```

If you called `table.vacuum(apply=True)` directly with the default window, the exception
does not contain the original cutoff. Start a new preview with `plan = table.vacuum()`.
Read `plan.oldest_retained_version_before` to check the visible boundary. The new cutoff
may expire additional snapshots, so check `plan.oldest_retained_version_after` and the
removable files before applying that plan with `table.vacuum(plan.older_than, apply=True)`.

::: timeseries_table_format.VacuumArtifact
    options:
      members: true
      show_source: false

::: timeseries_table_format.VacuumReport
    options:
      members: true
      show_source: false
