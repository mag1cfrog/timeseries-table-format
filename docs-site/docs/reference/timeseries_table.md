# TimeSeriesTable reference

`TimeSeriesTable` manages table lifecycle (create/open/append/add_columns/compact/optimize/vacuum) on the local
filesystem.

`entity_columns` is an ordered identity definition. A table may contain many identities, and one
Parquet segment may contain rows for several identities. Different identities may use the same
index interval. Each snapshot contains at most one visible row per identity and interval.

Registered entity column types are Arrow `string`, `large_string`, `int32`, `int64`, and `uint64`.
Actual values must be non-null. Composite identity components follow the configured
`entity_columns` order. Incoming integer columns may use the lossless widenings documented below,
but signedness changes and unsupported domains are rejected. Persisted identities retain their
registered types and are never stringified for comparison.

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

The first successful append preserves schema and field metadata, including supported nested
annotations, in the canonical schema. Later appends inherit missing metadata keys. At each schema
or field location with registered annotations, supplied keys must match the registered values;
extra keys are rejected. Locations with no registered annotations retain legacy behavior and do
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
a canonical schema, normally established by its first successful append. Field order, exact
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

After adding fields, replace SQL registrations with `Session.register_tstable(name, table_root)`.
An old registration rejects newly planned scans when it detects a schema change. See
[Add nullable columns](../guides/add_nullable_columns.md) for a complete runnable workflow and
[Table protocol compatibility](../concepts/table_protocol.md) for unsupported-client rejection.

::: timeseries_table_format.TimeSeriesTable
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

`TimeSeriesTable.optimize()` returns this immutable report for both rewrites and successful
no-ops.

Optimization splits mixed files by entity, then compacts single-entity files with a 1 GiB
target. Both steps publish their final files in one commit. `candidate_source_segments` counts
mixed or masked files. `source_segments_replaced` includes existing single-entity files used by compaction.
File and row counts exclude intermediate split outputs. Optimization preserves logical rows,
schema, and per-entity coverage. Masked files are rewritten with only their visible rows. Physical row order
may change. Earlier snapshots can still read their original files.

::: timeseries_table_format.OptimizeReport
    options:
      members: true
      show_source: false

## Vacuum expired orphan files

An interrupted append can leave an incomplete Parquet file under `data/_managed/append/` without
adding it to the transaction log. An interrupted entity rewrite can leave files under
`data/_staged/entity-rewrite/`. `TimeSeriesTable.vacuum(older_than, *, apply=False)` finds expired
files in these reserved directories that no valid retained commit references. The default dry-run
does not modify the table.

Choose a timezone-aware cutoff older than the longest writer operation you expect, then inspect
the plan:

```python
from datetime import datetime, timedelta, timezone

cutoff = datetime.now(timezone.utc) - timedelta(days=7)
plan = table.vacuum(cutoff)

for artifact in plan.artifacts:
    if artifact.disposition == "removable":
        print(artifact.path, artifact.size_bytes, artifact.reason)
```

Apply the same retention policy after reviewing the plan:

```python
report = table.vacuum(cutoff, apply=True)
print(report.deleted_files, report.deleted_bytes)
```

The cutoff is exclusive. Files modified at or after it are retained, and a future cutoff raises
`ValueError`. Vacuum also retains files referenced anywhere in valid retained history and
unrecognized files. Apply rechecks each candidate's size and modification time before deletion and
retains it if either value differs from planning. This check is best effort, not atomic with
deletion, so leave enough retention time for active writers to finish.

Parquet files elsewhere under `data/` are not vacuum candidates. This includes append source files
inside the table root.

`VacuumReport.artifacts` contains every regular file considered under `data/` and `_coverage/`.
Each artifact has a disposition (`retained`, `removable`, `deleted`, or `already_absent`) and a
reason. `already_absent` means vacuum found a candidate missing before deletion; its last observed
size is counted in `already_absent_bytes`, not `deleted_bytes`. The report also provides matching
file and byte totals.

Apply mode can remove some files before a later deletion fails. In that case,
`VacuumApplyError.partial_report` records the completed deletions and the remaining candidates;
`VacuumApplyError.path` identifies the file that failed. The exception is also a `StorageError`,
so existing storage-error handlers continue to catch it.

Vacuum is orphan-file cleanup. It does not expire snapshots, choose a transaction-log retention
boundary, rewrite history, or delete transaction-log files. It scans `data/` and `_coverage/`, but
only reserved Parquet paths and recognized coverage paths can be removed.

::: timeseries_table_format.VacuumArtifact
    options:
      members: true
      show_source: false

::: timeseries_table_format.VacuumReport
    options:
      members: true
      show_source: false
