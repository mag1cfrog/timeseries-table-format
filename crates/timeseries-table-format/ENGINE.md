# timeseries-table-format engine

Core engine for a log-structured time-series table format. It owns table metadata,
append rules, coverage math, storage IO, and the `TimeSeriesTable` API that
higher-level integrations build on.

Without optional features, this crate exposes metadata and scan streams without
including a query engine. Enable the `datafusion` feature for SQL queries with
time-based segment pruning.

## Layers (module layout)
- `metadata`: pure metadata model + validation (logical schema, table metadata, segment types). No IO.
- `transaction_log`: append-only metadata log APIs (OCC) + table state materialization.
- `table`: user-facing `TimeSeriesTable` API (create/open/append/update_rows/scan).
- `storage`: local and optional S3 backends with table-root IO helpers.
- `coverage`: coverage math and gap analysis.
- `formats`: format-specific helpers (currently `formats::parquet`).
- `datafusion` (optional): DataFusion `TableProvider` and pruning integration.

See the [DataFusion integration guide](DATAFUSION.md) for setup and examples.

## Responsibilities
- **Transaction log + metadata**: versioned commits, optimistic concurrency, table schema.
- **Segment metadata**: min/max timestamps, row counts, file format, coverage sidecars.
- **Coverage math**: RoaringBitmap overlap checks and gap analysis over index interval IDs.
- **Storage access**: local filesystem operations and [S3 conditional commits](../../docs-site/docs/guides/s3.md).
- **User API**: create/open/append/update_rows/scan plus coverage/gap queries.

## On-disk layout (local backend)
```
<table_root>/
  _timeseries_log/
    CURRENT                  # latest committed version
    0000000001.json          # commit files (LogAction list)
    ...
    checkpoints/             # optional table state checkpoints
      LATEST                 # table version stored in the latest checkpoint
      0000000002.checkpoint.parquet
  _coverage/
    segments/<id>.roar       # per-segment RoaringBitmap coverage
    table/<ver>-<id>.roar    # table snapshot coverage
  data/_managed/append/...   # append-generated Parquet segments
  data/_staged/entity-rewrite/... # entity-rewrite Parquet segments
  data/_staged/sorted-entity-rewrite/... # sorted Parquet segments
  data/_staged/sorted-maintenance/... # one-for-one replacements of sorted segments
  data/_staged/update-rewrite/... # keyed-update Parquet replacements
```

## Transaction log and OCC
- Commits are append-only JSON files under `_timeseries_log/`.
- `CURRENT` stores the latest committed version.
- Commit flow is optimistic:
  1. Read current version `N`.
  2. Build a commit with `expected_version = N`.
  3. Write version `N+1` only if `CURRENT` is still `N`.
- The log rejects stale versions. The append API can retry compatible concurrent appends
  as described below. Snapshot-dependent input requires strict version checking and must
  be recomputed after a conflict.

Log actions:
- `AddSegment`: adds a new segment descriptor (and `coverage_path` if enabled).
- `RemoveSegment`: removes a segment from the new snapshot. Vacuum preserves the file while any retained snapshot uses it.
- `UpdateTableMeta`: updates table-level metadata (schema adoption, entity pinning).
- `UpdateTableCoverage`: points to the latest table coverage snapshot.

## Table lifecycle
### Create
`TimeSeriesTable::create` validates `TableMeta`, publishes the initial
`UpdateTableMeta` commit and returns its version 1 snapshot.

### Open

`TimeSeriesTable::open` restores the latest published checkpoint and replays subsequent
commits through `CURRENT`. For example, on a local table, if `LATEST` contains `2` and `CURRENT` contains
`5`, the reader loads checkpoint 2 and commits 3 through 5. With no `LATEST` pointer,
replay starts at commit 1. An invalid pointer, a missing or unreadable published
checkpoint, or a missing subsequent commit causes the read to fail. Empty logs return
`OpenTableError::EmptyTable` inside `TableError::Open`.

### Read a historical version

```rust
let snapshot = TimeSeriesTable::open_at_version(location, 42).await?;
let history = snapshot.history(Some(1)).await?;
let rows = snapshot.scan_range(start, end).await?;
```

`TableSnapshot` exposes the schema, segment set, deletion vectors and coverage at the
requested version. It supports the same range, entity and coverage queries as a table
handle. Its history stops at the selected commit. It has no write or refresh methods.

The reader uses the published checkpoint if its version is at or before the target.
Otherwise it replays from commit 1. On S3 it follows published parent links from
`CURRENT`. A newer checkpoint never supplies an older snapshot's schema.

Check `oldest_retained_version().await?` on a live table to find the retention boundary.
Opening a historical snapshot and starting a scan or coverage query each check retention.
Vacuum can still expire a version during a scan. Keep the retention window long enough
for readers to finish.

### Write a checkpoint

Call `write_checkpoint` from Rust after a batch of commits when you want to shorten
replay on future reads. The call returns the checkpointed version.

```rust
let checkpoint_version = table.write_checkpoint().await?;
```

The writer selects the latest committed version at the start of replay, even on a stale
handle. Other writers can commit while it builds the checkpoint. The call leaves the
handle at its original version.

Each immutable, Zstandard-compressed Parquet file has one row per live segment. Its
`tsf.checkpoint.v1` footer entry stores the table version, `TableMeta`, and the optional
table coverage pointer, including for an empty table. The writer atomically updates
`LATEST` after the file is complete. Retrying an interrupted publication checks an
existing file for that version against log replay before reusing it.

Tables with the `deletion_vectors` reader feature also store a nullable `deletion_vector`
column. Each non-null string contains the same JSON descriptor as the segment's log entry,
including its sidecar path, physical row count, and checksum.

Keep the full transaction log. Both checkpoint publication and `vacuum` read the history,
including commits older than the latest checkpoint.

### Append (Arrow to Parquet)
1. Validate the Arrow reader schema before consuming batches or creating output.
2. If the table has no schema, `append` or `replace_range` adopts the input schema.
   Otherwise, match fields by name, apply only the permitted lossless scalar conversions
   and put fields in the registered order.
3. With `KeepExisting`, filter each batch against the snapshot's coverage bitmap and check
   the remaining keys for duplicates across batches. Stream retained rows into one Parquet
   segment. If every row was skipped, verify the snapshot version and return the skipped count.
4. Inspect the finished segment and verify its exact registered `LogicalSchema`.
5. Compute coverage, apply the overlap policy (reject by default), and write attempt-owned sidecars.
6. Publish the segment and table coverage in the transaction log. For `KeepNew`, that commit
   also removes fully replaced segments and updates partially replaced segments with their
   deletion-vector sidecars.

`table.writer_with_policy(schema, options, policy)` sets the overlap policy for the
writer's lifetime. `KeepExisting` skips every occurrence of a stored key. Each new
key may appear only once across all batches in a commit. `KeepNew` replaces stored
rows and requires all input keys to be unique within the commit.
`writer.commit_with_report()` returns the skipped-row count for that commit. If every
row was skipped, the writer checks the handle's version once. A current handle
reports the skipped count without publishing a commit. A stale handle returns a
conflict regardless of the retry budget.

`append` and `AppendWriter::commit` retry confirmed version conflicts up to three times
by default, with bounded backoff using Tokio's timer. Retries reuse the completed Parquet
file, metadata, and segment coverage. They require an established canonical schema,
unchanged table metadata and protocol, and intervening commits that only append segments and
update coverage. If the finished segment overlaps a concurrent append, `KeepNew`
recomputes replacements and the other policies return an overlap error. Active
publishers, cleanup failures, and uncertain publication outcomes also stop retrying.
Success updates the handle to include intervening
appends; `AppendReport::starting_version` identifies the successful commit base.

Use `table.append(AppendRequest::new(source).commit_retries(0))` or
`writer.commit_with_retry(0)` to disable retries and require the handle's original version.
Use zero when input was computed from a snapshot: retrying preserves those input values
and cannot recompute them against newer data. Other positive budgets replace the default.
Failed or cancelled commits do not expose a partially refreshed handle.

## Coverage and gaps
- **Index interval IDs**: ordered-index values are mapped to discrete interval IDs using the
  configured index granularity.
- **Overlap checks** use the complete entity identity and index interval. Tables without
  entity columns use the index interval alone.
- **Snapshots**: table coverage snapshots union segment coverage while preserving entity identity.
- **Coverage integrity and recovery**: before using a bitmap for overlap decisions,
  the reader checks its bytes against the content ID in the log's sidecar path.
  If the table snapshot is missing or fails validation, the reader rebuilds coverage
  from the live segments. A segment bitmap with a mismatched ID fails the operation.
  For legacy paths without an ID, the reader derives coverage from visible Parquet keys.
- **Read-side metrics**: coverage ratio, missing runs, max gap length, and
  "last fully covered window" are computed against the current snapshot.

### Coverage sidecar lifecycle (v0.1)
1. Write per-segment coverage to `_coverage/segments/<id>.roar`.
2. Union with the current snapshot to build the next snapshot.
3. Write snapshot to `_coverage/table/<ver>-<id>.roar`.
4. Commit both references in a single log entry.

## Range scans
1. Select segments whose `[ts_min, ts_max]` intersect `[ts_start, ts_end)`.
2. Read each segment, build a Parquet `RecordBatch` reader, and filter by time.
3. Stream filtered batches as `TimeSeriesScan`. Input rows need not be chronological, and returned
   batches and rows have no ordering guarantee. Callers must sort when they require ordered results.

## Schema rules
- The registered schema remains authoritative. `add_columns` adds nullable top-level fields;
  historical files omit them and read as null under the `schema_add_columns` reader feature.
  Incoming top-level scalar fields may use the append allowlist for lossless widening.
- The ordered-index column must exist and have its configured integer or timestamp type.
- If entity columns are configured, segments may contain multiple identities.
  Coverage overlap is checked independently for each `(identity, index interval)` pair.

## Range corrections (Rust)

Capture `table.state().version` before preparing a correction. For a table with an
Int64 index and a single `symbol` column, the following function replaces ticks
100 through 199 for AAPL. An explicit deletion clears the same range.

```rust,no_run
use arrow::record_batch::RecordBatch;
use timeseries_table_format::{RangeChangeReport, TableError, TimeSeriesTable};

async fn correct_ticks(
    table: &mut TimeSeriesTable,
    version: u64,
    replacement: Option<RecordBatch>,
) -> Result<RangeChangeReport, TableError> {
    let entity = [("symbol", "AAPL".into())];
    match replacement {
        Some(batch) => table.replace_range(batch, &entity, 100_i64, 200_i64, version).await,
        None => table.delete_range(&entity, 100_i64, 200_i64, version).await,
    }
}
```

Supply all entity columns by name with their registered types. Use `&[]` for a
global index. Bounds select raw values in `[start, end)`. Null indexes survive.
Pass `DateTime<Utc>` or `IndexValue::timestamp_nanos` for timestamp bounds.

Replacement takes the same Arrow inputs as append. It removes every selected
row, including keys omitted from the input. It accepts new keys in the range.
Empty input, null indexes, rows outside the selection and duplicate intervals
fail the operation. An interval occupied by a surviving row also blocks the
replacement. Deleting an empty range of rows returns `no_op = true` after
checking the version. The bounds must still satisfy `start < end`.

Both operations first check the handle's version. A mismatch returns
`RangeChangeError::SnapshotMismatch`. A change to the published version
returns `CommitError::Conflict`. A local writer can instead encounter
`CommitError::CommitInProgress` while another publisher holds the lock.
Neither operation retries, even with an `AppendRequest` that requests retries.
If either operation returns `RangeChangeError::CommitAmbiguous`, its changes
may already be visible. Reopen and check history before retrying.

The writer retires fully selected files. For partial files it reads the index
and entity columns and records the original physical row positions in a deletion
vector. Removed rows, replacement data and updated coverage become visible
together. Retained snapshots keep their original data and deletion vectors.

## Keyed row updates (Rust)

Use `update_rows(source, columns, expected_version)` to assign externally computed values to
existing rows. The source is an Arrow `RecordBatchReader`; it can stream batches and need not
implement `Send`. Its schema contains exactly the entity columns, raw ordered-index column,
and selected destination columns. Column order is arbitrary, names are exact, and conversion
uses the existing lossless input rules. Nested destinations are replaced as whole values.

```rust,no_run
use arrow::record_batch::{RecordBatch, RecordBatchIterator};
use timeseries_table_format::{TimeSeriesTable, TableError, UpdateRowsReport};

async fn assign_labels(
    table: &mut TimeSeriesTable,
    assignments: Vec<RecordBatch>,
    source_schema: arrow::datatypes::SchemaRef,
    computed_from_version: u64,
) -> Result<UpdateRowsReport, TableError> {
    let reader = RecordBatchIterator::new(assignments.into_iter().map(Ok), source_schema);
    table.update_rows(reader, vec!["label".into()], computed_from_version).await
}
```

Add a new nullable destination with `add_columns` first, then capture `table.state().version`
and read that snapshot to compute assignments. Supply that same version to `update_rows`.
Version zero, a handle/version mismatch, or a changed CURRENT is rejected before inspecting
the reader. Any intervening commit conflicts, including an unrelated append or column addition.
There is no automatic refresh, rebase, or retry. Recompute against a fresh snapshot after a
conflict; attaching a fresh version to old computed values is unsafe.

Each complete source key must match exactly one stored row. Null keys, duplicate source keys,
unmatched keys, ambiguous targets, invalid values, and attempts to assign key columns fail the
whole operation. Matching uses raw timestamp ticks, not rounded coverage intervals. An empty
stream still validates its schema and all batches, propagates late reader errors, and rechecks
CURRENT. It returns a no-op without a data/coverage commit. Nonempty assignments commit even
when every assigned value equals its old value.

The operation prepares a bounded external key join, streams each affected source file into a
replacement, verifies keys and coverage, then publishes all removals and additions in one
transaction. `rows_updated` counts assignments; `segments_rewritten` counts affected files.
`source_file_bytes` and `replacement_file_bytes` are complete Parquet file sizes, excluding
scratch and coverage sidecars; they are not IO counters. A sparse update may rewrite a large
file. Preparation has an 8 MiB sort budget, and the writer targets 8 MiB row groups; caller
batches, individual large values, Arrow buffers, Parquet decoders, and metadata are additional
memory. These limits are not a process memory cap. Reproduce the bulk workloads with
`scripts/bench/bench_update_prepare.ps1 -Stage update`; `-Stage rewrite` retains detailed
preparation/rewrite IO instrumentation for investigating costs.

Errors are `TableError::UpdateRows` with an `UpdateRowsError` cause. Preparation and rewrite
variants retain `UpdatePreparationError` and `UpdateRewriteError`, including complete typed
key examples and cleanup errors. A CURRENT conflict retains `CommitError::Conflict` with
expected/found versions. A create-only commit race retains its storage error. Definite failures
clean owned replacements and leave this handle unchanged. `CommitError::AmbiguousOutcome`
preserves potentially referenced files and leaves the handle unchanged: reopen and reconcile
before deciding whether another attempt is needed.

Old handles, fixed-version registrations and already planned scans keep their snapshots.
Refreshing a table or opening the latest version reveals the replacements. DataFusion
registrations that follow new commits pick up updates automatically because the schema
stays the same. Updates preserve coverage, metadata and required reader/writer features.
Existing nullable-column requirements still apply.
Vacuum protects source files and sidecars used by retained snapshots. Choose a retention
window long enough for active readers and writers. Only an applied vacuum can expire older snapshots.

## Error behavior (high level)
- Missing coverage snapshot when segments exist yields a clear error.
- Overlaps surface a dedicated overlap error with context.
- Invalid ordered-index scan ranges return `TableError::Scan` containing
  `ScanError::InvalidRange`.
- Schema mismatches fail before any commit is attempted.

## Extension points
- **Storage**: extend `TableLocation` and `storage` for new backends.
- **Segment formats**: extend `FileFormat` and `SegmentMeta::new_validated`.
- **Schema evolution**: rules live in `metadata::schema_compat`.
