# Table root layout

A *table root* is a local directory or an [S3 prefix](../guides/s3.md).
The examples below show the local layout. Native S3 tables store each attempted
commit under `_timeseries_log/commits/<version>-<uuid>.json`. Their JSON
`CURRENT` pointer names the winning commit and holds the retention boundary.
They use conditional writes in place of local lock files.

You typically create it with `TimeSeriesTable.create(table_root=...)` and later open it with
`TimeSeriesTable.open(table_root)`.

## What's inside the table root?

At a high level, you'll see directories like:

- `_timeseries_log/` - transaction log / table metadata history
- `_timeseries_log/checkpoints/` - optional table state checkpoints published by the Rust API
- `data/` - Parquet files, including generated segments under `data/_managed/append/`
- `_coverage/` - coverage bitmaps and, after partial row replacements, deletion vectors under `_coverage/deletions/`

Example (after a first append):

```text
my_table/
  _timeseries_log/
    CURRENT
    0000000001.json
    0000000002.json
  data/
    _managed/
      append/
        <generated-id>.parquet
  _coverage/
    table/
      ...
    segments/
      ...
```

Table metadata records paths relative to the table root. The local filesystem resolves those
paths, including symlinks.

## Files vacuum can remove

On S3, vacuum also checks `_timeseries_log/commits/` for expired, unpublished attempts.
It keeps the full chain of published commits.

Local vacuum starts its scans at `data/` and `_coverage/`, following either path if it is a symlink.
During each scan it skips symlink entries. For example, if `data/_managed/append` links to
a directory outside the table, vacuum leaves the old Parquet files there after compaction
and omits them from its report.

A regular file found by either scan is eligible for removal when its path matches one of the
following patterns, its modification time is before the cutoff, and no retained snapshot uses it.

| Table-relative path | Contents |
| --- | --- |
| `data/_managed/append/<uuid>.parquet` | Appended segment |
| `data/_staged/entity-rewrite/<uuid>/<ordinal>.parquet` | Segment written by an entity rewrite or compaction |
| `data/_staged/sorted-entity-rewrite/<uuid>/<ordinal>.parquet` | Segment written by a sorted entity rewrite |
| `data/_staged/sorted-maintenance/<uuid>/<ordinal>.parquet` | Replacement that preserves a sorted segment's history after a row update or removal of masked rows |
| `data/_staged/entity-rewrite/<uuid>/<ordinal>.ipc` or `data/_staged/sorted-entity-rewrite/<uuid>/<ordinal>.ipc` | Temporary file used to sort an entity rewrite |
| `data/_staged/update-rewrite/<uuid>/<ordinal>.parquet` | Replacement segment written by a row update |
| `data/_staged/update-prepare/<uuid>/<ordinal>.run` | Temporary file used to prepare a row update |
| Files ending in `.roar` under `_coverage/segments/` or `_coverage/table/` | Segment or table coverage |
| Files ending in `.roar` under `_coverage/deletions/` | Deletion vectors for partially replaced segments |

UUIDs use the lowercase, hyphenated form. Ordinals are unsigned decimal integers padded with
leading zeros to at least 10 digits for `.parquet` and `.ipc` files and 20 digits for `.run`
files. Keep user-owned append sources outside these reserved paths.

## Checkpoint files

On a local table, after the Rust API publishes a checkpoint at version 2, `_timeseries_log/checkpoints/LATEST`
contains `2` and the corresponding file is `0000000002.checkpoint.parquet` in the same
directory. Native S3 tables use `<version>-<commit-uuid>` in `LATEST` to identify the exact
commit behind the checkpoint. Keep the checkpoint files and the transaction log
together when copying a table root.

By default, Python opens the latest version and replays commits after the checkpoint
through `_timeseries_log/CURRENT`. When you [open a historical version](../guides/time_travel.md),
replay stops at the requested commit. If the published checkpoint is newer than
that version, the reader skips it and starts at commit 1.

On local storage, the commit writer and checkpoint writer each reserve a file named `WRITE_LOCK.pending.tmp`
beside their respective `WRITE_LOCK`. If a writer stops before renaming its temporary file,
the next writer to acquire that lock removes the leftover file.

## Snapshot retention

On local storage, an applied vacuum writes the oldest retained version to
`_timeseries_log/OLDEST_RETAINED` before deleting any files. For example, a value of
`6` means versions 1 through 5 have expired. Their commits still appear in history.
Tables start at version 1 and need no retention file until the boundary advances.

When `CURRENT` advances, readers following the latest version see the new snapshot
and all its file replacements together. Fixed snapshots stay on their selected version.
For versions after the first, the writer then records the observed UTC time in a file such as
`0000000002.published`. A slow commit therefore gives the files it replaces their full
retention window. Vacuum compares the cutoff with the later of the commit's preparation
time and its observed publication time. If the writer's UTC clock moves backwards before
publication, the later preparation time keeps the preceding snapshot available for longer.

If a writer stops after publishing version 4 but before recording its time, vacuum keeps
version 3 and its files. The next writer records its observation of version 4 before
publishing version 5. On tables with gaps left by older writers, an applied vacuum records
the missing observations that still protect snapshots. Vacuum uses the recovered observation as the
publication time, so the predecessor stays available for at least a full window after recovery. If recording an observation fails, apply stops before advancing the boundary
or deleting files. A retry keeps the observations already recorded.

A dry-run leaves the boundary in place. Once vacuum advances it, a longer retention
window cannot restore the expired versions.

## Protect the table root

Do not manually edit or delete files inside a table root. Missing segment,
transaction-log, or coverage files can prevent the table from opening,
querying, or accepting new appends.

If the table root uses symlinks, keep their targets available when moving or
backing up the table.

There is no repair tool in v0. If a table root is damaged, rebuild it in a new
directory from the original Parquet sources.
