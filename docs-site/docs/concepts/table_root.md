# Table root layout

A time-series table is stored under a local directory called the *table root*.

You typically create it with `TimeSeriesTable.create(table_root=...)` and later open it with
`TimeSeriesTable.open(table_root)`.

## What's inside the table root?

At a high level, you'll see directories like:

- `_timeseries_log/` - transaction log / table metadata history
- `_timeseries_log/checkpoints/` - optional table state checkpoints published by the Rust API
- `data/` - Parquet files, including generated segments under `data/_managed/append/`
- `_coverage/` - coverage/overlap tracking data (created after appends)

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

!!! note
    `data/_managed/append/` and `data/_staged/entity-rewrite/` are reserved for table output.
    Vacuum does not remove Parquet files elsewhere under `data/`. Exact filenames under
    `_coverage/` are implementation details and may change. Table metadata records paths relative
    to the table root, and the local filesystem resolves those paths, including symlinks.

## Checkpoint files

After the Rust API publishes a checkpoint at version 2, `_timeseries_log/checkpoints/LATEST`
contains `2` and the corresponding file is `0000000002.checkpoint.parquet` in the same
directory. Python reads the checkpoint automatically when opening the table, then reads
any later commits through `_timeseries_log/CURRENT`. Keep the checkpoint files and the
transaction log together when copying a table root.

The commit writer and checkpoint writer each reserve a file named `WRITE_LOCK.pending.tmp`
beside their respective `WRITE_LOCK`. If a writer stops before renaming its temporary file,
the next writer to acquire that lock removes the leftover file.

## Snapshot retention

When an applied vacuum expires snapshots, it writes the oldest retained version to
`_timeseries_log/OLDEST_RETAINED` before deleting any files. For example, a value of
`6` means versions 1 through 5 have expired. Their commits still appear in history.
Tables start at version 1 and need no retention file until the boundary advances.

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
