# Query a historical table version

Save a table's root and version with a backtest so you can rerun it after a
data provider corrects prices. You can query any retained version of a local
or S3 table. Version numbers start at 1 and belong to a single table.

## Save the version you query

Open the table and pass its version when registering it for SQL. A writer
can publish a new version between those two steps. Specifying the version
keeps the query on the snapshot you recorded.

```python
import timeseries_table_format as ttf

root = "prices"
table = ttf.TimeSeriesTable.open(root)
version = table.version()
session = ttf.Session()
session.register_tstable("baseline", root, version=version)
prices = session.sql("SELECT * FROM baseline ORDER BY symbol, ts")
```

If you just appended the data, you can use the append report's
`committed_version`. To find a previous run, inspect `table.history()` for
the batch identifier you saved in `commit_metadata`.

## Compare two versions

After a correction, reopen the saved version. The read-only `TableSnapshot`
exposes its root, version, index specification and commit history. For a local
table, `saved.root()` returns the absolute directory resolved when you opened
the snapshot. Save that path with the version if you use relative paths or
symlinks. Register each version under a different SQL name to compare its rows.

```python
saved = ttf.TimeSeriesTable.open(root, version=version)
print(saved.history(limit=1)[0].commit_metadata)

session = ttf.Session()
session.register_tstable("baseline", saved.root(), version=saved.version())
session.register_tstable("current_prices", root)
changes = session.sql("""
    SELECT b.symbol, b.ts, b.close AS old_close, c.close AS new_close
    FROM baseline b
    JOIN current_prices c USING (symbol, ts)
    WHERE b.close IS DISTINCT FROM c.close
    ORDER BY b.symbol, b.ts
""")
```

This query compares rows present in both versions with the same symbol and
exact timestamp. Include every entity column in the join. The historical
registration keeps its original schema, so columns added later are absent.
SQL registration requires a schema at the selected version. A table that
adopts its schema on first append usually has no schema at version 1.

## Keep the version available

Opening a snapshot or registering it for SQL leaves the
[retention policy](../concepts/table_root.md#snapshot-retention) unchanged.
Keep the vacuum window long enough to cover reruns and in-flight scans.
Preview `table.vacuum()` and check `oldest_retained_version_after` before
applying it. A scan already running can fail if vacuum removes its files.

Commit history includes expired versions. Opening an expired version or
planning a new scan of it raises `SnapshotExpiredError`. Its `oldest`
attribute gives the earliest retained version. A version above the latest
commit raises `VersionNotFoundError` with the latest version in `current`.
Both errors include the requested `version`. Neither switches to another
version automatically.
