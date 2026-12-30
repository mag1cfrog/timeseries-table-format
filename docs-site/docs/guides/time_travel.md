# Query a historical table version

Save a table's root and version with a backtest so you can rerun it after a
data provider corrects prices. You can query any retained version of a local
or S3 table. Version numbers start at 1 and belong to a single table.

## Save the version you query

Resolve the local directory before opening the table. Save both `root` and
`version` with your results so a change to the working directory or a symlink
won't redirect a later run. For S3, set `root` to the full `s3://` URI and
skip the local path lookup.

```python
import os
import sys

import timeseries_table_format as ttf

if os.name == "posix" and sys.getfilesystemencoding() != "utf-8":
    # Preserve the directory's exact bytes even if the symlink target is non-ASCII.
    root = os.path.realpath(b"prices", strict=True).decode("ascii", "surrogateescape")
else:
    root = os.path.realpath("prices", strict=True)

table = ttf.TimeSeriesTable.open(root)
version = table.version()
session = ttf.Session()
session.register_tstable("baseline", root, version=version)
prices = session.sql("SELECT * FROM baseline ORDER BY symbol, ts")
```

Passing `version` keeps the query on the recorded snapshot even if a writer
commits between opening the table and registering it. After an append, call
`table.version()` on the same handle. This also works when `keep_existing`
skips every row and creates no new version. To find a previous run, look in
`table.history()` for the batch identifier you saved in `commit_metadata`.

## Compare two versions

After a correction, reopen the saved root and version. Register the snapshot
and the current table under different SQL names to compare their rows.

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
SQL registration requires a schema at the selected version. If you created
the table without a schema, select a version at or after the first successful
`append` or `replace_range`.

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
