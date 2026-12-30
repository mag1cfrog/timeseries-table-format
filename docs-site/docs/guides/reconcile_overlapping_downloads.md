# Reconcile overlapping downloads

## Retry a download and keep stored values

Pass the whole Arrow download to `append` with `on_existing="keep_existing"`.
For example, if Friday's close is already stored and the download contains Friday
and Monday, this appends only Monday. Friday's stored close wins even if the
vendor sent a different value for it.

```python
report = table.append(download, on_existing="keep_existing")
segment = report.appended_segment
rows_appended = segment.row_count if segment is not None else 0
print(f"Appended {rows_appended} rows, skipped {report.rows_skipped}")
```

Replaying the same download skips every row and leaves the table version and
history unchanged. The coverage bitmap matches all configured entity columns
and the index interval. For an hourly table, two different timestamps within
the same hour can match. Every occurrence of a stored key counts as skipped.
A new key appearing twice in the download fails the append, even across batches.

## Accept the incoming rows as revisions

Use `keep_new` when the download contains the complete row you want to keep for
each key. If only Friday is stored, this call replaces Friday and adds Monday in
one commit.

```python
report = table.append(download, on_existing="keep_new")
print(f"Committed version {report.committed_version}")
```

Every input key must be unique. Even an identical replay writes a new version.
Both keep policies require a non-null ordered index. Plain `table.append(download)`
uses `reject` and fails the whole append on a stored key.

## Replace a complete range

Suppose a vendor withdraws one trade and corrects two others. If the new file
covers the entire trading day, use `replace_range`. The withdrawn trade disappears
even though the file has no row for it. If the vendor sends only the two changed
trades, use `keep_new` to preserve every other trade.

For a table keyed by `symbol` and a UTC timestamp, capture the version before
preparing the replacement. Check that the download covers the full day.
The library rejects an empty download, but it cannot tell whether a nonempty
download is complete.

```python
from datetime import datetime, timezone

base = table.version()
start = datetime(2026, 3, 2, tzinfo=timezone.utc)
end = datetime(2026, 3, 3, tzinfo=timezone.utc)
report = table.replace_range(
    corrected_day,
    entity={"symbol": "AAPL"},
    start=start,
    end=end,
    expected_version=base,
)
print(report.committed_version, report.rows_removed, report.rows_written)
```

The call replaces AAPL rows from midnight on March 2 up to, but excluding,
midnight on March 3. It leaves other symbols alone. To withdraw the entire
day, use the following call **instead of** the replacement.

```python
report = table.delete_range(
    entity={"symbol": "AAPL"}, start=start, end=end, expected_version=base
)
```

On `ConflictError`, reopen the table and review the intervening changes before
preparing another correction. Use [time travel](time_travel.md) to compare
the original and corrected snapshots while both versions are retained.
See the [range API](../reference/timeseries_table.md#delete-or-replace-a-range)
for boundary rules and report fields.

## Review individual value changes

Compare payloads explicitly when you need to report revisions, reject a changed
value, or update only selected columns. The example below skips unchanged closes,
updates revised closes, and appends new keys.

The example uses daily closes keyed by `symbol`, `adjustment`, and `ts`. Both the
stored data and the download use one canonical UTC-midnight timestamp per day,
with `index_granularity="1d"`. The download contains an unchanged raw close, a
revised adjusted close, and a new day's raw close.

```python
--8<-- "crates/timeseries-table-python/examples/reconcile_overlapping_download.py"
```

Run it from the repository root with
`python crates/timeseries-table-python/examples/reconcile_overlapping_download.py`.
It uses a temporary directory and checks that replaying the download does not
create another version. The documentation tests also exercise this script.

### Compare every key and payload field

Include all configured entity columns in the join. Joining only on symbol and
timestamp would mix raw and adjusted prices. The example rejects null keys,
duplicate keys, and timestamps that are not at UTC midnight before writing.

`IS DISTINCT FROM` compares nullable close values: two nulls are unchanged,
while a null and a number are different. For a wider dataset, compare every
payload field you need to reconcile and supply the revised fields to
[`update_rows`](update_rows.md). An anti join alone finds new keys but cannot
detect revisions.

The example casts SQL results back to the stored table's Arrow schema before
writing. Parquet scans can return string-view arrays, which are not accepted as
replacements for the table's string columns. Keep the stored types and nullability
when preparing updates and appends.

Exact timestamp joins work here because both sources use canonical daily keys.
TTF's overlap rule uses the configured **index interval**, while `update_rows`
requires the **exact stored index value**. If two timestamps can fall in the
same interval, normalize them consistently before initial ingestion or compare
using the configured interval and carry the stored key into the update. Merely
changing the anti join does not make an incoming timestamp a valid update key.
See [Index granularity and conflicts](../concepts/index_granularity_and_conflicts.md).

### Retry from the stored state

Run this recipe with one writer and keep the download file unchanged throughout
reconciliation. It captures the table version before reading, passes that version
to `update_rows`, and disables append retries because the new rows were selected
from stored data. On a version conflict, reopen and recompute the comparison.

The update and append are separate commits. Readers can observe revised values
before the new rows arrive. If the process stops between those commits, rerun
the comparison against the stored state: the completed update becomes unchanged
input, and the new rows can still be appended. After an uncertain commit result,
reopen and reconcile before retrying; do not delete table files.

This example materializes the comparison results in memory and accepts vendor
revisions. For large downloads, reconcile bounded windows. If readers require
the whole result to appear together, build and
[publish a complete snapshot](publish_complete_snapshot.md).
