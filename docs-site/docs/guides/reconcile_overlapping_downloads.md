# Reconcile overlapping downloads

Use this workflow when a download contains both stored and new rows, or when a
vendor revises previously downloaded values. An overlapping `append()` rejects
the entire append. Skipping that download would also discard its new rows.

Compare the download with the stored data before writing:

| Incoming row | Action in this example |
|---|---|
| Same key and same values | Skip it |
| Same key with a revised close | Update the stored close |
| New key | Append it |

Accepting revisions is an application decision. If your dataset must preserve
the original values, stop and report the revised rows instead of updating them.

## Run the example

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

## Compare every key and payload field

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

## Retry from the stored state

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
