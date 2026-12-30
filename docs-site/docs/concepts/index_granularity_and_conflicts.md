# Ordered indexes, granularity, and conflicts

Every table has one ordered index. It can be a physical Timestamp or an integer-valued logical
clock with application-defined units.

| Index domain | Required Arrow type | `index_granularity` |
|---|---|---|
| Timestamp | `timestamp` with an explicit unit | A time interval such as `"1m"` or `"1h"` |
| Int64 | Signed `int64` | A positive integer in index-value units |
| UInt64 | Unsigned `uint64` | A positive integer in index-value units |

The incoming column must match the configured Arrow type or use a supported
[lossless widening](../reference/timeseries_table.md#append-arrow-data). The library does not
infer timestamps from integers or convert between signed and unsigned values.

## Index granularity

Granularity divides the ordered-index domain into logical intervals. Intervals are half-open,
written `[start, end)`, except that the final interval includes the index domain maximum.

- Timestamp granularity `"1h"` creates one-hour intervals.
- Integer granularity `10` creates intervals ten index values wide.
- Int64 uses Euclidean division. With granularity 10, `-11` belongs to `[-20, -10)` and `-1`
  belongs to `[-10, 0)`.

Timestamp intervals accept `ns`, `us`, `ms`, `s`, `m`, `h`, and `d`.
Choose a bucket at least as wide as one tick of the index column. For example,
a `timestamp[us]` column accepts `1us` and `1000ns` and rejects `1ns`.
The table checks the width at creation if you supply a schema. Otherwise it checks
the width when `append` or `replace_range` first establishes the schema.

Granularity does not resample, aggregate, sort, or repair input data. Parquet rows do not need to
be sorted before append.

## Entity identities

`entity_columns` is an ordered list of columns that identifies independent time series inside one
logical table. For `entity_columns=["exchange", "symbol"]`, the identity
`("NASDAQ", "NVDA")` is distinct from `("NYSE", "NVDA")`. Each entity column name must be
unique, and the ordered-index column cannot also be an entity column.

Registered entity columns support Arrow `string`, `large_string`, `int32`, `int64`, and `uint64`.
Values must be non-null. Incoming integers may use a supported
[lossless widening](../reference/timeseries_table.md#append-arrow-data), but signedness changes
and unsupported scalar domains are rejected.

One Parquet segment may contain rows for several identities. Entity columns remain normal SQL
columns for filtering and grouping.

## One row per identity and interval

A snapshot contains at most one visible row per identity and interval. For example,
NVDA trades at `10:05` and `10:55` have the same key at `"1h"` granularity. AAPL
has its own key for that hour. A table without entity columns has one table-wide
set of intervals.

The coverage bitmap records which keys are occupied. If the NVDA row at `10:05`
is stored and a row at `10:55` arrives, the append policy decides what happens:

- `reject` (default) raises `IndexIntervalOverlapError`.
- `keep_existing` skips the incoming row, even if its price changed.
- `keep_new` makes the incoming row visible in place of the stored row.

Two input rows for the same key raise `DuplicateIndexIntervalError`, even across
batches. Under `keep_existing`, every occurrence of an already stored key is
skipped, so only duplicates of new keys raise this error.

## Choosing granularity

Choose a granularity that matches the smallest interval in which each identity is expected to
have at most one row:

- One row per hour: `index_granularity="1h"`
- One row per minute: `index_granularity="1m"`
- One row per integer index value: `index_granularity=1`

Use a finer granularity if legitimate rows for one identity can occur in the same wider interval.

## Entity-layout optimization

Mixed-entity segments are valid and queryable. By default, Rust `TimeSeriesTable::optimize`,
Python `table.optimize()`, and CLI `tstable optimize --table <path>` rewrite mixed files into
single-entity files using the complete entity identity. Small files for the same entity can
be merged at the same time, with a 1 GiB file target. Optimization preserves rows, schema,
and coverage and publishes the replacements in one commit. An entity with several small files
can benefit from optimization even when the table already contains only single-entity files.
Older snapshots can read their source files until [vacuum expires those snapshots](table_root.md#snapshot-retention).
After partial replacements, optimize also rewrites masked files with only their visible rows.

Small entities can share a file in the sorted layout. Within that file, each entity's
rows are contiguous and sorted by index. To enable this layout, call `table.optimize_sorted()`
or use `tstable optimize --table <path> --sorted-entities`. Later optimizations on that
table use the same layout. See [sorted entity segments](table_protocol.md#sorted-entity-segments)
for client compatibility.

DataFusion can skip sorted files using the entity bounds in the log. With a composite
key, the bounds apply to the shared prefix and the first component where the endpoints
differ. Predicates on later components may still benefit from Parquet statistics.

## Current limitations

Indexes cannot currently use floats, decimals, strings, multiple columns, descending order, or
implicit signedness conversion. Entity columns cannot currently use booleans, floats, decimals,
timestamps, binary, dictionary, nested, or null values.
