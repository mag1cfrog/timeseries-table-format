# timeseries-table-format (Python)

Build time-series tables locally or on S3 with immutable Parquet segments. The Python API
tracks coverage, handles overlapping downloads, updates selected row values, and queries tables with
DataFusion SQL. Query results are returned as `pyarrow.Table` objects.

- [Documentation](https://mag1cfrog.github.io/timeseries-table-format/)
- [PyPI](https://pypi.org/project/timeseries-table-format/)
- [Repository](https://github.com/mag1cfrog/timeseries-table-format)
- [Changelog](https://github.com/mag1cfrog/timeseries-table-format/blob/main/CHANGELOG.md)

> **Early MVP:** APIs and on-disk layouts may change before v1.0.

## What it provides

- Timestamp, Int64, or UInt64 ordered indexes
- One visible row per entity and index interval. Appends reject stored keys by default. Use
  `on_existing="keep_existing"` for retries or `on_existing="keep_new"` to accept incoming revisions.
- Local and [S3](https://mag1cfrog.github.io/timeseries-table-format/guides/s3/) table roots with managed metadata and table-relative Parquet segment paths
- Small-file compaction through `table.compact()`, including on tables without entity columns
- Dry-run and apply vacuum modes for expired unreferenced table-managed files
- DataFusion SQL over managed tables and standalone Parquet data
- [Time travel](https://mag1cfrog.github.io/timeseries-table-format/guides/time_travel/) with `session.register_tstable("prices", root, version=42)`
- Materialized and streaming Arrow result APIs
- Explicit nullable-column addition through `table.add_columns(pyarrow.Schema)`
- [Delete or replace a complete range](https://mag1cfrog.github.io/timeseries-table-format/guides/reconcile_overlapping_downloads/#replace-a-complete-range) with `table.delete_range` or `table.replace_range`
- Atomic keyed value updates through `table.update_rows(source, columns=..., expected_version=...)`

The current release does not support column dropping/renaming, automatic schema merging, row insertion/deletion through updates, or general merges.

`add_columns` adds new nullable top-level fields once the table has a schema. Either `append` or
`replace_range` can establish it. Historical rows read as null. Later appends may omit nullable
payload fields while retaining all keys and matching the types/nullability of provided fields.
Re-register with `Session.register_tstable` to query newly added columns. See the
[guide and runnable example](https://mag1cfrog.github.io/timeseries-table-format/guides/add_nullable_columns/).

`update_rows` backfills or overwrites selected existing fields using complete entity and raw
index keys. Capture the source version before reading and computing assignments; any intervening
commit conflicts. The operation consumes Arrow batches incrementally and rewrites affected
segments in one transaction. Explicit null clears a nullable destination, and unselected fields
remain unchanged. SQL registrations that follow new commits pick up the changes
automatically. A registration with a fixed version keeps the original values.
See the [update guide and runnable example](https://mag1cfrog.github.io/timeseries-table-format/guides/update_rows/)
for error handling, report semantics, and scratch/rewrite costs.

Append retries confirmed conflicts with compatible, non-overlapping concurrent appends
up to three times by default. Successful retries include those appends in the handle's
snapshot. Set `table.append(source, commit_retries=0)` to require the handle's original
version. Use zero when the input was computed from data read from that snapshot: retrying
does not recompute the input. A positive `commit_retries` value replaces the default budget.

## Install

```bash
pip install timeseries-table-format
```

The package requires Python 3.10 or later and installs `pyarrow` automatically.
See [Installation](https://mag1cfrog.github.io/timeseries-table-format/install/)
for supported platforms, Python implementations, and source-build guidance.

## Verify the installation

```python
import timeseries_table_format as ttf

result = ttf.Session().sql("SELECT 1 AS value")
assert result.column("value").to_pylist() == [1]
```

## Create, append, and query a table

Assuming `prices.parquet` contains a Timestamp column named `ts` and a string
column named `symbol`:

```python
import pyarrow as pa
import pyarrow.parquet as pq
import timeseries_table_format as ttf

table = ttf.TimeSeriesTable.create(
    table_root="prices",
    index_column="ts",
    index_type="timestamp",
    index_granularity="1h",
    entity_columns=["symbol"],
)
parquet_file = pq.ParquetFile("prices.parquet")
report = table.append(
    pa.RecordBatchReader.from_batches(
        parquet_file.schema_arrow,
        parquet_file.iter_batches(),
    )
)
version = report.committed_version

session = ttf.Session()
session.register_tstable("prices", "prices")
result = session.sql("SELECT * FROM prices ORDER BY symbol, ts")
```

For a complete runnable example, follow
[Create, append, and query your first table](https://mag1cfrog.github.io/timeseries-table-format/tutorials/create_append_query/).

## Documentation

- [Decide if the project fits your workload](https://mag1cfrog.github.io/timeseries-table-format/concepts/when_to_use_this/)
- [Append files incrementally](https://mag1cfrog.github.io/timeseries-table-format/tutorials/real_world_workflow/)
- [Register and join tables](https://mag1cfrog.github.io/timeseries-table-format/tutorials/register_and_join/)
- [Use SQL parameters](https://mag1cfrog.github.io/timeseries-table-format/tutorials/parameterized_queries/)
- [Stream query results](https://mag1cfrog.github.io/timeseries-table-format/guides/stream_query_results/)
- [Configure native logging](https://mag1cfrog.github.io/timeseries-table-format/guides/native_logging/)
- [Configure notebook display](https://mag1cfrog.github.io/timeseries-table-format/guides/notebook_display/)
- [Read the API reference](https://mag1cfrog.github.io/timeseries-table-format/reference/session/)
- [Troubleshoot common problems](https://mag1cfrog.github.io/timeseries-table-format/troubleshooting/)

## Contributing

See [Develop the Python package](https://mag1cfrog.github.io/timeseries-table-format/contributing/)
for local setup, tests, quality checks, documentation builds, benchmarks, and
release guidance.

## License

MIT. See the [repository license](https://github.com/mag1cfrog/timeseries-table-format/blob/main/LICENSE).
