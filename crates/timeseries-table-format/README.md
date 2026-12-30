# timeseries-table-format

Time-series tables with immutable Parquet segments and coverage bitmaps for gap and overlap checks.

This is the canonical Rust library. It owns the table engine, storage and
coverage modules, and its optional DataFusion SQL integration.

## Installation

```bash
cargo add timeseries-table-format
```

## Features

| Feature | Default | Description |
|---------|---------|-------------|
| `datafusion` | Yes | DataFusion TableProvider for SQL queries |
| `s3` | No | [S3 table reads and conditional commits](https://mag1cfrog.github.io/timeseries-table-format/guides/s3/) |
| `cli` | No | `tstable` command-line interface |
| `test-counters` | No | Test-only transaction-log counters |

## Usage

```rust
use timeseries_table_format::{TableLocation, TimeSeriesTable};
```

`table.append(source)` rejects overlaps by default. Use `table.append_keep_existing(source)`
to retry a download or `table.append_keep_new(source)` to accept incoming replacements.
Use [`delete_range` or `replace_range`](ENGINE.md#range-corrections-rust) to correct a whole range for one entity in a single version.
For caller-controlled commits, pass an `ExistingRowPolicy` to `table.writer_with_policy`.

The complete engine remains available through canonical module paths such as
`timeseries_table_format::metadata`, `storage`, `table`, and `transaction_log`.

See the [CLI guide](CLI.md), [engine guide](ENGINE.md), and
[DataFusion guide](DATAFUSION.md) for the full command, module, and query APIs.

For more documentation and examples, see the repository README:
https://github.com/mag1cfrog/timeseries-table-format
