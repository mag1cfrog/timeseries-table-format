# tstable

A command-line tool for creating, managing, and querying time-series tables without writing any Rust code.

## What is this?

This CLI lets you work with **time-series tables** backed by Parquet. Each table has one ascending chronological index: a physical Timestamp or an Int64/UInt64 logical clock.

Instead of manually managing scattered Parquet files, you get:
- A **table abstraction** that tracks all your data segments
- **SQL queries** powered by [Apache DataFusion](https://datafusion.apache.org/)
- **Automatic schema tracking** and overlap detection
- An **interactive shell** for exploratory analysis

## Installation

### From crates.io

```bash
cargo install timeseries-table-format --features cli
```

### From a local clone

```bash
git clone https://github.com/mag1cfrog/timeseries-table-format.git
cd timeseries-table-format
cargo install --path crates/timeseries-table-format --features cli
```

### S3 tables

Build with `--features cli,s3` to use `--table s3://bucket/prefix`.
See [S3 configuration](../../docs-site/docs/guides/s3.md) for credentials,
endpoint requirements and concurrent writes. Parquet input and export paths
remain local.

### Verify installation

```bash
tstable --help
```

## Quick start

```bash
# 1. Create a table for hourly stock bars
tstable create \
  --table ./my_stocks \
  --index-column timestamp \
  --index-type timestamp \
  --index-granularity 1h \
  --entity symbol

# 2. Add data with a matching Arrow timestamp column
tstable append \
  --table ./my_stocks \
  --parquet ./data/aapl_bars.parquet

# 3. Optionally split mixed-entity files and compact files per entity
tstable optimize --table ./my_stocks

# 4. Query with SQL
tstable query \
  --table ./my_stocks \
  --sql "SELECT symbol, COUNT(*) FROM my_stocks GROUP BY symbol"
```

---

## Commands

### `create` — Create a new table

Creates an empty time-series table. The schema is automatically inferred when you append the first data segment.

```bash
tstable create \
  --table ./data/my_table \
  --index-column timestamp \
  --index-type timestamp \
  --index-granularity 1h \
  --timezone America/New_York \
  --entity symbol
```

| Flag | Required | Description |
|------|----------|-------------|
| `--table` | Yes | Path where the table will be created |
| `--index-column` | Yes | Name of the ascending index column |
| `--index-type` | Yes | Exact domain: `timestamp`, `int64`, or `uint64` |
| `--index-granularity` | Yes | Timestamp interval such as `1h`, or a positive integer for Int64/UInt64 |
| `--timezone` | | Timestamp IANA timezone such as `America/New_York` or `UTC` |
| `--entity` | | Entity identity column, repeatable |

| Index type | `--index-granularity` value | Optional |
|------------|-------------------------------|----------|
| `timestamp` | Time interval using `ns`, `us`, `ms`, `s`, `m`, `h`, or `d` | `--timezone` |
| `int64` | Positive integer in index-value units | None |
| `uint64` | Positive integer in index-value units | None |

Integer granularities must be decimal integers from 1 through `18446744073709551615` (`u64::MAX`).

```bash
tstable create --table ./signed_ticks --index-column tick --index-type int64 --index-granularity 10
tstable create --table ./unsigned_counters --index-column counter --index-type uint64 --index-granularity 100
```

**What are entity columns?**  
Use repeatable `--entity` flags for identifiers such as stock symbols or numeric sensor IDs.
Coverage and overlap are tracked separately for each complete identity, in flag order. Supported
registered Arrow types are Utf8, LargeUtf8, Int32, Int64, and UInt64. Actual values must be
non-null. After the canonical schema exists, append may losslessly widen narrower integers into
those registered types, but it never converts between signed and unsigned values. Entity column
names must be unique and cannot also name the ordered index column.

---

### `append` — Add data to a table

Streams a local Parquet file through Arrow into a new table-managed segment. The persisted index
specification determines the column and type; append accepts no override.

```bash
tstable append \
  --table ./data/my_table \
  --parquet ./incoming/new_data.parquet \
  --commit-metadata '{"source":"alpaca","feed":"sip"}'
```

| Flag | Required | Description |
|------|----------|-------------|
| `--table` | Yes | Path to an existing table |
| `--parquet` | Yes | Path to the Parquet file to append |
| `--on-existing` | | `reject` (default), `keep_existing`, or `keep_new` |
| `--commit-metadata` | | JSON object with string values, stored with this append. Keys and values together can use up to 64 KiB of UTF-8. |
| `--timing` | | Print elapsed time |

**Notes:**
- The source file is read lazily and remains unchanged, including when it is already under the
  table root
- The table writes the rows to a generated path under `data/_managed/append/`; this directory is
  reserved for table output. The table does not adopt the source path or filename
- `reject` and `keep_new` print `Appended table version: <VERSION>`. With `keep_existing`,
  the CLI prints the version, `rows_appended`, and `rows_skipped`. A full replay appends zero
  rows and reports the current version. `--timing` adds elapsed milliseconds on the same line
- The index column must be Arrow Timestamp, Int64, or UInt64 exactly as configured
- Parquet rows need not be sorted by the index column
- Each snapshot has at most one visible row per complete entity identity and index interval.
  To retry a file, use `--on-existing keep_existing` to skip every row with an already stored
  key. Use `--on-existing keep_new` to accept incoming rows as replacements. Both policies
  require a non-null ordered index. Duplicate new keys fail the append, as do duplicate input
  keys under `keep_new`
- Different complete identities may use the same interval; a table without entity columns has one
  table-wide implicit identity
- Schema must be compatible with existing data (if any)

---

### `history` - Read commit history

```bash
tstable history --table ./data/my_table
```

Each line is one JSON object, newest version first. Pass `--limit 10` for the ten most recent versions, or omit the flag for all versions. For example, after the append above:

```jsonl
{"version":2,"timestamp":"2026-10-02T12:00:00Z","operation":"append","commit_metadata":{"feed":"sip","source":"alpaca"}}
{"version":1,"timestamp":"2026-10-02T11:59:00Z","operation":"create","commit_metadata":{}}
```

Versions with no user metadata show `{}`. Older commits that lack an operation name show `null` for `operation`.

---

### `compact` - Merge small Parquet files

`tstable compact --table ./data/my_table` merges small Parquet files for the same entity.
It skips mixed-entity files. On tables without entity columns, it groups small files across
the whole table. The default target is 1 GiB of compressed input per output file. Re-encoding
can change the output size. This example requests 512 MiB.

```bash
tstable compact --table ./data/my_table --target-file-size-bytes 536870912
```

The report includes the starting and committed versions, the number of input files replaced,
the number of replacements written, and `no_op`. A no-op keeps the current table version.

---

### `optimize` - Split mixed segments and compact files per entity

Splits mixed files by complete entity identity, then compacts the resulting files together
with existing single-entity files. Both steps publish their final files in one commit.
The compaction target is 1 GiB. Mixed files are valid and can be queried before optimization.
After a partial `keep_new` replacement, optimize also rewrites masked files with only their visible rows.

```bash
tstable optimize --table ./data/my_table
```

| Flag | Required | Description |
|------|----------|-------------|
| `--table` | Yes | Path to an existing table |

The command prints the complete optimization report using stable field names:

```text
starting_version: 1
committed_version: 2
candidate_source_segments: 1
source_segments_replaced: 1
replacement_segments_written: 2
distinct_identities_materialized: 2
rows_read: 4
rows_written: 4
no_op: false
```

A successful no-op prints the same fields with `no_op: true`, equal starting and committed
versions, and zero counts. It exits successfully and does not create a table version. Failures
exit nonzero with table and operation context.

The candidate count covers mixed or masked files. The replaced and written counts cover the live files
removed and the final files added. Optimization preserves logical rows, schema, and per-entity
coverage. Physical row order may change. Earlier snapshots can read their original files until
`tstable vacuum --apply` expires those snapshots.
Use `tstable compact` to choose a different compaction target.

---

### `vacuum` - Remove expired unreferenced files

Vacuum previews snapshot expiration and cleanup of old segments, coverage files, and temporary
row-update files. This includes segments replaced by compaction or row updates and files left
by interrupted writes. Use `--apply` to expire snapshots and delete eligible files.

Vacuum defaults to seven days on both new and existing tables. To use a longer rolling
window for a recurring maintenance job, specify the number of days:

```bash
tstable vacuum \
  --table ./data/my_table \
  --retention-days 30 | tee vacuum-preview.txt
```

Each invocation measures the window from its UTC start time. After reviewing the saved
preview, use its `older_than` timestamp to apply the same cutoff.

```bash
cutoff=$(sed -n 's/^older_than: //p' vacuum-preview.txt)
tstable vacuum \
  --table ./data/my_table \
  --older-than "$cutoff" \
  --apply
```

| Flag | Required | Description |
|------|----------|-------------|
| `--table` | Yes | Path to an existing table |
| `--older-than` | | Exclusive cutoff at or before the current time. Use an RFC3339 timestamp or copy the `older_than` value from a preview. |
| `--retention-days` | | Number of 24-hour periods to retain (default 7). Zero uses the current time. Choose this or `--older-than`. |
| `--apply` | | Permanently expire old snapshots and delete eligible files. Snapshots can expire even when zero files are deleted. Omit for a dry-run. |

Vacuum always keeps the latest snapshot. For a commit prepared or published at or after the cutoff, it
also keeps the preceding snapshot and all later snapshots. A replaced file can appear as
`removable` once all snapshots that use it fall outside this range.

If a publication timestamp is missing, dry-run keeps the preceding snapshot, even when
later commits exist. `--apply` records any missing observations that still protect snapshots.
The later of the preparation time and the recorded observation starts the predecessor's retention window. See [Snapshot retention](https://mag1cfrog.github.io/timeseries-table-format/concepts/table_root/#snapshot-retention).

Both modes keep files modified at or after the cutoff and files outside the reserved path shapes.
Local apply takes the commit lock and rechecks references if the table advanced during planning.
On S3, apply conditionally updates `CURRENT` and stops if a concurrent commit invalidates the plan.
Both backends recheck size and modification time. S3 also checks the ETag. Choose a window
long enough for active readers and writers to finish. Once vacuum removes a file, a scan
using an older snapshot can fail even though the commit is still listed in history.

Vacuum scans `data/` and `_coverage/`. On S3 it also checks unpublished commit attempts. See the
[reserved paths](https://mag1cfrog.github.io/timeseries-table-format/concepts/table_root/#files-vacuum-can-remove)
to check which filenames are eligible or where to keep your own append sources.

Compare `oldest_retained_version_before` and `oldest_retained_version_after` to see which
snapshots expire. For example, a change from 5 to 8 expires versions 5, 6, and 7.
Dry-run shows the proposed change. A successful apply reports the actual change, even when it deletes zero files.

The report includes file counts, byte counts, and one line per file. Artifact paths are quoted and
escaped. The reason values are:

| Reason | Meaning |
|--------|---------|
| `referenced_by_commit` | `referenced_by_commit_version` is the first retained snapshot with a matching file reference. If vacuum cannot distinguish hard links, the snapshot may use a different name for the same file. |
| `within_retention` | The file is not older than the cutoff |
| `changed_since_planning` | The size, modification time or S3 ETag changed after planning |
| `unrecognized_artifact` | The file is inside a scanned directory but its path is not reserved |
| `unreferenced` | An expired managed file has no retained reference |
| `invalid_or_unreadable_parquet` | An expired unreferenced Parquet file has no readable valid footer |

If apply mode stops on a deletion error, the CLI prints a partial report before exiting nonzero.
The report marks all confirmed deletions as `deleted`, including successes in a partially
failed S3 batch. If a response was lost, some `removable` objects may already be gone.
Run a fresh preview with the same cutoff before retrying. For a candidate missing at
recheck, `already_absent_bytes` includes its last observed size.

If apply publishes `OLDEST_RETAINED` and then fails to sync the log directory, the CLI exits
before printing a report or deleting files. Earlier snapshots may already be unavailable.
Run a dry-run with the original cutoff and read `oldest_retained_version_before` to see the
current boundary. Once storage is healthy, retry apply with the same cutoff.

```bash
cutoff=$(sed -n 's/^older_than: //p' vacuum-preview.txt)
tstable vacuum --table ./data/my_table --older-than "$cutoff"
tstable vacuum --table ./data/my_table --older-than "$cutoff" --apply
```

If the failed apply used a rolling window and you did not save its exact cutoff, run a fresh
dry-run with the same window. Its later cutoff may expire more snapshots. Check
`oldest_retained_version_after` and the removable files, then use that preview's `older_than`
value for the retry.

---

### `query` — Run SQL queries

Execute SQL queries against your table using DataFusion.
Results are unordered unless the SQL query uses `ORDER BY`.

```bash
tstable query \
  --table ./data/my_table \
  --sql "SELECT * FROM my_table WHERE timestamp >= TIMESTAMP '2024-01-01 00:00:00' LIMIT 10"
```

| Flag | Required | Description |
|------|----------|-------------|
| `--table` | Yes | Path to the table |
| `--sql` | Yes | SQL query to execute |
| `--version` | | Query a retained version with a schema. Defaults to the latest version. |
| `--max-rows` | | Preview up to this many rows (default 10). Use `0` to hide preview rows. |
| `--format` | | Output format: `csv` (default) or `jsonl` |
| `--output` | | Write all result rows to a file. The preview and summary still appear on stdout. |
| `--explain` | | Show the query execution plan |
| `--timing` | | Print elapsed time |
| `--pager` | | Pipe output through `less -S` for horizontal scrolling |
| `--backend` | | Query backend; currently `data-fusion` only |

Versions start at 1. A table created with `tstable create` gets its schema
on the first successful append. SQL cannot query version 1 of such a table,
even after newer versions have data. Use `tstable history` to find the first
append and pass its version to `--version`.

An export replaces the destination file after it finishes writing all rows. On Unix, the exported file has owner-only permissions. If an export is interrupted, retry with the same output path to clean up its temporary files. Cleanup requires permission to list the directory and only removes files the CLI can lock and delete.

**Table name in SQL:**  
The table is registered under its directory name. For `./data/my_table`, use `my_table` in your SQL.

**Index predicates:**

```sql
-- Timestamp
WHERE timestamp >= TIMESTAMP '2024-01-01 00:00:00'

-- Int64
WHERE tick >= -20 AND tick < 0

-- UInt64 above i64::MAX
WHERE counter >= CAST('9223372036854775808' AS BIGINT UNSIGNED)
```

**Examples:**

```bash
# Query the schema and rows at version 42
tstable query --table ./stocks --version 42 --sql "SELECT * FROM stocks LIMIT 10"

# Show the total row count without displaying result rows
tstable query \
  --table ./stocks \
  --sql "SELECT * FROM stocks" \
  --max-rows 0

# Export to JSON Lines
tstable query \
  --table ./stocks \
  --sql "SELECT symbol, close FROM stocks WHERE symbol = 'AAPL'" \
  --format jsonl \
  --output aapl.jsonl

# See the query plan
tstable query \
  --table ./stocks \
  --sql "SELECT * FROM stocks WHERE timestamp > TIMESTAMP '2024-06-01 00:00:00'" \
  --explain
```

---

### `shell` — Interactive mode

Opens an interactive shell that keeps the table loaded in memory.

```bash
tstable shell --table ./data/my_table
```

If you omit `--table`, the shell prompts for a path. For a missing table, it then prompts for the
index column, index type, index granularity, optional timestamp timezone, and entity columns.

| Flag | Description |
|------|-------------|
| `--table` | Path to a table; prompts if omitted |
| `--history` | Local command history file. Defaults to `.ts_table_history` in a local table root. S3 sessions save history only when you supply this path. |
| `--backend` | Query backend; currently `data-fusion` only |

**Shell commands:**

| Command | Description |
|---------|-------------|
| `query <sql>` | Run a SQL query |
| `query --max-rows 100 <sql>` | Query with options |
| `explain <sql>` | Show query execution plan |
| `append [--on-existing MODE] [--commit-metadata JSON] <parquet_path>` | Append a segment, optionally recording provenance |
| `history [--limit N]` | Show the latest N table commits, or all commits if omitted |
| `refresh` | Reload table state from disk |
| `\timing` | Toggle elapsed time display |
| `\pager` | Toggle pager output |
| `alias <name>` | Set a shorter table name for queries |
| `alias --clear` | Reset to default table name |
| `clear` | Clear screen |
| `help` | Show all commands |
| `exit` | Exit the shell |

In the interactive shell, enter the JSON object directly. The rest of the line is the Parquet path, which can contain spaces.

```text
append --on-existing keep_existing --commit-metadata {"source": "daily import"} ./incoming/stock bars.parquet
history
```

**Query flags in shell:**
```
query [--max-rows N] [--format csv|jsonl] [--output PATH] [--timing] [--explain] [--] <sql>
```

Use `--` before your SQL if it starts with `--` (to avoid flag parsing issues).

---

## Example: Stock market data

Here's a complete workflow for managing daily stock bars:

```bash
# Create a table for daily bars, tracked by symbol
tstable create \
  --table ./market_data/daily_bars \
  --index-column date \
  --index-type timestamp \
  --index-granularity 1d \
  --entity symbol \
  --timezone America/New_York

# Append historical data
tstable append \
  --table ./market_data/daily_bars \
  --parquet ./downloads/spy_2023.parquet

tstable append \
  --table ./market_data/daily_bars \
  --parquet ./downloads/spy_2024.parquet

# Query: Find the highest closing prices
tstable query \
  --table ./market_data/daily_bars \
  --sql "
    SELECT symbol, date, close
    FROM daily_bars
    WHERE close = (SELECT MAX(close) FROM daily_bars)
  "

# Interactive exploration
tstable shell --table ./market_data/daily_bars
```

---

## Output formats

### CSV (default)

```
symbol,date,open,high,low,close,volume
AAPL,2024-01-02,185.50,186.20,184.80,185.90,50000000
AAPL,2024-01-03,186.00,187.10,185.50,186.80,48000000
```

### JSON Lines (`--format jsonl`)

```json
{"symbol":"AAPL","date":"2024-01-02","open":185.50,"high":186.20,"low":184.80,"close":185.90,"volume":50000000}
{"symbol":"AAPL","date":"2024-01-03","open":186.00,"high":187.10,"low":185.50,"close":186.80,"volume":48000000}
```

---

## Diagnostics and troubleshooting

`tstable` writes project and dependency diagnostics to stderr. The default level is `warn`, so
successful commands do not normally add diagnostic output.

Set the standard `RUST_LOG` environment variable to inspect a command in more detail:

```bash
RUST_LOG=timeseries_table_format=debug tstable append \
  --table ./data/my_table \
  --parquet ./incoming/new_data.parquet

RUST_LOG=timeseries_table_format=debug,datafusion=warn tstable query \
  --table ./data/my_table \
  --sql "SELECT COUNT(*) FROM my_table"
```

The Rust target uses the underscore form `timeseries_table_format`. DataFusion targets use the
`datafusion` prefix. An invalid `RUST_LOG` filter produces one warning and continues with the
warning-level default.

Diagnostics never enter stdout, `--output` files, pager input, or shell history. Those channels
remain reserved for command and query data. Captured or piped stderr contains no ANSI escape
codes.

The CLI does not provide file logging, JSON diagnostics, metrics export, or an OpenTelemetry
exporter. Rust applications embedding the library configure their own tracing subscriber; the CLI
initializer is not a library API.

---

## Tips

- To export every row without displaying preview rows, combine `--output file.csv` with `--max-rows 0`.

- **Table names with special characters:** If your table directory has spaces or hyphens, quote it in SQL: `SELECT * FROM "my-table"`.

- **Refreshing in shell:** If another process appends data while you're in the shell, run `refresh` to see the new segments.

---

## Related

- [timeseries-table-format](README.md) - Rust library for building on this format
- [DataFusion integration](DATAFUSION.md) - SQL integration with ordered-index pruning
