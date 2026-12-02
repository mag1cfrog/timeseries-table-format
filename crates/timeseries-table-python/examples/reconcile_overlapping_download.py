from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

import timeseries_table_format as ttf


def reconcile_download(*, table_root: Path, download: Path) -> tuple[int, int]:
    """Reconcile daily closes with UTC-midnight keys under a single writer."""
    table = ttf.TimeSeriesTable.open(str(table_root))
    source_version = table.version()
    session = ttf.Session()
    session.register_tstable("stored", str(table_root))
    session.register_parquet("incoming", str(download))
    schema = session.sql(
        "SELECT ts, symbol, adjustment, close FROM stored LIMIT 0"
    ).schema

    invalid = session.sql("""
        SELECT * FROM incoming
        WHERE symbol IS NULL OR adjustment IS NULL OR ts IS NULL
           OR ts != date_trunc('day', ts)
        LIMIT 1
    """)
    duplicates = session.sql("""
        SELECT symbol, adjustment, ts FROM incoming
        GROUP BY symbol, adjustment, ts HAVING count(*) > 1
        LIMIT 1
    """)
    if invalid.num_rows or duplicates.num_rows:
        raise ValueError("Download must have unique, non-null UTC-midnight keys")

    revised = session.sql("""
        SELECT i.ts, i.symbol, i.adjustment, i.close
        FROM incoming i JOIN stored s USING (symbol, adjustment, ts)
        WHERE i.close IS DISTINCT FROM s.close
    """)
    new = session.sql("""
        SELECT i.ts, i.symbol, i.adjustment, i.close
        FROM incoming i LEFT ANTI JOIN stored s USING (symbol, adjustment, ts)
    """)
    # This application chooses to accept the vendor's revised close values.
    # Parquet SQL scans can return string views; restore the table's Arrow types.
    if revised.num_rows:
        table.update_rows(
            revised.cast(schema), columns=["close"], expected_version=source_version
        )
    if new.num_rows:
        table.append(new.cast(schema), commit_retries=0)
    return revised.num_rows, new.num_rows


def run(*, base_dir: Path) -> pa.Table:
    table_root = base_dir / "prices"
    table = ttf.TimeSeriesTable.create(
        table_root=str(table_root),
        index_column="ts",
        index_type="timestamp",
        index_granularity="1d",
        entity_columns=["symbol", "adjustment"],
        timezone="UTC",
    )
    first = datetime(2025, 1, 2, tzinfo=timezone.utc)
    second = datetime(2025, 1, 3, tzinfo=timezone.utc)
    table.append(
        pa.table(
            {
                "ts": pa.array([first, first], type=pa.timestamp("us", "UTC")),
                "symbol": ["ACME", "ACME"],
                "adjustment": ["raw", "all"],
                "close": [100.0, 90.0],
            }
        )
    )
    download = base_dir / "download.parquet"
    pq.write_table(
        pa.table(
            {
                "ts": pa.array([first, first, second], type=pa.timestamp("us", "UTC")),
                "symbol": ["ACME", "ACME", "ACME"],
                "adjustment": ["raw", "all", "raw"],
                "close": [100.0, 91.0, 102.0],
            }
        ),
        download,
    )
    counts = reconcile_download(table_root=table_root, download=download)
    assert counts == (1, 1)
    version = ttf.TimeSeriesTable.open(str(table_root)).version()
    counts = reconcile_download(table_root=table_root, download=download)
    assert counts == (0, 0)
    assert ttf.TimeSeriesTable.open(str(table_root)).version() == version
    session = ttf.Session()
    session.register_tstable("prices", str(table_root))
    return session.sql("SELECT * FROM prices ORDER BY ts, adjustment")


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        print(run(base_dir=Path(directory)))
