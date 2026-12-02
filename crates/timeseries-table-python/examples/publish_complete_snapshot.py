from collections.abc import Iterable
from os.path import lexists
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa

import timeseries_table_format as ttf


def publish_snapshot(
    *, table_root: Path, batches: Iterable[pa.RecordBatch], expected_rows: int
) -> ttf.TimeSeriesTable:
    """Build and validate a new local snapshot with one publisher owning the path."""
    if lexists(table_root):
        raise FileExistsError(table_root)
    table_root.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(
        prefix=f".{table_root.name}-", dir=table_root.parent
    ) as tmp:
        staged_root = Path(tmp) / "table"
        table = ttf.TimeSeriesTable.create(
            table_root=str(staged_root),
            index_column="tick",
            index_type="int64",
            index_granularity=1,
            entity_columns=["device"],
        )
        for batch in batches:
            table.append(batch)
        session = ttf.Session()
        session.register_tstable("staged", str(staged_root))
        actual_rows = session.sql("SELECT count(*) AS n FROM staged")["n"][0].as_py()
        # Release objects tied to the staging path before moving the directory.
        del session, table
        if actual_rows != expected_rows:
            raise ValueError(f"Expected {expected_rows} rows, found {actual_rows}")
        if lexists(table_root):
            raise FileExistsError(table_root)
        staged_root.rename(table_root)
    return ttf.TimeSeriesTable.open(str(table_root))


def run(*, table_root: Path) -> pa.Table:
    data = pa.table(
        {"tick": [0, 1, 2], "device": ["A", "A", "A"], "reading": [1.0, 2.0, 3.0]}
    )
    table = publish_snapshot(
        table_root=table_root,
        batches=data.to_batches(max_chunksize=2),
        expected_rows=3,
    )
    assert table.version() == 3
    session = ttf.Session()
    session.register_tstable("readings", str(table_root))
    return session.sql("SELECT * FROM readings ORDER BY tick")


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        print(run(table_root=Path(directory) / "readings"))
