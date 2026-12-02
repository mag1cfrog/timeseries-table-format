from __future__ import annotations

import runpy
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import timeseries_table_format as ttf

EXAMPLES_DIR = Path(__file__).resolve().parents[1] / "examples"


@pytest.mark.parametrize("directory", ["plain", "RUNNER~1"])
def test_docs_example_reconcile_download_runs(tmp_path, directory):
    mod = runpy.run_path(
        str(EXAMPLES_DIR / "reconcile_overlapping_download.py"),
        run_name="__doc_example__",
    )
    base_dir = tmp_path / directory
    base_dir.mkdir()
    out = mod["run"](base_dir=base_dir)
    assert out.select(["symbol", "adjustment", "close"]).to_pydict() == {
        "symbol": ["ACME", "ACME", "ACME"],
        "adjustment": ["all", "raw", "raw"],
        "close": [91.0, 100.0, 102.0],
    }


@pytest.mark.parametrize("invalid_key", ["duplicate", "null", "intraday"])
def test_reconcile_rejects_invalid_keys_before_writing(tmp_path, invalid_key):
    mod = runpy.run_path(str(EXAMPLES_DIR / "reconcile_overlapping_download.py"))
    mod["run"](base_dir=tmp_path)
    root = tmp_path / "prices"
    version = ttf.TimeSeriesTable.open(str(root)).version()
    download = tmp_path / "download.parquet"
    data = pq.read_table(download)
    if invalid_key == "duplicate":
        data = pa.concat_tables([data, data.slice(0, 1)])
    elif invalid_key == "null":
        data = data.set_column(1, "symbol", pa.array([None, "ACME", "ACME"]))
    else:
        timestamps = data["ts"].to_pylist()
        timestamps[0] = timestamps[0].replace(hour=1)
        data = data.set_column(0, "ts", pa.array(timestamps, type=data["ts"].type))
    pq.write_table(data, download)
    with pytest.raises(ValueError, match="unique, non-null UTC-midnight keys"):
        mod["reconcile_download"](table_root=root, download=download)
    assert ttf.TimeSeriesTable.open(str(root)).version() == version


def test_reconcile_compares_nulls_and_recovers_after_update(tmp_path):
    mod = runpy.run_path(str(EXAMPLES_DIR / "reconcile_overlapping_download.py"))
    mod["run"](base_dir=tmp_path)
    root = tmp_path / "prices"
    download = tmp_path / "download.parquet"
    incoming = pq.read_table(download).set_column(
        3, "close", pa.array([None, 91.0, 102.0], type=pa.float64())
    )
    pq.write_table(incoming, download)
    assert mod["reconcile_download"](table_root=root, download=download) == (1, 0)
    version = ttf.TimeSeriesTable.open(str(root)).version()
    assert mod["reconcile_download"](table_root=root, download=download) == (0, 0)
    assert ttf.TimeSeriesTable.open(str(root)).version() == version

    # Model a stop after updating the existing row but before appending the new day.
    table = ttf.TimeSeriesTable.open(str(root))
    table.update_rows(
        incoming.slice(0, 1).set_column(3, "close", pa.array([101.0])),
        columns=["close"],
        expected_version=table.version(),
    )
    timestamps = incoming["ts"].to_pylist()
    timestamps[2] = timestamps[2].replace(day=4)
    incoming = incoming.set_column(
        0, "ts", pa.array(timestamps, type=incoming["ts"].type)
    ).set_column(3, "close", pa.array([101.0, 91.0, 103.0]))
    pq.write_table(incoming, download)
    assert mod["reconcile_download"](table_root=root, download=download) == (0, 1)
    session = ttf.Session()
    session.register_tstable("prices", str(root))
    assert session.sql("SELECT close FROM prices ORDER BY ts, adjustment")[
        "close"
    ].to_pylist() == [91.0, 101.0, 102.0, 103.0]


@pytest.mark.parametrize("directory", ["readings", "RUNNER~1"])
def test_docs_example_publish_snapshot_runs(tmp_path, directory):
    mod = runpy.run_path(str(EXAMPLES_DIR / "publish_complete_snapshot.py"))
    out = mod["run"](table_root=tmp_path / directory)
    assert out.to_pydict() == {
        "tick": [0, 1, 2],
        "device": ["A", "A", "A"],
        "reading": [1.0, 2.0, 3.0],
    }
    assert sorted(p.name for p in tmp_path.iterdir()) == [directory]


@pytest.mark.parametrize("failure", ["source", "validation", "rename"])
def test_snapshot_failure_does_not_publish(tmp_path, monkeypatch, failure):
    mod = runpy.run_path(str(EXAMPLES_DIR / "publish_complete_snapshot.py"))
    root = tmp_path / "readings"

    def batches():
        yield pa.record_batch({"tick": [0], "device": ["A"], "reading": [1.0]})
        assert not root.exists()
        if failure == "source":
            raise RuntimeError("Download interrupted")

    if failure == "rename":

        def fail_rename(self, target):
            raise OSError("Rename failed")

        monkeypatch.setattr(Path, "rename", fail_rename)
    with pytest.raises(
        (RuntimeError, ValueError, OSError),
        match="interrupted|Expected 2 rows|Rename failed",
    ):
        mod["publish_snapshot"](
            table_root=root,
            batches=batches(),
            expected_rows=1 if failure == "rename" else 2,
        )
    assert not root.exists()
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("populated", [False, True])
def test_snapshot_preserves_existing_destination(tmp_path, populated):
    mod = runpy.run_path(str(EXAMPLES_DIR / "publish_complete_snapshot.py"))
    root = tmp_path / "readings"
    root.mkdir()
    if populated:
        (root / "keep.txt").write_text("keep")

    def batches():
        pytest.fail("An existing destination must be rejected before consuming input")
        yield

    with pytest.raises(FileExistsError):
        mod["publish_snapshot"](table_root=root, batches=batches(), expected_rows=1)
    assert root.is_dir()
    if populated:
        assert (root / "keep.txt").read_text() == "keep"
    else:
        assert list(root.iterdir()) == []


def test_docs_example_update_rows_runs(tmp_path):
    mod = runpy.run_path(
        str(EXAMPLES_DIR / "update_rows.py"), run_name="__doc_example__"
    )
    out = mod["run"](table_root=tmp_path / "table")
    assert out.to_pydict() == {
        "tick": [0, 0, 1, 1],
        "device": ["A", "B", "A", "B"],
        "reading": [1.0, 2.0, 3.0, 4.0],
        "quality": [0.25, 0.5, 0.75, 1.0],
    }


def test_docs_example_quickstart_runs(tmp_path):
    mod = runpy.run_path(
        str(EXAMPLES_DIR / "quickstart_create_append_query.py"),
        run_name="__doc_example__",
    )
    out = mod["run"](table_root=tmp_path / "table")
    assert isinstance(out, pa.Table)
    assert out.column_names == ["ts", "exchange_id", "symbol", "close"]
    assert out.num_rows == 4
    assert out["symbol"].to_pylist() == ["NVDA", "NVDA", "AAPL", "AAPL"]


def test_docs_example_join_runs(tmp_path):
    mod = runpy.run_path(
        str(EXAMPLES_DIR / "register_and_join_two_tables.py"),
        run_name="__doc_example__",
    )
    out = mod["run"](base_dir=tmp_path)
    assert isinstance(out, pa.Table)
    assert out.column_names == ["ts", "symbol", "close", "volume"]
    assert out.num_rows == 2


def test_docs_example_parameterized_queries_runs():
    mod = runpy.run_path(
        str(EXAMPLES_DIR / "parameterized_queries.py"),
        run_name="__doc_example__",
    )
    outs = mod["run"]()
    assert isinstance(outs, list)
    assert len(outs) == 3
    assert all(isinstance(t, pa.Table) for t in outs)
    assert outs[2].schema.types == [pa.date32(), pa.timestamp("us", "UTC")]


def test_docs_example_add_nullable_columns_runs(tmp_path):
    mod = runpy.run_path(
        str(EXAMPLES_DIR / "add_nullable_columns.py"), run_name="__doc_example__"
    )
    out = mod["run"](table_root=tmp_path / "table")
    assert out.to_pydict() == {
        "tick": [0, 0, 1, 1, 2, 2],
        "device": ["A", "B", "A", "B", "A", "B"],
        "reading": [1.0, 2.0, 3.0, 4.0, None, None],
        "quality": [None, None, 0.9, 0.8, None, None],
        "reviewed": [None, None, True, False, None, None],
    }
