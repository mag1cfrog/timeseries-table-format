import json
from datetime import datetime, timezone

import pyarrow as pa
import pytest

import timeseries_table_format as ttf


def _create(root):
    return ttf.TimeSeriesTable.create(
        table_root=str(root),
        index_column="tick",
        index_type="int64",
        index_granularity=1,
        entity_columns=["symbol"],
    )


def test_history_tracks_published_operations_and_preserves_snapshot(tmp_path):
    table = _create(tmp_path)
    older = ttf.TimeSeriesTable.open(str(tmp_path))
    fills = pa.table({"tick": [1, 2], "symbol": ["A", "B"], "price": [10, 20]})
    metadata = {"source": "vendor", "window": "2026-12-01"}
    table.append(fills, commit_metadata=metadata)
    table.optimize()
    table.update_rows(
        pa.table({"tick": [1], "symbol": ["A"], "price": [11]}),
        columns=["price"],
        expected_version=table.version(),
    )
    table.add_columns(pa.schema([pa.field("venue", pa.string())]))
    assert table.optimize().no_op
    table.vacuum(datetime.now(timezone.utc), apply=True)

    assert [entry.version for entry in older.history(limit=10)] == [1]
    assert [entry.version for entry in table.history(limit=2)] == [5, 4]
    assert table.history(limit=0) == []
    with pytest.raises(OverflowError):
        table.history(limit=-1)
    reopened = ttf.TimeSeriesTable.open(str(tmp_path))
    entries = reopened.history()
    assert all(isinstance(entry, ttf.CommitHistoryEntry) for entry in entries)
    assert [
        (entry.version, entry.operation, entry.commit_metadata) for entry in entries
    ] == [
        (5, "add_columns", {}),
        (4, "update_rows", {}),
        (3, "optimize", {}),
        (2, "append", metadata),
        (1, "create", {}),
    ]
    assert all(entry.timestamp.tzinfo == timezone.utc for entry in entries)


def test_history_reads_legacy_entries_and_preserves_unknown_operation_names(tmp_path):
    table = _create(tmp_path)
    table.append(pa.table({"tick": [1], "symbol": ["A"]}), commit_metadata={"a": "b"})
    log = tmp_path / "_timeseries_log"
    first = log / "0000000001.json"
    legacy = json.loads(first.read_bytes())
    del legacy["operation"]
    legacy["timestamp"] = "2024-06-15T14:30:00.123456789Z"
    first.write_text(json.dumps(legacy))
    second = log / "0000000002.json"
    future = json.loads(second.read_bytes())
    future["operation"] = "import_snapshot"
    second.write_text(json.dumps(future))

    latest, original = ttf.TimeSeriesTable.open(str(tmp_path)).history()
    assert original.timestamp == datetime(
        2024, 6, 15, 14, 30, 0, 123456, tzinfo=timezone.utc
    )
    assert (original.operation, original.commit_metadata) == (None, {})
    assert (latest.operation, latest.commit_metadata) == ("import_snapshot", {"a": "b"})


def test_history_only_validates_versions_within_the_limit(tmp_path):
    table = _create(tmp_path)
    table.append(pa.table({"tick": [1], "symbol": ["A"]}))
    first = tmp_path / "_timeseries_log" / "0000000001.json"
    data = json.loads(first.read_bytes())
    data["version"] = 9
    first.write_text(json.dumps(data))

    assert [entry.version for entry in table.history(limit=1)] == [2]
    with pytest.raises(ttf.TimeseriesTableError, match="expected 1, found 9") as error:
        table.history()
    assert getattr(error.value, "table_root") == str(tmp_path)
