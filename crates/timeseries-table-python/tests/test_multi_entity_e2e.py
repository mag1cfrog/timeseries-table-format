import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from parquet_helpers import parquet_reader

import timeseries_table_format as ttf


def _write_segment(path, rows: list[tuple[int, int, str, int]]) -> None:
    ticks, fleet_ids, devices, readings = zip(*rows, strict=True)
    pq.write_table(
        pa.table(
            {
                "tick": pa.array(ticks, type=pa.uint64()),
                "fleet_id": pa.array(fleet_ids, type=pa.int32()),
                "device_id": pa.array(devices, type=pa.string()),
                "reading": pa.array(readings, type=pa.int64()),
            }
        ),
        path,
    )


def _query_results(root) -> tuple[dict, dict, dict]:
    session = ttf.Session()
    session.register_tstable("frames", str(root))
    all_rows = session.sql(
        "select fleet_id, device_id, tick, reading from frames "
        "order by fleet_id, device_id, tick"
    )
    device_a_rows = session.sql(
        "select tick, reading from frames "
        "where fleet_id = -1 and device_id = 'A' and tick >= 20 order by tick"
    )
    grouped = session.sql(
        "select fleet_id, device_id, count(*) as n, sum(reading) as total "
        "from frames group by fleet_id, device_id order by fleet_id, device_id"
    )
    return all_rows.to_pydict(), device_a_rows.to_pydict(), grouped.to_pydict()


def test_multi_entity_optimize_preserves_queries_across_reopen(tmp_path):
    root = tmp_path / "frames"
    table = ttf.TimeSeriesTable.create(
        table_root=str(root),
        index_column="tick",
        index_type="uint64",
        index_granularity=10,
        entity_columns=["fleet_id", "device_id"],
    )
    device_a = tmp_path / "device-a.parquet"
    device_b = tmp_path / "device-b.parquet"
    mixed = tmp_path / "mixed.parquet"
    duplicate = tmp_path / "duplicate.parquet"
    _write_segment(device_a, [(0, -1, "A", 1), (10, -1, "A", 2)])
    _write_segment(device_b, [(0, 7, "B", 3), (10, 7, "B", 4)])
    _write_segment(
        mixed,
        [(20, -1, "A", 5), (20, 7, "B", 6), (30, -1, "A", 7), (30, 7, "B", 8)],
    )
    _write_segment(
        duplicate,
        [(5, -1, "A", 9), (15, 7, "B", 10), (0, 99, "C", 11)],
    )

    table.append(parquet_reader(device_a))
    table.append(parquet_reader(device_b))
    table.append(parquet_reader(mixed))
    version = table.version()
    assert table.index_spec()["entity_columns"] == ["fleet_id", "device_id"]

    with pytest.raises(ttf.IndexIntervalOverlapError) as excinfo:
        table.append(parquet_reader(duplicate))

    error = excinfo.value
    assert error.segment_path.startswith("data/")
    assert error.segment_path.endswith(".parquet")
    assert error.conflict_count == 2
    assert error.example_identity == {"fleet_id": -1, "device_id": "A"}
    assert error.example_index_interval == "[0, 10)"
    assert table.version() == version

    expected = (
        {
            "fleet_id": [-1, -1, -1, -1, 7, 7, 7, 7],
            "device_id": ["A", "A", "A", "A", "B", "B", "B", "B"],
            "tick": [0, 10, 20, 30, 0, 10, 20, 30],
            "reading": [1, 2, 5, 7, 3, 4, 6, 8],
        },
        {"tick": [20, 30], "reading": [5, 7]},
        {
            "fleet_id": [-1, 7],
            "device_id": ["A", "B"],
            "n": [4, 4],
            "total": [15, 21],
        },
    )
    before = _query_results(root)
    assert before == expected

    report = table.optimize()
    assert report.starting_version == 4
    assert report.committed_version == 5
    assert report.candidate_source_segments == 1
    assert report.source_segments_replaced == 3
    assert report.replacement_segments_written == 2
    assert report.distinct_identities_materialized == 2
    assert report.rows_read == 8
    assert report.rows_written == 8
    assert report.no_op is False

    del table
    reopened = ttf.TimeSeriesTable.open(str(root))
    assert reopened.version() == 5
    assert reopened.index_spec()["entity_columns"] == ["fleet_id", "device_id"]
    assert _query_results(root) == before

    no_op = reopened.optimize()
    assert no_op.starting_version == 5
    assert no_op.committed_version == 5
    assert no_op.candidate_source_segments == 0
    assert no_op.source_segments_replaced == 0
    assert no_op.replacement_segments_written == 0
    assert no_op.distinct_identities_materialized == 0
    assert no_op.rows_read == 0
    assert no_op.rows_written == 0
    assert no_op.no_op is True
    assert reopened.version() == 5


@pytest.mark.parametrize(
    ("unit", "first_tick", "sql_timestamp_function", "expected_interval"),
    [
        (
            "ms",
            1_519_681_801_001,
            "to_timestamp_millis",
            "[2018-02-26T21:50:01.001Z, 2018-02-26T21:50:01.002Z)",
        ),
        (
            "us",
            1_519_681_801_000_001,
            "to_timestamp_micros",
            "[2018-02-26T21:50:01.000001Z, 2018-02-26T21:50:01.000002Z)",
        ),
        (
            "ns",
            1_519_681_801_000_000_001,
            "to_timestamp_nanos",
            "[2018-02-26T21:50:01.000000001Z, 2018-02-26T21:50:01.000000002Z)",
        ),
    ],
)
def test_subsecond_fills_preserve_entity_intervals_across_reopen(
    tmp_path, unit, first_tick, sql_timestamp_function, expected_interval
):
    root = str(tmp_path / "fills")
    table = ttf.TimeSeriesTable.create(
        table_root=root,
        index_column="ts",
        index_type="timestamp",
        index_granularity=f"1{unit}",
        entity_columns=["symbol"],
    )
    fills = pa.table(
        {
            "ts": pa.array(
                [first_tick, first_tick + 1, first_tick], type=pa.timestamp(unit)
            ),
            "symbol": ["SPY", "SPY", "QQQ"],
        }
    )
    with pytest.raises(ttf.DuplicateIndexIntervalError) as duplicate:
        table.append(fills.take([0, 0]))
    assert duplicate.value.example_identity == {"symbol": "SPY"}
    assert duplicate.value.example_index_interval == expected_interval

    table.append(fills.slice(0, 2))
    reopened = ttf.TimeSeriesTable.open(root)
    version = reopened.version()
    with pytest.raises(ttf.IndexIntervalOverlapError) as overlap:
        reopened.append(fills.slice(0, 1))
    assert overlap.value.example_identity == {"symbol": "SPY"}
    assert overlap.value.example_index_interval == expected_interval
    assert reopened.version() == version
    reopened.append(fills.slice(2, 1))

    session = ttf.Session()
    session.register_tstable("fills", root)
    for start, symbols in [(first_tick, ["QQQ", "SPY"]), (first_tick + 1, ["SPY"])]:
        rows = session.sql(
            f"SELECT ts, symbol FROM fills WHERE ts >= {sql_timestamp_function}($1) "
            f"AND ts < {sql_timestamp_function}($2) ORDER BY symbol",
            params=[start, start + 1],
        )
        assert rows["symbol"].to_pylist() == symbols
        assert rows["ts"].type == pa.timestamp(unit)
        assert rows["ts"].cast(pa.int64()).to_pylist() == [start] * len(symbols)


def test_distinct_fill_times_conflict_in_the_same_entity_interval(tmp_path):
    table = ttf.TimeSeriesTable.create(
        table_root=str(tmp_path / "fills"),
        index_column="ts",
        index_type="timestamp",
        index_granularity="1500ns",
        entity_columns=["symbol"],
    )
    fills = pa.table(
        {"ts": pa.array([0, 1, 2], type=pa.timestamp("us")), "symbol": ["SPY"] * 3}
    )
    with pytest.raises(ttf.DuplicateIndexIntervalError):
        table.append(fills.slice(0, 2))

    first = table.append(fills.slice(0, 1))
    with pytest.raises(ttf.IndexIntervalOverlapError) as overlap:
        table.append(fills.slice(1, 1))
    assert overlap.value.example_index_interval == (
        "[1970-01-01T00:00:00Z, 1970-01-01T00:00:00.000001500Z)"
    )
    assert (
        table.append(fills.slice(2, 1)).committed_version == first.committed_version + 1
    )
