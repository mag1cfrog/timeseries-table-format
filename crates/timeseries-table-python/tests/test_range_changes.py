"""Run the same corrections against local files and a disposable S3 prefix."""

import os
import random
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

import pyarrow as pa
import pytest

import timeseries_table_format as ttf


@pytest.fixture(params=["local", "s3"])
def root(request, tmp_path):
    if request.param == "local":
        return str(tmp_path)
    prefix = os.getenv("TTF_S3_TEST_ROOT")
    if not prefix:
        pytest.skip("requires a disposable TTF_S3_TEST_ROOT prefix")
    assert prefix.startswith("s3://")
    return f"{prefix.rstrip('/')}/{uuid4()}"


def create(root, columns=None, granularity=1):
    return ttf.TimeSeriesTable.create(
        table_root=root,
        index_column="tick",
        index_type="int64",
        index_granularity=granularity,
        entity_columns=columns,
    )


def rows(root, version=None):
    session = ttf.Session()
    session.register_tstable("events", root, version=version)
    return session.sql("select * from events order by tick, symbol").to_pydict()


def batch(ticks, symbols=None):
    return pa.table(
        {
            "tick": pa.array(ticks, type=pa.int64()),
            "symbol": pa.array(
                symbols if symbols is not None else ["A"] * len(ticks), type=pa.string()
            ),
        }
    )


def test_replace_then_delete_one_entity(root):
    table = create(root, ["symbol"])
    table.append(batch([3, 1, 2, 2], ["A", "A", "A", "B"]), max_rows_per_row_group=1)
    table.append(batch([5, 6]))
    before = table.version()
    opts: dict[str, Any] = dict(entity={"symbol": "A"}, start=2, end=6)
    report = table.replace_range(
        batch([2, 4]).to_reader(max_chunksize=1), expected_version=before, **opts
    )
    assert isinstance(report, ttf.RangeChangeReport)
    assert (report.starting_version, report.committed_version, report.no_op) == (
        before,
        before + 1,
        False,
    )
    assert (report.rows_removed, report.rows_written) == (3, 2)
    revised = batch([1, 2, 2, 4, 6], ["A", "A", "B", "A", "A"]).to_pydict()
    assert rows(root) == revised
    removed = table.delete_range(expected_version=before + 1, **opts)
    assert (removed.rows_removed, removed.rows_written, removed.no_op) == (2, 0, False)
    miss = table.delete_range(expected_version=before + 2, **opts)
    assert miss.no_op and miss.committed_version == before + 2
    assert [e.operation for e in table.history(limit=2)] == [
        "delete_range",
        "replace_range",
    ]
    now = batch([1, 2, 6], ["A", "B", "A"]).to_pydict()
    assert rows(root) == now
    table.optimize_sorted()
    table.compact()
    table.vacuum(apply=True)
    assert rows(root) == now
    assert rows(root, before + 1) == revised
    assert (
        rows(root, before)
        == batch([1, 2, 2, 3, 5, 6], ["A", "A", "B", "A", "A", "A"]).to_pydict()
    )
    table.append(batch([2, 3, 4, 5]))
    assert rows(root)["tick"] == [1, 2, 2, 3, 4, 5, 6]


def test_reject_unsafe_inputs_and_stale_no_op(root):
    table = create(root, ["symbol"], 10)
    table.append(batch([1, 11, 21]))
    stale = ttf.TimeSeriesTable.open(root)
    opts: dict[str, Any] = dict(
        entity={"symbol": "A"}, start=5, end=21, expected_version=2
    )
    for data in [
        batch([]),
        batch([4]),
        batch([21]),
        batch([10], ["B"]),
        batch([10, 20], ["A", "B"]),
        batch([10, None]),
    ]:
        with pytest.raises(ValueError) as failure:
            table.replace_range(data, **opts)
        assert getattr(failure.value, "table_root") == root
    with pytest.raises(ttf.IndexIntervalOverlapError):
        table.replace_range(batch([6]), **opts)
    with pytest.raises(ttf.DuplicateIndexIntervalError):
        table.replace_range(batch([10, 11]).to_reader(max_chunksize=1), **opts)
    for invalid in [
        dict(start=21),
        dict(start=22),
        dict(entity=None),
        dict(entity={}),
        dict(entity={"symbol": "A", "foo": 1}),
        dict(entity={"symbol": 1}),
    ]:
        with pytest.raises(ValueError):
            table.delete_range(**(opts | invalid))
    for invalid in [
        dict(start=5.0),
        dict(start=True),
        dict(expected_version=True),
        dict(entity={"symbol": False}),
    ]:
        with pytest.raises(TypeError):
            table.delete_range(**(opts | invalid))
    assert table.version() == 2 and rows(root) == batch([1, 11, 21]).to_pydict()
    table.delete_range(**opts)
    for handle in [stale, table]:
        with pytest.raises(ttf.ConflictError) as failure:
            handle.delete_range(**opts)
        assert (failure.value.expected, failure.value.found) == (2, 3)
        with pytest.raises(ttf.ConflictError):
            handle.replace_range(batch([10]), **opts)
    assert rows(root) == batch([1, 21]).to_pydict()


def test_timestamp_ns_and_null_index(root):
    table = ttf.TimeSeriesTable.create(
        table_root=root,
        index_column="tick",
        index_type="timestamp",
        index_granularity="1ns",
    )

    def timestamps(ticks):
        return pa.table(
            {
                "tick": pa.array(ticks, type=pa.timestamp("ns")),
                "symbol": ["A"] * len(ticks),
            }
        )

    table.append(timestamps([-1, 0, 1, 2, None]))
    start = datetime(1970, 1, 1, 1, tzinfo=timezone(timedelta(hours=1)))
    end = pa.scalar(2, type=pa.timestamp("ns"))
    with pytest.raises(TypeError):
        table.delete_range(
            start=start.replace(tzinfo=None), end=end, expected_version=2
        )
    with pytest.raises(TypeError):
        table.delete_range(start=0, end=end, expected_version=2)
    assert (
        table.delete_range(start=start, end=end, expected_version=2).rows_removed == 2
    )
    last = table.delete_range(
        start=pa.scalar(-1, type=pa.timestamp("ns")),
        end=start + timedelta(microseconds=1),
        expected_version=3,
    )
    assert last.rows_removed == 2
    assert rows(root) == {"tick": [None], "symbol": ["A"]}
    table.replace_range(timestamps([1]), start=start, end=end, expected_version=4)
    session = ttf.Session()
    session.register_tstable("events", root)
    raw = session.sql("select tick from events order by tick nulls last")
    assert raw.column("tick").cast(pa.int64()).to_pylist() == [1, None]


def test_unsigned_and_composite_entity_on_first_write(root):
    table = ttf.TimeSeriesTable.create(
        table_root=root,
        index_column="tick",
        index_type="uint64",
        index_granularity=1,
        entity_columns=["symbol", "venue", "feed"],
    )
    high = 2**64 - 2
    identity = {"feed": high, "venue": -1, "symbol": "X"}
    data = pa.record_batch(
        {
            "tick": pa.array([high], type=pa.uint64()),
            "symbol": ["X"],
            "venue": pa.array([-1], type=pa.int32()),
            "feed": pa.array([high], type=pa.uint64()),
        }
    )
    opts: dict[str, Any] = dict(entity=identity, start=high, end=high + 1)
    assert table.replace_range(data, expected_version=1, **opts).rows_written == 1
    for invalid in [
        dict(start=-1),
        dict(end=2**64),
        dict(entity=identity | {"venue": 2**31}),
    ]:
        with pytest.raises(OverflowError):
            bad_options: dict[str, Any] = opts | invalid
            table.delete_range(expected_version=2, **bad_options)
    assert table.delete_range(expected_version=2, **opts).rows_removed == 1
    assert rows(root)["tick"] == []
    assert table.replace_range(data, expected_version=3, **opts).committed_version == 4
    assert rows(root) == data.to_pydict()


def test_intervening_writer_and_broken_stream_cannot_publish_partial_results(root):
    table = create(root)
    table.append(batch([1, 2, 3]))
    other = ttf.TimeSeriesTable.open(root)
    incoming = batch([1]).to_batches()[0]

    def stream(race):
        yield incoming
        if race:
            other.append(batch([10]))
        else:
            raise RuntimeError("download failed")

    for race, error in [(False, ttf.TimeseriesTableError), (True, ttf.ConflictError)]:
        reader = pa.RecordBatchReader.from_batches(incoming.schema, stream(race))
        with pytest.raises(error):
            table.replace_range(reader, start=1, end=4, expected_version=2)
        assert table.version() == 2
        assert rows(root) == batch([1, 2, 3, 10] if race else [1, 2, 3]).to_pydict()


def test_sequence_matches_independent_model(root):
    rng = random.Random(476)
    table = create(root, ["symbol"])
    model = {(i, s): -1 for i in range(-4, 5) for s in "AB"}
    initial = batch([i for i, s in sorted(model)], [s for i, s in sorted(model)])
    table.append(initial.append_column("revision", pa.array([-1] * len(model))))
    table.optimize_sorted()
    for step in range(16):
        start, end = sorted(rng.sample(range(-5, 7), 2))
        symbol = rng.choice("AB")
        opts: dict[str, Any] = dict(
            start=start,
            end=end,
            entity={"symbol": symbol},
            expected_version=table.version(),
        )
        old = {(i, s) for i, s in model if s == symbol and start <= i < end}
        new = rng.sample(range(start, end), rng.randrange(end - start + 1))
        if new:
            data = batch(new, [symbol] * len(new))
            report = table.replace_range(
                data.append_column("revision", pa.array([step] * len(new))), **opts
            )
        else:
            report = table.delete_range(**opts)
        assert (report.rows_removed, report.rows_written) == (len(old), len(new))
        for key in old:
            del model[key]
        model.update({(i, symbol): step for i in new})
        if step in (4, 11):
            table.optimize()
        visible = rows(root)
        expected = [(i, s, model[i, s]) for i, s in sorted(model)]
        assert (
            list(
                zip(
                    visible["tick"], visible["symbol"], visible["revision"], strict=True
                )
            )
            == expected
        )
