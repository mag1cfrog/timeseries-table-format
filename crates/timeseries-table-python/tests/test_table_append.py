import gc
import inspect
import json
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from retention_helpers import set_commit_times

import timeseries_table_format as ttf
import timeseries_table_format._native as native


def _create_table(tmp_path) -> tuple[ttf.TimeSeriesTable, str]:
    root = tmp_path / "table"
    table = ttf.TimeSeriesTable.create(
        table_root=str(root),
        index_column="ts",
        index_type="int64",
        index_granularity=10,
        entity_columns=["symbol"],
    )
    return table, str(root)


def _batch(start: int = 0) -> pa.RecordBatch:
    return pa.record_batch(
        {
            "ts": pa.array([start, start + 10], type=pa.int64()),
            "symbol": pa.array(["A", "A"]),
            "value": pa.array([1.0, 2.0]),
        }
    )


def _assert_default_rows(root: str) -> None:
    session = ttf.Session()
    session.register_tstable("series", root)
    result = session.sql("SELECT ts, symbol, value FROM series ORDER BY ts")
    assert result.to_pydict() == {
        "ts": [0, 10],
        "symbol": ["A", "A"],
        "value": [1.0, 2.0],
    }


def _data_and_coverage_files(root: str) -> list[Path]:
    root_path = Path(root)
    return sorted(
        path
        for directory in (root_path / "data", root_path / "_coverage")
        for path in directory.rglob("*")
        if path.is_file()
    )


def _only_data_file(root: str) -> Path:
    files = sorted((Path(root) / "data" / "_managed" / "append").glob("*.parquet"))
    assert len(files) == 1
    return files[0]


def _testing_module():
    testing = getattr(native, "_testing", None)
    if testing is None:
        pytest.skip("Rust extension built without feature 'test-utils'")
    return testing


@pytest.mark.parametrize("dtype", [pa.string(), pa.large_string()])
def test_first_append_preserves_string_entity_type_across_reopen(tmp_path, dtype):
    root = str(tmp_path)
    table = ttf.TimeSeriesTable.create(
        table_root=root,
        index_column="ts",
        index_type="timestamp",
        index_granularity="1d",
        entity_columns=["symbol"],
        timezone="UTC",
    )
    data = pa.table(
        {
            "ts": pa.array([0, 0], type=pa.timestamp("us", tz="UTC")),
            "symbol": pa.array(["ABC", "XYZ"], type=dtype),
            "close": [10.0, 20.0],
        }
    )
    first = data.slice(0, 1)
    table.append(first)
    commit = json.loads((tmp_path / "_timeseries_log/0000000002.json").read_text())
    meta = next(
        a["UpdateTableMeta"] for a in commit["actions"] if "UpdateTableMeta" in a
    )
    assert meta["required_reader_features"] == (
        ["large_utf8"] if dtype == pa.large_string() else []
    )
    reopened = ttf.TimeSeriesTable.open(root)
    session = ttf.Session()
    session.register_tstable("quotes", root)
    assert session.sql("SELECT * FROM quotes").equals(first)

    with pytest.raises(ttf.IndexIntervalOverlapError) as overlap:
        reopened.append(first)
    assert overlap.value.example_identity == {"symbol": "ABC"}
    assert reopened.version() == 2
    reopened.append(data.slice(1))
    assert reopened.optimize_sorted().rows_written == 2
    update = first.set_column(2, "close", pa.array([11.0]))
    reopened.update_rows(update, columns=["close"], expected_version=reopened.version())
    session = ttf.Session()
    session.register_tstable("quotes", root)
    result = session.sql("SELECT * FROM quotes ORDER BY symbol")
    assert result.equals(data.set_column(2, "close", pa.array([11.0, 20.0])))
    assert session.sql("SELECT close FROM quotes WHERE symbol = 'ABC'").to_pydict() == {
        "close": [11.0]
    }


@pytest.mark.parametrize(
    ("registered", "incoming"),
    [(pa.string(), pa.large_string()), (pa.large_string(), pa.string())],
)
def test_entity_string_offset_width_cannot_change(tmp_path, registered, incoming):
    table, root = _create_table(tmp_path)
    table.append(
        _batch().set_column(1, "symbol", pa.array(["A", "A"], type=registered))
    )
    before = _data_and_coverage_files(root)
    version = table.version()
    symbols = pa.array(["A", "A"], type=incoming)
    for operation in ("append", "update"):
        with pytest.raises(
            ttf.TimeseriesTableError, match="Incompatible Arrow type.*symbol"
        ):
            if operation == "append":
                table.append(_batch(20).set_column(1, "symbol", symbols))
            else:
                table.update_rows(
                    _batch().set_column(1, "symbol", symbols),
                    columns=["value"],
                    expected_version=version,
                )
        assert _data_and_coverage_files(root) == before
        assert table.version() == ttf.TimeSeriesTable.open(root).version() == version
        _assert_default_rows(root)


def test_append_runtime_signature_exposes_keyword_only_options():
    parameters = inspect.signature(ttf.TimeSeriesTable.append).parameters
    assert list(parameters) == [
        "self",
        "source",
        "compression",
        "max_rows_per_row_group",
        "max_bytes_per_row_group",
        "commit_retries",
        "commit_metadata",
        "on_existing",
    ]
    assert parameters["on_existing"].kind is inspect.Parameter.KEYWORD_ONLY
    assert parameters["on_existing"].default == "reject"
    for name in [
        "compression",
        "max_rows_per_row_group",
        "max_bytes_per_row_group",
        "commit_retries",
        "commit_metadata",
    ]:
        assert parameters[name].kind is inspect.Parameter.KEYWORD_ONLY
        assert parameters[name].default is None


def test_append_record_batch_returns_frozen_report_for_committed_segment(tmp_path):
    table, root = _create_table(tmp_path)
    source = _batch()

    report = table.append(source)

    assert isinstance(report, ttf.AppendReport)
    assert native.AppendReport is ttf.AppendReport
    assert report.starting_version == 1
    assert report.committed_version == 2
    assert report.row_count == 2
    assert report.row_group_count == 1
    assert report.compression == "zstd"
    assert report.max_rows_per_row_group == 1024 * 1024
    assert report.max_bytes_per_row_group == 128 * 1024 * 1024
    segment_path = Path(root) / report.segment_path
    assert segment_path == _only_data_file(root)
    assert report.file_size_bytes == segment_path.stat().st_size
    metadata = pq.ParquetFile(segment_path).metadata
    assert report.row_count == metadata.num_rows
    assert report.row_group_count == metadata.num_row_groups
    with pytest.raises(AttributeError):
        setattr(report, "row_count", 0)

    assert source.column("value").to_pylist() == [1.0, 2.0]
    _assert_default_rows(root)


def test_keep_existing_stream_skips_covered_keys_and_appends_the_rest(tmp_path):
    table, root = _create_table(tmp_path)
    table.append(_batch(), on_existing="reject")
    # 11 falls in the stored [10, 20) interval with a different payload.
    incoming = _batch(11)
    reader = pa.RecordBatchReader.from_batches(
        incoming.schema, [incoming.slice(0, 1), incoming]
    )
    report = table.append(
        reader,
        on_existing="keep_existing",
        compression="snappy",
        commit_metadata={"source": "retry"},
    )
    assert isinstance(report, ttf.KeepExistingAppendReport)
    assert report.rows_skipped == 2
    segment = report.appended_segment
    assert isinstance(segment, ttf.AppendReport)
    assert segment.row_count == 1
    assert segment.committed_version == 3
    assert segment.compression == "snappy"
    assert table.history(limit=1)[0].commit_metadata == {"source": "retry"}

    session = ttf.Session()
    session.register_tstable("series", root)
    rows = session.sql("SELECT ts, value FROM series ORDER BY ts")
    assert rows.to_pydict() == {"ts": [0, 10, 21], "value": [1.0, 2.0, 2.0]}

    files_before = _data_and_coverage_files(root)
    replay = table.append(
        incoming, on_existing="keep_existing", commit_metadata={"retry": "2"}
    )
    assert replay.rows_skipped == 2
    assert replay.appended_segment is None
    assert table.version() == 3
    assert table.history(limit=1)[0].commit_metadata == {"source": "retry"}
    assert _data_and_coverage_files(root) == files_before


@pytest.mark.parametrize(
    ("start", "expected_rows"),
    [
        pytest.param(1, {"ts": [1, 11], "value": [1.0, 2.0]}, id="full-overlap"),
        pytest.param(
            11, {"ts": [0, 11, 21], "value": [1.0, 1.0, 2.0]}, id="partial-overlap"
        ),
    ],
)
def test_keep_new_replaces_rows_in_matching_intervals(tmp_path, start, expected_rows):
    table, root = _create_table(tmp_path)
    table.append(_batch())
    incoming = _batch(start)
    reader = pa.RecordBatchReader.from_batches(
        incoming.schema, [incoming.slice(0, 1), incoming.slice(1, 1)]
    )

    report = table.append(
        reader,
        on_existing="keep_new",
        compression="snappy",
        commit_metadata={"source": "retry"},
    )

    assert isinstance(report, ttf.AppendReport)
    assert report.row_count == 2
    assert report.committed_version == table.version() == 3
    assert report.compression == "snappy"
    assert table.history(limit=1)[0].commit_metadata == {"source": "retry"}
    session = ttf.Session()
    session.register_tstable("series", root)
    assert (
        session.sql("SELECT ts, value FROM series ORDER BY ts").to_pydict()
        == expected_rows
    )


def test_fragmented_keep_new_sql_scan_across_row_groups_and_schemas(tmp_path):
    root = str(tmp_path / "table")
    table = ttf.TimeSeriesTable.create(
        table_root=root, index_column="k", index_type="int64", index_granularity=1
    )
    keys = range(1025)
    table.append(pa.table({"k": keys, "value": keys}), max_rows_per_row_group=31)
    table.add_columns(pa.schema([pa.field("label", pa.string())]))
    even = keys[::2]
    table.append(
        pa.table(
            {"k": even, "value": [-k for k in even], "label": ["new"] * len(even)}
        ),
        on_existing="keep_new",
        max_rows_per_row_group=31,
    )

    session = ttf.Session()
    session.register_tstable("series", root)
    assert session.sql("SELECT COUNT(*) FROM series").column(0).to_pylist() == [
        len(keys)
    ]
    assert session.sql("SELECT COUNT(label) FROM series").column(0).to_pylist() == [
        len(even)
    ]
    result = session.sql(
        "SELECT label, value FROM series WHERE k BETWEEN 121 AND 190 ORDER BY k LIMIT 7"
    )
    assert result.to_pydict() == {
        "label": [None, "new", None, "new", None, "new", None],
        "value": [121, -122, 123, -124, 125, -126, 127],
    }

    physical_rows = session.sql(
        "SELECT k, file_row_index() AS pos, input_file_name() AS path FROM series "
        "WHERE k BETWEEN 121 AND 124 ORDER BY k"
    ).to_pydict()
    assert physical_rows["pos"] == [121, 61, 123, 62]
    old_path, new_path = physical_rows["path"][:2]
    assert old_path != new_path
    assert physical_rows["path"] == [old_path, new_path, old_path, new_path]
    limited = session.sql(
        "SELECT file_row_index(), input_file_name() FROM series LIMIT 1"
    )
    assert limited.num_rows == 1
    assert limited.column(1)[0].as_py() in (old_path, new_path)


@pytest.mark.parametrize("on_existing", ["keep_existing", "keep_new"])
def test_duplicate_new_key_in_stream_preserves_typed_error(tmp_path, on_existing):
    table, root = _create_table(tmp_path)
    batch = _batch()
    table.append(_batch(20))
    reader = pa.RecordBatchReader.from_batches(batch.schema, [batch, batch])
    with pytest.raises(ttf.DuplicateIndexIntervalError) as excinfo:
        table.append(reader, on_existing=on_existing)
    assert excinfo.value.example_identity == {"symbol": "A"}
    assert getattr(excinfo.value, "table_root", None) == root
    assert table.version() == 2


def test_commit_metadata_belongs_to_the_successful_append(tmp_path):
    table, root = _create_table(tmp_path)
    table.append(_batch())
    stale = ttf.TimeSeriesTable.open(root)
    winner = table.append(_batch(20), commit_metadata={})
    metadata = {"source": "café", "window": "2026-10/2026-12"}
    retried = stale.append(_batch(40), commit_metadata=metadata)
    following = stale.append(_batch(60))

    def read_commit(version):
        path = Path(root) / "_timeseries_log" / f"{version:010}.json"
        return json.loads(path.read_bytes())

    assert retried.starting_version == winner.committed_version
    assert "commit_metadata" not in read_commit(winner.committed_version)
    assert read_commit(retried.committed_version)["commit_metadata"] == metadata
    assert "commit_metadata" not in read_commit(following.committed_version)


def test_append_defaults_to_zstd_compression(tmp_path):
    table, root = _create_table(tmp_path)

    assert table.append(_batch()).committed_version == 2

    metadata = pq.ParquetFile(_only_data_file(root)).metadata
    assert metadata.num_row_groups == 1
    for column_index in range(metadata.num_columns):
        assert metadata.row_group(0).column(column_index).compression == "ZSTD"


@pytest.mark.parametrize(
    ("compression", "expected"),
    [
        ("uncompressed", "UNCOMPRESSED"),
        ("snappy", "SNAPPY"),
        (" ZsTd ", "ZSTD"),
    ],
)
def test_append_compression_override_reaches_parquet_metadata(
    tmp_path, compression, expected
):
    table, root = _create_table(tmp_path)

    assert table.append(_batch(), compression=compression).committed_version == 2

    metadata = pq.ParquetFile(_only_data_file(root)).metadata
    for column_index in range(metadata.num_columns):
        assert metadata.row_group(0).column(column_index).compression == expected


def test_append_row_limit_splits_groups_and_round_trips(tmp_path):
    table, root = _create_table(tmp_path)
    source = pa.record_batch(
        {
            "ts": pa.array([0, 10, 20, 30, 40], type=pa.int64()),
            "symbol": pa.array(["A"] * 5),
            "value": pa.array([1.0, 2.0, 3.0, 4.0, 5.0]),
        }
    )

    report = table.append(
        source,
        compression="uncompressed",
        max_rows_per_row_group=2,
        max_bytes_per_row_group=1024 * 1024,
    )
    assert isinstance(report, ttf.AppendReport)
    assert report.committed_version == 2
    assert report.compression == "uncompressed"
    assert report.max_rows_per_row_group == 2
    assert report.max_bytes_per_row_group == 1024 * 1024

    metadata = pq.ParquetFile(_only_data_file(root)).metadata
    assert report.row_count == metadata.num_rows
    assert report.row_group_count == metadata.num_row_groups
    assert [metadata.row_group(i).num_rows for i in range(metadata.num_row_groups)] == [
        2,
        2,
        1,
    ]
    assert all(
        metadata.row_group(row_group).column(column).compression == "UNCOMPRESSED"
        for row_group in range(metadata.num_row_groups)
        for column in range(metadata.num_columns)
    )
    session = ttf.Session()
    session.register_tstable("series", root)
    assert (
        session.sql("SELECT * FROM series ORDER BY ts").to_pydict()
        == pa.Table.from_batches([source]).to_pydict()
    )


def test_append_byte_limit_splits_binary_batches_and_round_trips(tmp_path):
    table, root = _create_table(tmp_path)
    schema = pa.schema(
        [
            pa.field("ts", pa.int64(), nullable=False),
            pa.field("symbol", pa.string(), nullable=False),
            pa.field("payload", pa.binary(), nullable=False),
        ]
    )
    payloads = [bytes([value]) * 256 for value in [1, 2, 3]]
    batches = [
        pa.RecordBatch.from_arrays(
            [pa.array([index * 10]), pa.array(["A"]), pa.array([payload])],
            schema=schema,
        )
        for index, payload in enumerate(payloads)
    ]
    source = pa.RecordBatchReader.from_batches(schema, batches)

    assert (
        table.append(
            source,
            compression="zstd",
            max_rows_per_row_group=100,
            max_bytes_per_row_group=1,
        ).committed_version
        == 2
    )

    metadata = pq.ParquetFile(_only_data_file(root)).metadata
    assert [metadata.row_group(i).num_rows for i in range(metadata.num_row_groups)] == [
        1,
        1,
        1,
    ]
    assert all(
        metadata.row_group(row_group).column(column).compression == "ZSTD"
        for row_group in range(metadata.num_row_groups)
        for column in range(metadata.num_columns)
    )
    session = ttf.Session()
    session.register_tstable("series", root)
    assert session.sql("SELECT * FROM series ORDER BY ts").to_pydict() == {
        "ts": [0, 10, 20],
        "symbol": ["A", "A", "A"],
        "payload": payloads,
    }


@pytest.mark.parametrize(
    ("options", "error_type"),
    [
        ({"compression": "brotli"}, ValueError),
        ({"compression": ""}, ValueError),
        ({"max_rows_per_row_group": 0}, ValueError),
        ({"max_bytes_per_row_group": 0}, ValueError),
        ({"max_rows_per_row_group": -1}, ValueError),
        ({"max_bytes_per_row_group": -1}, ValueError),
        ({"on_existing": "skip_identical"}, ValueError),
        ({"on_existing": None}, TypeError),
        ({"commit_retries": -1}, OverflowError),
        ({"commit_retries": 2**32}, OverflowError),
        ({"commit_retries": 1.5}, TypeError),
        ({"commit_metadata": [("source", "alpaca")]}, TypeError),
        ({"commit_metadata": {1: "alpaca"}}, TypeError),
        ({"commit_metadata": {"source": 1}}, TypeError),
        ({"commit_metadata": {"k": "é" * 32768}}, ValueError),
    ],
)
def test_append_rejects_invalid_options_before_exporting_source(
    tmp_path, options, error_type
):
    class CountingSource:
        def __init__(self):
            self.calls = 0

        def __arrow_c_stream__(self, requested_schema=None):
            self.calls += 1
            raise AssertionError("invalid settings must not export the source")

    table, root = _create_table(tmp_path)
    source = CountingSource()

    with pytest.raises(error_type):
        table.append(source, **options)

    assert source.calls == 0
    assert table.version() == 1
    assert _data_and_coverage_files(root) == []


def test_append_rejects_invalid_writer_settings_without_consuming_reader(tmp_path):
    table, _ = _create_table(tmp_path)
    batch = _batch()
    source = pa.RecordBatchReader.from_batches(batch.schema, [batch])

    with pytest.raises(ValueError, match="max_rows_per_row_group must be positive"):
        table.append(source, max_rows_per_row_group=-1)

    assert source.read_next_batch().equals(batch)


def test_append_multichunk_table_preserves_chunks_and_source(tmp_path):
    table, root = _create_table(tmp_path)
    source = pa.Table.from_batches([_batch().slice(0, 1), _batch().slice(1, 1)])
    chunk_counts = [column.num_chunks for column in source.columns]

    assert table.append(source).committed_version == 2
    assert [column.num_chunks for column in source.columns] == chunk_counts
    assert source.column("value").to_pylist() == [1.0, 2.0]
    _assert_default_rows(root)


def test_append_record_batch_reader_consumes_all_batches(tmp_path):
    table, root = _create_table(tmp_path)
    batch = _batch()
    source = pa.RecordBatchReader.from_batches(
        batch.schema, [batch.slice(0, 1), batch.slice(1, 1)]
    )

    assert table.append(source).committed_version == 2
    _assert_default_rows(root)
    with pytest.raises(StopIteration):
        source.read_next_batch()


def test_append_arrow_stream_protocol_object_calls_exporter_once(tmp_path):
    class StreamSource:
        def __init__(self, batch: pa.RecordBatch):
            self.reader = pa.RecordBatchReader.from_batches(batch.schema, [batch])
            self.calls = 0

        def __arrow_c_stream__(self, requested_schema=None):
            self.calls += 1
            return self.reader.__arrow_c_stream__(requested_schema)

    table, root = _create_table(tmp_path)
    source = StreamSource(_batch())

    assert table.append(source).committed_version == 2
    assert source.calls == 1
    _assert_default_rows(root)


@pytest.mark.parametrize("source", ["input.parquet", {}, [], object()])
def test_append_rejects_unsupported_sources_before_mutation(tmp_path, source):
    table, root = _create_table(tmp_path)

    with pytest.raises(TypeError, match="RecordBatch.*Table.*RecordBatchReader"):
        table.append(source)

    assert table.version() == 1
    assert _data_and_coverage_files(root) == []


def test_append_preserves_protocol_failure_as_cause(tmp_path):
    class BrokenSource:
        def __arrow_c_stream__(self):
            raise RuntimeError("producer failed")

    table, root = _create_table(tmp_path)

    with pytest.raises(ValueError, match="__arrow_c_stream__.*failed") as excinfo:
        table.append(BrokenSource())

    assert isinstance(excinfo.value.__cause__, RuntimeError)
    assert "producer failed" in str(excinfo.value.__cause__)
    assert table.version() == 1
    assert _data_and_coverage_files(root) == []


@pytest.mark.parametrize(
    "exception_type", [KeyboardInterrupt, SystemExit, GeneratorExit]
)
def test_append_preserves_protocol_control_flow_exceptions(tmp_path, exception_type):
    class InterruptedSource:
        def __arrow_c_stream__(self):
            raise exception_type("cancel append")

    table, root = _create_table(tmp_path)

    with pytest.raises(exception_type, match="cancel append"):
        table.append(InterruptedSource())

    assert table.version() == 1
    assert _data_and_coverage_files(root) == []


def test_append_rejects_non_capsule_protocol_result_before_mutation(tmp_path):
    class BrokenSource:
        def __arrow_c_stream__(self):
            return object()

    table, root = _create_table(tmp_path)

    with pytest.raises(ValueError, match="must return an Arrow C Stream capsule"):
        table.append(BrokenSource())

    assert table.version() == 1
    assert _data_and_coverage_files(root) == []


def test_append_rejects_wrong_capsule_name_before_mutation(tmp_path):
    class WrongCapsuleSource:
        def __arrow_c_stream__(self):
            return pa.array([1]).__arrow_c_array__()[1]

    table, root = _create_table(tmp_path)

    with pytest.raises(ValueError, match="invalid Arrow C Stream capsule") as excinfo:
        table.append(WrongCapsuleSource())

    assert isinstance(excinfo.value.__cause__, ValueError)
    assert table.version() == 1
    assert _data_and_coverage_files(root) == []


def test_append_rejects_consumed_stream_capsule_before_mutation(tmp_path):
    batch = _batch()
    reader = pa.RecordBatchReader.from_batches(batch.schema, [batch])
    capsule = reader.__arrow_c_stream__()

    class ConsumedSource:
        def __arrow_c_stream__(self, requested_schema=None):
            return capsule

    source = ConsumedSource()
    consumer = pa.RecordBatchReader.from_stream(source)
    consumer.close()
    table, root = _create_table(tmp_path)

    with pytest.raises(ValueError, match="already released"):
        table.append(source)

    assert table.version() == 1
    assert _data_and_coverage_files(root) == []


def test_append_empty_reader_does_not_commit_or_create_data(tmp_path):
    table, root = _create_table(tmp_path)
    batch = _batch()
    source = pa.RecordBatchReader.from_batches(batch.schema, [])

    with pytest.raises(
        ttf.TimeseriesTableError, match="Cannot append an empty Arrow input"
    ) as excinfo:
        table.append(source)

    assert getattr(excinfo.value, "table_root", None) == root
    assert table.version() == 1
    assert _data_and_coverage_files(root) == []


def test_append_midstream_error_rolls_back_data_and_version(tmp_path):
    testing = _testing_module()
    root = tmp_path / "table"
    table = ttf.TimeSeriesTable.create(
        table_root=str(root),
        index_column="x",
        index_type="int64",
        index_granularity=1,
    )
    source = testing._test_sql_reader_midstream_error()

    with pytest.raises(ttf.TimeseriesTableError, match="mid-stream boom") as excinfo:
        table.append(source)

    assert getattr(excinfo.value, "table_root", None) == str(root)
    assert table.version() == 1
    assert _data_and_coverage_files(str(root)) == []


def test_append_schema_error_preserves_exception_type_and_table_root(tmp_path):
    table, root = _create_table(tmp_path)
    assert table.append(_batch()).committed_version == 2
    files_before = _data_and_coverage_files(root)
    mismatched = pa.record_batch(
        {
            "ts": pa.array([20], type=pa.int64()),
            "symbol": pa.array(["A"]),
            "value": pa.array([3], type=pa.int64()),
        }
    )

    with pytest.raises(ttf.SchemaMismatchError) as excinfo:
        table.append(mismatched)

    assert getattr(excinfo.value, "table_root", None) == root
    assert table.version() == 2
    assert _data_and_coverage_files(root) == files_before


def test_append_overlap_preserves_exception_type_and_table_root(tmp_path):
    table, root = _create_table(tmp_path)
    assert table.append(_batch()).committed_version == 2
    files_before = _data_and_coverage_files(root)

    with pytest.raises(ttf.IndexIntervalOverlapError) as excinfo:
        table.append(_batch())

    error = excinfo.value
    assert getattr(error, "table_root", None) == root
    assert error.segment_path.startswith("data/")
    assert error.segment_path.endswith(".parquet")
    assert error.conflict_count == 2
    assert error.example_identity == {"symbol": "A"}
    assert error.example_index_interval == "[0, 10)"
    assert not hasattr(error, "example_index_interval_id")
    assert not hasattr(error, "overlap_count")
    assert not hasattr(error, "example_bucket")
    assert not hasattr(error, "example_bucket_range")
    assert table.version() == 2
    assert _data_and_coverage_files(root) == files_before


def test_append_duplicate_interval_rolls_back_and_allows_retry(tmp_path):
    table, root = _create_table(tmp_path)
    duplicate = pa.record_batch(
        {
            "ts": pa.array([0, 9], type=pa.int64()),
            "symbol": pa.array(["A", "A"]),
            "value": pa.array([1.0, 2.0]),
        }
    )

    with pytest.raises(
        ttf.DuplicateIndexIntervalError, match="Duplicate ordered-index interval"
    ) as excinfo:
        table.append(duplicate)

    error = excinfo.value
    assert type(error) is ttf.DuplicateIndexIntervalError
    assert getattr(error, "table_root", None) == root
    assert error.segment_path.startswith("data/")
    assert error.segment_path.endswith(".parquet")
    assert error.example_identity == {"symbol": "A"}
    assert error.example_index_interval == "[0, 10)"
    assert not hasattr(error, "conflict_count")
    assert not hasattr(error, "example_index_interval_id")
    assert table.version() == 1
    assert ttf.TimeSeriesTable.open(root).version() == 1
    assert _data_and_coverage_files(root) == []

    assert table.append(_batch()).committed_version == 2
    _assert_default_rows(root)


def test_interval_conflicts_without_entity_columns_have_no_example_identity(tmp_path):
    root = tmp_path / "global"
    table = ttf.TimeSeriesTable.create(
        table_root=str(root),
        index_column="ts",
        index_type="int64",
        index_granularity=10,
    )
    duplicate = pa.record_batch(
        {
            "ts": pa.array([0, 9], type=pa.int64()),
            "value": pa.array([1.0, 2.0]),
        }
    )

    with pytest.raises(ttf.DuplicateIndexIntervalError) as duplicate_error:
        table.append(duplicate)
    assert duplicate_error.value.example_identity is None

    first = pa.record_batch(
        {"ts": pa.array([0], type=pa.int64()), "value": pa.array([1.0])}
    )
    overlap = pa.record_batch(
        {"ts": pa.array([9], type=pa.int64()), "value": pa.array([2.0])}
    )
    assert table.append(first).committed_version == 2
    with pytest.raises(ttf.IndexIntervalOverlapError) as overlap_error:
        table.append(overlap)
    assert overlap_error.value.example_identity is None
    assert overlap_error.value.conflict_count == 1


def test_append_first_schema_conflict_rolls_back_and_preserves_winner(tmp_path):
    winner, root = _create_table(tmp_path)
    stale = ttf.TimeSeriesTable.open(root)
    winner_report = winner.append(_batch())
    assert winner_report.committed_version == 2
    files_before = _data_and_coverage_files(root)

    with pytest.raises(ttf.ConflictError) as excinfo:
        stale.append(_batch(20))

    assert getattr(excinfo.value, "expected", None) == 1
    assert getattr(excinfo.value, "found", None) == 2
    assert getattr(excinfo.value, "table_root", None) == root
    assert stale.version() == 1
    assert ttf.TimeSeriesTable.open(root).version() == 2
    assert _data_and_coverage_files(root) == files_before
    _assert_default_rows(root)


def test_append_retries_compatible_concurrent_appends_by_default(tmp_path):
    winner, root = _create_table(tmp_path)
    winner.append(_batch())
    stale = ttf.TimeSeriesTable.open(root)
    winner.append(_batch(20))
    consumed = []

    def batches():
        consumed.append(40)
        yield _batch(40)

    source = pa.RecordBatchReader.from_batches(_batch().schema, batches())
    report = stale.append(source)

    assert report.starting_version == 3
    assert report.committed_version == 4
    assert consumed == [40]
    assert stale.version() == 4
    assert ttf.TimeSeriesTable.open(root).version() == 4
    session = ttf.Session()
    session.register_tstable("series", root)
    assert session.sql("SELECT ts, value FROM series ORDER BY ts").to_pydict() == {
        "ts": [0, 10, 20, 30, 40, 50],
        "value": [1.0, 2.0, 1.0, 2.0, 1.0, 2.0],
    }


@pytest.mark.parametrize("policy", ["keep_existing", "reject", "keep_new"])
def test_append_reports_conflict_after_vacuum_removes_stale_coverage(tmp_path, policy):
    writer, root = _create_table(tmp_path)
    original = _batch()
    writer.append(original.slice(0, 1))
    writer.append(original.slice(1, 1))
    stale = ttf.TimeSeriesTable.open(root)
    writer.compact()
    writer.append(_batch(20))
    # Make expiration independent of the test machine's clock resolution.
    set_commit_times(Path(root), "2000-01-01T00:00:00Z")
    for path in _data_and_coverage_files(root):
        os.utime(path, (0, 0))

    applied = writer.vacuum(datetime(2001, 1, 1, tzinfo=timezone.utc), apply=True)
    assert applied.oldest_retained_version_after == 5
    assert applied.deleted_files > 0
    remaining = _data_and_coverage_files(root)
    with pytest.raises(ttf.ConflictError) as excinfo:
        incoming = original if policy == "keep_existing" else _batch(40)
        stale.append(incoming, on_existing=policy, commit_retries=0)
    assert (excinfo.value.expected, excinfo.value.found) == (3, 5)
    assert stale.version() == 3
    assert _data_and_coverage_files(root) == remaining
    assert writer.append(original, on_existing="keep_existing").rows_skipped == 2


def test_keep_existing_replay_after_concurrent_overlap(tmp_path):
    writer, root = _create_table(tmp_path)
    original = _batch()
    writer.append(original.slice(0, 1))
    stale = ttf.TimeSeriesTable.open(root)
    writer.append(original.slice(1, 1))

    incoming = pa.table(
        {"ts": [0, 10, 20], "symbol": ["A"] * 3, "value": [9.0, 9.0, 9.0]}
    )
    files_before = _data_and_coverage_files(root)
    with pytest.raises(ttf.IndexIntervalOverlapError) as excinfo:
        stale.append(incoming.to_reader(), on_existing="keep_existing")
    assert excinfo.value.conflict_count == 1
    assert excinfo.value.example_index_interval == "[10, 20)"
    assert stale.version() == 2
    reopened = ttf.TimeSeriesTable.open(root)
    assert reopened.version() == 3
    assert _data_and_coverage_files(root) == files_before
    _assert_default_rows(root)

    report = reopened.append(incoming.to_reader(), on_existing="keep_existing")
    assert report.rows_skipped == 2
    assert report.appended_segment is not None
    assert report.appended_segment.row_count == 1
    assert report.appended_segment.committed_version == 4
    session = ttf.Session()
    session.register_tstable("series", root)
    assert session.sql("SELECT ts, value FROM series ORDER BY ts").to_pydict() == {
        "ts": [0, 10, 20],
        "value": [1.0, 2.0, 9.0],
    }


def test_append_zero_retries_preserves_strict_version_checking(tmp_path):
    winner, root = _create_table(tmp_path)
    winner.append(_batch())
    stale = ttf.TimeSeriesTable.open(root)
    winner.append(_batch(20))
    files_before = _data_and_coverage_files(root)

    with pytest.raises(ttf.ConflictError) as excinfo:
        stale.append(_batch(40), commit_retries=0)

    assert getattr(excinfo.value, "expected", None) == 2
    assert getattr(excinfo.value, "found", None) == 3
    assert stale.version() == 2
    assert ttf.TimeSeriesTable.open(root).version() == 3
    assert _data_and_coverage_files(root) == files_before


@pytest.mark.parametrize("fail_after_first", [False, True])
def test_append_releases_native_stream_exactly_once(tmp_path, fail_after_first):
    testing = _testing_module()
    root = tmp_path / "table"
    table = ttf.TimeSeriesTable.create(
        table_root=str(root),
        index_column="x",
        index_type="int64",
        index_granularity=1,
    )
    source, counter = testing._test_append_stream_with_release_counter(
        fail_after_first=fail_after_first
    )

    if fail_after_first:
        with pytest.raises(
            ttf.TimeseriesTableError, match="test append stream failure"
        ):
            table.append(source)
        assert table.version() == 1
        assert _data_and_coverage_files(str(root)) == []
    else:
        assert table.append(source).committed_version == 2

    assert counter.count == 1
    del source
    gc.collect()
    assert counter.count == 1


def test_append_maps_missing_stream_error_details_and_releases_once(tmp_path):
    testing = _testing_module()
    root = tmp_path / "table"
    table = ttf.TimeSeriesTable.create(
        table_root=str(root),
        index_column="x",
        index_type="int64",
        index_granularity=1,
    )
    source, counter = testing._test_append_stream_with_release_counter(
        fail_after_first=True,
        with_error_details=False,
    )

    with pytest.raises(
        ttf.TimeseriesTableError, match="failed without error details"
    ) as excinfo:
        table.append(source)

    assert getattr(excinfo.value, "table_root", None) == str(root)
    assert table.version() == 1
    assert _data_and_coverage_files(str(root)) == []
    assert counter.count == 1
    del source
    gc.collect()
    assert counter.count == 1


def test_append_releases_native_stream_once_when_schema_import_fails(tmp_path):
    testing = _testing_module()
    table, root = _create_table(tmp_path)
    source, counter = testing._test_append_stream_with_schema_import_error()

    with pytest.raises(ValueError, match="failed to import Arrow C Stream"):
        table.append(source)

    assert table.version() == 1
    assert _data_and_coverage_files(root) == []
    assert counter.count == 1
    del source
    gc.collect()
    assert counter.count == 1


@pytest.mark.parametrize(
    ("name", "create_options", "batch"),
    [
        (
            "negative-int64",
            {"index_column": "idx", "index_type": "int64", "index_granularity": 10},
            pa.record_batch(
                {
                    "idx": pa.array([-20, -10], type=pa.int64()),
                    "value": pa.array([1.0, 2.0]),
                }
            ),
        ),
        (
            "high-uint64",
            {"index_column": "idx", "index_type": "uint64", "index_granularity": 10},
            pa.record_batch(
                {
                    "idx": pa.array([2**64 - 20, 2**64 - 11], type=pa.uint64()),
                    "value": pa.array([1.0, 2.0]),
                }
            ),
        ),
        (
            "timestamp-timezone",
            {
                "index_column": "ts",
                "index_type": "timestamp",
                "index_granularity": "1h",
                "timezone": "America/Phoenix",
            },
            pa.record_batch(
                {
                    "ts": pa.array(
                        [0, 3_600_000_000],
                        type=pa.timestamp("us", tz="America/Phoenix"),
                    ),
                    "value": pa.array([1.0, 2.0]),
                }
            ),
        ),
    ],
)
def test_append_round_trips_index_domains_through_c_stream(
    tmp_path, name, create_options, batch
):
    root = tmp_path / name
    table = ttf.TimeSeriesTable.create(table_root=str(root), **create_options)

    assert table.append(batch).committed_version == 2

    session = ttf.Session()
    session.register_tstable("series", str(root))
    index_column = create_options["index_column"]
    result = session.sql(f'SELECT * FROM series ORDER BY "{index_column}"')
    assert result.to_pydict() == pa.Table.from_batches([batch]).to_pydict()


def test_append_releases_gil_while_consuming_slow_native_stream(tmp_path):
    testing = _testing_module()
    duration_ms = 500

    def count_while(function) -> int:
        ready = threading.Event()
        stop = threading.Event()
        counter = [0]

        def count():
            ready.set()
            while not stop.is_set():
                counter[0] += 1

        thread = threading.Thread(target=count)
        thread.start()
        assert ready.wait(timeout=1.0)
        try:
            function()
        finally:
            stop.set()
            thread.join(timeout=2.0)
        assert not thread.is_alive()
        return counter[0]

    baseline = count_while(lambda: time.sleep(duration_ms / 1000))
    root = tmp_path / "table"
    table = ttf.TimeSeriesTable.create(
        table_root=str(root),
        index_column="value",
        index_type="int64",
        index_granularity=1,
    )
    source = testing._test_sql_reader_delayed_batches(
        batch_count=5,
        rows_per_batch=1,
        delay_millis=duration_ms // 5,
    )

    during_append = count_while(lambda: table.append(source))

    assert table.version() == 2
    assert baseline > 0
    assert during_append >= max(1, int(baseline * 0.2))


def _coverage_path(root, version, action):
    commit = json.loads((root / "_timeseries_log" / f"{version:010}.json").read_bytes())
    return root / next(
        a[action]["coverage_path"] for a in commit["actions"] if action in a
    )


@pytest.mark.parametrize("entity_columns", [[], ["symbol"]])
@pytest.mark.parametrize("second_key", [2, None], ids=["distinct-keys", "null-index"])
def test_keep_new_rejects_undercounted_segment(tmp_path, entity_columns, second_key):
    table = ttf.TimeSeriesTable.create(
        table_root=str(tmp_path),
        index_column="ts",
        index_type="int64",
        index_granularity=1,
        entity_columns=entity_columns,
    )
    original = pa.table({"ts": [1, second_key], "symbol": ["A", "A"]})
    table.append(original)
    path = tmp_path / "_timeseries_log" / "0000000002.json"
    commit = json.loads(path.read_bytes())
    segment = next(
        action["AddSegment"] for action in commit["actions"] if "AddSegment" in action
    )
    segment["row_count"] = 1
    path.write_text(json.dumps(commit))

    table = ttf.TimeSeriesTable.open(str(tmp_path))
    files = _data_and_coverage_files(tmp_path)
    with pytest.raises(ttf.TimeseriesTableError, match="row count differ"):
        table.append(original.slice(0, 1), on_existing="keep_new")
    assert table.version() == ttf.TimeSeriesTable.open(str(tmp_path)).version() == 2
    assert _data_and_coverage_files(tmp_path) == files
    session = ttf.Session()
    session.register_tstable("prices", str(tmp_path))
    assert session.sql("SELECT ts FROM prices ORDER BY ts NULLS LAST").column(
        0
    ).to_pylist() == [1, second_key]


@pytest.mark.parametrize("entity_columns", [[], ["symbol"]])
def test_keep_new_rejects_swapped_segment_coverage(tmp_path, entity_columns):
    table = ttf.TimeSeriesTable.create(
        table_root=str(tmp_path),
        index_column="ts",
        index_type="int64",
        index_granularity=1,
        entity_columns=entity_columns,
    )
    even = pa.table({"ts": [0, 2], "symbol": ["A", "A"]})
    odd = pa.table({"ts": [1, 3], "symbol": ["A", "A"]})
    table.append(even)
    table.append(odd)
    a = _coverage_path(tmp_path, 2, "AddSegment")
    b = _coverage_path(tmp_path, 3, "AddSegment")
    original = a.read_bytes()
    a.write_bytes(b.read_bytes())
    b.write_bytes(original)
    files = _data_and_coverage_files(tmp_path)
    with pytest.raises(ttf.TimeseriesTableError, match="content ID mismatch"):
        table.append(even, on_existing="keep_new")
    assert table.version() == ttf.TimeSeriesTable.open(str(tmp_path)).version() == 3
    assert _data_and_coverage_files(tmp_path) == files
    session = ttf.Session()
    session.register_tstable("prices", str(tmp_path))
    assert session.sql("SELECT ts FROM prices ORDER BY ts").column(0).to_pylist() == [
        0,
        1,
        2,
        3,
    ]


@pytest.mark.parametrize("entity_columns", [[], ["symbol"]])
def test_keep_existing_recovers_from_wrong_snapshot(tmp_path, entity_columns):
    def create(root):
        return ttf.TimeSeriesTable.create(
            table_root=str(root),
            index_column="ts",
            index_type="int64",
            index_granularity=1,
            entity_columns=entity_columns,
        )

    root = tmp_path / "prices"
    table = create(root)
    table.append(pa.table({"ts": [0], "symbol": ["A"]}))
    new = pa.table({"ts": [9], "symbol": ["A"]})
    backup = tmp_path / "backup"
    create(backup).append(new)
    _coverage_path(root, 2, "UpdateTableCoverage").write_bytes(
        _coverage_path(backup, 2, "UpdateTableCoverage").read_bytes()
    )
    report = table.append(new, on_existing="keep_existing")
    assert report.rows_skipped == 0
    segment = report.appended_segment
    assert segment is not None and segment.row_count == 1
    assert table.version() == 3
    session = ttf.Session()
    session.register_tstable("prices", str(root))
    assert session.sql("SELECT ts FROM prices ORDER BY ts").column(0).to_pylist() == [
        0,
        9,
    ]


@pytest.mark.parametrize("entity_columns", [[], ["symbol"]])
@pytest.mark.parametrize("segment_sidecar", ["unrelated", "truncated", "missing"])
def test_legacy_coverage_without_content_ids_uses_visible_parquet_keys(
    tmp_path, entity_columns, segment_sidecar
):
    table = ttf.TimeSeriesTable.create(
        table_root=str(tmp_path),
        index_column="ts",
        index_type="int64",
        index_granularity=1,
        entity_columns=entity_columns,
    )
    batch = pa.table({"ts": [0, 1], "symbol": ["A", "A"]})
    table.append(batch)
    table.append(batch.slice(0, 1), on_existing="keep_new")

    # Restore legacy paths for both the snapshot and the partially replaced segment.
    commit_path = tmp_path / "_timeseries_log" / "0000000003.json"
    commit = json.loads(commit_path.read_bytes())
    backup = tmp_path / "backup"
    other = ttf.TimeSeriesTable.create(
        table_root=str(backup),
        index_column="ts",
        index_type="int64",
        index_granularity=1,
        entity_columns=entity_columns,
    )
    new = pa.table({"ts": [9], "symbol": ["A"]})
    other.append(new)
    for action in commit["actions"]:
        if "UpdateTableCoverage" in action:
            kind = "UpdateTableCoverage"
        elif "AddSegment" in action and "deletion_vector" in action["AddSegment"]:
            kind = "AddSegment"
        else:
            continue
        path = Path(action[kind]["coverage_path"]).with_name("legacy.roar")
        if kind == "UpdateTableCoverage" or segment_sidecar == "unrelated":
            (tmp_path / path).write_bytes(_coverage_path(backup, 2, kind).read_bytes())
        elif segment_sidecar == "truncated":
            (tmp_path / path).write_bytes(b"x")
        action[kind]["coverage_path"] = path.as_posix()
    commit_path.write_text(json.dumps(commit))
    table = ttf.TimeSeriesTable.open(str(tmp_path))
    report = table.append(new, on_existing="keep_existing")
    assert report.rows_skipped == 0
    segment = report.appended_segment
    assert segment is not None and segment.row_count == 1
    # The legacy segment contains physical keys 0 and 1, but only 1 is visible.
    # Counting both would make the replacements disagree with table coverage.
    table.append(batch, on_existing="keep_new")
    session = ttf.Session()
    session.register_tstable("prices", str(tmp_path))
    assert session.sql("SELECT ts FROM prices ORDER BY ts").column(0).to_pylist() == [
        0,
        1,
        9,
    ]
