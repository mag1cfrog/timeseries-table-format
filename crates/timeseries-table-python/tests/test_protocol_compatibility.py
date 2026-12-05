import json

import pyarrow as pa
import pytest

import timeseries_table_format as ttf


def _set_protocol_features(
    table_root, *, reader: list[str] | None = None, writer: list[str] | None = None
) -> None:
    log_dir = table_root / "_timeseries_log"
    version = int((log_dir / "CURRENT").read_text().strip())
    commit_path = log_dir / f"{version:010}.json"
    commit = json.loads(commit_path.read_text())
    metadata = next(
        action["UpdateTableMeta"]
        for action in commit["actions"]
        if "UpdateTableMeta" in action
    )
    if reader is not None:
        metadata["required_reader_features"] = reader
    if writer is not None:
        metadata["required_writer_features"] = writer
    commit_path.write_text(json.dumps(commit))


def test_python_protocol_distinguishes_reads_and_writes_before_input_inspection(
    tmp_path,
):
    root = tmp_path / "table"
    table = ttf.TimeSeriesTable.create(
        table_root=str(root),
        index_column="ts",
        index_type="timestamp",
        index_granularity="1h",
        entity_columns=["symbol"],
    )
    table.append(
        pa.table(
            {
                "ts": pa.array([0, 3_600_000], type=pa.timestamp("ms")),
                "symbol": ["A", "A"],
            }
        )
    )
    _set_protocol_features(root, writer=["future_writer"])

    opened = ttf.TimeSeriesTable.open(str(root))
    session = ttf.Session()
    session.register_tstable("protocol_table", str(root))
    assert session.sql("SELECT COUNT(*) AS count FROM protocol_table")[
        "count"
    ].to_pylist() == [2]

    class UninspectedSource:
        calls = 0

        def __arrow_c_stream__(self):
            self.calls += 1
            raise AssertionError("source must not be inspected")

    source = UninspectedSource()
    version_before = opened.version()
    with pytest.raises(
        ttf.TimeseriesTableError, match="unsupported table writer features"
    ) as append_error:
        opened.append(source)
    assert type(append_error.value) is ttf.TimeseriesTableError
    assert getattr(append_error.value, "table_root", None) == str(root)
    assert source.calls == 0
    assert opened.version() == version_before

    with pytest.raises(
        ttf.TimeseriesTableError, match="unsupported table writer features"
    ) as update_error:
        opened.update_rows(source, columns=["payload"], expected_version=version_before)
    assert type(update_error.value) is ttf.TimeseriesTableError
    assert getattr(update_error.value, "table_root") == str(root)
    assert source.calls == 0
    assert opened.version() == version_before

    with pytest.raises(
        ttf.TimeseriesTableError, match="unsupported table writer features"
    ) as add_error:
        opened.add_columns(pa.schema([]))
    assert type(add_error.value) is ttf.TimeseriesTableError
    assert getattr(add_error.value, "table_root") == str(root)
    assert "Column addition" in str(add_error.value)
    assert opened.version() == version_before

    with pytest.raises(
        ttf.TimeseriesTableError, match="unsupported table writer features"
    ) as optimize_error:
        opened.optimize()
    assert type(optimize_error.value) is ttf.TimeseriesTableError
    assert getattr(optimize_error.value, "table_root", None) == str(root)
    assert opened.version() == version_before

    _set_protocol_features(root, reader=["future_reader"], writer=["future_writer"])
    with pytest.raises(
        ttf.TimeseriesTableError, match="unsupported table reader features"
    ) as open_error:
        ttf.TimeSeriesTable.open(str(root))
    assert type(open_error.value) is ttf.TimeseriesTableError
    assert getattr(open_error.value, "table_root", None) == str(root)


@pytest.mark.parametrize(
    ("reader_features", "writer_features"),
    [
        pytest.param([], ["deletion_vectors"], id="missing-reader-feature"),
        pytest.param(["deletion_vectors"], [], id="missing-writer-feature"),
    ],
)
def test_open_requires_both_deletion_vector_features(
    tmp_path, reader_features, writer_features
):
    root = tmp_path / "table"
    table = ttf.TimeSeriesTable.create(
        table_root=str(root),
        index_column="tick",
        index_type="int64",
        index_granularity=1,
    )
    rows = pa.table({"tick": [0, 1]})
    table.append(rows)
    table.append(rows.slice(0, 1), on_existing="keep_new")
    _set_protocol_features(root, reader=reader_features, writer=writer_features)

    with pytest.raises(
        ttf.TimeseriesTableError,
        match="deletion vectors require reader and writer feature deletion_vectors",
    ):
        ttf.TimeSeriesTable.open(str(root))
