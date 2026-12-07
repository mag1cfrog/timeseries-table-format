import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from parquet_helpers import parquet_reader

import timeseries_table_format as ttf


def _write_mixed_segment(path) -> None:
    pq.write_table(
        pa.table(
            {
                "tick": pa.array([0, 10], type=pa.uint64()),
                "device_id": pa.array(["A", "B"], type=pa.string()),
                "reading": pa.array([1, 2], type=pa.int64()),
            }
        ),
        path,
    )


def _create_entity_table(root) -> ttf.TimeSeriesTable:
    return ttf.TimeSeriesTable.create(
        table_root=str(root),
        index_column="tick",
        index_type="uint64",
        index_granularity=10,
        entity_columns=["device_id"],
    )


def test_optimize_returns_read_only_report_and_updates_table(tmp_path):
    root = tmp_path / "table"
    table = _create_entity_table(root)
    source = tmp_path / "mixed.parquet"
    _write_mixed_segment(source)
    assert table.append(parquet_reader(source)).committed_version == 2

    report = table.optimize()

    assert isinstance(report, ttf.OptimizeReport)
    assert report.starting_version == 2
    assert report.committed_version == 3
    assert report.candidate_source_segments == 1
    assert report.source_segments_replaced == 1
    assert report.replacement_segments_written == 2
    assert report.distinct_identities_materialized == 2
    assert report.rows_read == 2
    assert report.rows_written == 2
    assert report.no_op is False
    assert table.version() == 3
    with pytest.raises(AttributeError):
        setattr(report, "rows_read", 0)

    no_op = table.optimize()
    assert isinstance(no_op, ttf.OptimizeReport)
    assert no_op.starting_version == 3
    assert no_op.committed_version == 3
    assert no_op.candidate_source_segments == 0
    assert no_op.source_segments_replaced == 0
    assert no_op.replacement_segments_written == 0
    assert no_op.distinct_identities_materialized == 0
    assert no_op.rows_read == 0
    assert no_op.rows_written == 0
    assert no_op.no_op is True
    assert table.version() == 3


@pytest.mark.parametrize("update_before_optimize", [False, True])
def test_optimize_preserves_an_entity_with_only_a_null_index_after_replacement(
    tmp_path,
    update_before_optimize,
):
    root = tmp_path / "series"
    table = _create_entity_table(root)
    batch = pa.table(
        {
            "tick": pa.array([0, None, 10], type=pa.uint64()),
            "device_id": ["A", "A", "B"],
            "reading": [1, 2, 3],
        }
    )
    table.append(batch)
    table.append(batch.slice(0, 1), on_existing="keep_new")
    if update_before_optimize:
        update = pa.table(
            {
                "tick": pa.array([10], type=pa.uint64()),
                "device_id": ["B"],
                "reading": [33],
            }
        )
        table.update_rows(update, columns=["reading"], expected_version=table.version())

    report = table.optimize()

    assert report.replacement_segments_written == 2
    assert report.rows_written == 3
    session = ttf.Session()
    session.register_tstable("series", str(root))
    rows = session.sql("SELECT * FROM series ORDER BY reading")
    assert rows.to_pydict() == {
        "tick": [0, None, 10],
        "device_id": ["A", "A", "B"],
        "reading": [1, 2, 33 if update_before_optimize else 3],
    }
    null_rows = session.sql("SELECT reading FROM series WHERE tick IS NULL")
    assert null_rows.to_pydict() == {"reading": [2]}
    assert table.optimize().no_op


def test_optimize_sorted_writes_shared_files_and_reopens(tmp_path):
    root = tmp_path / "table"
    table = _create_entity_table(root)
    table.append(
        pa.table(
            {
                "tick": pa.array([10, 10, 0, 0], type=pa.uint64()),
                "device_id": ["B", "A", "B", "A"],
                "reading": [4, 2, 3, 1],
            }
        )
    )

    report = table.optimize_sorted()

    assert isinstance(report, ttf.OptimizeReport)
    assert report.committed_version == 3
    assert report.replacement_segments_written == 1
    assert report.distinct_identities_materialized == 2
    assert report.rows_read == report.rows_written == 4
    [output] = (root / "data" / "_staged" / "sorted-entity-rewrite").glob("*/*.parquet")
    expected = {
        "tick": [0, 10, 0, 10],
        "device_id": ["A", "A", "B", "B"],
        "reading": [1, 2, 3, 4],
    }
    assert pq.read_table(output).to_pydict() == expected
    reopened = ttf.TimeSeriesTable.open(str(root))
    assert reopened.optimize().no_op
    assert reopened.version() == 3
    session = ttf.Session()
    session.register_tstable("series", str(root))
    assert session.sql("SELECT * FROM series ORDER BY device_id, tick").to_pydict() == expected

    reopened.append(
        pa.table(
            {
                "tick": pa.array([0, 0], type=pa.uint64()),
                "device_id": ["D", "C"],
                "reading": [6, 5],
            }
        )
    )
    follow_up = reopened.optimize()
    assert follow_up.replacement_segments_written == 1
    assert follow_up.distinct_identities_materialized == 2
    assert reopened.optimize().no_op


def test_optimize_repacks_the_last_entity_in_a_masked_shared_file(tmp_path):
    root = tmp_path / "table"
    table = _create_entity_table(root)
    table.append(
        pa.table(
            {
                "tick": pa.array([0, 10], type=pa.uint64()),
                "device_id": ["A", "B"],
                "reading": [1, 2],
            }
        )
    )
    assert table.optimize_sorted().replacement_segments_written == 1
    table.append(
        pa.table(
            {
                "tick": pa.array([10], type=pa.uint64()),
                "device_id": ["B"],
                "reading": [22],
            }
        ),
        on_existing="keep_new",
    )

    report = table.optimize()

    assert report.source_segments_replaced == 2
    assert report.replacement_segments_written == 1
    assert report.rows_written == 2
    assert table.optimize().no_op
    session = ttf.Session()
    session.register_tstable("series", str(root))
    assert session.sql("SELECT * FROM series ORDER BY device_id").to_pydict() == {
        "tick": [0, 10],
        "device_id": ["A", "B"],
        "reading": [1, 22],
    }


@pytest.mark.parametrize("method", ["optimize", "optimize_sorted"])
def test_optimize_maps_applicability_error_with_table_context(tmp_path, method):
    root = tmp_path / "table"
    table = ttf.TimeSeriesTable.create(
        table_root=str(root),
        index_column="tick",
        index_type="uint64",
        index_granularity=10,
    )

    with pytest.raises(ttf.TimeseriesTableError, match="no entity columns") as excinfo:
        getattr(table, method)()

    assert getattr(excinfo.value, "table_root") == str(root)
    assert str(root) in str(excinfo.value)
    assert table.version() == 1


def test_optimize_preserves_failed_source_context(tmp_path):
    root = tmp_path / "table"
    table = _create_entity_table(root)
    source = tmp_path / "mixed.parquet"
    _write_mixed_segment(source)
    table.append(parquet_reader(source))
    managed_path = next((root / "data" / "_managed" / "append").glob("*.parquet"))
    managed_path.unlink()

    with pytest.raises(ttf.TimeseriesTableError, match=managed_path.name) as excinfo:
        table.optimize()

    assert getattr(excinfo.value, "table_root") == str(root)
    assert table.version() == 2
