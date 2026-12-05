import random

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import timeseries_table_format as ttf


@pytest.fixture
def table(tmp_path):
    return ttf.TimeSeriesTable.create(
        table_root=str(tmp_path / "table"),
        index_column="tick",
        index_type="int64",
        index_granularity=1,
        entity_columns=["symbol"],
    )


def test_compact_reports_merge_and_no_op(table, tmp_path):
    root = str(tmp_path / "table")
    for tick in [0, 2]:
        table.append(
            pa.table({"tick": [tick, tick + 1], "symbol": ["A", "A"]}).to_reader()
        )
    stale = ttf.TimeSeriesTable.open(root)
    skipped = table.compact(target_file_size_bytes=1)
    assert skipped.no_op
    assert (skipped.starting_version, skipped.committed_version) == (3, 3)
    assert (skipped.source_segments_replaced, skipped.replacement_segments_written) == (
        0,
        0,
    )
    report = table.compact()
    assert isinstance(report, ttf.CompactReport)
    assert (report.starting_version, report.committed_version) == (3, 4)
    assert (report.source_segments_replaced, report.replacement_segments_written) == (
        2,
        1,
    )
    assert not report.no_op
    with pytest.raises(AttributeError):
        setattr(report, "source_segments_replaced", 0)
    with pytest.raises(ttf.ConflictError) as exc:
        stale.compact()
    assert getattr(exc.value, "expected") == 3
    assert getattr(exc.value, "found") == 4
    assert getattr(exc.value, "table_root") == root
    assert table.compact().no_op
    assert table.version() == 4
    assert ttf.TimeSeriesTable.open(root).version() == 4


def test_compact_without_entity_columns_preserves_rows_and_global_coverage(tmp_path):
    root = tmp_path / "global"
    table = ttf.TimeSeriesTable.create(
        table_root=str(root),
        index_column="tick",
        index_type="int64",
        index_granularity=10,
    )
    for ticks, values in [([0, None], ["first", "null"]), ([20], ["last"])]:
        table.append(pa.table({"tick": ticks, "value": values}).to_reader())

    report = table.compact()
    assert (report.source_segments_replaced, report.replacement_segments_written) == (
        2,
        1,
    )
    assert (report.starting_version, report.committed_version) == (3, 4)
    reopened = ttf.TimeSeriesTable.open(str(root))
    assert reopened.compact().no_op
    session = ttf.Session()
    session.register_tstable("series", str(root))
    assert session.sql("SELECT * FROM series ORDER BY tick NULLS LAST").to_pydict() == {
        "tick": [0, 20, None],
        "value": ["first", "last", "null"],
    }

    # Force the next append to reconstruct coverage from the merged segment.
    snapshots = list((root / "_coverage/table").rglob("*.roar"))
    assert snapshots
    for path in snapshots:
        path.unlink()
    with pytest.raises(ttf.IndexIntervalOverlapError) as error:
        reopened.append(pa.table({"tick": [29], "value": ["overlap"]}).to_reader())
    assert error.value.example_identity is None
    assert (
        reopened.append(
            pa.table({"tick": [10], "value": ["gap"]}).to_reader()
        ).committed_version
        == 5
    )


def test_compact_keeps_a_merge_that_expands_on_reencoding(table, tmp_path):
    rng = random.Random(42)
    for start in (0, 1000):
        dictionary = [rng.randbytes(1700) for _ in range(500)]
        payload = dictionary * 2
        rng.shuffle(payload)
        table.append(
            pa.table(
                {
                    "tick": range(start, start + 1000),
                    "symbol": ["A"] * 1000,
                    "payload": payload,
                }
            ).to_reader()
        )
    # Each A input fits a Parquet dictionary. Their combined dictionary overflows.
    root = tmp_path / "table"
    target = sum(p.stat().st_size for p in (root / "data").rglob("*.parquet"))
    report = table.compact(target_file_size_bytes=target)
    assert (report.source_segments_replaced, report.replacement_segments_written) == (
        2,
        1,
    )
    paths = set(root.rglob("*"))
    (output,) = (root / "data/_staged/entity-rewrite").rglob("*.parquet")
    assert output.stat().st_size > target
    reopened = ttf.TimeSeriesTable.open(str(root))
    for _ in range(2):
        retry = reopened.compact(target_file_size_bytes=target)
        assert retry.no_op
        assert retry.committed_version == report.committed_version
        assert set(root.rglob("*")) == paths


@pytest.mark.parametrize(
    ("ticks", "field", "expected", "found"),
    [
        ([5], "row_count", "2", "1"),
        ([0, 2], "index_min", "int64(1)", "int64(0)"),
        ([1, 3], "index_max", "int64(2)", "int64(3)"),
        ([1, 2], "file_size", None, None),
    ],
)
def test_compact_identifies_first_source_metadata_mismatch(
    table, tmp_path, ticks, field, expected, found
):
    root = tmp_path / "table"
    table.append(pa.table({"tick": [1, 2], "symbol": ["A", "A"]}).to_reader())
    (source,) = (root / "data").rglob("*.parquet")
    table.append(pa.table({"tick": [10], "symbol": ["A"]}).to_reader())
    version = table.version()
    original_size = source.stat().st_size
    # Replace the committed file with readable Parquet to reach snapshot validation.
    pq.write_table(
        pa.table({"tick": ticks, "symbol": ["A"] * len(ticks)}),
        source,
        compression=None,
        store_schema=False,
    )
    if field == "file_size":
        expected, found = str(original_size), str(source.stat().st_size)
        assert expected != found

    with pytest.raises(ttf.TimeseriesTableError) as exc:
        table.compact()
    assert source.relative_to(root).as_posix() in str(exc.value)
    assert f"{field}: expected {expected}, found {found}" in str(exc.value)
    assert ttf.TimeSeriesTable.open(str(root)).version() == version


@pytest.mark.parametrize(
    ("target", "error"),
    [
        (0, ValueError),
        (-1, ValueError),
        (2**64, ValueError),
        (True, TypeError),
        (1.5, TypeError),
    ],
)
def test_compact_rejects_invalid_size_before_mutating(table, target, error):
    with pytest.raises(error, match="target_file_size_bytes"):
        table.compact(target_file_size_bytes=target)
    assert table.version() == 1
