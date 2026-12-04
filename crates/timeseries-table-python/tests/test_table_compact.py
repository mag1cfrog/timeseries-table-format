import pyarrow as pa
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


def test_compact_reports_merge_no_op_and_split(table, tmp_path):
    root = str(tmp_path / "table")
    for tick in [0, 2]:
        table.append(
            pa.table({"tick": [tick, tick + 1], "symbol": ["A", "A"]}).to_reader()
        )
    stale = ttf.TimeSeriesTable.open(root)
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
    assert (exc.value.expected, exc.value.found, exc.value.table_root) == (3, 4, root)
    assert table.compact().no_op
    assert table.version() == 4
    split = table.compact(target_file_size_bytes=1)
    assert (split.source_segments_replaced, split.replacement_segments_written) == (
        1,
        4,
    )
    assert ttf.TimeSeriesTable.open(root).version() == split.committed_version == 5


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
