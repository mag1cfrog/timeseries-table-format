import random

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


def test_compact_skips_oversized_merge_without_blocking_other_entities(table, tmp_path):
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
        table.append(
            pa.table(
                {
                    "tick": [start],
                    "symbol": ["B"],
                    "payload": [b"small"],
                }
            ).to_reader()
        )

    # Each A input fits a Parquet dictionary. Their combined dictionary overflows.
    report = table.compact(target_file_size_bytes=1_160_000)
    assert (report.source_segments_replaced, report.replacement_segments_written) == (
        2,
        1,
    )
    root = tmp_path / "table"
    files = {p for p in root.rglob("*") if p.is_file()}
    assert len(list((root / "data/_staged/entity-rewrite").rglob("*.parquet"))) == 1
    reopened = ttf.TimeSeriesTable.open(str(root))
    for _ in range(2):
        retry = reopened.compact(target_file_size_bytes=1_160_000)
        assert retry.no_op
        assert retry.committed_version == report.committed_version
        assert {p for p in root.rglob("*") if p.is_file()} == files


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
