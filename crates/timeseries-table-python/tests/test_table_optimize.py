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
    assert (
        session.sql("SELECT * FROM series ORDER BY device_id, tick").to_pydict()
        == expected
    )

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

    # The surviving A row is still history even though the mask turned its
    # shared file into a single-entity input.
    deferred = table.optimize_sorted_with_budget(max_rewrite_amplification=1)
    assert isinstance(deferred, ttf.OptimizePlan)
    assert (deferred.pending_rows, deferred.rows_to_rewrite) == (1, 2)
    assert table.version() == deferred.starting_version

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


@pytest.mark.parametrize("when", ["before_sort", "before_mask", "after_mask"])
def test_sorted_budget_preserves_history_through_updates(tmp_path, when):
    table = _create_entity_table(tmp_path)
    original = pa.table(
        {
            "tick": pa.array([*range(0, 10000, 10), 0], type=pa.uint64()),
            "device_id": ["A"] * 1000 + ["B"],
            "reading": range(1001),
        }
    )
    table.append(original)

    def update_a():
        table.update_rows(
            original.slice(0, 1).set_column(2, "reading", pa.array([-1])),
            columns=["reading"],
            expected_version=table.version(),
        )

    if when == "before_sort":
        update_a()
    table.optimize_sorted()
    if when == "before_mask":
        update_a()
    table.append(
        original.slice(1000).set_column(2, "reading", pa.array([-2])),
        on_existing="keep_new",
    )
    if when == "after_mask":
        update_a()

    table = ttf.TimeSeriesTable.open(str(tmp_path))
    plan = table.optimize_sorted_with_budget(max_rewrite_amplification=2)
    assert isinstance(plan, ttf.OptimizePlan)
    assert (plan.pending_rows, plan.rows_to_rewrite) == (1, 1001)
    assert plan.starting_version == table.version() == 5
    assert table.optimize_sorted().rows_written == 1001
    session = ttf.Session()
    session.register_tstable("series", str(tmp_path))
    assert session.sql("SELECT reading FROM series ORDER BY device_id, tick")[
        "reading"
    ].to_pylist() == [-1, *range(1, 1000), -2]


def test_sorted_budget_counts_updated_appends_as_pending(tmp_path):
    table = _create_entity_table(tmp_path)
    for device in ["A", "B"]:
        row = pa.table(
            {
                "tick": pa.array([0], type=pa.uint64()),
                "device_id": [device],
                "reading": [1],
            }
        )
        table.append(row)
        table.update_rows(
            row.set_column(2, "reading", pa.array([2])),
            columns=["reading"],
            expected_version=table.version(),
        )
    plan = table.plan_optimize_sorted()
    assert plan.pending_rows == plan.rows_to_rewrite == 2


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


def test_sorted_budget_accumulates_small_appends_without_touching_history(tmp_path):
    table = _create_entity_table(tmp_path)

    def readings(days, keys):
        return pa.table(
            {
                "tick": pa.array(
                    [day * 10 for day in days for _ in keys], type=pa.uint64()
                ),
                "device_id": list(keys) * len(days),
                "reading": [day + ord(key) for day in days for key in keys],
            }
        )

    base = readings(range(250), "ABC")
    table.append(base)
    assert table.optimize_sorted().replacement_segments_written == 1
    assert table.plan_optimize_sorted().source_files == []

    expected = [base]
    for day in range(250, 254):
        fresh = readings([day], "AC")
        table.append(fresh)
        expected.append(fresh)
        version = table.version()
        before = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
        plan = table.plan_optimize_sorted()
        assert isinstance(plan, ttf.OptimizePlan)
        assert plan.starting_version == version
        assert len(set(plan.source_files)) == len(expected)
        assert plan.pending_rows == 2 * (day - 249)
        assert plan.rows_to_rewrite == 750 + plan.pending_rows
        assert plan.estimated_rewrite_bytes == sum(
            len(before[tmp_path / path]) for path in plan.source_files
        )
        assert plan.estimated_temporary_bytes > plan.estimated_rewrite_bytes
        with pytest.raises(AttributeError):
            setattr(plan, "pending_rows", 0)
        result = table.optimize_sorted_with_budget(max_rewrite_amplification=95)
        if day < 253:
            assert isinstance(result, ttf.OptimizePlan)
            assert result.source_files == plan.source_files
            assert result.rows_to_rewrite == plan.rows_to_rewrite
            assert table.version() == version
            assert {
                p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()
            } == before
            table = ttf.TimeSeriesTable.open(str(tmp_path))
        else:
            assert isinstance(result, ttf.OptimizeReport)
            assert result.committed_version == version + 1
            assert result.source_segments_replaced == len(expected)
            assert result.rows_written == 758

    session = ttf.Session()
    session.register_tstable("series", str(tmp_path))
    actual = session.sql("SELECT * FROM series ORDER BY tick, device_id")
    assert actual.equals(pa.concat_tables(expected))
    result = table.optimize_sorted_with_budget(max_rewrite_bytes=0)
    assert isinstance(result, ttf.OptimizeReport) and result.no_op


def test_sorted_preview_counts_a_masked_overlap_once(tmp_path):
    table = _create_entity_table(tmp_path)
    original = pa.table(
        {
            "tick": pa.array([0, 0, 10, 10], type=pa.uint64()),
            "device_id": ["A", "B", "A", "B"],
            "reading": [1, 2, 3, 4],
        }
    )
    table.append(original)
    table.optimize_sorted()
    stale = ttf.TimeSeriesTable.open(str(tmp_path))
    table.append(
        original.slice(0, 1).set_column(2, "reading", pa.array([99])),
        on_existing="keep_new",
    )
    plan = table.plan_optimize_sorted()
    assert plan.rows_to_rewrite == 4
    assert plan.pending_rows == 1
    assert len(plan.source_files) == len(set(plan.source_files)) == 2
    for kwargs in [
        {"max_rewrite_bytes": plan.estimated_rewrite_bytes - 1},
        {"max_temporary_bytes": plan.estimated_temporary_bytes - 1},
    ]:
        result = table.optimize_sorted_with_budget(**kwargs)
        assert isinstance(result, ttf.OptimizePlan)
        assert result.starting_version == table.version() == plan.starting_version
    with pytest.raises(ttf.ConflictError):
        stale.plan_optimize_sorted()
    with pytest.raises(ttf.ConflictError):
        stale.optimize_sorted_with_budget(max_rewrite_bytes=0)
    report = table.optimize_sorted_with_budget(
        max_rewrite_bytes=plan.estimated_rewrite_bytes,
        max_temporary_bytes=plan.estimated_temporary_bytes,
    )
    assert isinstance(report, ttf.OptimizeReport)
    assert report.rows_written == 4
    assert report.source_segments_replaced == 2
    session = ttf.Session()
    session.register_tstable("series", str(tmp_path))
    assert session.sql("SELECT reading FROM series ORDER BY tick, device_id")[
        "reading"
    ].to_pylist() == [99, 2, 3, 4]


@pytest.mark.parametrize(
    ("limit", "error"),
    [(True, TypeError), (1.5, TypeError), (-1, ValueError), (2**64, ValueError)],
)
def test_sorted_limits_require_unsigned_integers(tmp_path, limit, error):
    table = _create_entity_table(tmp_path)
    with pytest.raises(error, match="max_rewrite_bytes"):
        table.optimize_sorted_with_budget(max_rewrite_bytes=limit)
    assert table.version() == 1


def test_sorted_budget_includes_compaction_without_pending_entities(tmp_path):
    table = _create_entity_table(tmp_path)
    for tick in [0, 10]:
        table.append(
            pa.table(
                {
                    "tick": pa.array([tick], type=pa.uint64()),
                    "device_id": ["A"],
                    "reading": [tick],
                }
            )
        )
    result = table.optimize_sorted_with_budget(max_rewrite_bytes=0)
    assert isinstance(result, ttf.OptimizePlan)
    assert result.starting_version == table.version() == 3
    assert result.rows_to_rewrite == 2 and result.pending_rows == 0
    assert len(result.source_files) == 2
    assert result.estimated_temporary_bytes == result.estimated_rewrite_bytes
    report = table.optimize_sorted_with_budget(max_rewrite_amplification=1)
    assert isinstance(report, ttf.OptimizeReport)
    assert report.source_segments_replaced == report.rows_written == 2
    assert report.replacement_segments_written == 1


def test_sorted_spill_estimate_accounts_for_dictionary_expansion(tmp_path):
    table = _create_entity_table(tmp_path)
    rows = 4096
    keys = ["A" * 256, "B" * 256]
    table.append(
        pa.table(
            {
                "tick": pa.array(range(0, rows * 10, 10), type=pa.uint64()),
                "device_id": keys * (rows // 2),
            }
        )
    )
    plan = table.plan_optimize_sorted()
    # Each IPC row has a tick, a string offset and 256 bytes of decoded text.
    spill = plan.estimated_temporary_bytes - plan.estimated_rewrite_bytes
    assert spill >= 2 * rows * (8 + 4 + 256)


def test_sorted_estimate_reports_missing_single_input_before_staging(tmp_path):
    table = _create_entity_table(tmp_path)
    for device in ["A", "B"]:
        table.append(
            pa.table({"tick": pa.array([0], type=pa.uint64()), "device_id": [device]})
        )
    missing = tmp_path / table.plan_optimize_sorted().source_files[0]
    missing.unlink()
    for operation in (
        table.plan_optimize_sorted,
        lambda: table.optimize_sorted_with_budget(max_temporary_bytes=0),
    ):
        with pytest.raises(ttf.StorageError, match="estimate sorted rewrite cost") as err:
            operation()
        assert missing.name in str(err.value)
        assert getattr(err.value, "table_root") == str(tmp_path)
        assert table.version() == 3
        assert not (tmp_path / "data" / "_staged").exists()
