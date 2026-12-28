from datetime import datetime, timezone

import pyarrow as pa
import pytest

import timeseries_table_format as ttf


def create(root):
    return ttf.TimeSeriesTable.create(
        table_root=root,
        index_column="tick",
        index_type="int64",
        index_granularity=1,
        entity_columns=["symbol"],
    )


def test_fixed_registration_preserves_rows_and_schema_across_writes(tmp_path):
    root = str(tmp_path)
    table = create(root)
    table.append(
        pa.table({"tick": [1, 2], "symbol": ["A", "A"], "price": [10, 20]}),
        commit_metadata={"batch": "first"},
    )
    old = ttf.TimeSeriesTable.open(root, version=2)
    assert isinstance(old, ttf.TableSnapshot)
    assert old.root() == root
    assert old.index_spec() == table.index_spec()
    assert not any(
        hasattr(old, op)
        for op in (
            "append",
            "update_rows",
            "add_columns",
            "compact",
            "optimize",
            "vacuum",
        )
    )
    session = ttf.Session()
    session.register_tstable("base", old.root(), version=old.version())
    session.register_tstable("live", root)
    table.append(
        pa.table({"tick": [1, 3], "symbol": ["A", "B"], "price": [11, 30]}),
        on_existing="keep_new",
    )
    session.register_tstable("revised", root, version=3)
    assert session.sql("select price from live order by tick").to_pydict() == {
        "price": [11, 20, 30]
    }
    table.update_rows(
        pa.table({"tick": [1], "symbol": ["A"], "price": [12]}),
        columns=["price"],
        expected_version=table.version(),
    )
    table.add_columns(pa.schema([pa.field("venue", pa.string())]))
    table.optimize()
    session.register_tstable("live", root)
    session.register_tstable("reopened", root, version=old.version())
    for name in ["base", "reopened"]:
        result = session.sql(f"select * from {name} order by tick")
        assert result.to_pydict() == {
            "tick": [1, 2],
            "symbol": ["A", "A"],
            "price": [10, 20],
        }
    assert session.sql_reader(
        "select price from revised order by tick"
    ).read_all().to_pydict() == {"price": [11, 20, 30]}
    assert session.sql(
        "select a.price as before_price, b.price as after_price, b.venue "
        "from base a join live b using (symbol, tick) where a.price <> b.price"
    ).to_pydict() == {"before_price": [10], "after_price": [12], "venue": [None]}
    assert [entry.version for entry in old.history()] == [2, 1]
    assert old.history(limit=1)[0].commit_metadata == {"batch": "first"}
    assert old.version() == 2
    assert isinstance(ttf.TimeSeriesTable.open(root, version=None), ttf.TimeSeriesTable)


@pytest.mark.parametrize("version", [0, -1, 2**64, False, True, 1.0, "2"])
def test_invalid_versions(tmp_path, version):
    root = str(tmp_path)
    create(root)
    exc = ValueError if type(version) is int else TypeError
    with pytest.raises(exc, match="version"):
        ttf.TimeSeriesTable.open(root, version=version)
    with pytest.raises(exc, match="version"):
        ttf.Session().register_tstable("prices", root, version=version)


def test_failed_registration_keeps_original_and_vacuum_expires_it(tmp_path):
    root = str(tmp_path)
    table = create(root)
    assert ttf.TimeSeriesTable.open(root, version=1).version() == 1
    table.append(pa.table({"tick": [1], "symbol": ["A"]}))
    session = ttf.Session()
    session.register_tstable("prices", root, version=2)
    for request in (
        lambda: ttf.TimeSeriesTable.open(root, version=3),
        lambda: session.register_tstable("prices", root, version=3),
    ):
        with pytest.raises(ttf.VersionNotFoundError) as exc:
            request()
        assert (exc.value.version, exc.value.current) == (3, 2)
    with pytest.raises(ttf.DataFusionError):
        session.register_tstable("prices", root, version=1)
    table.append(pa.table({"tick": [2], "symbol": ["B"]}))
    assert session.sql("select tick from prices").to_pydict() == {"tick": [1]}
    table.vacuum(datetime.now(timezone.utc), apply=True)
    for request in (
        lambda: ttf.TimeSeriesTable.open(root, version=2),
        lambda: session.register_tstable("other", root, version=2),
        lambda: session.sql("select * from prices"),
        lambda: session.sql_reader("select * from prices"),
    ):
        with pytest.raises(ttf.SnapshotExpiredError) as expired:
            request()
        assert (expired.value.version, expired.value.oldest) == (2, 3)
    assert ttf.TimeSeriesTable.open(root, version=3).version() == 3
