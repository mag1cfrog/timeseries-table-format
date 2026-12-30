import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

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
    assert Path(old.root()).samefile(root)
    assert old.index_spec() == table.index_spec()
    assert not any(
        hasattr(old, op)
        for op in (
            "append",
            "update_rows",
            "delete_range",
            "replace_range",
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


def test_snapshot_keeps_its_table_after_chdir(tmp_path):
    for directory, price in [("first", 10), ("second", 20)]:
        table = create(str(tmp_path / directory / "prices"))
        table.append(
            pa.table({"tick": [1], "symbol": ["A"], "price": [price]}),
            commit_metadata={"source": directory},
        )
    # Keep process-wide working directory changes out of the test runner.
    subprocess.run(
        [
            sys.executable,
            "-c",
            """
import os
import timeseries_table_format as ttf

session = ttf.Session()
snap = ttf.TimeSeriesTable.open("prices", version=2)
session.register_tstable("fixed", "prices", version=2)
os.chdir("../second")
assert snap.history(limit=1)[0].commit_metadata == {"source": "first"}
assert os.path.isabs(snap.root())
session.register_tstable("reopened", snap.root(), version=snap.version())
session.register_tstable("live", "prices")
assert session.sql(
    "SELECT fixed.price AS f, reopened.price AS r, live.price AS l "
    "FROM fixed CROSS JOIN reopened CROSS JOIN live"
).to_pydict() == {"f": [10], "r": [10], "l": [20]}
""",
        ],
        cwd=tmp_path / "first",
        check=True,
    )


@pytest.mark.skipif(os.name != "posix", reason="requires directory symlinks")
def test_snapshot_resolves_root_symlink_once(tmp_path):
    for directory in ["first", "second"]:
        table = create(str(tmp_path / directory))
        table.append(
            pa.table({"tick": [1], "symbol": ["A"]}),
            commit_metadata={"source": directory},
        )
    alias = tmp_path / "alias"
    alias.symlink_to("first", target_is_directory=True)
    snap = ttf.TimeSeriesTable.open(str(alias), version=2)
    alias.unlink()
    alias.symlink_to("second", target_is_directory=True)
    assert snap.history(1)[0].commit_metadata == {"source": "first"}
    assert Path(snap.root()).samefile(tmp_path / "first")


def test_surrogate_escaped_uri_is_never_a_local_path():
    with pytest.raises(UnicodeError):
        ttf.TimeSeriesTable.open("s3://bucket/prices-\udcfe", version=2)


def test_table_handles_keep_only_the_string_value_of_a_root(tmp_path):
    class Root(str):
        def __str__(self):
            return "different directory"

    root = Root(str(tmp_path))
    for handle in (create(root), ttf.TimeSeriesTable.open(root)):
        # A subclass can hold a reference back to the untracked native handle.
        assert type(handle.root()) is str
        assert handle.root() == str(tmp_path)


@pytest.mark.skipif(sys.platform != "linux", reason="requires non-UTF-8 filenames")
def test_resolved_snapshot_root_preserves_filesystem_bytes(tmp_path):
    target = tmp_path / os.fsdecode(b"prices-\xfe")
    target.mkdir()
    alias = tmp_path / "prices"
    alias.symlink_to(target, target_is_directory=True)
    table = create(str(alias))
    table.append(pa.table({"tick": [1], "symbol": ["A"]}))

    snap = ttf.TimeSeriesTable.open(str(alias), version=2)
    alias.unlink()
    assert os.fsencode(snap.root()) == os.fsencode(target.resolve())
    assert ttf.TimeSeriesTable.open(snap.root(), version=2).root() == snap.root()
    assert ttf.TimeSeriesTable.open(snap.root()).root() == snap.root()
    session = ttf.Session()
    session.register_tstable("prices", snap.root(), version=2)
    assert session.sql("select tick from prices").to_pydict() == {"tick": [1]}
    with pytest.raises(ttf.VersionNotFoundError) as exc:
        ttf.TimeSeriesTable.open(snap.root(), version=3)
    assert getattr(exc.value, "table_root") == snap.root()
    with pytest.raises(ttf.TimeseriesTableError) as invalid:
        ttf.TimeSeriesTable.create(
            table_root=snap.root(),
            index_column="tick",
            index_type="int64",
            index_granularity=0,
        )
    assert getattr(invalid.value, "table_root") == snap.root()


@pytest.mark.skipif(sys.platform != "linux", reason="requires byte paths and locales")
def test_snapshot_paths_do_not_collide_in_non_utf8_locale(tmp_path):
    # The same character has different byte sequences in Latin-1 and UTF-8.
    for tick, suffix in [(10, b"\xfe"), (20, b"\xc3\xbe")]:
        target = tmp_path / os.fsdecode(b"prices-" + suffix)
        target.mkdir()
        alias = tmp_path / f"alias{tick}"
        alias.symlink_to(target, target_is_directory=True)
        table = create(str(alias))
        table.append(pa.table({"tick": [tick], "symbol": ["A"]}))

    # Python selects its filesystem encoding at startup. Fall back to the C
    # locale on Linux systems without a Latin-1 locale.
    subprocess.run(
        [
            sys.executable,
            "-c",
            r"""
import os
import sys
import pyarrow as pa
import timeseries_table_format as ttf

assert sys.getfilesystemencoding() != "utf-8"
session = ttf.Session()
for tick, suffix in [(10, b"\xfe"), (20, b"\xc3\xbe")]:
    snap = ttf.TimeSeriesTable.open(f"alias{tick}", version=2)
    session.register_tstable("prices", snap.root(), version=2)
    assert session.sql("select tick from prices").to_pydict() == {"tick": [tick]}
    assert os.fsencode(snap.root()) == os.getcwdb() + b"/prices-" + suffix
    assert ttf.TimeSeriesTable.open(snap.root(), version=2).root() == snap.root()
    assert ttf.TimeSeriesTable.open(snap.root()).version() == 2
    relative = os.path.relpath(snap.root())
    assert ttf.TimeSeriesTable.open(relative, version=2).root() == snap.root()
    session.register_tstable("relative_prices", relative, version=2)
    assert session.sql("select tick from relative_prices").to_pydict() == {"tick": [tick]}

# Older clients always interpreted ordinary strings as UTF-8, even under
# Latin-1. Upgrading must not direct those reads or writes to the other table.
legacy = "prices-\u00fe"
session.register_tstable("live", legacy)
assert session.sql("select tick from live").to_pydict() == {"tick": [20]}
writer = ttf.TimeSeriesTable.open(legacy)
writer.append(pa.table({"tick": [21], "symbol": ["A"]}))
assert ttf.TimeSeriesTable.open("alias20").version() == 3
assert ttf.TimeSeriesTable.open("alias10").version() == 2
assert ttf.TimeSeriesTable.open(legacy, version=2).root() == snap.root()
ttf.TimeSeriesTable.create(
    table_root="new-\u00fe", index_column="tick", index_type="int64", index_granularity=1
)
assert os.path.isdir(b"new-\xc3\xbe")

# A UTF-8 alias can point to a plain ASCII directory even when the process
# cannot encode the alias in its current filesystem encoding.
os.rename(b"new-\xc3\xbe", b"plain")
os.symlink(b"plain", b"alias-\xe2\x82\xac")
snap = ttf.TimeSeriesTable.open("alias-\u20ac", version=1)
assert os.fsencode(snap.root()) == os.getcwdb() + b"/plain"
""",
        ],
        cwd=tmp_path,
        env=dict(
            os.environ,
            LC_ALL="en_GB.ISO-8859-1",
            PYTHONUTF8="0",
            PYTHONCOERCECLOCALE="0",
        ),
        check=True,
    )
