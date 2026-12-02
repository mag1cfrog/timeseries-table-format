import datetime as dt
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import timeseries_table_format as ttf


@pytest.fixture(params=["sql", "sql_ipc", "sql_reader"])
def query(request, monkeypatch):
    session = ttf.Session()
    monkeypatch.setenv(
        "TTF_SQL_EXPORT_MODE", "ipc" if request.param == "sql_ipc" else "c_stream"
    )

    def execute(sql, params):
        if request.param == "sql_reader":
            with session.sql_reader(sql, params=params) as reader:
                return reader.read_all()
        return session.sql(sql, params=params)

    return session, execute


@pytest.mark.parametrize("named", [False, True])
@pytest.mark.parametrize(
    "value, expected, arrow_type",
    [
        (dt.date.min, dt.date.min, pa.date32()),
        (dt.date(2024, 2, 29), dt.date(2024, 2, 29), pa.date32()),
        (dt.date.max, dt.date.max, pa.date32()),
        (dt.datetime.min, dt.datetime.min, pa.timestamp("us")),
        (dt.datetime.max, dt.datetime.max, pa.timestamp("us")),
        (
            dt.datetime(1969, 12, 31, 23, 59, 59, 999999),
            dt.datetime(1969, 12, 31, 23, 59, 59, 999999),
            pa.timestamp("us"),
        ),
        (
            dt.datetime(
                2026,
                10,
                1,
                5,
                30,
                0,
                123456,
                tzinfo=dt.timezone(dt.timedelta(hours=5, minutes=30)),
            ),
            dt.datetime(2026, 10, 1, 0, 0, 0, 123456, tzinfo=dt.timezone.utc),
            pa.timestamp("us", "UTC"),
        ),
        (
            dt.datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=dt.timezone.utc),
            dt.datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=dt.timezone.utc),
            pa.timestamp("us", "UTC"),
        ),
    ],
)
def test_temporal_parameter_roundtrip(query, named, value, expected, arrow_type):
    _, execute = query
    result = execute(
        "SELECT $value AS value" if named else "SELECT $1 AS value",
        {"value": value} if named else [value],
    )
    assert result.schema.field("value").type == arrow_type
    assert result["value"].to_pylist() == [expected]


@pytest.mark.parametrize(
    "arrow_type, values, start, end",
    [
        (pa.date32(), [0, 1, 2], dt.date(1970, 1, 2), dt.date(1970, 1, 3)),
        (
            pa.timestamp("ns"),
            [999, 1000, 1999, 2000],
            dt.datetime(1970, 1, 1, microsecond=1),
            dt.datetime(1970, 1, 1, microsecond=2),
        ),
        (
            pa.timestamp("us", "UTC"),
            [0, 1, 2],
            dt.datetime(
                1970, 1, 1, 1, microsecond=1, tzinfo=dt.timezone(dt.timedelta(hours=1))
            ),
            dt.datetime(1970, 1, 1, microsecond=2, tzinfo=dt.timezone.utc),
        ),
    ],
)
def test_temporal_parameters_filter_half_open_window(
    query, tmp_path, arrow_type, values, start, end
):
    session, execute = query
    data = pa.table({"ts": pa.array(values, type=arrow_type)})
    source = tmp_path / "values.parquet"
    pq.write_table(data, source)
    session.register_parquet("values_table", str(source))
    result = execute(
        "SELECT ts FROM values_table WHERE ts >= $start AND ts < $end ORDER BY ts",
        {"start": start, "end": end},
    )
    assert result.equals(data.slice(1, len(values) - 2))


def test_temporal_parameter_preserves_dst_fold(query):
    try:
        zone = ZoneInfo("America/New_York")
    except ZoneInfoNotFoundError:
        pytest.skip("IANA timezone database is unavailable")
    _, execute = query
    result = execute(
        "SELECT $1 AS first, $2 AS second",
        [dt.datetime(2026, 11, 1, 1, 30, tzinfo=zone, fold=fold) for fold in (0, 1)],
    )
    assert result.to_pydict() == {
        "first": [dt.datetime(2026, 11, 1, 5, 30, tzinfo=dt.timezone.utc)],
        "second": [dt.datetime(2026, 11, 1, 6, 30, tzinfo=dt.timezone.utc)],
    }


def test_temporal_parameter_rejects_timezone_without_offset(query):
    class NoOffset(dt.tzinfo):
        def utcoffset(self, value):
            return None

    _, execute = query
    with pytest.raises(TypeError, match="datetime parameter.*timezone-aware"):
        execute("SELECT $1", [dt.datetime(2026, 10, 1, tzinfo=NoOffset())])


def test_temporal_parameter_utc_conversion_overflow(query):
    _, execute = query
    value = dt.datetime.min.replace(tzinfo=dt.timezone(dt.timedelta(hours=1)))
    with pytest.raises(OverflowError):
        execute("SELECT $1", [value])


@pytest.mark.parametrize(
    "values, element_type",
    [
        ([], pa.null()),
        ([None, None], pa.null()),
        ([None, False, True], pa.bool_()),
        ((1, None, 1), pa.int64()),
        ([None, 1.25], pa.float64()),
        (["A", None, "A"], pa.string()),
        ([None, b"\x00"], pa.binary()),
        ([dt.date(2024, 2, 29), None], pa.date32()),
        ([None, dt.datetime(1970, 1, 1)], pa.timestamp("us")),
        (
            [None, dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)],
            pa.timestamp("us", "UTC"),
        ),
    ],
)
def test_array_parameter_roundtrip(query, values, element_type):
    _, execute = query
    array = execute("SELECT $1 AS items", [values])["items"]
    assert array.type == pa.list_(element_type)
    assert array.to_pylist() == [list(values)]


@pytest.mark.parametrize(
    "values",
    [
        [True, 1],
        [1, None, 1.5],
        [["nested"]],
        [dt.date.min, dt.datetime.min],
        [dt.datetime.min, dt.datetime.min.replace(tzinfo=dt.timezone.utc)],
    ],
)
def test_array_parameter_rejects_incompatible_elements(query, values):
    _, execute = query
    with pytest.raises(TypeError):
        execute("SELECT $1", [values])


def test_named_array_and_timestamp_filter(query, tmp_path):
    session, execute = query
    day = dt.datetime(2026, 10, 1, tzinfo=dt.timezone.utc)
    path = tmp_path / "bars.parquet"
    quoted = "O'NEIL"
    pq.write_table(
        pa.table(
            {
                "symbol": [quoted, "SPY", "IWM", "SPY"],
                "ts": [day, day, day, day - dt.timedelta(microseconds=1)],
            }
        ),
        path,
    )
    session.register_parquet("bars", str(path))
    sql = "SELECT symbol FROM bars WHERE ts >= $start AND symbol = ANY($symbols) ORDER BY symbol"
    symbols = [f"S{i}" for i in range(1579)] + ["SPY", quoted]
    assert execute(sql, {"start": day, "symbols": symbols}).to_pydict() == {
        "symbol": [quoted, "SPY"]
    }
    assert execute(sql, {"start": day, "symbols": []}).num_rows == 0
