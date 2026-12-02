# Use SQL parameters

Pass values through `params` instead of inserting them into a SQL string.
`Session.sql(...)` and `Session.sql_reader(...)` support the same placeholder
styles.

| Style | SQL placeholder | Python value |
|---|---|---|
| Positional | `$1`, `$2`, ... | `list` or `tuple` |
| Named | `$name` | `dict` |

This example uses positional, named, and date/time parameters:

```python
--8<-- "crates/timeseries-table-python/examples/parameterized_queries.py"
```

## Supported values

Parameters accept `None`, `bool`, `int` in the Int64 range, `float`, `str`, and
`bytes`, plus `datetime.date` and `datetime.datetime`.

DataFusion usually infers a parameter type from its context. A placeholder in
a `SELECT` projection may need an explicit cast:

```sql
SELECT CAST($1 AS BIGINT) AS value;
```

For UInt64 values above `i64::MAX`, see
[Integer ordered indexes](../guides/integer_indexes.md).

## Query symbols over a time window

For a table whose `ts` column has a timezone, pass aware datetime values. This
example selects a half-open UTC window, including the start and excluding the end:

```python
from datetime import datetime, timezone

result = session.sql(
    """SELECT * FROM prices
       WHERE ts >= $start AND ts < $end AND symbol = ANY($symbols)""",
    params={
        "symbols": ["SPY", "IWM"],
        "start": datetime(2026, 10, 1, tzinfo=timezone.utc),
        "end": datetime(2026, 11, 1, tzinfo=timezone.utc),
    },
)
```

The same parameters work with `session.sql_reader(...)`.

| Python value | Bound Arrow type | Interpretation |
|---|---|---|
| `datetime.date` | `date32` | Calendar date, without a time or timezone |
| `datetime.datetime` with `tzinfo=None` | `timestamp[us]` | Wall time, without timezone conversion |
| Aware `datetime.datetime` | `timestamp[us, UTC]` | The same instant, normalized to UTC |

Use naive datetimes for columns that represent time without a timezone. The
binding does not assume the machine's local timezone. A datetime with a non-None
`tzinfo` must return a UTC offset; otherwise parameter binding raises `TypeError`.

Datetime parameters retain Python's microsecond precision, including before
1970. Conversion uses the offset for that datetime, including its daylight-saving
`fold` value. The original timezone name is not retained. If UTC normalization
would move a value outside Python's supported year range, binding raises
`OverflowError` instead of wrapping or truncating it.

Choose parameter types that match the column's date/time semantics. SQL casts and
comparisons follow DataFusion's coercion rules; a SQL expression can impose a
narrower range or different precision than the bound value. For example, explicitly
casting a microsecond value to a nanosecond timestamp limits its representable range.

## Bind an array

A list or tuple inside the parameter container binds one SQL array. For positional
parameters, pass `params=[["SPY", "IWM"]]` and use `symbol = ANY($1)`.
The outer list supplies one argument. With `params=["SPY", "IWM"]` the query
receives two separate arguments. Use `ANY` for membership because `IN ($1)`
has only one expression and does not expand a bound array.

Elements use the scalar conversions above and must have one Arrow type.
For example, integers and floats cannot share an array. Nested lists are
rejected. `None` elements keep their positions. Empty and all-null arrays
bind as `list<null>`. Use `CAST($1 AS VARCHAR[])` when the expression needs
a concrete element type. An empty symbol list selects no rows.
