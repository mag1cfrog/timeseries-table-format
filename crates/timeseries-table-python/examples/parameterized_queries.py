from __future__ import annotations

from datetime import date, datetime, timezone

import pyarrow as pa

import timeseries_table_format as ttf


def run() -> list[pa.Table]:
    sess = ttf.Session()

    out_positional = sess.sql(
        "select cast($1 as bigint) as x, cast($2 as varchar) as y",
        params=[1, "hello"],
    )
    out_named = sess.sql(
        "select cast($a as bigint) as x, cast($b as varchar) as y",
        params={"a": 2, "b": "world"},
    )

    out_temporal = sess.sql(
        "select $day as day, $start as start",
        params={
            "day": date(2026, 10, 1),
            "start": datetime(2026, 10, 1, 9, 30, tzinfo=timezone.utc),
        },
    )

    return [out_positional, out_named, out_temporal]


def main() -> None:
    for result in run():
        print(result)


if __name__ == "__main__":
    main()
