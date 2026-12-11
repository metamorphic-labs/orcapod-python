"""Probe 10 (added 2026-12-09): how an arbor scan filters, for the read path of stage 1.

Equality and order comparisons of floats (0.0 against -0.0, NaN), strings, integers,
timestamps and dates; literal types that differ from the stored type; a filter on a column
outside the projection; a filter with a limit; the order rows come back in after appends.
"""

import datetime as dt
from collections.abc import Callable
from typing import Any

import pyarrow as pa
import spiral as sp  # pyright: ignore[reportMissingImports]  # a probe script; spiral is an optional extra
from common import client, create, project, stamp, try_  # pyright: ignore[reportImplicitRelativeImport]  # a sibling script

c = client()
p = project(c)
S = stamp()
name = f"arbor_study_{S}_filters"
UTC = dt.timezone.utc
T0 = dt.datetime(2026, 12, 9, tzinfo=UTC)
rows = pa.table(
    {
        "n": pa.array([0, 1, 2, 3, 4, 5], pa.int64()),
        "f": pa.array([0.0, -0.0, float("nan"), 1.5, None, 2.5], pa.float64()),
        "f32": pa.array([0.0, -0.0, float("nan"), 1.5, None, 2.5], pa.float32()),
        "s": pa.array(["a", "b", "a", None, "c", "é"], pa.string()),
        "ts": pa.array(
            [T0 + dt.timedelta(seconds=k) for k in range(6)],
            pa.timestamp("us", tz="UTC"),
        ),
        "d": pa.array([dt.date(2026, 12, 1 + k) for k in range(6)], pa.date32()),
        "b": pa.array([True, False, None, True, False, True], pa.bool_()),
    }
)
create(c, name, rows)


def scan(
    label: str,
    flt: Callable[[], Any],
    columns: list[str] | None = None,
    limit: int | None = None,
) -> None:
    def run() -> list[Any]:
        t = p.branch("main").table(name)
        out = t.scan(columns, filter=flt(), limit=limit).to_table()
        return (
            out.column("n").to_pylist() if "n" in out.column_names else out.to_pylist()
        )

    try_(label, run)


col = sp.column
lit = sp.literal
print("== floats")
scan("f == 0.0", lambda: sp.eq(col("f"), lit(0.0, pa.float64())))
scan("f == -0.0", lambda: sp.eq(col("f"), lit(-0.0, pa.float64())))
scan("f == nan", lambda: sp.eq(col("f"), lit(float("nan"), pa.float64())))
scan("f < 1.0", lambda: sp.lt(col("f"), lit(1.0, pa.float64())))
scan("f > 1.0 (nan?)", lambda: sp.gt(col("f"), lit(1.0, pa.float64())))
scan("f >= -0.0", lambda: sp.gte(col("f"), lit(-0.0, pa.float64())))
scan("f32 == 1.5 (float32 literal)", lambda: sp.eq(col("f32"), lit(1.5, pa.float32())))
scan("f32 == 1.5 (float64 literal)", lambda: sp.eq(col("f32"), lit(1.5, pa.float64())))
scan("f == 2 (int64 literal)", lambda: sp.eq(col("f"), lit(2, pa.int64())))
print("== strings, integers, booleans")
scan("s == 'a' (string literal)", lambda: sp.eq(col("s"), lit("a", pa.string())))
scan(
    "s == 'a' (large_string literal)",
    lambda: sp.eq(col("s"), lit("a", pa.large_string())),
)
scan("s == 'é'", lambda: sp.eq(col("s"), lit("é", pa.string())))
scan("s < 'b'", lambda: sp.lt(col("s"), lit("b", pa.string())))
scan("n == 3 (int64 literal)", lambda: sp.eq(col("n"), lit(3, pa.int64())))
scan("n == 3 (int32 literal)", lambda: sp.eq(col("n"), lit(3, pa.int32())))
scan(
    "n >= 2 and n < 4",
    lambda: sp.and_(
        sp.gte(col("n"), lit(2, pa.int64())), sp.lt(col("n"), lit(4, pa.int64()))
    ),
)
scan(
    "n == 1 or n == 4",
    lambda: sp.or_(
        sp.eq(col("n"), lit(1, pa.int64())), sp.eq(col("n"), lit(4, pa.int64()))
    ),
)
scan("b == True", lambda: sp.eq(col("b"), lit(True, pa.bool_())))
print("== timestamps and dates")
ts_type = pa.timestamp("us", tz="UTC")
scan(
    "ts == T0+2s (count literal)",
    lambda: sp.eq(col("ts"), lit(2_000_000 + int(T0.timestamp() * 1e6), ts_type)),
)
scan(
    "ts == T0+2s (datetime literal)",
    lambda: sp.eq(col("ts"), lit(T0 + dt.timedelta(seconds=2), ts_type)),
)
scan(
    "ts >= T0+3s (datetime literal)",
    lambda: sp.gte(col("ts"), lit(T0 + dt.timedelta(seconds=3), ts_type)),
)
scan(
    "ts == T0+2s (naive us literal)",
    lambda: sp.eq(
        col("ts"),
        lit(T0.replace(tzinfo=None) + dt.timedelta(seconds=2), pa.timestamp("us")),
    ),
)
scan(
    "ts == T0+2s (ns literal)",
    lambda: sp.eq(
        col("ts"), lit(T0 + dt.timedelta(seconds=2), pa.timestamp("ns", tz="UTC"))
    ),
)
scan("d == 2026-12-03", lambda: sp.eq(col("d"), lit(dt.date(2026, 12, 3), pa.date32())))
scan("d < 2026-12-03", lambda: sp.lt(col("d"), lit(dt.date(2026, 12, 3), pa.date32())))
print("== projection, limit, null")
scan(
    "columns=['s'] filter on n == 2",
    lambda: sp.eq(col("n"), lit(2, pa.int64())),
    columns=["s"],
)
scan("n >= 1 limit 2", lambda: sp.gte(col("n"), lit(1, pa.int64())), limit=2)
scan("s == null literal", lambda: sp.eq(col("s"), lit(None, pa.string())))
print("== order after appends")
head = p.branch("main")
t = head.table(name).append(
    rows.slice(0, 2).set_column(0, "n", pa.array([7, 6], pa.int64()))
)
cm = head.commit("append")
cm.update_table(t)
cm.publish()
try_(
    "n in stored order",
    lambda: p.branch("main").table(name).to_arrow().column("n").to_pylist(),
)
try_(
    "n with batch_rows=2",
    lambda: [
        b.column("n").to_pylist()
        for b in p.branch("main").table(name).scan(batch_rows=2).to_reader()
    ],
)
