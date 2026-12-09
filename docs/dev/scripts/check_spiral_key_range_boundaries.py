"""Read-only comparison for an existing keyed table with a timestamp key.

Fill the local settings below and run through the checkout's pinned SDK with
``uv run --extra spiraldb python docs/dev/scripts/check_spiral_key_range_boundaries.py``.
Use a narrow prefix with at least one match so each unbounded-end read is small.
Run under an authorized read-only workload. Keep the filled-in settings local.
"""

from __future__ import annotations

import os
import warnings
from dataclasses import dataclass
from time import perf_counter
from typing import TYPE_CHECKING

import pyarrow as pa

from orcapod import col
from orcapod.databases.spiraldb_keyed.connector import (
    _key_range,
    _key_range_plan,
    sp,
)
from orcapod.databases.spiral_scan_terms import scan_terms
from orcapod.errors import UnrecordedTableSchemaWarning
from orcapod.sources import SpiralDBTableSource
from orcapod.types import Condition

if TYPE_CHECKING:
    from collections.abc import Callable

# Supply the address of the existing table. No data is written by this script.
PROJECT = ""
DATASET = ""
TABLE = ""
# Supply the five leading key values in table order. Use a datetime for key 3.
PREFIX: tuple[object, ...] = ()
# Supply another valid five-value prefix known to select no rows.
MISSING_PREFIX: tuple[object, ...] = ()
# Supply key-6 boundary values, preferably existing keys, with LOWER < UPPER.
LOWER: int | None = None
UPPER: int | None = None
# Enable only if a one-microsecond slice under the first two keys is small.
CHECK_TIMESTAMP_RANGE = False


@dataclass(frozen=True)
class Case:
    """One prefix and up to two bounds on the next key column."""

    label: str
    prefix: tuple[object, ...]
    lower: tuple[object, bool] | None = None
    upper: tuple[object, bool] | None = None


def _conditions(case: Case, keys: tuple[str, ...]) -> Condition:
    """Build the Orcapod restriction in key order."""
    terms = []
    if case.lower is not None or case.upper is not None:
        column = col(keys[len(case.prefix)])
        if case.lower is not None:
            value, closed = case.lower
            terms.append(column >= value if closed else column > value)
        if case.upper is not None:
            value, closed = case.upper
            terms.append(column <= value if closed else column < value)
    return Condition.of(dict(zip(keys, case.prefix)), *terms)


def _sdk_arguments(
    table: sp.KeyedTable, case: Case, condition: Condition
) -> tuple[sp.KeyRange, sp.Expression]:
    """Use the scan's exact typed literals for the predicate and both key bounds."""
    schema = table.schema()
    terms = scan_terms(condition, schema)
    prefix_by_name = {}
    bounds = {}
    predicate = None
    comparisons = {"==": sp.eq, ">": sp.gt, ">=": sp.gte, "<": sp.lt, "<=": sp.lte}
    for term in terms:
        (literal,) = term.literals
        if term.operator == "==":
            prefix_by_name[term.column] = literal
        else:
            bounds[term.operator] = literal
        clause = comparisons[term.operator](sp.column(term.column), literal)
        predicate = clause if predicate is None else sp.and_(predicate, clause)
    assert predicate is not None
    plan = _key_range_plan(terms, table.key_columns, schema)
    if plan is not None:
        return _key_range(plan), predicate
    if case.label != "empty interval":
        raise ValueError("The connector did not plan a key range for this case.")

    # Try the raw zero-width SDK interval while the connector keeps the filter path.
    prefix = tuple(
        prefix_by_name[name] for name in table.key_columns[: len(case.prefix)]
    )
    start = end = sp.KeyBound(prefix) if prefix else None
    if case.lower is not None:
        closed = case.lower[1]
        start = sp.KeyBound((*prefix, bounds[">=" if closed else ">"]), closed)
    if case.upper is not None:
        closed = case.upper[1]
        end = sp.KeyBound((*prefix, bounds["<=" if closed else "<"]), closed)
    return sp.KeyRange(start, end), predicate


def _timed(read: Callable[[], pa.Table]) -> tuple[pa.Table, float]:
    """Read rows and report elapsed wall-clock time."""
    start = perf_counter()
    rows = read()
    return rows, perf_counter() - start


def _compare(table: sp.KeyedTable, source: SpiralDBTableSource, case: Case) -> bool:
    """Compare the ordered primary keys from each read."""
    where = _conditions(case, table.key_columns)
    ranges, filter_ = _sdk_arguments(table, case, where)
    restricted = source.where(where)
    expected, filtered_seconds = _timed(
        lambda: table.scan(filter=filter_).to_reader().read_all()
    )
    ranged, ranged_seconds = _timed(
        lambda: table.scan(key_ranges=[ranges]).to_reader().read_all()
    )
    head, head_seconds = _timed(lambda: restricted.head(10).as_table())
    full, full_seconds = _timed(restricted.as_table)
    keys = list(table.key_columns)
    expected_keys = expected.select(keys)
    same_range = expected_keys.equals(ranged.select(keys))
    same_head = (
        head.select(keys).cast(expected_keys.schema).equals(expected_keys.slice(0, 10))
    )
    same_full = full.select(keys).cast(expected_keys.schema).equals(expected_keys)
    print(
        f"{case.label}: "
        f"filter={expected.num_rows} rows/{filtered_seconds:.3f}s "
        f"range={ranged.num_rows} rows/{ranged_seconds:.3f}s equal={same_range} "
        f"head={head.num_rows} rows/{head_seconds:.3f}s equal={same_head} "
        f"full={full.num_rows} rows/{full_seconds:.3f}s equal={same_full}",
        flush=True,
    )
    if case.label in ("empty interval", "missing prefix") and expected.num_rows:
        return False
    return bool(
        same_range
        and same_head
        and same_full
        and (case.label != "closed" or expected.num_rows > 0)
    )


def main() -> None:
    """Pin a snapshot and check range boundaries without printing any rows."""
    if not (
        os.environ.get("SPIRAL_CLIENT_ID") and os.environ.get("SPIRAL_PRIVATE_KEY")
    ):
        raise SystemExit("Supply the authorized workload credentials before running.")
    if not (PROJECT and DATASET and TABLE and len(PREFIX) == len(MISSING_PREFIX) == 5):
        raise SystemExit("Fill in the table address and both five-value prefixes.")
    if LOWER is None or UPPER is None or LOWER >= UPPER:
        raise SystemExit("Fill in two increasing key-6 boundaries.")
    table = sp.Client().keyed_table(PROJECT, DATASET, TABLE)
    keys = table.key_columns
    if len(keys) < 6 or not (
        pa.types.is_timestamp(table.schema().field(keys[2]).type)
        and pa.types.is_unsigned_integer(table.schema().field(keys[5]).type)
    ):
        raise SystemExit(
            "Expected a timestamp at key 3 and an unsigned integer at key 6."
        )
    source = SpiralDBTableSource(
        PROJECT,
        TABLE,
        dataset=DATASET,
        asof=int(table.version_id),
        max_rows=None,
        tag_only_columns=True,
    )
    cases = [
        Case("closed", PREFIX, (LOWER, True), (UPPER, True)),
        Case("open", PREFIX, (LOWER, False), (UPPER, False)),
        Case("half-open", PREFIX, (LOWER, True), (UPPER, False)),
        Case("no upper", PREFIX, (LOWER, True)),
        Case("no lower", PREFIX, upper=(UPPER, True)),
        Case("empty interval", PREFIX, (LOWER, True), (LOWER, False)),
        Case("missing prefix", MISSING_PREFIX, (LOWER, True), (UPPER, False)),
    ]
    if CHECK_TIMESTAMP_RANGE:
        point = (PREFIX[2], True)
        cases.append(Case("timestamp as range", PREFIX[:2], point, point))
    matches = []
    for case in cases:
        try:
            matches.append(_compare(table, source, case))
        except Exception as exc:
            print(f"{case.label}: {type(exc).__name__}", flush=True)
            matches.append(False)
    if not all(matches):
        raise SystemExit("One or more scans disagreed.")


if __name__ == "__main__":
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        warnings.simplefilter("ignore", UnrecordedTableSchemaWarning)
        main()
