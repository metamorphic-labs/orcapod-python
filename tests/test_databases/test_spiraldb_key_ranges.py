"""Key ranges sent to a SpiralDB scan beside its filter (ITL-1775).

``key_range_plan`` decides, from a where clause's terms, the key range a scan reads: only
when the terms on the key columns are equalities of a key prefix, optionally followed by
a range on the next key column. Every other shape reads with the filter alone. The rows a
read returns never change: the filter still applies every term.
"""

from __future__ import annotations

import asyncio
import datetime as dt
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod.databases import SpiralDBConnector
from orcapod.databases import spiraldb_connector as connector_module
from orcapod.databases.spiraldb_connector import KeyRangePlan, key_range_plan
from orcapod.sources import SpiralDBTableSource
from orcapod.types import Condition
from orcapod.types.condition import FieldPath, Term, col
from tests.test_databases import fake_spiral_sdk as fake

_UTC = dt.timezone.utc
_T0 = dt.datetime(2026, 1, 1)
_KEYS = ["a", "b", "t"]
_TYPES: dict[str, pa.DataType] = {
    "a": pa.string(),
    "b": pa.int64(),
    "t": pa.timestamp("us"),
    "tz": pa.timestamp("us", tz="UTC"),
    "d": pa.date32(),
    "u": pa.uint64(),
    "f": pa.float64(),
    "bin": pa.binary(),
    "v": pa.int64(),
}


def _terms(*conditions: Any, **columns: Any) -> list[Any]:
    return list(Condition.of(*conditions, **columns).root.children)


def _plan(*conditions: Any, keys: list[str] = _KEYS, **columns: Any) -> Any:
    return key_range_plan(_terms(*conditions, **columns), keys, _TYPES)


def _shape(plan: KeyRangePlan | None) -> Any:
    """The plan as plain values: prefix ``(column, value)``s and the two bounds."""
    if plan is None:
        return None

    def bound(term: Any) -> Any:
        return None if term is None else (term.path.column, term.operator, term.value)

    prefix = tuple((t.path.column, t.value) for t in plan.prefix)
    return prefix, bound(plan.lower), bound(plan.upper)


# --------------------------------------------------------------- shapes with a key range


def test_an_equality_of_the_first_key_column() -> None:
    assert _shape(_plan(a="x")) == ((("a", "x"),), None, None)


def test_equalities_of_a_prefix_in_any_order_given() -> None:
    expected = ((("a", "x"), ("b", 1)), None, None)
    assert _shape(_plan(a="x", b=1)) == expected
    assert _shape(_plan(b=1, a="x")) == expected


def test_the_whole_key_by_equality() -> None:
    assert _shape(_plan(a="x", b=1, t=_T0)) == (
        (("a", "x"), ("b", 1), ("t", _T0)),
        None,
        None,
    )


@pytest.mark.parametrize("operator", [">", ">="])
def test_a_prefix_and_a_lower_bound(operator: str) -> None:
    condition = col("t") > _T0 if operator == ">" else col("t") >= _T0
    assert _shape(_plan(condition, a="x", b=1)) == (
        (("a", "x"), ("b", 1)),
        ("t", operator, _T0),
        None,
    )


@pytest.mark.parametrize("operator", ["<", "<="])
def test_a_prefix_and_an_upper_bound(operator: str) -> None:
    condition = col("b") < 5 if operator == "<" else col("b") <= 5
    assert _shape(_plan(condition, a="x")) == (
        (("a", "x"),),
        None,
        ("b", operator, 5),
    )


def test_a_prefix_and_both_bounds() -> None:
    later = _T0 + dt.timedelta(hours=1)
    plan = _plan(col("t") >= _T0, col("t") < later, a="x", b=1)
    assert _shape(plan) == (
        (("a", "x"), ("b", 1)),
        ("t", ">=", _T0),
        ("t", "<", later),
    )


def test_between_is_both_bounds_included() -> None:
    assert _shape(_plan(col("b").between(1, 3), a="x")) == (
        (("a", "x"),),
        ("b", ">=", 1),
        ("b", "<=", 3),
    )


def test_a_range_of_the_first_key_column() -> None:
    assert _shape(_plan(col("b") >= 2, keys=["b", "a"])) == ((), ("b", ">=", 2), None)


def test_a_single_point_range() -> None:
    assert _shape(_plan(col("b").between(2, 2), a="x")) == (
        (("a", "x"),),
        ("b", ">=", 2),
        ("b", "<=", 2),
    )


def test_terms_on_other_columns_do_not_matter() -> None:
    assert _shape(_plan(col("v") > 3, a="x", f=0.5, bin=b"q")) == (
        (("a", "x"),),
        None,
        None,
    )


def test_an_unsigned_range_after_a_prefix() -> None:
    assert _shape(_plan(col("u") > 2**63, a="x", keys=["a", "u"])) == (
        (("a", "x"),),
        ("u", ">", 2**63),
        None,
    )


# ------------------------------------------------------------- shapes with no key range


def test_no_term_on_a_key_column() -> None:
    assert _plan(v=1) is None
    assert key_range_plan([], _KEYS, _TYPES) is None


def test_a_gap_in_the_key_prefix() -> None:
    assert _plan(a="x", t=_T0) is None
    assert _plan(b=1) is None


def test_a_term_on_a_key_column_after_the_range() -> None:
    assert _plan(col("b") > 1, a="x", t=_T0) is None


def test_an_equality_and_a_range_of_one_key_column() -> None:
    assert _plan(col("b") > 0, a="x", b=1) is None


def test_two_equalities_of_one_key_column() -> None:
    assert _plan(Condition.of(a="x"), Condition.of(a="y")) is None


def test_two_bounds_on_one_side() -> None:
    assert _plan(col("b") > 1, col("b") >= 3, a="x") is None
    assert _plan(col("b") < 1, col("b") <= 3, a="x") is None


@pytest.mark.parametrize(
    "conditions",
    [
        (col("b") > 3, col("b") < 2),
        (col("b") > 2, col("b") < 2),
        (col("b") >= 2, col("b") < 2),
        (col("b") > 2, col("b") <= 2),
    ],
    ids=["inverted", "both open", "upper open", "lower open"],
)
def test_an_empty_range(conditions: tuple[Any, ...]) -> None:
    assert _plan(*conditions, a="x") is None


def test_an_empty_timestamp_range() -> None:
    later = _T0 + dt.timedelta(microseconds=1)
    assert _plan(col("t") > later, col("t") < later, a="x", b=1) is None
    assert _plan(col("t") > later, col("t") <= _T0, a="x", b=1) is None


@pytest.mark.parametrize(
    ("keys", "where"),
    [
        (["f", "a"], {"f": 0.5}),
        (["bin", "a"], {"bin": b"q"}),
    ],
    ids=["float key", "binary key"],
)
def test_a_key_equality_of_an_unconfirmed_type(
    keys: list[str], where: dict[str, Any]
) -> None:
    assert _plan(where, a="x", keys=keys) is None


@pytest.mark.parametrize(
    ("column", "low"),
    [("d", dt.date(2026, 1, 2)), ("tz", dt.datetime(2026, 1, 1, tzinfo=_UTC))],
    ids=["date", "zoned timestamp"],
)
def test_a_key_column_spiral_sdk_cannot_create(column: str, low: Any) -> None:
    # No live table could confirm their key order: the filter alone.
    assert _plan(col(column) >= low, a="x", keys=["a", column]) is None
    assert _plan({column: low}, keys=[column, "a"]) is None


def test_a_range_on_a_string_key_column() -> None:
    # A string range is not a restriction a source takes, and never a key range.
    terms = [Term(FieldPath("a"), ">", "m")]
    assert key_range_plan(terms, _KEYS, _TYPES) is None


# ------------------------------------------------------------------ what the scan is sent

_ROWS_SCHEMA = pa.schema(
    [
        pa.field("a", pa.large_string(), False),
        pa.field("b", pa.int64(), False),
        pa.field("t", pa.timestamp("us"), False),
        pa.field("v", pa.int64()),
    ]
)


def _rows() -> pa.Table:
    rows = [
        {"a": a, "b": b, "t": _T0 + dt.timedelta(seconds=s), "v": i}
        for i, (a, b, s) in enumerate(
            (a, b, s)
            for a in ("", "x", "xa", "x\x00", "y")
            for b in (-1, 0, 1, 2)
            for s in (0, 1, 2)
        )
    ]
    return pa.Table.from_pylist(rows, schema=_ROWS_SCHEMA)


@pytest.fixture()
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """``keyed``: a table keyed by ``(a, b, t)``."""
    monkeypatch.setattr(connector_module, "_warned_unrecorded", set())
    with fake.install(tmp_path / "spiral"):
        made = fake.ExternalProject("p")
        made.create_table(
            "default.keyed", key_schema=[_ROWS_SCHEMA.field(k) for k in _KEYS]
        ).write(_rows())
        fake.migrate("p", {"keyed": _ROWS_SCHEMA})
        yield made


def _sent(where: Condition) -> tuple[list[Any], Any]:
    """The ``v`` of the rows read, and the key ranges the scan was sent."""
    fake.scan_log.clear()
    batches = SpiralDBConnector("p").scan_batches("keyed", where=where)
    found = [v for b in batches for v in b.column("v").to_pylist()]
    (scan,) = fake.scan_log
    return found, scan.key_ranges


def _expected(where: Condition) -> list[Any]:
    """The rows the filter alone selects, in key order."""
    fake.scan_log.clear()
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(connector_module, "key_range_plan", lambda *_: None)
        batches = SpiralDBConnector("p").scan_batches("keyed", where=where)
        found = [v for b in batches for v in b.column("v").to_pylist()]
    assert fake.scan_log[-1].key_ranges is None
    return found


def _bounds(key_range: Any) -> Any:
    def bound(b: Any) -> Any:
        return None if b is None else (tuple(v.value for v in b.values), b.inclusive)

    return bound(key_range.start), bound(key_range.end)


_US = 1_767_225_600_000_000  # _T0 as microseconds since the epoch


@pytest.mark.parametrize(
    ("where", "bounds"),
    [
        (Condition.of(a="x"), ((("x",), True), (("x",), True))),
        (Condition.of(a="", b=0), ((("", 0), True), (("", 0), True))),
        (
            Condition.of(col("b") >= 1, a="x"),
            ((("x", 1), True), (("x",), True)),
        ),
        (
            Condition.of(col("b") > 1, a="x"),
            ((("x", 1), False), (("x",), True)),
        ),
        (
            Condition.of(col("b") < 1, a="x"),
            ((("x",), True), (("x", 1), False)),
        ),
        (
            Condition.of(col("b") <= 1, a="x\x00"),
            ((("x\x00",), True), (("x\x00", 1), True)),
        ),
        (
            Condition.of(
                col("t") >= _T0 + dt.timedelta(seconds=1),
                col("t") < _T0 + dt.timedelta(seconds=2),
                a="x",
                b=2,
            ),
            (
                (("x", 2, _US + 1_000_000), True),
                (("x", 2, _US + 2_000_000), False),
            ),
        ),
        (
            Condition.of(a="xa", b=-1, t=_T0 + dt.timedelta(seconds=2)),
            (
                (("xa", -1, _US + 2_000_000), True),
                (("xa", -1, _US + 2_000_000), True),
            ),
        ),
        (
            Condition.of(col("v") > 10, a="y"),
            ((("y",), True), (("y",), True)),
        ),
    ],
    ids=[
        "prefix",
        "empty string prefix",
        "lower included",
        "lower excluded",
        "upper excluded",
        "upper included",
        "timestamp window",
        "whole key",
        "with a non-key term",
    ],
)
def test_the_scan_is_sent_the_key_range_and_reads_the_same_rows(
    project: Any, where: Condition, bounds: Any
) -> None:
    found, sent = _sent(where)
    assert sent is not None and [_bounds(r) for r in sent] == [bounds]
    assert found == _expected(where)


@pytest.mark.parametrize(
    "where",
    [
        Condition.of(b=1),
        Condition.of(a="x", t=_T0),
        Condition.of(col("b") > 3, col("b") < 2, a="x"),
        Condition.of(col("b") > 0, a="x", b=1),
        Condition.of(v=3),
        Condition.of(Condition.of(a="x"), Condition.of(a="y")),
    ],
    ids=[
        "no first column",
        "gap",
        "empty range",
        "equality and range",
        "no key column",
        "two equalities",
    ],
)
def test_the_scan_is_sent_no_key_range(project: Any, where: Condition) -> None:
    found, sent = _sent(where)
    assert sent is None
    assert found == _expected(where)


def test_a_source_reads_the_same_rows_sync_and_async(project: Any) -> None:
    later = _T0 + dt.timedelta(seconds=2)
    source = SpiralDBTableSource("p", "keyed", tag_only_columns=True).where(
        col("t") >= _T0, col("t") < later, a="x", b=1
    )
    fake.scan_log.clear()
    table = source.as_table()
    sent = fake.scan_log[-1].key_ranges
    assert sent is not None
    assert [_bounds(r) for r in sent] == [
        ((("x", 1, _US), True), (("x", 1, _US + 2_000_000), False))
    ]
    assert table.column("v").to_pylist() == _expected(source.condition)

    async def rows() -> list[Any]:
        return [d.as_dict()["v"] async for _, d in source.async_iter_data()]

    sync = [d.as_dict()["v"] for _, d in source.iter_data()]
    assert sync == table.column("v").to_pylist()
    assert asyncio.run(rows()) == sync
