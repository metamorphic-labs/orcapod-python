"""Key ranges sent to a SpiralDB scan beside its filter (ITL-1775)."""

from __future__ import annotations

import asyncio
import datetime as dt
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod.databases import SpiralDBKeyedConnector
from orcapod.databases.spiraldb_keyed import connector as connector_module
from orcapod.databases.spiraldb_keyed.connector import (
    _KeyRangePlan,
    _key_range_plan,
    _ScanTerm,
)
from orcapod.sources import SpiralDBTableSource
from orcapod.types import Condition
from orcapod.types.condition import Term, col
from tests.test_databases import fake_spiral_sdk as fake
from tests.test_databases import test_spiraldb_key_ranges_live as live

_UTC = dt.timezone.utc
_T0 = dt.datetime(2026, 1, 1)
_KEYS = ["a", "b", "t"]
_TYPES: dict[str, pa.DataType] = {
    "a": pa.string(),
    "b": pa.int64(),
    "t": pa.timestamp("us"),
    "tz": pa.timestamp("us", tz="UTC"),
    "seconds": pa.timestamp("s"),
    "millis": pa.timestamp("ms"),
    "ns": pa.timestamp("ns"),
    "d": pa.date32(),
    "d64": pa.date64(),
    "u": pa.uint64(),
    "h": pa.float16(),
    "f32": pa.float32(),
    "f": pa.float64(),
    "bin": pa.binary(),
    "v": pa.int64(),
}


def test_missing_live_fixture_is_skipped_without_creation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(live, "sp", fake.fake_module)
    monkeypatch.setattr(live, "_PROJECT", "example")
    with (
        fake.install(tmp_path),
        pytest.raises(
            pytest.skip.Exception, match="Configured fixture is absent.*pre-provisioned"
        ),
    ):
        live._preprovisioned_table("missing", "ORCAPOD_SPIRAL_KEY_RANGES_TABLE")


def test_live_fixture_open_failure_is_reported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*_args: object) -> Any:
        raise fake.SpiralError("remote service returned an unknown error (status 404)")

    monkeypatch.setattr(live, "sp", fake.fake_module)
    monkeypatch.setattr(fake.FakeClient, "keyed_table", fail)
    with fake.install(tmp_path), pytest.raises(fake.SpiralError, match="status 404"):
        live._preprovisioned_table("configured", "ORCAPOD_SPIRAL_KEY_RANGES_TABLE")


def _terms(*conditions: Any, **columns: Any) -> list[_ScanTerm]:
    terms = []
    for node in Condition.of(*conditions, **columns).root.children:
        assert isinstance(node, Term)
        terms.append(
            _ScanTerm(node.path.column, node.operator, (node.value,), (node.value,))
        )
    return terms


def _plan(*conditions: Any, keys: list[str] = _KEYS, **columns: Any) -> Any:
    return _key_range_plan(_terms(*conditions, **columns), keys, pa.schema(_TYPES))


def _shape(plan: _KeyRangePlan | None) -> Any:
    """The plan as plain values: prefix ``(column, value)``s and the two bounds."""
    if plan is None:
        return None

    def bound(term: Any) -> Any:
        return None if term is None else (term.column, term.operator, term.values[0])

    prefix = tuple((t.column, t.values[0]) for t in plan.prefix)
    return prefix, bound(plan.lower), bound(plan.upper)


# --------------------------------------------------------------- shapes with a key range


def test_an_equality_of_the_first_key_column() -> None:
    assert _shape(_plan(a="x")) == ((("a", "x"),), None, None)


def test_equalities_of_a_prefix_in_any_order_given() -> None:
    expected = ((("a", "x"), ("b", 1)), None, None)
    assert _shape(_plan(a="x", b=1)) == expected
    assert _shape(_plan(b=1, a="x")) == expected


def test_the_whole_key_by_equality() -> None:
    assert _shape(_plan(a="x", b=1, keys=["a", "b"])) == (
        (("a", "x"), ("b", 1)),
        None,
        None,
    )


@pytest.mark.parametrize("operator", [">", ">="])
def test_a_prefix_and_a_lower_bound(operator: str) -> None:
    condition = col("b") > 5 if operator == ">" else col("b") >= 5
    assert _shape(_plan(condition, a="x")) == (
        (("a", "x"),),
        ("b", operator, 5),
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
    plan = _plan(col("b") >= 1, col("b") < 5, a="x")
    assert _shape(plan) == (
        (("a", "x"),),
        ("b", ">=", 1),
        ("b", "<", 5),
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


@pytest.mark.parametrize("kind", [pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64()])
def test_unsigned_widths_can_supply_equalities_and_integer_bounds(
    kind: pa.DataType,
) -> None:
    maximum = 2**kind.bit_width - 1
    schema = pa.schema({"partition": kind, "tick": kind})
    keys = schema.names
    plan = _key_range_plan(
        _terms(col("tick") > 0, col("tick") <= maximum, partition=maximum),
        keys,
        schema,
    )
    assert _shape(plan) == (
        (("partition", maximum),),
        ("tick", ">", 0),
        ("tick", "<=", maximum),
    )
    assert (
        _key_range_plan(
            _terms(col("tick") >= maximum, col("tick") < 0, partition=maximum),
            keys,
            schema,
        )
        is None
    )


@pytest.mark.parametrize("kind", ["t", "tz"])
def test_microsecond_timestamp_prefix_and_range_plan(kind: str) -> None:
    value = _T0.replace(tzinfo=_UTC) if kind == "tz" else _T0
    assert _shape(_plan(col("u") > 2**63, {kind: value}, keys=[kind, "u"])) == (
        ((kind, value),),
        ("u", ">", 2**63),
        None,
    )
    assert _shape(_plan(col(kind) <= value, a="x", keys=["a", kind])) == (
        (("a", "x"),),
        None,
        (kind, "<=", value),
    )


# ------------------------------------------------------------- shapes with no key range


def test_no_term_on_a_key_column() -> None:
    assert _plan(v=1) is None
    assert _key_range_plan([], _KEYS, pa.schema(_TYPES)) is None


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
        (["f32", "a"], {"f32": 0.5}),
        (["h", "a"], {"h": 0.5}),
    ],
    ids=["float64", "float32", "float16"],
)
def test_a_key_equality_of_an_unconfirmed_type(
    keys: list[str], where: dict[str, Any]
) -> None:
    assert _plan(where, a="x", keys=keys) is None


@pytest.mark.parametrize(
    ("column", "low"),
    [
        ("d", dt.date(2026, 1, 2)),
        ("d64", dt.date(2026, 1, 2)),
    ],
    ids=["date32", "date64"],
)
def test_date_keys_can_supply_prefix_equalities_and_bounds(
    column: str, low: Any
) -> None:
    assert _shape(_plan(col(column) >= low, a="x", keys=["a", column])) == (
        (("a", "x"),),
        (column, ">=", low),
        None,
    )
    assert _shape(_plan({column: low}, keys=[column, "a"])) == (
        ((column, low),),
        None,
        None,
    )


@pytest.mark.parametrize("column", ["seconds", "millis", "ns"])
def test_an_unverified_timestamp_unit_uses_the_filter_alone(column: str) -> None:
    assert _plan(col(column) >= _T0, a="x", keys=["a", column]) is None
    assert _plan({column: _T0}, keys=[column, "a"]) is None
    membership = _ScanTerm(column, "is_in", (_T0,), (_T0,))
    assert connector_module._key_point_ranges(
        [membership], [column, "a"], pa.schema(_TYPES)
    ) == (None, set(), 0)


def test_a_range_on_a_string_key_column() -> None:
    # A string range is not a restriction a source takes, and never a key range.
    terms = [_ScanTerm("a", ">", ("m",), ("m",))]
    assert _key_range_plan(terms, _KEYS, pa.schema(_TYPES)) is None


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
    batches = SpiralDBKeyedConnector("p").scan_batches("keyed", where=where)
    found = [v for b in batches for v in b.column("v").to_pylist()]
    (scan,) = fake.scan_log
    return found, scan.key_ranges


def _expected(where: Condition) -> list[Any]:
    """The rows the filter alone selects, in key order."""
    fake.scan_log.clear()
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(connector_module, "_key_range_plan", lambda *_: None)
        batches = SpiralDBKeyedConnector("p").scan_batches("keyed", where=where)
        found = [v for b in batches for v in b.column("v").to_pylist()]
    assert fake.scan_log[-1].key_ranges is None
    return found


def _bounds(key_range: Any) -> Any:
    def bound(b: Any) -> Any:
        return None if b is None else (tuple(v.value for v in b.values), b.inclusive)

    return bound(key_range.start), bound(key_range.end)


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
            Condition.of(col("v") > 10, a="y"),
            ((("y",), True), (("y",), True)),
        ),
        (
            Condition.of(
                col("t") >= _T0 + dt.timedelta(seconds=1),
                col("t") < _T0 + dt.timedelta(seconds=2),
                a="x",
                b=2,
            ),
            (
                (("x", 2, 1_767_225_601_000_000), True),
                (("x", 2, 1_767_225_602_000_000), False),
            ),
        ),
        (
            Condition.of(a="xa", b=-1, t=_T0 + dt.timedelta(seconds=2)),
            (
                (("xa", -1, 1_767_225_602_000_000), True),
                (("xa", -1, 1_767_225_602_000_000), True),
            ),
        ),
    ],
    ids=[
        "prefix",
        "empty string prefix",
        "lower included",
        "lower excluded",
        "upper excluded",
        "upper included",
        "with a non-key term",
        "timestamp window",
        "timestamp equality",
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
    assert fake.scan_log[-1].key_ranges is not None
    assert table.column("v").to_pylist() == _expected(source.condition)

    async def rows() -> list[Any]:
        return [d.as_dict()["v"] async for _, d in source.async_iter_data()]

    sync = [d.as_dict()["v"] for _, d in source.iter_data()]
    assert sync == table.column("v").to_pylist()
    assert asyncio.run(rows()) == sync


def test_integer_prefix_bounds_keep_the_filter_and_apply_before_head(
    project: Any,
) -> None:
    rows = pa.table(
        {
            "stream": pa.array([-2, -2, -2, -2, -1], pa.int64()),
            "epoch": pa.array([9, 9, 9, 10, 9], pa.int64()),
            "tick": pa.array([-3, -2, 0, -2, -2], pa.int64()),
            "payload": [0, 1, 2, 3, 4],
        }
    )
    names = ["stream", "epoch", "tick"]
    project.create_table(
        "default.ticks", key_schema=[rows.schema.field(name) for name in names]
    ).write(rows)
    source = SpiralDBTableSource("p", "ticks", tag_only_columns=True)
    restricted = source.where(
        col("tick") > -3, col("payload") < 2, col("tick") <= 0, epoch=9, stream=-2
    )

    fake.scan_log.clear()
    assert restricted.head(10).as_table()["payload"].to_pylist() == [1]
    (scan,) = fake.scan_log
    assert scan.key_ranges is not None
    assert [_bounds(r) for r in scan.key_ranges] == [
        (((-2, 9, -3), False), ((-2, 9, 0), True))
    ]
    assert scan.filter is not None
    assert scan.filter.equalities == [("epoch", 9), ("stream", -2)]
    assert source.output_schema()[0]["epoch"] == int | None
    with pytest.raises(TypeError, match="holds int64"):
        source.where(epoch=_T0)


@pytest.mark.parametrize("schema_only", [False, True])
@pytest.mark.parametrize(
    ("restriction", "matching"),
    [
        (Condition.of(col("b") >= 0, col("b") < 2, a="x"), 6),
        (Condition.of(col("b").is_in([-1]), a="x"), 3),
    ],
    ids=["prefix-range", "key-membership"],
)
def test_restricted_preview_counts_only_matching_keys(
    project: Any,
    restriction: Condition,
    matching: int,
    schema_only: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = SpiralDBTableSource("p", "keyed", max_rows=10, tag_only_columns=True)
    monkeypatch.setattr(SpiralDBTableSource, "_preview_reads_rows", not schema_only)
    fake.scan_log.clear()
    fake.count_log.clear()

    head = source.where(restriction).head(2)

    (count,) = fake.count_log
    assert count.key_ranges is not None and count.filter is None
    assert count.columns == ["a"]
    assert count.limit == 11
    if schema_only:
        assert fake.scan_log == []
        assert head.table.num_rows == 0
    else:
        (read,) = fake.scan_log
        assert read.key_ranges == count.key_ranges
        assert read.filter is not None
        assert head.table.num_rows == 2
    assert head.total_rows == matching
    assert not head.total_is_estimate
    assert f"{matching} matching rows" in head.header()


@pytest.mark.parametrize("schema_only", [False, True])
@pytest.mark.parametrize("local", [False, True], ids=["remote", "local"])
def test_restricted_preview_does_not_count_past_residual_filter(
    project: Any, schema_only: bool, local: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = SpiralDBTableSource("p", "keyed", tag_only_columns=True)
    monkeypatch.setattr(SpiralDBTableSource, "_preview_reads_rows", not schema_only)
    if local:
        monkeypatch.setattr(connector_module, "_MAX_SCAN_COMPARISONS", 0)
    source = source.where(col("v").is_in([15, 16, 17]), a="x")
    fake.scan_log.clear()
    fake.count_log.clear()

    head = source.head(2)

    assert head.total_rows is None
    assert "total unknown" in head.header()
    assert fake.count_log == []
    assert len(fake.scan_log) == (0 if schema_only else 1)


def test_preview_count_uses_the_version_that_supplied_its_rows(
    project: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = SpiralDBTableSource("p", "keyed", tag_only_columns=True).where(
        col("b").between(0, 1), a="x"
    )
    read = SpiralDBTableSource._read_batches

    def advance_pin(*args: Any, **kwargs: Any) -> Any:
        yield from read(*args, **kwargs)
        project.table("default.keyed").write(
            pa.Table.from_pylist(
                [{"a": "x", "b": 0, "t": _T0 + dt.timedelta(seconds=20), "v": 100}],
                schema=_ROWS_SCHEMA,
            )
        )
        assert source.check_for_new_data()

    monkeypatch.setattr(SpiralDBTableSource, "_read_batches", advance_pin)
    fake.scan_log.clear()
    fake.count_log.clear()

    assert source.head(2).total_rows == 6
    (preview,) = fake.scan_log
    (count,) = fake.count_log
    assert count.version == preview.version


def test_preview_count_cache_does_not_mix_restrictions_or_unrestricted_counts(
    project: Any,
) -> None:
    source = SpiralDBTableSource("p", "keyed", tag_only_columns=True)
    by_range = source.where(col("b").between(0, 1), a="x")
    by_member = source.where(col("b").is_in([-1]), a="x")
    fake.count_log.clear()

    assert by_range.head(2).total_rows == 6
    unrestricted = source.head(2)
    assert (unrestricted.total_rows, unrestricted.total_is_estimate) == (60, True)
    assert unrestricted.header().endswith("first 2 rows of about 60")
    assert by_member.head(2).total_rows == 3
    assert source.head(2).total_rows == 60
    assert [entry.key_ranges is None for entry in fake.count_log] == [
        False,
        True,
        False,
    ]


@pytest.mark.parametrize("kind", [pa.binary(), pa.large_binary()])
def test_binary_and_boolean_key_prefixes_narrow_an_integer_range(
    project: Any, kind: pa.DataType
) -> None:
    rows = pa.table(
        {
            "partition": pa.array([b"x", b"x", b"x", b"xa"], kind),
            "active": [False, True, True, True],
            "tick": [-1, -1, 0, -1],
            "payload": [0, 1, 2, 3],
        }
    )
    names = ["partition", "active", "tick"]
    project.create_table(
        "default.flags", key_schema=[rows.schema.field(name) for name in names]
    ).write(rows)
    source = SpiralDBTableSource(
        "p", "flags", record_id_columns=("payload",), tag_only_columns=True
    )
    restricted = source.where(col("tick") < 0, active=True, partition=b"x")

    fake.scan_log.clear()
    assert restricted.as_table()["payload"].to_pylist() == [1]
    (scan,) = fake.scan_log
    assert scan.key_ranges is not None
    assert [_bounds(r) for r in scan.key_ranges] == [
        (((b"x", True), True), ((b"x", True, 0), False))
    ]
    assert scan.filter is not None


@pytest.mark.parametrize("zone", [None, "UTC"], ids=["naive", "zoned"])
def test_timestamp_prefix_uses_the_filter_literal_count(
    project: Any, zone: str | None
) -> None:
    kind = pa.timestamp("us", tz="UTC") if zone else pa.timestamp("us")
    max_tick = 2**64 - 1
    rows = pa.table(
        {
            "region": ["x"] * 4,
            "opened": pa.array([-2, -1, -1, -1], pa.int64()).view(kind),
            "shard": pa.array([7] * 4, pa.uint32()),
            "tick": pa.array([max_tick, 0, 1, max_tick], pa.uint64()),
            "payload": [0, 1, 2, 3],
        }
    )
    names = ["region", "opened", "shard", "tick"]
    project.create_table(
        "default.timestamp_keys",
        key_schema=[rows.schema.field(name) for name in names],
    ).write(rows)
    source = SpiralDBTableSource("p", "timestamp_keys", tag_only_columns=True)
    naive = dt.datetime(1969, 12, 31, 23, 59, 59, 999_999)
    offset = dt.timezone(dt.timedelta(hours=5, minutes=30))
    aware = naive.replace(tzinfo=_UTC).astimezone(offset)
    opened = aware if zone else naive
    restricted = source.where(
        col("tick") > 0, col("tick") <= max_tick, shard=7, opened=opened, region="x"
    )

    fake.scan_log.clear()
    head = restricted.head(1)
    assert head.as_table()["payload"].to_pylist() == [2]
    assert head.total_rows == 2
    assert restricted.as_table()["payload"].to_pylist() == [2, 3]
    for scan in fake.scan_log:
        assert scan.key_ranges is not None
        assert [_bounds(r) for r in scan.key_ranges] == [
            ((("x", -1, 7, 0), False), (("x", -1, 7, max_tick), True))
        ]
        assert scan.filter is not None
        (_, timestamp_literal, _), *_ = [
            term for term in scan.filter.terms if term[0] == "opened"
        ]
        assert timestamp_literal.type == kind
        assert timestamp_literal.value == -1
    assert source.output_schema()[0]["opened"] == dt.datetime | None
    with pytest.raises(TypeError, match="datetime"):
        source.where(opened=naive if zone else aware)
