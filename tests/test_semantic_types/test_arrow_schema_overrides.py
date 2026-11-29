"""Compatibility of explicit Arrow schemas for logical-set table writes."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, Never

import numpy as np
import pyarrow as pa
import pytest

from orcapod.contexts import create_registry, get_default_context
from orcapod.errors import CanonicalOrderError
from orcapod.semantic_types.precomputed_converters import SemanticSchemaConverter
from orcapod.semantic_types.universal_converter import UniversalTypeConverter
from orcapod.types import Schema


@dataclass(frozen=True)
class OverrideValue:
    """A value whose field can be sent to any compatible Arrow builder."""

    order: int
    value: Any = field(hash=False)


@pytest.mark.parametrize("precomputed", [False, True])
@pytest.mark.parametrize("list_view", [pa.list_view, pa.large_list_view])
def test_reordered_set_list_view_preserves_nanosecond_storage(
    precomputed: bool, list_view: Callable[[pa.DataType], pa.DataType]
) -> None:
    """A list-view override retains Arrow values finer than Python can represent."""
    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    python_schema: dict[str, Any] = {"data": set[OverrideValue] | None}
    converter.ensure_types_registered_for_schemas(Schema(python_schema))
    element_type = pa.struct([("value", pa.time64("ns")), ("order", pa.int64())])
    target = pa.schema([("data", list_view(element_type))])
    rows = [
        {"data": {OverrideValue(2, 123), OverrideValue(1, 456)}},
        {"data": None},
        {"data": set()},
    ]
    if precomputed:
        writer = SemanticSchemaConverter(converter, python_schema)
        table = writer.python_dicts_to_arrow_table(rows, target)
    else:
        table = converter.python_dicts_to_arrow_table(rows, python_schema, target)
    column = table["data"].combine_chunks()
    assert isinstance(column, (pa.ListViewArray, pa.LargeListViewArray))
    assert column.is_valid().to_pylist() == [True, False, True]
    values = column.values
    assert isinstance(values, pa.StructArray)
    assert values.field("value").cast(pa.int64()).to_pylist() == [456, 123]


@dataclass(frozen=True)
class ListTicks:
    order: int
    ticks: list[int] = field(hash=False)


@dataclass(frozen=True)
class MapTicks:
    order: int
    ticks: dict[str, int] = field(hash=False)


@pytest.mark.parametrize("precomputed", [False, True])
@pytest.mark.parametrize("outer", [pa.list_, pa.list_view, pa.large_list_view])
@pytest.mark.parametrize("inner", ["list-view", "large-list-view", "map"])
def test_nested_set_projection_preserves_nanosecond_storage(
    precomputed: bool, outer: Callable[[pa.DataType], pa.DataType], inner: str
) -> None:
    """Both public writers preserve the raw ticks that distinguish two members."""
    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    tick_type = pa.time64("ns")
    if inner == "map":
        python_schema = {"data": set[MapTicks]}
        rows = [{"data": {MapTicks(1, {"t": 456}), MapTicks(1, {"t": 123})}}]
        nested = pa.map_(pa.string(), tick_type)
    else:
        python_schema = {"data": set[ListTicks]}
        rows = [{"data": {ListTicks(1, [456]), ListTicks(1, [123])}}]
        nested = (
            pa.list_view(tick_type)
            if inner == "list-view"
            else pa.large_list_view(tick_type)
        )
    converter.ensure_types_registered_for_schemas(Schema(python_schema))
    target = pa.schema(
        [("data", outer(pa.struct([("order", pa.int64()), ("ticks", nested)])))]
    )
    if precomputed:
        table = SemanticSchemaConverter(
            converter, python_schema
        ).python_dicts_to_arrow_table(rows, target)
    else:
        table = converter.python_dicts_to_arrow_table(rows, python_schema, target)
    column = table["data"].combine_chunks()
    assert isinstance(column, (pa.ListArray, pa.ListViewArray, pa.LargeListViewArray))
    points = column.values
    assert isinstance(points, pa.StructArray)
    ticks = points.field("ticks")
    if isinstance(ticks, pa.MapArray):
        values = ticks.items
    else:
        assert isinstance(ticks, (pa.ListViewArray, pa.LargeListViewArray))
        values = ticks.values
    assert values.cast(pa.int64()).to_pylist() == [123, 456]


def test_precomputed_native_empty_override_uses_default_schema() -> None:
    """A native-only empty Arrow override falls back to the inferred schema."""
    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    writer = SemanticSchemaConverter(converter, {"n": int})
    table = writer.python_dicts_to_arrow_table([{"n": 7}], pa.schema([]))
    assert table.schema == writer.arrow_schema
    assert table.num_rows == 1
    assert table.to_pylist() == [{"n": 7}]


@pytest.mark.parametrize("precomputed", [False, True])
@pytest.mark.parametrize(
    "outer,inner,first,second",
    [
        pytest.param(
            pa.large_list,
            pa.map_(pa.string(), pa.list_(pa.null(), 2)),
            [("b", [None, None]), ("a", None)],
            [("b", [None, None]), ("a", None)],
            id="map-fixed-size-list-of-null",
        ),
        pytest.param(
            pa.large_list,
            pa.list_(pa.null()),
            [None, None],
            [None, None],
            id="list-of-null",
        ),
        pytest.param(
            pa.list_view,
            pa.list_view(pa.list_(pa.null(), 2)),
            [[None, None], None],
            [[None, None], None],
            id="list-view-fixed-size-list-of-null",
        ),
        pytest.param(
            pa.list_view,
            pa.list_view(pa.date32()),
            [9_999_999],
            [10_000_000],
            id="raw-date32",
        ),
        pytest.param(
            pa.list_view,
            pa.list_view(pa.date64()),
            [9_999_999 * 86_400_000],
            [10_000_000 * 86_400_000],
            id="raw-date64",
        ),
    ],
)
def test_reordered_set_override_matches_arrow_builder(
    precomputed: bool,
    outer: Callable[[pa.DataType], pa.DataType],
    inner: pa.DataType,
    first: Any,
    second: Any,
) -> None:
    """Both public writers retain the valid storage built by main."""
    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    python_schema = {"data": set[OverrideValue]}
    converter.ensure_types_registered_for_schemas(Schema(python_schema))
    target = pa.schema(
        [("data", outer(pa.struct([("value", inner), ("order", pa.int16())])))]
    )
    rows = [{"data": {OverrideValue(11, first), OverrideValue(12, second)}}]
    expected = pa.Table.from_pylist(
        [{"data": [{"order": 11, "value": first}, {"order": 12, "value": second}]}],
        schema=target,
    )
    if precomputed:
        table = SemanticSchemaConverter(
            converter, python_schema
        ).python_dicts_to_arrow_table(rows, target)
    else:
        table = converter.python_dicts_to_arrow_table(rows, python_schema, target)
    table.validate(full=True)
    assert table.equals(expected, check_metadata=True)


@dataclass(frozen=True)
class Reading:
    """The time component can survive an explicit timestamp override."""

    day: date


@dataclass(frozen=True)
class NestedReading:
    """A stored value with container and user-class fields."""

    order: int
    reading: Reading
    series: list[date] = field(hash=False)
    mapping: dict[str, int] = field(hash=False)


def _override_cases() -> Iterator[Any]:
    """Enumerate targets accepted by main's conversion and Arrow builder."""
    # Main has no field-type whitelist. Cover the builders reached by its
    # native type map and its list, struct, dict and logical conversion paths,
    # including alternate physical types accepted by those builders.
    scalar_cases = [
        (pa.bool_(), False, True),
        *(
            (kind(), 11, 12)
            for kind in (
                pa.int8,
                pa.int16,
                pa.int32,
                pa.int64,
                pa.uint8,
                pa.uint16,
                pa.uint32,
                pa.uint64,
            )
        ),
        (pa.float16(), np.float16(11), np.float16(12)),
        (pa.float32(), 11.0, 12.0),
        (pa.float64(), 11.0, 12.0),
        *(
            (kind(8, 2), Decimal("1.11"), Decimal("1.12"))
            for kind in (
                pa.decimal32,
                pa.decimal64,
                pa.decimal128,
                pa.decimal256,
            )
        ),
        *(
            (kind(), "aa", "ab")
            for kind in (pa.string, pa.large_string, pa.string_view)
        ),
        *(
            (kind(), b"aa", b"ab")
            for kind in (pa.binary, pa.large_binary, pa.binary_view)
        ),
        (pa.binary(2), b"aa", b"ab"),
        (pa.null(), None, None),
        *(
            (kind(), date(2026, 1, 11), date(2026, 1, 12))
            for kind in (pa.date32, pa.date64)
        ),
        *((pa.time32(unit), time(11), time(12)) for unit in ("s", "ms")),
        *((pa.time64(unit), time(11), time(12)) for unit in ("us", "ns")),
        (pa.time64("ns"), 123, 456),
        (pa.list_view(pa.time64("ns")), [123], [456]),
        (pa.large_list_view(pa.time64("ns")), [123], [456]),
        (pa.map_(pa.string(), pa.time64("ns")), [("t", 123)], [("t", 456)]),
        *(
            (pa.duration(unit), timedelta(seconds=11), timedelta(seconds=12))
            for unit in ("s", "ms", "us", "ns")
        ),
        (pa.month_day_nano_interval(), (0, 0, 11), (0, 0, 12)),
        (pa.dictionary(pa.int8(), pa.string()), "aa", "ab"),
        (pa.map_(pa.string(), pa.int16()), [("a", 11)], [("a", 12)]),
        (pa.struct([("child", pa.int16())]), {"child": 11}, {"child": 12}),
    ]
    for kind, first, second in scalar_cases:
        yield pytest.param(
            OverrideValue,
            (OverrideValue(11, first), OverrideValue(12, second)),
            [{"order": 11, "value": first}, {"order": 12, "value": second}],
            lambda _declared, kind=kind: pa.large_list(
                pa.struct([("order", pa.int16()), ("value", kind)])
            ),
            id=str(kind),
        )

    first, second = datetime(2026, 1, 1, 11), datetime(2026, 1, 1, 15)
    for list_type in (
        pa.list_,
        pa.large_list,
        pa.list_view,
        pa.large_list_view,
        lambda typ: pa.list_(typ, 2),
    ):
        for unit in ("s", "ms", "us", "ns"):
            for stamp in (
                pa.timestamp(unit),
                pa.timestamp(unit, tz="America/New_York"),
            ):
                target = list_type(pa.struct([("day", stamp)]))
                yield pytest.param(
                    Reading,
                    (Reading(first), Reading(second)),
                    [{"day": first}, {"day": second}],
                    lambda _declared, target=target: target,
                    id=str(target),
                )

    members = (
        NestedReading(11, Reading(first), [first], {"b": 2, "a": 1}),
        NestedReading(12, Reading(second), [second], {"c": 3}),
    )
    structural = [
        {
            "order": member.order,
            "reading": {"day": member.reading.day},
            "series": member.series,
            "mapping": [
                {"key": key, "value": value}
                for key, value in sorted(member.mapping.items())
            ],
        }
        for member in members
    ]
    for mapping in (
        pa.map_(pa.string(), pa.int16()),
        pa.list_(pa.struct([("value", pa.int16()), ("key", pa.string())])),
        pa.list_(pa.struct([("key", pa.string())])),
        pa.list_(pa.struct([("value", pa.int16())])),
        pa.list_(pa.struct([])),
    ):
        target = pa.large_list(
            pa.struct(
                [
                    ("extra", pa.int32()),
                    ("mapping", mapping),
                    ("series", pa.list_view(pa.timestamp("us"))),
                    ("reading", pa.struct([("day", pa.timestamp("us"))])),
                    ("order", pa.int32()),
                ]
            )
        )
        yield pytest.param(
            NestedReading,
            members,
            structural,
            lambda _declared, target=target: target,
            id=f"reordered-with-added-field-{mapping}",
        )

    # Field and column projection, nullable/metadata overrides, the declared
    # extension type and its unwrapped physical storage.
    for label, target_for in (
        ("projection", lambda _: pa.large_list(pa.struct([("order", pa.int32())]))),
        ("extension", lambda declared: declared),
        ("physical", lambda declared: declared.storage_type),
    ):
        yield pytest.param(NestedReading, members, structural, target_for, id=label)

    yield pytest.param(
        OverrideValue,
        (OverrideValue(11, "omitted"),),
        [{"order": 11, "value": "omitted"}],
        lambda _: pa.large_list(pa.struct([])),
        id="empty-element-projection",
    )


@pytest.mark.parametrize(
    "record_type,members,structural,target_for", list(_override_cases())
)
def test_explicit_arrow_schema_matches_main(
    record_type: type,
    members: tuple[Any, ...],
    structural: list[dict[str, Any]],
    target_for: Callable[[pa.ExtensionType], pa.DataType],
) -> None:
    """Compare cold and warm public writes against main's structural builder."""
    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    python_schema = {"omitted": int, "data": set[record_type]}
    converter.ensure_types_registered_for_schemas(Schema(python_schema))
    logical_type = converter.get_logical_type_for_python_type(set[record_type])
    assert logical_type is not None
    declared = logical_type.get_arrow_extension_type()
    target = pa.schema(
        [
            pa.field("extra", pa.int16()),
            pa.field(
                "data",
                target_for(declared),
                nullable=False,
                metadata={b"field": b"changed"},
            ),
        ],
        metadata={b"schema": b"changed"},
    )
    rows = [{"data": set(members), "omitted": 42}]
    # Main sorted by the repr of each converted dict, then called from_pylist.
    # These fixtures align that order with the declared stored-field order.
    expected = pa.Table.from_pylist(
        [{"data": sorted(structural, key=repr)}], schema=target
    )
    cold = converter.python_dicts_to_arrow_table(
        rows, python_schema=python_schema, arrow_schema=target
    )
    writer = SemanticSchemaConverter(converter, python_schema)
    tables = [
        cold,
        writer.python_dicts_to_arrow_table(rows, target),
        converter.python_dicts_to_arrow_table(
            rows, python_schema=python_schema, arrow_schema=target
        ),
    ]
    if target.field("data").type.equals(declared):
        tables.append(converter.python_dicts_to_arrow_table(rows, arrow_schema=target))
        arrow_writer = SemanticSchemaConverter(converter, arrow_schema=target)
        tables.append(arrow_writer.python_dicts_to_arrow_table(rows))
    for table in tables:
        assert table.schema.equals(expected.schema, check_metadata=True)
        assert table.equals(expected, check_metadata=True)


def test_universal_native_override_reuses_type_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Explicit native writes reuse type resolution even in a registry with sets."""
    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.ensure_types_registered_for_schemas(Schema({"data": set[Reading]}))
    native = pa.schema([("data", pa.int64())])
    marked = native.with_metadata({b"version": b"second"})
    rows = [{"data": 42}]

    def unexpected(*_args: Any, **_kwargs: Any) -> Never:
        pytest.fail("native write entered explicit checked-set planning")

    monkeypatch.setattr(converter, "_explicit_checked_columns", unexpected)
    assert converter.python_dicts_to_arrow_table(rows, arrow_schema=native).equals(
        pa.Table.from_pylist(rows, schema=native)
    )
    annotations = {"data": int}
    converter.python_dicts_to_arrow_table(rows, annotations, native)
    monkeypatch.setattr(converter, "_checked_storage_for_annotation", unexpected)
    for target in (marked, native, marked):
        expected = pa.Table.from_pylist(rows, schema=target)
        assert converter.python_dicts_to_arrow_table(rows, annotations, target).equals(
            expected, check_metadata=True
        )
        assert converter.python_dicts_to_arrow_table(rows, arrow_schema=target).equals(
            expected, check_metadata=True
        )


@dataclass(frozen=True)
class ProjectedRecord:
    """The leading field is deliberately omitted from the target storage."""

    omitted: int
    kept: int


@dataclass(frozen=True, eq=False)
class ProjectionPoint:
    """Distinct instances can have identical Arrow storage."""

    coordinate: float


@pytest.mark.parametrize("writer_kind", ["universal", "precomputed"])
@pytest.mark.parametrize(
    "columns", [(), ("keep",), ("keep", "retained"), ("retained", "keep")]
)
@pytest.mark.parametrize(
    "omitted_values", [(2.0, 2.0), (float("nan"),)], ids=["duplicate", "nan"]
)
def test_explicit_arrow_schema_skips_projected_away_logical_sets(
    writer_kind: str, columns: tuple[str, ...], omitted_values: tuple[float, ...]
) -> None:
    """Both writers match main when an invalid set never enters Arrow storage."""
    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    python_schema = {
        "keep": int,
        "discard": set[ProjectionPoint],
        "retained": set[ProjectionPoint],
    }
    converter.ensure_types_registered_for_schemas(Schema(python_schema))
    logical_type = converter.get_logical_type_for_python_type(set[ProjectionPoint])
    assert logical_type is not None
    fields = {
        "keep": pa.int64(),
        "retained": logical_type.get_arrow_extension_type(),
    }
    target = pa.schema(
        [(name, fields[name]) for name in columns], metadata={b"case": b"projection"}
    )
    rows = [
        {
            "keep": 2,
            "discard": {ProjectionPoint(value) for value in omitted_values},
            "retained": {ProjectionPoint(2.0), ProjectionPoint(1.0)},
        }
    ]
    expected = pa.Table.from_pylist(
        [{"keep": 2, "retained": [{"coordinate": 1.0}, {"coordinate": 2.0}]}],
        schema=target,
    )
    if writer_kind == "universal":
        actual = converter.python_dicts_to_arrow_table(rows, python_schema, target)
    else:
        writer = SemanticSchemaConverter(converter, python_schema)
        actual = writer.python_dicts_to_arrow_table(rows, target)
    assert actual.equals(expected, check_metadata=True)


def test_logical_set_orders_and_checks_only_projected_fields() -> None:
    """Equal projected sets have the same storage and reject equal kept keys."""
    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    python_schema = {"data": set[ProjectedRecord]}
    converter.ensure_types_registered_for_schemas(Schema(python_schema))
    writer = SemanticSchemaConverter(converter, python_schema)
    target = pa.schema([("data", pa.list_(pa.struct([("kept", pa.int64())])))])
    rows = [
        {"data": {ProjectedRecord(1, 20), ProjectedRecord(2, 10)}},
        {"data": {ProjectedRecord(2, 20), ProjectedRecord(1, 10)}},
    ]
    expected = [{"data": [{"kept": 10}, {"kept": 20}]}] * 2
    assert writer.python_dicts_to_arrow_table(rows, target).to_pylist() == expected
    assert (
        converter.python_dicts_to_arrow_table(
            rows, python_schema=python_schema, arrow_schema=target
        ).to_pylist()
        == expected
    )
    with pytest.raises(CanonicalOrderError, match="Column 'data': duplicate"):
        writer.python_dicts_to_arrow_table(
            [{"data": {ProjectedRecord(1, 20), ProjectedRecord(2, 20)}}], target
        )


def test_alternating_explicit_native_writes_bypass_set_dispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A precomputed native-only writer uses Arrow's original table route."""
    # Reuse the default context's globally registered built-in Arrow types.
    converter = get_default_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    python_schema = {
        "count": int,
        "items": list[int],
        "paths": set[Path],
        "pairs": dict[int, int],
    }
    converter.ensure_types_registered_for_schemas(Schema(python_schema))
    writer = SemanticSchemaConverter(converter, python_schema)
    rows = [{"count": 1, "items": [2], "paths": {Path("/a")}, "pairs": {3: 4}}]
    targets = [
        writer.arrow_schema.with_metadata({b"case": case}) for case in (b"a", b"b")
    ]
    expected = [
        pa.Table.from_pylist(writer.python_dicts_to_struct_dicts(rows), schema=target)
        for target in targets
    ]

    def unexpected(*_args: Any, **_kwargs: Any) -> Never:
        pytest.fail("native-only writer entered checked-set dispatch")

    monkeypatch.setattr(converter, "_explicit_checked_columns", unexpected)
    for target, table in zip(targets * 2, expected * 2, strict=True):
        assert writer.python_dicts_to_arrow_table(rows, target).equals(
            table, check_metadata=True
        )
