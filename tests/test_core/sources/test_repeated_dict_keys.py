"""A stored dict with a repeated key is refused, at the source and when read (ITL-907).

Developer decision, November 28, 2026: both refusals. A ``dict[K, V]`` column is stored as
a list of key/value structs, and to Orcapod a bare list of ``struct<key, value>`` is a dict
(the type converter's one definition, ``dict_entry_fields``). A table built outside Orcapod
can hold a cell with a repeated key; ``as_dict()`` used to return a dict that had silently
lost an entry while the table and its hash held both.

* A source refuses such a column when it is built (the source builder every source goes
  through before presenting rows), naming the column and the key.
* The conversion of a stored key/value list to a Python ``dict`` raises on a repeated key,
  which covers every route that passes no source (a raw ``ArrowTableStream``).

Two keys are repeated exactly when the Python ``dict`` would keep one of them: ``0.0`` and
``-0.0`` are, two nulls are, two NaN keys are not.
"""

from __future__ import annotations

import asyncio
import json
import math
import pickle
import warnings
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from decimal import Decimal
from importlib.resources import files
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from deltalake import write_deltalake

from orcapod import function_pod
from orcapod.channels import Channel
from orcapod.contexts import get_default_context
from orcapod.contexts.registry import JSONDataContextRegistry
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.sources import (
    ArrowTableSource,
    CachedSource,
    DeltaTableSource,
    DictSource,
    PollingSource,
    SpiralDBTableSource,
)
from orcapod.core.sources import dict_keys
from orcapod.core.streams import ArrowTableStream
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import (
    InputValidationError,
    ProvisionalHashWarning,
    RepeatedDictKeyError,
    UnrecordedTableSchemaWarning,
)
from orcapod.logical_types import make_arrow_extension_type, make_polars_extension_type
from orcapod.logical_types.base_logical_type import BaseLogicalType
from orcapod.operators import SelectDataColumns
from orcapod.semantic_types.universal_converter import UniversalTypeConverter
from orcapod.types import CacheMode, Cursor, PollingConfig, Schema
from orcapod.utils.arrow_utils import (
    add_system_tag_columns,
    normalize_extension_columns,
)
from tests.test_databases import fake_spiral_sdk

KV = pa.struct([("key", pa.large_string()), ("value", pa.int64())])
DICT = pa.large_list(KV)


def _entries(*keys: Any) -> list[dict[str, Any]]:
    """One cell: the entries ``key -> position`` in the order given."""
    return [{"key": key, "value": index} for index, key in enumerate(keys)]


GOOD = [_entries("p", "q"), _entries("q"), _entries()]
# The repeat at the start and at the end of the cell, in the middle row.
REPEATS = {
    "start": [_entries("p"), _entries("a", "a", "b"), _entries("q", "r")],
    "end": [_entries("p"), _entries("b", "c", "a", "a"), _entries("q", "r")],
}
LAYOUTS = {
    "tags_first": ["a", "b", "d", "e", "v", "w"],
    "data_first": ["w", "e", "v", "d", "b", "a"],
}


def _table(
    d: Any, e: Any = None, layout: str = "tags_first", dict_type: pa.DataType = DICT
) -> pa.Table:
    """Tags ``a``, ``b``, data ``v``, ``w`` and the dict columns ``d`` and ``e``."""
    columns = {
        "a": pa.array(["x", "y", "z"], pa.large_string()),
        "b": pa.array([1, 2, 3], pa.int64()),
        "v": pa.array([1.5, 2.5, 3.5], pa.float64()),
        "w": pa.array(["m", "n", "o"], pa.large_string()),
        "d": d if isinstance(d, pa.Array) else pa.array(d, dict_type),
        "e": pa.array(GOOD if e is None else e, DICT),
    }
    names = LAYOUTS[layout]
    return pa.table([columns[name] for name in names], names=names)


def _source(table: pa.Table, role: str = "data", dicts: tuple[str, ...] = ("d",)):
    """An ``ArrowTableSource`` whose columns ``dicts`` have ``role``."""
    if role == "data":
        return ArrowTableSource(table, tag_columns=["b", "a"], tag_only_columns=True)
    return ArrowTableSource(
        table,
        tag_columns=["b", *dicts, "a"],
        tag_only_columns=True if role == "tag" else ["a", "b"],
    )


def _refused(info: pytest.ExceptionInfo[RepeatedDictKeyError], column: str, key: Any):
    error = info.value
    assert isinstance(error, InputValidationError)
    assert isinstance(error, ValueError)
    assert error.column == column
    assert error.key == key
    assert f"Column {column!r}" in str(error)
    assert f"the key {key!r} more than once" in str(error)


@pytest.mark.parametrize("column", [None, "d"])
def test_repeated_dict_key_error_preserves_its_diagnostic_when_pickled(
    column: str | None,
) -> None:
    error = RepeatedDictKeyError((1, "a"), column)
    restored = pickle.loads(pickle.dumps(error))
    assert isinstance(restored, RepeatedDictKeyError)
    assert (restored.key, restored.column, str(restored)) == (
        error.key,
        error.column,
        str(error),
    )


class ForwardingConverter:
    """A converter adapter forwarding the full conversion interface."""

    def __init__(
        self, delegate: UniversalTypeConverter | None = None, **kwargs: Any
    ) -> None:
        self._converter = delegate or UniversalTypeConverter(**kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._converter, name)


class ConverterWithUnusedStorageProperty(ForwardingConverter):
    @property
    def logical_storage_fields(self) -> Any:
        raise AssertionError("A bare dict must not inspect the logical storage hook")


@pytest.mark.parametrize("from_spec", [False, True], ids=["direct", "from-spec"])
def test_a_forwarding_converter_can_validate_a_source(
    from_spec: bool, tmp_path: Path
) -> None:
    if from_spec:
        spec = json.loads(
            files("orcapod.contexts").joinpath("data", "v1.json").read_text()
        )
        spec["type_converter"]["_class"] = f"{__name__}.ForwardingConverter"
        _ = (tmp_path / "v1.json").write_text(json.dumps(spec))
        context = JSONDataContextRegistry(contexts_dir=tmp_path).get_context()
    else:
        context = replace(get_default_context(), type_converter=ForwardingConverter())

    plain = ArrowTableSource(pa.table({"i": [1, 2]}), data_context=context)
    assert plain.as_table().to_pydict() == {"i": [1, 2]}
    valid = ArrowTableSource(_one_row(["p", "q"]), data_context=context)
    assert valid.as_table()["d"].to_pylist() == [_entries("p", "q")]
    with pytest.raises(RepeatedDictKeyError) as info:
        ArrowTableSource(_one_row(["dup", "dup"]), data_context=context)
    _refused(info, "d", "dup")


def test_a_bare_dict_does_not_inspect_the_logical_storage_hook() -> None:
    context = replace(
        get_default_context(), type_converter=ConverterWithUnusedStorageProperty()
    )
    with pytest.raises(RepeatedDictKeyError) as info:
        ArrowTableSource(_one_row(["dup", "dup"]), data_context=context)
    _refused(info, "d", "dup")


# ── at the door: a source ───────────────────────────────────────────────────


@pytest.mark.parametrize("layout", sorted(LAYOUTS))
@pytest.mark.parametrize("where", sorted(REPEATS))
@pytest.mark.parametrize("role", ["tag", "data-tag", "data"])
def test_a_source_refuses_a_dict_column_with_a_repeated_key(
    role: str, where: str, layout: str
) -> None:
    table = _table(REPEATS[where], layout=layout)
    with pytest.raises(RepeatedDictKeyError) as info:
        _source(table, role)
    _refused(info, "d", "a")


@pytest.mark.parametrize(
    ("stored", "repeated"),
    [(True, False), (False, True), (True, True)],
    ids=["stored-form", "repeated-key", "both"],
)
def test_stored_logical_form_is_refused_before_repeated_dict_keys(
    stored: bool, repeated: bool
) -> None:
    """An invalid logical annotation is rejected before the dict value scan."""
    table = _table(REPEATS["start"] if repeated else GOOD)
    converter = get_default_context().type_converter
    paths = converter.python_dicts_to_arrow_table(
        [{"path": Path("a")}, {"path": Path("b")}, {"path": Path("c")}]
    )
    if stored:
        paths = normalize_extension_columns(paths)
    table = table.append_column(paths.schema.field("path"), paths["path"])

    if stored:
        with pytest.raises(
            InputValidationError, match=r"'path'.*orcapod\.path.*stored form"
        ) as error:
            _source(table)
        assert type(error.value) is InputValidationError
    else:
        with pytest.raises(RepeatedDictKeyError) as info:
            _source(table)
        _refused(info, "d", "a")


@pytest.mark.parametrize("layout", sorted(LAYOUTS))
@pytest.mark.parametrize("role", ["tag", "data-tag", "data"])
def test_a_source_with_two_dict_columns_names_the_one_with_the_repeat(
    role: str, layout: str
) -> None:
    only_e = _table(
        GOOD, [_entries("p"), _entries("q"), _entries("k", "j", "k")], layout
    )
    with pytest.raises(RepeatedDictKeyError) as info:
        _source(only_e, role, ("d", "e"))
    _refused(info, "e", "k")

    both = _table(
        REPEATS["start"], [_entries("k", "k"), _entries(), _entries()], layout
    )
    with pytest.raises(RepeatedDictKeyError) as info:
        _source(both, role, ("d", "e"))
    # The first in name order, whatever the table's layout and the columns' roles.
    _refused(info, "d", "a")


@pytest.mark.parametrize("layout", sorted(LAYOUTS))
@pytest.mark.parametrize("role", ["tag", "data-tag", "data"])
def test_a_dict_column_without_a_repeat_is_unchanged(role: str, layout: str) -> None:
    table = _table(GOOD, [_entries("k", "j"), _entries("j"), _entries("k")], layout)
    source = _source(table, role, ("d", "e"))
    out = source.as_table()
    assert out.column("d").to_pylist() == GOOD
    assert out.column("d").type == DICT
    rows = [{**tag.as_dict(), **data.as_dict()} for tag, data in source.iter_data()]
    assert [row["d"] for row in rows] == [{"p": 0, "q": 1}, {"q": 0}, {}]
    assert [row["e"] for row in rows] == [{"k": 0, "j": 1}, {"j": 0}, {"k": 0}]


VK = pa.struct([("value", pa.int64()), ("key", pa.large_string())])
SHAPES = {
    "large_list": pa.large_list(KV),
    "list": pa.list_(pa.struct([("key", pa.string()), ("value", pa.int64())])),
    "fixed_size_list": pa.list_(KV, 2),
    "value_before_key": pa.large_list(VK),
}


@pytest.mark.parametrize("shape", sorted(SHAPES))
def test_every_list_of_key_value_structs_is_a_dict(shape: str) -> None:
    """A list of pairs, in either field order and any list kind, is a dict to Orcapod."""
    cells = [_entries("p", "q"), _entries("a", "a"), _entries("q", "r")]
    table = _table(cells, dict_type=SHAPES[shape])
    with pytest.raises(RepeatedDictKeyError) as info:
        _source(table)
    _refused(info, "d", "a")
    good = [_entries("p", "q"), _entries("a", "b"), _entries("q", "r")]
    rows = [
        d.as_dict()["d"]
        for _, d in _source(_table(good, dict_type=SHAPES[shape])).iter_data()
    ]
    assert rows == [{"p": 0, "q": 1}, {"a": 0, "b": 1}, {"q": 0, "r": 1}]


def test_a_list_of_structs_with_other_field_names_is_not_a_dict() -> None:
    pairs = pa.large_list(
        pa.struct([("name", pa.large_string()), ("value", pa.int64())])
    )
    cells = [[{"name": "a", "value": 1}, {"name": "a", "value": 2}], [], []]
    source = _source(_table(cells, dict_type=pairs))
    assert source.as_table().column("d").to_pylist() == cells


NESTED = {
    # list[dict[str, int]]
    "in_a_list": (
        pa.large_list(DICT),
        [[_entries("p")], [_entries("p", "q"), _entries("b", "a", "a")], []],
        "a",
    ),
    # dict[str, dict[str, int]]
    "as_a_dict_value": (
        pa.large_list(pa.struct([("key", pa.large_string()), ("value", DICT)])),
        [
            [{"key": "o", "value": _entries("p")}],
            [
                {"key": "o", "value": _entries("p", "q")},
                {"key": "u", "value": _entries("a", "b", "a")},
            ],
            [],
        ],
        "a",
    ),
    # A struct holding a dict.
    "in_a_struct": (
        pa.struct([("n", pa.int64()), ("m", DICT)]),
        [
            {"n": 1, "m": _entries("p")},
            {"n": 2, "m": _entries("a", "a")},
            {"n": 3, "m": _entries()},
        ],
        "a",
    ),
    # The outer dict of a dict of dicts.
    "outer_of_nested": (
        pa.large_list(pa.struct([("key", pa.large_string()), ("value", DICT)])),
        [
            [{"key": "o", "value": _entries("p")}],
            [
                {"key": "o", "value": _entries("p", "q")},
                {"key": "o", "value": _entries("a", "b")},
            ],
            [],
        ],
        "o",
    ),
}


@pytest.mark.parametrize("kind", sorted(NESTED))
def test_a_source_refuses_a_repeated_key_at_every_depth(kind: str) -> None:
    arrow_type, cells, key = NESTED[kind]
    with pytest.raises(RepeatedDictKeyError) as info:
        _source(_table(cells, dict_type=arrow_type))
    _refused(info, "d", key)


@dataclass(frozen=True)
class Measurement:
    key: str
    value: int


@dataclass
class Measurements:
    events: list[Measurement]


_MEASUREMENTS = [Measurement("sensor", 4), Measurement("sensor", 5)]


@pytest.mark.parametrize(
    ("annotation", "events"),
    [
        (list[Measurement], _MEASUREMENTS),
        (list[list[Measurement]], [_MEASUREMENTS]),
        (Measurements, Measurements(_MEASUREMENTS)),
    ],
    ids=["list", "nested", "field"],
)
def test_native_containers_keep_key_value_dataclasses(
    annotation: Any, events: Any
) -> None:
    source = DictSource(
        [{"a": "batch", "d": events}],
        tag_columns=["a"],
        tag_only_columns=True,
        data_schema={"a": str, "d": annotation},
    )
    assert next(source.iter_data())[1].as_dict()["d"] == events


def test_existing_set_storage_keeps_key_value_dataclasses() -> None:
    # ITL-922 refuses new Python writes of this set. Build its legacy Arrow
    # storage directly so the duplicate-key check still exercises the read.
    converter = get_default_context().type_converter
    declared = Schema({"a": str, "d": set[Measurement]})
    converter.ensure_types_registered_for_schemas(declared)
    schema = converter.python_schema_to_arrow_schema(declared)
    table = pa.Table.from_pylist(
        [
            {
                "a": "batch",
                "d": [{"key": m.key, "value": m.value} for m in _MEASUREMENTS],
            }
        ],
        schema=schema,
    )
    source = ArrowTableSource(table, tag_columns=["a"], tag_only_columns=True)
    assert next(source.iter_data())[1].as_dict()["d"] == set(_MEASUREMENTS)


@dataclass
class OrderedSamples:
    entries: list[dict[str, Any]]


class LogicalOrderedSamples(BaseLogicalType):
    """An opaque type that reads key/value pairs as an ordered sequence."""

    logical_type_name = "test.itl907.ordered_samples"
    python_type = OrderedSamples
    _metadata = '{"value_hash":"stored"}'
    _arrow_type = make_arrow_extension_type(logical_type_name, DICT, _metadata.encode())
    _polars_type = make_polars_extension_type(logical_type_name, DICT, _metadata)

    def get_arrow_extension_type(self) -> pa.ExtensionType:
        """Return the Arrow type of the stored pairs."""
        return self._arrow_type()  # pyright: ignore[reportCallIssue]  # Generated class takes no arguments.

    def get_polars_extension_type(self):
        """Return the Polars type of the stored pairs."""
        return self._polars_type()  # pyright: ignore[reportCallIssue]  # Generated class takes no arguments.

    def python_to_storage(self, value: OrderedSamples, converter: Any) -> Any:
        """Store the entries in their original order."""
        return value.entries

    def storage_to_python(self, storage_value: Any, converter: Any) -> OrderedSamples:
        """Reconstruct the ordered entries."""
        return OrderedSamples(storage_value)


@dataclass
class SampleGroup:
    events: list[OrderedSamples]


@pytest.fixture(scope="module")
def ordered_samples_type() -> None:
    """Register an opaque logical type in the converter used to read data rows."""
    converter = get_default_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_logical_type(LogicalOrderedSamples())


@pytest.mark.usefixtures("ordered_samples_type")
@pytest.mark.parametrize(
    ("annotation", "wrap"),
    [
        (list[OrderedSamples], lambda samples: [samples]),
        (list[list[OrderedSamples]], lambda samples: [[samples]]),
        (SampleGroup, lambda samples: SampleGroup([samples])),
    ],
    ids=["list", "nested", "field"],
)
def test_native_containers_respect_opaque_element_types(
    annotation: Any, wrap: Any
) -> None:
    events = wrap(OrderedSamples(_entries("sensor", "sensor")))
    source = DictSource(
        [{"a": "batch", "d": events}],
        tag_columns=["a"],
        tag_only_columns=True,
        data_schema={"a": str, "d": annotation},
    )
    assert next(source.iter_data())[1].as_dict()["d"] == events


@dataclass(frozen=True)
class DictAtKey:
    key: dict[str, int] = field(hash=False)
    value: int


@dataclass(frozen=True)
class DictAtValue:
    key: int
    value: dict[str, int] = field(hash=False)


@dataclass(frozen=True)
class DictAtOtherField:
    identifier: int
    readings: dict[str, int] = field(hash=False)


@pytest.mark.parametrize(
    ("record_type", "dict_field", "scalar_field"),
    [
        (DictAtKey, "key", "value"),
        (DictAtValue, "value", "key"),
        (DictAtOtherField, "readings", "identifier"),
    ],
)
@pytest.mark.parametrize(
    ("wrap_type", "wrap_storage"),
    [
        (lambda record_type: record_type, lambda record: record),
        (lambda record_type: list[record_type], lambda record: [record]),
        (lambda record_type: set[record_type], lambda record: [record]),
        (lambda record_type: list[list[record_type]], lambda record: [[record]]),
    ],
    ids=["direct", "list", "set", "nested"],
)
def test_a_source_refuses_repeated_dict_keys_inside_user_class_fields(
    record_type: type,
    dict_field: str,
    scalar_field: str,
    wrap_type: Any,
    wrap_storage: Any,
) -> None:
    converter = get_default_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    annotation = wrap_type(record_type)
    converter.register_python_class(annotation)
    arrow_type = converter.python_type_to_arrow_type(annotation)
    assert isinstance(arrow_type, pa.ExtensionType)
    cell = wrap_storage({dict_field: _entries("sensor", "sensor"), scalar_field: 1})
    column = pa.ExtensionArray.from_storage(
        arrow_type, pa.array([cell], type=arrow_type.storage_type)
    )
    table = pa.table({"a": ["batch"], "b": [1], "d": column})
    table.validate(full=True)
    with pytest.raises(RepeatedDictKeyError) as info:
        _source(table)
    _refused(info, "d", "sensor")


def test_a_forwarding_converter_refuses_repeats_inside_a_logical_type() -> None:
    context = get_default_context()
    assert isinstance(context.type_converter, UniversalTypeConverter)
    converter = ForwardingConverter(context.type_converter)
    context.type_converter.register_python_class(DictAtOtherField)
    arrow_type = context.type_converter.python_type_to_arrow_type(DictAtOtherField)
    assert isinstance(arrow_type, pa.ExtensionType)
    column = pa.ExtensionArray.from_storage(
        arrow_type,
        pa.array(
            [{"identifier": 1, "readings": _entries("sensor", "sensor")}],
            type=arrow_type.storage_type,
        ),
    )
    with pytest.raises(RepeatedDictKeyError) as info:
        ArrowTableSource(
            pa.table({"d": column}),
            data_context=replace(context, type_converter=converter),
        )
    _refused(info, "d", "sensor")


def test_a_repeat_must_be_inside_one_cell() -> None:
    """The same key in two cells, and in two dicts of one list cell, is no repeat."""
    _source(_table([_entries("a"), _entries("a"), _entries("a")]))
    cells = [[_entries("a"), _entries("a")], [_entries("a", "b")], []]
    _source(_table(cells, dict_type=pa.large_list(DICT)))


def test_a_sliced_and_chunked_column_is_scanned_as_it_is() -> None:
    """Rows outside a slice do not count; a repeat in a later chunk does."""
    whole = _table(
        [_entries("a", "a"), _entries("p"), _entries("q"), _entries("r")][1:]
    )
    _source(whole)
    padded = pa.table(
        {
            "a": pa.array(["w", "x", "y", "z"], pa.large_string()),
            "b": pa.array([0, 1, 2, 3], pa.int64()),
            "v": pa.array([0.5, 1.5, 2.5, 3.5]),
            "d": pa.array(
                [_entries("a", "a"), _entries("p"), _entries("q"), _entries("r")], DICT
            ),
        }
    )
    ArrowTableSource(padded.slice(1), tag_columns=["a", "b"], tag_only_columns=True)
    chunked = pa.concat_tables(
        [padded.slice(1, 2), padded.slice(0, 1).set_column(1, "b", pa.array([9]))]
    )
    with pytest.raises(RepeatedDictKeyError) as info:
        ArrowTableSource(chunked, tag_columns=["a", "b"], tag_only_columns=True)
    _refused(info, "d", "a")


# ── which keys are repeated: what a Python dict would lose ──────────────────


def _keyed(key_type: pa.DataType, cells: list[list[Any]]) -> pa.Array[Any]:
    arrow_type = pa.large_list(pa.struct([("key", key_type), ("value", pa.int64())]))
    return pa.array([_entries(*cell) for cell in cells], arrow_type)


def test_a_repeated_null_key_is_a_repeated_key() -> None:
    with pytest.raises(RepeatedDictKeyError) as info:
        _source(_table(_keyed(pa.large_string(), [["p"], [None, "a", None], []])))
    _refused(info, "d", None)


def test_one_null_key_is_kept_as_before() -> None:
    source = _source(_table(_keyed(pa.large_string(), [["p"], [None, "a"], []])))
    rows = [data.as_dict()["d"] for _, data in source.iter_data()]
    assert rows == [{"p": 0}, {None: 0, "a": 1}, {}]


def test_positive_and_negative_zero_are_one_key() -> None:
    with pytest.raises(RepeatedDictKeyError) as info:
        _source(_table(_keyed(pa.float64(), [[1.0], [0.0, 2.0, -0.0], []])))
    # The key named is the one that repeats an earlier key of its cell.
    _refused(info, "d", -0.0)


@pytest.mark.parametrize("float_type", [pa.float64(), pa.float32(), pa.float16()])
def test_two_nan_keys_are_two_keys(float_type: pa.DataType) -> None:
    """A Python dict keeps both, so nothing is lost and nothing is refused."""
    nan = float("nan")
    source = _source(_table(_keyed(float_type, [[1.0], [nan, 2.0, nan], []])))
    read = [data.as_dict()["d"] for _, data in source.iter_data()][1]
    assert len(read) == 3
    assert sorted(read.values()) == [0, 1, 2]
    assert sum(math.isnan(key) for key in read) == 2


TUPLE = pa.struct([("f0", pa.float64()), ("f1", pa.large_string())])


def test_a_tuple_key_is_compared_field_by_field() -> None:
    def cell(*keys: tuple[float, str | None]) -> list[dict[str, Any]]:
        return [{"f0": f0, "f1": f1} for f0, f1 in keys]

    with pytest.raises(RepeatedDictKeyError) as info:
        _source(
            _table(_keyed(TUPLE, [[], cell((0.0, "a"), (1.0, "a"), (-0.0, "a")), []]))
        )
    _refused(info, "d", (-0.0, "a"))
    with pytest.raises(RepeatedDictKeyError) as info:
        _source(_table(_keyed(TUPLE, [[], cell((1.0, None), (1.0, None)), []])))
    _refused(info, "d", (1.0, None))
    # A NaN anywhere in a key makes it a key of its own, as in Python.
    nan = float("nan")
    source = _source(
        _table(_keyed(TUPLE, [[], cell((nan, "a"), (nan, "a"), (1.0, "b")), []]))
    )
    assert len([data.as_dict()["d"] for _, data in source.iter_data()][1]) == 3


def test_a_source_refuses_a_repeated_key_in_a_dict_inside_a_tuple_key() -> None:
    key_type = pa.struct([("f0", pa.int64()), ("f1", DICT)])
    nested_keys = [{"f0": 1, "f1": _entries("dup", "dup")}]
    table = _table(_keyed(key_type, [[], nested_keys, []]))
    with pytest.raises(RepeatedDictKeyError) as info:
        _source(table)
    _refused(info, "d", "dup")

    distinct_keys = [{"f0": 1, "f1": _entries("p", "q")}]
    table = _table(_keyed(key_type, [[], distinct_keys, []]))
    assert _source(table).as_table()["d"].to_pylist() == [
        [],
        _entries(*distinct_keys),
        [],
    ]
    with pytest.raises(TypeError, match="unhashable"):
        _ = [data.as_dict() for _, data in _source(table).iter_data()]


def test_a_key_type_polars_has_no_rule_for_is_compared_in_python() -> None:
    """About the scan itself: no source holds such a key today (the Arrow hasher
    refuses an interval), so the scan is called directly."""
    converter = get_default_context().type_converter
    interval = pa.month_day_nano_interval()
    one = pa.scalar((1, 2, 3), interval).as_py()
    two = pa.scalar((1, 2, 4), interval).as_py()
    repeated = pa.chunked_array([_keyed(interval, [[one], [one, two, one], []])])
    assert dict_keys.holds_dict_type(repeated.type, converter)
    with pytest.raises(RepeatedDictKeyError) as info:
        dict_keys.refuse_repeated_dict_keys(repeated, converter)
    assert info.value.key == one
    assert info.value.column is None
    dict_keys.refuse_repeated_dict_keys(
        pa.chunked_array([_keyed(interval, [[one], [one, two], [one]])]), converter
    )


# ── other source kinds ──────────────────────────────────────────────────────


def test_a_delta_table_source_refuses_a_repeated_key(tmp_path: Any) -> None:
    table = pa.table(
        {
            "a": pa.array(["x", "y"], pa.large_string()),
            "b": pa.array([1, 2], pa.int64()),
            "v": pa.array([1.5, 2.5]),
            "d": pa.array([_entries("p", "q"), _entries("b", "a", "a")], DICT),
        }
    )
    path = str(tmp_path / "repeated")
    write_deltalake(path, table)
    with pytest.raises(RepeatedDictKeyError) as info:
        DeltaTableSource(
            delta_table_path=path, tag_columns=["a", "b"], tag_only_columns=True
        )
    _refused(info, "d", "a")


class _Batches:
    """Fetches a good batch, then one whose dict column repeats a key."""

    def identity(self) -> str:
        return "itl907-batches"

    def to_config(self) -> None:
        return None

    @classmethod
    def from_config(cls, config: Any) -> _Batches:
        return cls()

    def schema(self) -> pa.Schema:
        return pa.schema(
            [
                pa.field("a", pa.large_string()),
                pa.field("b", pa.int64()),
                pa.field("v", pa.float64()),
                pa.field("d", DICT),
            ]
        )

    async def poll(self, cursor: Cursor[int] | None = None) -> bool:
        return cursor is None or cursor.value < 2

    async def fetch(self, cursor: Cursor[int] | None = None) -> tuple[Cursor[int], Any]:
        batch = 1 if cursor is None else cursor.value + 1
        cell = _entries("p", "q") if batch == 1 else _entries("a", "b", "a")
        table = pa.Table.from_pylist(
            [{"a": f"x{batch}", "b": batch, "v": 1.5, "d": cell}], schema=self.schema()
        )
        return Cursor(value=batch), table

    async def close(self) -> None:
        return None


def test_a_polling_source_refuses_a_repeated_key_in_a_later_batch() -> None:
    source = PollingSource(
        _Batches(),
        tag_columns=["a", "b"],
        record_id_columns="a",
        polling_config=PollingConfig(duration=0.01),
    )
    first = source.as_table()
    assert first.column("d").to_pylist() == [_entries("p", "q")]
    with pytest.raises(RepeatedDictKeyError) as info:
        source.as_table()
    _refused(info, "d", "a")


# ── the cost: only dict-typed columns are scanned ───────────────────────────


def test_only_columns_holding_a_dict_type_are_scanned(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scanned: list[pa.DataType] = []
    scan = dict_keys.refuse_repeated_dict_keys

    def counted(column: Any, converter: Any) -> None:
        scanned.append(column.type)
        scan(column, converter)

    monkeypatch.setattr(dict_keys, "refuse_repeated_dict_keys", counted)
    plain = pa.table(
        {
            "a": pa.array(["x", "y"], pa.large_string()),
            "b": pa.array([1, 2], pa.int64()),
            "v": pa.array([[1, 2], [3]], pa.large_list(pa.int64())),
            "w": pa.array([{"key": "k", "n": 1}] * 2),
            "pairs": pa.array(
                [[{"name": "k", "value": 1}]] * 2,
                pa.large_list(
                    pa.struct([("name", pa.string()), ("value", pa.int64())])
                ),
            ),
        }
    )
    ArrowTableSource(plain, tag_columns=["a", "b"], tag_only_columns=True)
    assert scanned == []
    _source(_table(GOOD))
    assert scanned == [DICT, DICT]


# ── at the read: no source in the way ───────────────────────────────────────


def _stream(table: pa.Table, role: str = "data") -> ArrowTableStream:
    if role == "data":
        return ArrowTableStream(table, tag_columns=["b", "a"])
    return ArrowTableStream(
        table,
        tag_columns=["b", "d", "a"],
        data_tags=("d",) if role == "data-tag" else (),
    )


@pytest.mark.parametrize("layout", sorted(LAYOUTS))
@pytest.mark.parametrize("where", sorted(REPEATS))
@pytest.mark.parametrize("role", ["tag", "data-tag", "data"])
def test_a_raw_stream_keeps_the_stored_value_and_refuses_it_as_a_dict(
    role: str, where: str, layout: str
) -> None:
    stream = _stream(_table(REPEATS[where], layout=layout), role)
    # No value scan when a stream is built: the stored value is what was given.
    assert stream.as_table().column("d").to_pylist() == REPEATS[where]
    rows = list(stream.iter_data())
    for index, (tag, data) in enumerate(rows):
        holder = tag if role != "data" else data
        if index != 1:
            assert isinstance(holder.as_dict()["d"], dict)
            continue
        with pytest.raises(RepeatedDictKeyError) as info:
            holder.as_dict()
        _refused(info, "d", "a")


@pytest.mark.parametrize("kind", sorted(NESTED))
def test_the_read_refuses_a_repeated_key_at_every_depth(kind: str) -> None:
    arrow_type, cells, key = NESTED[kind]
    rows = list(_stream(_table(cells, dict_type=arrow_type)).iter_data())
    with pytest.raises(RepeatedDictKeyError) as info:
        rows[1][1].as_dict()
    _refused(info, "d", key)


def test_the_read_follows_what_a_python_dict_would_lose() -> None:
    nan = float("nan")

    def second(array: pa.Array[Any]) -> Any:
        return list(_stream(_table(array)).iter_data())[1][1]

    with pytest.raises(RepeatedDictKeyError) as info:
        second(_keyed(pa.large_string(), [["p"], [None, "a", None], []])).as_dict()
    _refused(info, "d", None)
    with pytest.raises(RepeatedDictKeyError) as info:
        second(_keyed(pa.float64(), [[1.0], [0.0, 2.0, -0.0], []])).as_dict()
    _refused(info, "d", -0.0)
    assert (
        len(second(_keyed(pa.float64(), [[1.0], [nan, nan], []])).as_dict()["d"]) == 2
    )
    assert second(_keyed(pa.large_string(), [["p"], [None, "a"], []])).as_dict()[
        "d"
    ] == {
        None: 0,
        "a": 1,
    }


@function_pod(output_keys="size")
def _size(d: dict[str, int]) -> int:
    return len(d)


def _pod_input(where: str) -> ArrowTableStream:
    table = _table(REPEATS[where]).select(["a", "b", "d"])
    # The function takes ``dict[str, int]``, not ``dict[str, int] | None``.
    table = table.cast(
        table.schema.set(2, table.schema.field("d").with_nullable(False))
    )
    return ArrowTableStream(table, tag_columns=["b", "a"])


@pytest.mark.parametrize("where", sorted(REPEATS))
def test_a_function_pod_reading_the_dict_raises_on_the_sync_path(where: str) -> None:
    with pytest.raises(RepeatedDictKeyError) as info:
        _size.pod(_pod_input(where)).as_table()
    _refused(info, "d", "a")


@pytest.mark.parametrize("where", sorted(REPEATS))
def test_a_function_pod_reading_the_dict_raises_on_the_async_path(where: str) -> None:
    async def run() -> None:
        stream = _pod_input(where)
        inputs: Channel[Any] = Channel(buffer_size=16)
        output: Channel[Any] = Channel(buffer_size=16)
        for row in stream.iter_data():
            await inputs.writer.send(row)
        await inputs.writer.close()
        await _size.pod.async_execute(
            [inputs.reader], output.writer, error_policy="fail_fast"
        )

    # The pod's task group reports the row's error in a group.
    with pytest.raises(ExceptionGroup) as group:
        asyncio.run(run())
    (error,) = group.value.exceptions
    assert isinstance(error, RepeatedDictKeyError)
    assert (error.column, error.key) == ("d", "a")


# ── every source kind passes the door (independent review of PR 626) ────────


def _one_row(keys: list[Any]) -> pa.Table:
    """One row whose dict column ``d`` holds ``keys``; tags ``a`` and ``b``."""
    return pa.table(
        {
            "a": pa.array(["x"], pa.large_string()),
            "b": pa.array([1], pa.int64()),
            "d": pa.array([_entries(*keys)], DICT),
            "v": pa.array([2], pa.int64()),
        }
    )


def test_a_cached_source_refuses_a_stored_row_with_a_repeated_key() -> None:
    """A cache table can hold a row written before the check existed."""
    database = InMemoryArrowDatabase()
    source = ArrowTableSource(
        _one_row(["good"]), tag_columns=["a", "b"], tag_only_columns=True
    )
    cache = CachedSource(source, database)
    assert cache.as_table().num_rows == 1
    key = cache.HASH_COLUMN_NAME
    stored = database.get_all_records(cache.cache_path, record_id_column=key)
    assert stored is not None
    # Give the malformed row its own position so it violates only the dict rule.
    record_id = next(
        name for name in stored.column_names if name.startswith("_tag_record_id::")
    )
    legacy = (
        stored.set_column(
            stored.schema.get_field_index("d"),
            stored.schema.field("d"),
            _one_row(["dup", "other", "dup"])["d"],
        )
        .set_column(
            stored.schema.get_field_index(key),
            stored.schema.field(key),
            pa.array([b"legacy-row"], stored.schema.field(key).type),
        )
        .set_column(
            stored.schema.get_field_index(record_id),
            stored.schema.field(record_id),
            pa.array(["row_1"], stored.schema.field(record_id).type),
        )
    )
    database.add_records(cache.cache_path, legacy, record_id_column=key, flush=True)
    with pytest.raises(RepeatedDictKeyError) as info:
        CachedSource(source, database).as_table()
    _refused(info, "d", "dup")


def _operator_input(keys: list[str]) -> ArrowTableStream:
    """Give raw dict contents the lineage required by the derived-source read."""
    table = add_system_tag_columns(
        _one_row(keys), "fixture", "dict_v1:fixture", ["row_0"]
    )
    return ArrowTableStream._from_derived_table(  # pyright: ignore[reportPrivateUsage]  # synthetic stored lineage
        table, tag_columns=["a", "b"]
    )


def test_a_plain_derived_source_refuses_a_stored_row_with_a_repeated_key() -> None:
    stream = _operator_input(["dup", "dup"])
    tables: dict[str, pa.Table] = {}
    database = InMemoryArrowDatabase(_shared_tables=tables)
    node = OperatorJobNode(
        operator=SelectDataColumns(["d"]),
        input_streams=[stream],
        pipeline_database=database,
        cache_mode=CacheMode.LOG,
    )
    node.run()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", ProvisionalHashWarning)
        derived = node.stored_source(source_id="stored")
    with pytest.raises(RepeatedDictKeyError) as info:
        derived.as_table()
    _refused(info, "d", "dup")
    with pytest.raises(RepeatedDictKeyError):
        list(derived.iter_data())

    # Repair the stored fixture in place so the same source can retry the read.
    ((key, stored),) = tables.items()
    tables[key] = stored.set_column(
        stored.schema.get_field_index("d"),
        stored.schema.field("d"),
        _one_row(["ok"])["d"],
    )
    assert derived.as_table()["d"].to_pylist() == [_entries("ok")]


def test_a_plain_derived_source_validates_held_rows_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stream = _operator_input(["ok"])
    node = OperatorJobNode(
        operator=SelectDataColumns(["d"]),
        input_streams=[stream],
        pipeline_database=InMemoryArrowDatabase(),
        cache_mode=CacheMode.LOG,
    )
    node.run()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", ProvisionalHashWarning)
        derived = node.stored_source(source_id="stored")

    sizes: list[int] = []
    scan = dict_keys.refuse_repeated_dict_keys

    def count_scan(column: pa.ChunkedArray[Any], converter: Any) -> None:
        sizes.append(len(column))
        scan(column, converter)

    monkeypatch.setattr(dict_keys, "refuse_repeated_dict_keys", count_scan)
    assert derived.as_table()["d"].to_pylist() == [_entries("ok")]
    assert derived.head(1).table["d"].to_pylist() == [_entries("ok")]
    assert derived.as_table()["d"].to_pylist() == [_entries("ok")]
    assert sizes == [1]


@pytest.mark.parametrize("cached", [False, True], ids=["direct", "fresh-cache"])
def test_a_spiraldb_source_refuses_a_batch_with_a_repeated_key(
    tmp_path: Any, cached: bool
) -> None:
    with fake_spiral_sdk.install(tmp_path):
        project = fake_spiral_sdk.ExternalProject("itl907")
        project.create_table(
            "default.items", key_schema=pa.schema([("b", pa.int64())])
        ).write(_one_row(["dup", "dup"]))
        with pytest.warns(UnrecordedTableSchemaWarning):
            spiral = SpiralDBTableSource(
                "itl907", "items", tag_columns=["a", "b"], tag_only_columns=True
            )
        source = CachedSource(spiral, InMemoryArrowDatabase()) if cached else spiral
        with pytest.raises(RepeatedDictKeyError) as info:
            source.as_table()
        _refused(info, "d", "dup")
        with pytest.raises(RepeatedDictKeyError):
            list(source.iter_data())


# ── the door agrees with the read, key type by key type ─────────────────────


NEW_YORK = pa.timestamp("s", "America/New_York")
AGREEMENT: dict[str, tuple[pa.DataType, list[Any], bool]] = {
    # key type, the keys of one cell, whether the Python dict loses an entry.
    "date64_one_day": (pa.date64(), [0, 1], True),
    "date64_two_days": (pa.date64(), [0, 86_400_000], False),
    "date32": (pa.date32(), [0, 1], False),
    "time64_ns_one_microsecond": (pa.time64("ns"), [1, 2], True),
    "time64_ns_two_microseconds": (pa.time64("ns"), [1000, 2000], False),
    "time64_us": (pa.time64("us"), [1, 2], False),
    "time32_ms_repeat": (pa.time32("ms"), [5, 5], True),
    "timestamp_ms": (pa.timestamp("ms"), [1, 2], False),
    "timestamp_us_utc_repeat": (pa.timestamp("us", "UTC"), [7, 7], True),
    "timestamp_ns": (pa.timestamp("ns"), [1, 2], False),
    "duration_ns": (pa.duration("ns"), [1, 2], False),
    "duration_us_repeat": (pa.duration("us"), [3, 3], True),
    "empty_tuple_two_nulls": (pa.list_(pa.int64(), 0), [None, None], True),
    "empty_tuple_null_and_empty": (pa.list_(pa.int64(), 0), [None, []], True),
    "tuple_of_one": (pa.list_(pa.int64(), 1), [[1], [2]], False),
    "tuple_of_zeros": (pa.list_(pa.float64(), 1), [[0.0], [-0.0]], True),
    "decimal128": (pa.decimal128(9, 3), [Decimal("1.5"), Decimal("2.5")], False),
    "decimal128_repeat": (pa.decimal128(9, 3), [Decimal("1.5"), Decimal("1.5")], True),
    "decimal256": (pa.decimal256(60, 3), [Decimal("1.5"), Decimal("2.5")], False),
    "decimal256_repeat": (pa.decimal256(60, 3), [Decimal("1.5")] * 2, True),
    "decimal128_negative_scale_repeat": (
        pa.decimal128(9, -3),
        [Decimal("1000"), Decimal("1000")],
        True,
    ),
    "decimal32": (pa.decimal32(9, 3), [Decimal("1.5"), Decimal("1.5")], True),
    "binary_repeat": (pa.large_binary(), [b"a", b"a"], True),
    "strings_of_two_forms": (pa.large_string(), ["é", "é"], False),
    "zoned_one_wall_clock_time": (NEW_YORK, [1793511000, 1793514600], False),
    "zoned_repeat": (NEW_YORK, [1793511000, 1793511000], True),
}


@pytest.mark.parametrize("case", sorted(AGREEMENT))
def test_the_door_refuses_exactly_what_the_read_would_lose(case: str) -> None:
    key_type, keys, loses = AGREEMENT[case]
    table = _table(_keyed(key_type, [keys[:1], keys, []]))
    data = list(_stream(table).iter_data())[1][1]
    if loses:
        with pytest.raises(RepeatedDictKeyError) as read:
            data.as_dict()
        with pytest.raises(RepeatedDictKeyError) as source:
            _source(table)
        _refused(source, "d", read.value.key)
    else:
        read_dict = data.as_dict()["d"]
        assert isinstance(read_dict, dict)
        assert len(read_dict) == 2
        assert [d.as_dict()["d"] for _, d in _source(table).iter_data()][1] == read_dict


@pytest.mark.parametrize(
    ("key_type", "keys", "expected_keys"),
    [
        (pa.int64(), [-1, 2], [-1, 2]),
        (pa.large_string(), ["é", "é"], ["é", "é"]),
        (pa.large_binary(), [b"a", b"b"], [b"a", b"b"]),
        (pa.date32(), [0, 1], [date(1970, 1, 1), date(1970, 1, 2)]),
        (pa.date64(), [0, 86_400_000], [date(1970, 1, 1), date(1970, 1, 2)]),
        (
            pa.timestamp("us"),
            [1, 2],
            [datetime(1970, 1, 1) + timedelta(microseconds=n) for n in (1, 2)],
        ),
        *[
            (
                decimal_type(6, scale),
                [Decimal("10"), Decimal("20")],
                [Decimal("10"), Decimal("20")],
            )
            for decimal_type in (
                pa.decimal32,
                pa.decimal64,
                pa.decimal128,
                pa.decimal256,
            )
            for scale in (-1, 0, 1)
        ],
    ],
)
def test_distinct_keys_keep_their_values_from_main(
    key_type: pa.DataType, keys: list[Any], expected_keys: list[Any]
) -> None:
    table = _table(_keyed(key_type, [[], keys, []]))
    source = _source(table)
    assert source.as_table()["d"].equals(table["d"])
    assert list(source.iter_data())[1][1].as_dict()["d"] == dict(
        zip(expected_keys, (0, 1), strict=True)
    )


def test_a_cell_the_read_fails_on_for_another_reason_is_no_repeat() -> None:
    """Two null tuple keys: the read raises ``TypeError`` on the first, so no entry is
    lost and the door does not call it a repeat."""
    table = _table(_keyed(TUPLE, [[], [None, None], []]))
    source = _source(table)
    rows = list(source.iter_data())
    with pytest.raises(TypeError):
        rows[1][1].as_dict()
    # A list is in no dict at all.
    lists = _table(_keyed(pa.large_list(pa.int64()), [[], [[1], [1]], []]))
    with pytest.raises(TypeError):
        list(_source(lists).iter_data())[1][1].as_dict()


# ── Python values can store a repeated key too ──────────────────────────────


def test_python_keys_that_store_as_one_key_are_refused() -> None:
    """Distinct Python float keys can narrow to the same float32 in storage."""
    rows = [{"a": "x", "b": 1, "d": {1.0: 10, 1.0 + 2**-26: 20}}]
    schema = pa.schema(
        [
            ("a", pa.large_string()),
            ("b", pa.int64()),
            (
                "d",
                pa.large_list(
                    pa.struct([("key", pa.float32()), ("value", pa.int64())])
                ),
            ),
        ]
    )
    with pytest.raises(RepeatedDictKeyError) as info:
        DictSource(rows, tag_columns=["a", "b"], data_schema=schema)
    _refused(info, "d", 1.0)
