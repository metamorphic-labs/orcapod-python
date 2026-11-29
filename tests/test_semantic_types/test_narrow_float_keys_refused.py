"""No dict key and no set element is declared ``float32`` or ``float16`` (ITL-1591).

Developer decisions D16 and D25, November 28, 2026. A Python float stored under a
``float32`` or ``float16`` type is narrowed, and two distinct values can narrow to one
(``1e-50`` and ``2e-50`` both become ``0.0``): a dict stored two ``0.0`` keys and a set two
``0.0`` elements, so the container read back had lost an entry. A declared type whose
dict key or set element is ``float32`` or ``float16`` is therefore refused where it is
declared, in a Python schema or annotation and in an Arrow schema or table alike, at any
nesting depth, by a check of types that reads no value. The rule is
``semantic_types/narrow_float_keys.py``; the dict shape is the type converter's one
definition (``nested_storage.dict_entry_fields``), and an Arrow ``map`` is a dict too.

A ``float32`` or ``float16`` plain column, list element, struct field or dict VALUE is
accepted, and so is a ``float64`` key or element.
"""

from __future__ import annotations

import dataclasses
import json
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal, cast, final

import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa
import pytest
from typing_extensions import override

from orcapod import contexts, dataclass as structural_dataclass, function_pod
from orcapod.core.datagrams import Data, Datagram, Tag
from orcapod.core.operators import Index
from orcapod.core.sources import (
    ArrowTableSource,
    DataFrameSource,
    DeltaTableSource,
    DictSource,
    ListSource,
)
from orcapod.core.streams.arrow_table_stream import ArrowTableStream
from orcapod.errors import InputValidationError
from orcapod.logical_types.base_logical_type import BaseLogicalType
from orcapod.logical_types.list_logical_type_factory import ListLogicalType
from orcapod.logical_types.protocols import LogicalTypeProtocol, TypeConverterProtocol
from orcapod.logical_types.registry import (
    make_arrow_extension_type,
    make_polars_extension_type,
)
from orcapod.semantic_types.narrow_float_keys import (
    NARROW_FLOAT_KEYS_NOT_SUPPORTED,
    NarrowFloatKeyError,
    converting_existing_types,
    narrow_float_keys,
    require_schema_without_narrow_float_keys,
)
from orcapod.semantic_types.nested_storage import dict_entry_fields
from orcapod.semantic_types.universal_converter import UniversalTypeConverter

NOT_SUPPORTED = NARROW_FLOAT_KEYS_NOT_SUPPORTED


def _converter() -> Any:
    return contexts.resolve_context(None).type_converter


def _dict_of(key: pa.DataType, value: pa.DataType = pa.int64()) -> pa.DataType:
    """The converter's stored form of ``dict[key, value]``."""
    return pa.large_list(pa.struct([("key", key), ("value", value)]))


def _make_logical_type(
    name: str,
    element_class: type,
    storage_type: pa.DataType,
    encode: Callable[[Any], Any],
    decode: Callable[[Any], Any],
) -> LogicalTypeProtocol:
    """Build a custom logical type using the given storage conversions."""
    arrow_extension = cast(
        "Callable[[], pa.ExtensionType]", make_arrow_extension_type(name, storage_type)
    )()
    polars_extension = cast(
        "Callable[[], pl.BaseExtension]", make_polars_extension_type(name, storage_type)
    )()

    @final
    class LogicalElement(BaseLogicalType):
        logical_type_name = name
        python_type = element_class

        @override
        def get_arrow_extension_type(self) -> pa.ExtensionType:
            return arrow_extension

        def get_polars_extension_type(self) -> pl.BaseExtension:
            return polars_extension

        def python_to_storage(
            self, value: Any, converter: TypeConverterProtocol | None
        ) -> Any:
            return encode(value)

        def storage_to_python(
            self, storage_value: Any, converter: TypeConverterProtocol | None
        ) -> Any:
            return decode(storage_value)

    return LogicalElement()


@pytest.mark.parametrize("width", [pa.float32(), pa.float16()], ids=str)
def test_d38_bare_key_value_struct_lists_are_dicts(width: pa.DataType) -> None:
    from orcapod.core.operators import Batch

    pair_type = pa.struct([("key", width), ("value", pa.int64())])
    pair = {"key": 0.5, "value": 1}
    source = ArrowTableSource(
        pa.table({"id": [1], "pairs": pa.array([pair], type=pair_type)}),
        tag_columns="id",
        tag_only_columns=True,
    )
    result = Batch()(source).as_table()
    assert result["pairs"].type == pa.large_list(pair_type)
    assert result["pairs"].to_pylist() == [[pair]]

    for pairs in (
        pa.array([[pair]], type=pa.list_(pair_type)),
        result["pairs"],
        pa.array([[pair]], type=pa.list_(pair_type, 1)),
    ):
        table = pa.Table.from_arrays([pa.array([1]), pairs], names=["id", "pairs"])
        with pytest.raises(NarrowFloatKeyError, match="column 'pairs'.*dict key type"):
            ArrowTableSource(table, tag_columns="id", tag_only_columns=True)


def test_d38_logical_storage_is_opaque_in_both_arrow_forms() -> None:
    from orcapod.logical_types.canonical_form import storage_form_schema

    @dataclasses.dataclass(frozen=True)
    class Opaque:
        value: object

    pair_type = pa.struct([("key", pa.float32()), ("value", pa.int64())])
    for storage in (pa.large_list(pair_type), pair_type):
        logical = _make_logical_type(
            f"test.narrow_keys.opaque.{storage.id}",
            Opaque,
            storage,
            lambda value: value.value,
            Opaque,
        ).get_arrow_extension_type()
        schema = pa.schema([("v", logical), ("nested", pa.large_list(logical))])
        require_schema_without_narrow_float_keys(schema)
        require_schema_without_narrow_float_keys(storage_form_schema(schema))


@dataclasses.dataclass(frozen=True)
class _StringSet:
    values: set[str]


@dataclasses.dataclass(frozen=True)
class _StringDict:
    values: dict[str, int]


def test_d38_custom_set_and_dict_classes_own_float32_storage() -> None:
    from orcapod.logical_types.canonical_form import storage_form_schema

    converter = contexts.create_registry().get_context("v1").type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_logical_type(
        _make_logical_type(
            "test.narrow_keys.string_set",
            _StringSet,
            pa.large_list(pa.float32()),
            lambda value: [float(item) for item in value.values],
            lambda stored: _StringSet({str(item) for item in stored}),
        )
    )
    converter.register_logical_type(
        _make_logical_type(
            "test.narrow_keys.string_dict",
            _StringDict,
            _dict_of(pa.float32()),
            lambda value: [
                {"key": float(key), "value": item} for key, item in value.values.items()
            ],
            lambda stored: _StringDict(
                {str(row["key"]): row["value"] for row in stored}
            ),
        )
    )
    rows = [{"items": _StringSet({"0.5"}), "pairs": _StringDict({"0.5": 1})}]
    table = converter.python_dicts_to_arrow_table(
        rows, python_schema={"items": _StringSet, "pairs": _StringDict}
    )
    require_schema_without_narrow_float_keys(table.schema)
    require_schema_without_narrow_float_keys(storage_form_schema(table.schema))
    assert converter.arrow_table_to_python_dicts(table) == rows


@pytest.mark.parametrize(
    ("numpy_type", "arrow_type"),
    [(np.float32, pa.float32()), (np.float16, pa.float16())],
)
def test_d38_python_and_map_declarations_are_refused_and_saved_schemas_load(
    numpy_type: Any, arrow_type: pa.DataType
) -> None:
    from orcapod.pipeline.serialization import (
        arrow_type_texts,
        deserialize_arrow_schema,
    )

    for declaration in (list[dict[numpy_type, int]], list[set[numpy_type]]):
        with pytest.raises(NarrowFloatKeyError):
            Data({"v": []}, python_schema={"v": declaration})

    schema = pa.schema([("v", pa.list_(pa.map_(arrow_type, pa.int64())))])
    with pytest.raises(NarrowFloatKeyError, match="dict key type"):
        require_schema_without_narrow_float_keys(schema)

    saved = pa.schema([("v", _dict_of(arrow_type)), ("s", _live_set(arrow_type))])
    columns = arrow_type_texts(saved)
    restored = deserialize_arrow_schema({"columns": columns, "nullable": ["v", "s"]})
    assert arrow_type_texts(restored) == columns


@dataclasses.dataclass(frozen=True)
class _Measurement:
    magnitude: float


def _logical_measurement(name: str, storage_type: pa.DataType) -> LogicalTypeProtocol:
    """Represent a measurement by its magnitude in Arrow."""
    return _make_logical_type(
        name, _Measurement, storage_type, lambda value: value.magnitude, _Measurement
    )


@pytest.mark.parametrize("entry_point", ["convert", "register", "pod"])
def test_registered_float64_storage_set_declaration(entry_point: str) -> None:
    """Python declarations accept registered elements with float64 storage."""
    context = contexts.create_registry().get_context("v1")
    converter = context.type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_logical_type(
        _logical_measurement(f"test.wide_set.measurement.{entry_point}", pa.float64())
    )

    def declare(annotation: type) -> object:
        if entry_point == "convert":
            return converter.python_type_to_arrow_type(annotation)
        if entry_point == "register":
            return converter.register_python_class(annotation)

        def produce(x: int) -> set[_Measurement]:
            raise AssertionError("never called")

        produce.__annotations__["return"] = annotation
        return function_pod(output_keys="v", data_context=context)(produce)

    assert declare(list[_Measurement]) is not None
    assert declare(set[_Measurement]) is not None


def test_set_of_logical_sequences_preserves_repeated_coordinates() -> None:
    """A logical sequence represented by key/value structs can appear in a set."""

    @dataclasses.dataclass(frozen=True)
    class Frames:
        events: tuple[tuple[float, int], ...]

    converter = contexts.create_registry().get_context("v1").type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_logical_type(
        _make_logical_type(
            "test.narrow_set.frames",
            Frames,
            _dict_of(pa.float32()),
            lambda frames: [
                {"key": key, "value": value} for key, value in frames.events
            ],
            lambda rows: Frames(tuple((row["key"], row["value"]) for row in rows)),
        )
    )
    rows = [{"v": {Frames(((0.5, 1), (0.5, 2)))}}]
    table = converter.python_dicts_to_arrow_table(rows, {"v": set[Frames]})
    assert converter.arrow_table_to_python_dicts(table) == rows


@dataclasses.dataclass(frozen=True)
class _Frames:
    events: tuple[tuple[float, int], ...]


@dataclasses.dataclass(frozen=True)
class _FrameBox:
    frames: _Frames
    sequence: list[_Frames]


@dataclasses.dataclass(frozen=True)
class _Pair:
    key: np.float32
    value: int


@structural_dataclass(name="NarrowFloatKeyPair")
class _StructuralPair:
    key: np.float32
    value: int


@dataclasses.dataclass
class _LegacyDictField:
    entries: list[dict[np.float32, int]]


@structural_dataclass(name="NarrowFloatLegacySetField")
class _LegacySetField:
    entries: list[set[np.float32]]


@pytest.mark.parametrize(
    ("annotation", "description"),
    [
        (list[_LegacyDictField], "dict key type float"),
        (list[_LegacySetField], "set element type float"),
    ],
)
def test_explicit_arrow_checks_declared_fields_of_user_classes(
    annotation: Any, description: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from orcapod.logical_types.canonical_form import storage_form_schema
    from orcapod.semantic_types import universal_converter

    converter = contexts.create_registry().get_context("v1").type_converter
    assert isinstance(converter, UniversalTypeConverter)
    with pytest.raises(NarrowFloatKeyError, match=description):
        converter.register_python_class(annotation)

    def allow_legacy_keys(annotation: object, *, is_set: bool) -> None:
        pass

    with monkeypatch.context() as legacy:
        legacy.setattr(
            universal_converter,
            "require_supported_python_float_key",
            allow_legacy_keys,
        )
        arrow_type = converter.register_python_class(annotation)
    schema = pa.schema([("legacy", arrow_type)])
    for declaration in (schema, storage_form_schema(schema)):
        with pytest.raises(NarrowFloatKeyError, match=description):
            require_schema_without_narrow_float_keys(declaration)


@pytest.mark.parametrize(
    ("value", "is_narrow"),
    [
        pytest.param(np.float32(0.5), True, id="float32"),
        pytest.param(0.5, False, id="float64"),
    ],
)
def test_arrow_user_class_retains_literal_key_width(
    value: np.float32 | float, is_narrow: bool
) -> None:
    from orcapod.logical_types.canonical_form import storage_form_schema

    if is_narrow and not repr(value).startswith("np.float32("):
        pytest.skip("NumPy's legacy repr omits the scalar type from the identity token")

    annotation = Literal[value, None]  # pyright: ignore[reportInvalidTypeForm]
    cls = dataclasses.make_dataclass(
        "LegacyLiteralKey",
        [("entries", dict[annotation, int])],
        namespace={"__module__": __name__},
    )
    converter = contexts.create_registry().get_context("v1").type_converter
    with converting_existing_types():
        table = converter.python_dicts_to_arrow_table(
            [{"k": cls({value: 4})}], python_schema={"k": cls}
        )
    for schema in (table.schema, storage_form_schema(table.schema)):
        if is_narrow:
            with pytest.raises(NarrowFloatKeyError, match="dict key type float"):
                require_schema_without_narrow_float_keys(schema)
        else:
            require_schema_without_narrow_float_keys(schema)


_FRAMES = _Frames(((0.5, 1), (0.5, 2)))
_PAIR_ROWS = [{"key": 0.5, "value": 1}, {"key": 0.5, "value": 2}]


@pytest.fixture(scope="module")
def frames_converter() -> UniversalTypeConverter:
    converter = contexts.resolve_context(None).type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_logical_type(
        _make_logical_type(
            "test.source.frames",
            _Frames,
            _dict_of(pa.float32()),
            lambda frames: [
                {"key": key, "value": value} for key, value in frames.events
            ],
            lambda rows: _Frames(tuple((row["key"], row["value"]) for row in rows)),
        )
    )
    return converter


@pytest.mark.parametrize(
    ("annotation", "value", "storage"),
    [
        pytest.param(_Frames, _FRAMES, _PAIR_ROWS, id="opaque-sequence"),
        pytest.param(list[_Frames], [_FRAMES], [_PAIR_ROWS], id="list"),
        pytest.param(set[_Frames], {_FRAMES}, [_PAIR_ROWS], id="set"),
        pytest.param(
            list[_FrameBox],
            [_FrameBox(_FRAMES, [_FRAMES])],
            [{"frames": _PAIR_ROWS, "sequence": [_PAIR_ROWS]}],
            id="declared-fields-under-list",
        ),
        pytest.param(
            list[_Pair],
            [_Pair(np.float32(0.5), 1), _Pair(np.float32(0.5), 2)],
            _PAIR_ROWS,
            id="declared-pair-fields",
        ),
        pytest.param(
            list[_StructuralPair],
            [_StructuralPair(np.float32(0.5), 1), _StructuralPair(np.float32(0.5), 2)],
            _PAIR_ROWS,
            id="structural-pair-fields",
        ),
    ],
)
@pytest.mark.parametrize("route", ["dict", "arrow", "storage", "dataframe", "pod"])
def test_public_ingestion_preserves_logical_sequences(
    frames_converter: UniversalTypeConverter,
    annotation: Any,
    value: Any,
    storage: Any,
    route: str,
) -> None:
    from orcapod.logical_types.canonical_form import storage_form_schema

    converter = frames_converter
    rows = [{"id": 1, "frames": value}]
    schema = {"id": int, "frames": annotation}
    if route == "pod":

        def produce(x: int) -> Any:
            return value

        produce.__annotations__["return"] = annotation
        pod = function_pod(output_keys="frames")(produce)
        source = pod.pod(ListSource("x", [1]))
    elif route == "dict":
        source = DictSource(
            rows, data_schema=schema, tag_columns="id", tag_only_columns=True
        )
    else:
        table = converter.python_dicts_to_arrow_table(rows, python_schema=schema)
        if route == "storage":
            table = table.cast(storage_form_schema(table.schema))
        source_type = (
            DataFrameSource if route in {"dataframe", "storage"} else ArrowTableSource
        )
        source = source_type(table, tag_columns="id", tag_only_columns=True)
    output = source.as_table()
    assert output["frames"].to_pylist() == [storage]
    if route not in {"dataframe", "storage"}:
        assert converter.arrow_table_to_python_dicts(output)[0]["frames"] == value


@pytest.mark.parametrize("storage_type", [pa.float16(), pa.float32()], ids=str)
def test_index_preserves_empty_logical_set_column(storage_type: pa.DataType) -> None:
    """An out-of-bounds Index retains the native set type in its empty result."""
    context = contexts.create_registry().get_context("v1")
    converter = context.type_converter
    assert isinstance(converter, UniversalTypeConverter)
    logical = _logical_measurement(
        f"test.narrow_set.indexed.{storage_type}", storage_type
    )
    converter.register_logical_type(logical)
    inner = ListLogicalType(logical, is_set=True)
    outer = ListLogicalType(inner)
    converter.register_logical_type(outer)
    set_type = inner.get_arrow_extension_type()
    list_type = outer.get_arrow_extension_type()
    assert (
        converter.get_logical_type_by_arrow_extension_name(set_type.extension_name)
        is None
    )
    values = pa.ExtensionArray.from_storage(
        list_type, pa.array([[[0.5, 0.75]]], type=list_type.storage_type)
    )
    table = pa.Table.from_arrays(
        [pa.array([1]), values],
        schema=pa.schema(
            [
                pa.field("id", pa.int64(), nullable=False),
                pa.field("x", list_type, nullable=False),
            ]
        ),
    )
    stream = ArrowTableStream(table, tag_columns=["id"], data_context=context)

    result = Index("x", 1, fail_on_miss=False).static_process(stream).as_table()
    assert result.num_rows == 0
    result_type = result.schema.field("x").type
    assert isinstance(result_type, pa.ExtensionType)
    assert result_type.extension_name == set_type.extension_name
    assert result_type.storage_type == set_type.storage_type
    assert result_type.__arrow_ext_serialize__() == set_type.__arrow_ext_serialize__()


def test_schema_free_conversion_accepts_inferred_logical_set() -> None:
    """Schema inference can round-trip a set of float32-backed logical elements."""
    converter = contexts.create_registry().get_context("v1").type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_logical_type(
        _logical_measurement("test.narrow_set.inferred", pa.float32())
    )
    rows = [{"v": {_Measurement(0.5)}}]
    table = converter.python_dicts_to_arrow_table(rows)
    assert converter.arrow_table_to_python_dicts(table) == rows


def _set_storage_field(element: pa.DataType) -> pa.Field[Any]:
    """A set in its storage form: the storage type, the identifier in field metadata."""
    live = _live_set(element)
    return pa.field(
        "item",
        live.storage_type,
        metadata={
            "ARROW:extension:name": live.extension_name,
            "ARROW:extension:metadata": live.__arrow_ext_serialize__(),
        },
    )


def _live_set(element: pa.DataType) -> Any:
    """The native ``set[T]`` container of a plain Arrow element, as the library builds it."""
    from orcapod.logical_types.list_logical_type_factory import (
        ArrowElement,
        ListLogicalType,
    )

    return ListLogicalType(
        ArrowElement(float, element), is_set=True
    ).get_arrow_extension_type()


NARROW: list[pa.DataType] = [pa.float32(), pa.float16()]
WIDE_OR_OTHER: list[pa.DataType] = [pa.float64(), pa.int64(), pa.large_string()]

# Every place a dict key can sit in a column's type: (name, builder of the column type
# from the key type).
DICT_PLACES: list[tuple[str, Callable[[pa.DataType], pa.DataType]]] = [
    ("top_level", _dict_of),
    (
        "non_large_list",
        lambda k: pa.list_(pa.struct([("key", k), ("value", pa.int64())])),
    ),
    (
        "value_first",
        lambda k: pa.large_list(pa.struct([("value", pa.int64()), ("key", k)])),
    ),
    ("in_a_list", lambda k: pa.large_list(_dict_of(k))),
    ("in_a_fixed_size_list", lambda k: pa.list_(_dict_of(k), 2)),
    ("as_a_dict_value", lambda k: _dict_of(pa.large_string(), _dict_of(k))),
    ("as_a_dict_key", lambda k: _dict_of(_dict_of(k))),
    ("in_a_struct", lambda k: pa.struct([("a", pa.int64()), ("d", _dict_of(k))])),
    (
        "deep",
        lambda k: pa.large_list(
            pa.struct([("s", pa.struct([("d", _dict_of(pa.int64(), _dict_of(k)))]))])
        ),
    ),
    ("map", lambda k: pa.map_(k, pa.int64())),
    ("map_in_a_list", lambda k: pa.large_list(pa.map_(k, pa.int64()))),
    ("as_a_map_value", lambda k: pa.map_(pa.large_string(), _dict_of(k))),
]

# Every place a set element can sit.
SET_PLACES: list[tuple[str, Callable[[pa.DataType], pa.DataType]]] = [
    ("live_set", _live_set),
    ("storage_form_in_a_list", lambda e: pa.large_list(_set_storage_field(e))),
    (
        "storage_form_in_a_struct",
        lambda e: pa.struct(
            [pa.field("a", pa.int64()), _set_storage_field(e).with_name("s")]
        ),
    ),
]


def _cases(
    places: list[tuple[str, Callable[[pa.DataType], pa.DataType]]],
    parts: list[pa.DataType],
) -> list[Any]:
    return [
        pytest.param(build, part, id=f"{name}-{part}")
        for name, build in places
        for part in parts
    ]


class TestTheRule:
    """A check of types, at every depth."""

    @pytest.mark.parametrize(("build", "key"), _cases(DICT_PLACES, NARROW))
    def test_refuses_a_narrow_float_dict_key_wherever_the_dict_sits(
        self, build: Callable[[pa.DataType], pa.DataType], key: pa.DataType
    ) -> None:
        column_type = build(key)
        assert narrow_float_keys(column_type) == [f"dict key type {key}"]
        with pytest.raises(NarrowFloatKeyError) as raised:
            require_schema_without_narrow_float_keys(
                pa.schema([("id", pa.int64()), ("k", column_type)])
            )
        message = str(raised.value)
        assert message.startswith(NOT_SUPPORTED)
        assert "'k'" in message and "'id'" not in message
        assert f"dict key type {key}" in message
        assert "float64" in message

    @pytest.mark.parametrize(("build", "element"), _cases(SET_PLACES, NARROW))
    def test_refuses_a_narrow_float_set_element_wherever_the_set_sits(
        self, build: Callable[[pa.DataType], pa.DataType], element: pa.DataType
    ) -> None:
        column_type = build(element)
        assert narrow_float_keys(column_type) == [f"set element type {element}"]
        with pytest.raises(NarrowFloatKeyError) as raised:
            require_schema_without_narrow_float_keys(
                pa.schema([("id", pa.int64()), ("s", column_type)])
            )
        message = str(raised.value)
        assert message.startswith(NOT_SUPPORTED)
        assert "'s'" in message and f"set element type {element}" in message

    @pytest.mark.parametrize("element", NARROW, ids=str)
    def test_refuses_a_top_level_set_in_its_storage_form(
        self, element: pa.DataType
    ) -> None:
        field = _set_storage_field(element).with_name("s")
        assert narrow_float_keys(field.type) == []  # a plain list without its metadata
        with pytest.raises(NarrowFloatKeyError, match="set element type"):
            require_schema_without_narrow_float_keys(pa.schema([field]))

    @pytest.mark.parametrize(
        ("build", "part"), _cases(DICT_PLACES + SET_PLACES, WIDE_OR_OTHER)
    )
    def test_accepts_every_other_key_and_element_type(
        self, build: Callable[[pa.DataType], pa.DataType], part: pa.DataType
    ) -> None:
        column_type = build(part)
        assert narrow_float_keys(column_type) == []
        require_schema_without_narrow_float_keys(
            pa.schema([("id", pa.int64()), ("k", column_type)])
        )

    @pytest.mark.parametrize("narrow", NARROW, ids=str)
    def test_a_narrow_float_that_is_no_key_and_no_element_is_accepted(
        self, narrow: pa.DataType
    ) -> None:
        """A plain value, a list element, a struct field and a dict VALUE."""
        require_schema_without_narrow_float_keys(
            pa.schema(
                [
                    ("plain", narrow),
                    ("listed", pa.large_list(narrow)),
                    ("fixed", pa.list_(narrow, 2)),
                    ("field", pa.struct([("key", narrow), ("other", pa.int64())])),
                    ("lone_key", pa.large_list(pa.struct([("key", narrow)]))),
                    ("dict_value", _dict_of(pa.large_string(), narrow)),
                    ("map_value", pa.map_(pa.large_string(), narrow)),
                ]
            )
        )

    def test_names_every_such_column_whatever_the_column_order(self) -> None:
        fields = [
            pa.field("b", _dict_of(pa.float16())),
            pa.field("fine", _dict_of(pa.float64())),
            pa.field("a", pa.map_(pa.float32(), pa.int64())),
            pa.field("c", _live_set(pa.float32())),
            pa.field(
                "both", _dict_of(pa.float32(), pa.large_list(_dict_of(pa.float16())))
            ),
        ]
        messages = []
        for ordered in (fields, fields[::-1], fields[2:] + fields[:2]):
            with pytest.raises(NarrowFloatKeyError) as raised:
                require_schema_without_narrow_float_keys(pa.schema(ordered))
            messages.append(str(raised.value))
        message = messages[0]
        assert all(f"'{name}'" in message for name in ("a", "b", "c", "both"))
        assert "'fine'" not in message
        assert "(dict key type float, dict key type halffloat)" in message
        assert "set element type float" in message
        assert messages[0] == messages[1] == messages[2]

    def test_the_dict_shape_is_the_type_converters(self) -> None:
        """The rule and the converter read one definition of the dict shape."""
        converted = _converter().python_type_to_arrow_type(dict[float, int])
        fields = dict_entry_fields(converted)
        assert fields is not None
        assert (fields[0].type, fields[1].type) == (pa.float64(), pa.int64())
        assert dict_entry_fields(pa.large_list(pa.float32())) is None
        assert (
            dict_entry_fields(
                pa.large_list(pa.struct([("key", pa.float32()), ("v", pa.int64())]))
            )
            is None
        )
        assert dict_entry_fields(pa.map_(pa.float32(), pa.int64())) is None

    def test_the_error_is_an_input_validation_error(self) -> None:
        assert issubclass(NarrowFloatKeyError, InputValidationError)
        assert issubclass(NarrowFloatKeyError, ValueError)


D = dict[np.float32, int]
S = set[np.float32]

# Declared Python types that hold a float32 key or element, with a value of each.
PYTHON_TYPES: list[tuple[str, Any, Any]] = [
    ("dict", D, {np.float32(0.5): 1}),
    ("set", S, {np.float32(0.5)}),
    ("optional_dict", D | None, None),
    ("optional_set", S | None, None),
    ("dict_in_a_list", list[D], [{np.float32(0.5): 1}]),
    ("set_in_a_list", list[S], [{np.float32(0.5)}]),
    ("dict_as_a_dict_value", dict[str, D], {"a": {np.float32(0.5): 1}}),
    ("optional_key", dict[np.float32 | None, int], {np.float32(0.5): 1}),
]
PYTHON_CASES = [
    pytest.param(python_type, value, id=name)
    for name, python_type, value in PYTHON_TYPES
]

# Declared Python types that must keep working, with a value of each.
ACCEPTED_PYTHON: dict[str, tuple[Any, Any]] = {
    "plain": (np.float32, np.float32(0.5)),
    "listed": (list[np.float32], [np.float32(0.5), np.float32(1.5)]),
    "dict_value": (dict[str, np.float32], {"a": np.float32(0.5)}),
    "wide_key": (dict[float, int], {1e-50: 1, 2e-50: 2}),
    "wide_set": (set[float], {1e-50, 2e-50}),
}


@dataclasses.dataclass
class HoldsNarrowKey:
    """A user class with a float32-keyed dict field."""

    d: dict[np.float32, int]


class TestPythonDeclarations:
    """A type declared in Python is refused when it is declared."""

    @pytest.mark.parametrize(("python_type", "value"), PYTHON_CASES)
    def test_the_converter_refuses_the_type(self, python_type: Any, value: Any) -> None:
        with pytest.raises(NarrowFloatKeyError, match=NOT_SUPPORTED):
            _converter().python_type_to_arrow_type(python_type)

    @pytest.mark.parametrize(("python_type", "value"), PYTHON_CASES)
    @pytest.mark.parametrize("kind", [Datagram, Tag, Data])
    def test_a_datagram_refuses_it_when_built(
        self, kind: type[Datagram], python_type: Any, value: Any
    ) -> None:
        """At construction, before any table is asked for; in either column order."""
        for columns in (
            {"k": python_type, "x": int, "y": str},
            {"y": str, "x": int, "k": python_type},
        ):
            with pytest.raises(NarrowFloatKeyError) as raised:
                kind({"k": value, "x": 1, "y": "a"}, python_schema=columns)
            assert "Column 'k'" in str(raised.value)
            assert NOT_SUPPORTED in str(raised.value)

    @pytest.mark.parametrize(("python_type", "value"), PYTHON_CASES)
    def test_a_source_with_a_python_schema_refuses_it(
        self, python_type: Any, value: Any
    ) -> None:
        with pytest.raises(NarrowFloatKeyError) as raised:
            DictSource(
                [{"id": 1, "g": "a", "x": 1, "k": value}],
                tag_columns=["id", "g"],
                tag_only_columns=True,
                data_schema={"id": int, "g": str, "x": int, "k": python_type},
            )
        assert "'k'" in str(raised.value)

    @pytest.mark.parametrize("declared", [tuple[D, D], tuple[int, D]], ids=str)
    def test_a_tuple_field_is_refused(self, declared: Any) -> None:
        """A dict in a tuple: where a tuple type is converted (a datagram)."""
        with pytest.raises(NarrowFloatKeyError, match=NOT_SUPPORTED):
            _converter().python_type_to_arrow_type(declared)
        with pytest.raises(NarrowFloatKeyError, match="Column 'k'"):
            Datagram({"k": ({}, {}), "x": 1}, python_schema={"k": declared, "x": int})

    def test_a_list_source_refuses_it(self) -> None:
        with pytest.raises(NarrowFloatKeyError, match=NOT_SUPPORTED):
            ListSource("k", [{np.float32(0.5): 1}], data_schema={"k": D})

    def test_a_user_class_field_is_refused(self) -> None:
        with pytest.raises(NarrowFloatKeyError) as raised:
            DictSource(
                [{"id": 1, "c": cast(Any, HoldsNarrowKey({}))}],
                tag_columns=["id"],
                tag_only_columns=True,
                data_schema={"id": int, "c": HoldsNarrowKey},
            )
        assert "HoldsNarrowKey.d" in str(raised.value)

    @pytest.mark.parametrize("declared", [D, S, list[S], dict[str, D]], ids=str)
    def test_a_function_pod_refuses_a_declared_output_when_defined(
        self, declared: Any
    ) -> None:
        def produce(x: int, y: int):  # noqa: ANN202 - annotated below
            raise AssertionError("never called")

        produce.__annotations__ = {"x": int, "y": int, "return": declared}
        with pytest.raises(NarrowFloatKeyError, match=NOT_SUPPORTED):
            function_pod(output_keys="o")(produce)

    @pytest.mark.parametrize("declared", [D, S, list[S], dict[str, D]], ids=str)
    def test_a_function_pod_refuses_a_declared_input_when_defined(
        self, declared: Any
    ) -> None:
        """Whichever parameter declares it, of several."""
        for declared_types in (
            {"a": int, "b": declared, "c": str, "return": int},
            {"a": declared, "b": int, "c": str, "return": int},
        ):

            def consume(a, b, c):  # noqa: ANN001, ANN202 - annotated below
                raise AssertionError("never called")

            consume.__annotations__ = declared_types
            with pytest.raises(NarrowFloatKeyError, match=NOT_SUPPORTED):
                function_pod(output_keys="o")(consume)

    def test_a_function_pod_refuses_one_of_several_outputs(self) -> None:
        def produce(x: int) -> tuple[int, dict[np.float32, int], str]:
            raise AssertionError("never called")

        with pytest.raises(NarrowFloatKeyError) as raised:
            function_pod(output_keys=["n", "d", "s"])(produce)
        assert "'d'" in str(raised.value)

    def test_what_must_keep_working_keeps_working(self) -> None:
        """float32 as a plain value, list element and dict value; float64 keys."""
        values = {name: value for name, (_, value) in ACCEPTED_PYTHON.items()}
        schema = {
            name: python_type for name, (python_type, _) in ACCEPTED_PYTHON.items()
        }
        for order in (list(schema), list(schema)[::-1]):
            datagram = Datagram(
                {name: values[name] for name in order},
                python_schema={name: schema[name] for name in order},
            )
            read = Datagram(datagram.as_table()).as_dict()
            assert read["wide_key"] == {1e-50: 1, 2e-50: 2}
            assert read["wide_set"] == {1e-50, 2e-50}
            assert read["dict_value"] == {"a": 0.5}
            assert read["listed"] == [0.5, 1.5]
            assert read["plain"] == 0.5

        @function_pod(output_keys=["v", "w"])
        def keep(
            listed: list[float],
        ) -> tuple[dict[str, np.float32], dict[float, int]]:
            return {"a": np.float32(listed[0])}, {1e-50: 1, 2e-50: 2}

        source = DictSource(
            [{"id": 1, **values}],
            tag_columns=["id"],
            tag_only_columns=True,
            data_schema={"id": int, **schema},
        )
        ((_, data),) = list(keep.pod(source).iter_data())
        assert data.as_dict() == {"v": {"a": 0.5}, "w": {1e-50: 1, 2e-50: 2}}


def _table(column_type: pa.DataType) -> pa.Table:
    """One row, two tags, two plain data columns and a column ``k`` of the given type."""
    return pa.table(
        {
            "id": pa.array([1], pa.int64()),
            "g": pa.array(["a"], pa.large_string()),
            "x": pa.array([1], pa.int64()),
            "y": pa.array([0.5], pa.float32()),
            "k": pa.array([None], column_type),
        }
    )


ARROW_CASES = _cases(DICT_PLACES, NARROW) + _cases(SET_PLACES[:1], NARROW)


class TestArrowDeclarations:
    """A type declared in Arrow is refused where the declaration enters."""

    def test_the_dict_reproduction_no_longer_loses_an_entry(self) -> None:
        """``{1e-50: 1, 2e-50: 2}`` was stored with two ``0.0`` keys."""
        with pytest.raises(NarrowFloatKeyError) as raised:
            DictSource(
                [{"id": 1, "h": 0.1, "k": {1e-50: 1, 2e-50: 2}}],
                tag_columns=["id"],
                tag_only_columns=True,
                data_schema=pa.schema(
                    [
                        ("id", pa.int64()),
                        ("h", pa.float16()),
                        ("k", _dict_of(pa.float32())),
                    ]
                ),
            )
        message = str(raised.value)
        assert message.startswith(NOT_SUPPORTED)
        assert "'k'" in message and "'h'" not in message

    def test_the_set_reproduction_no_longer_loses_an_element(self) -> None:
        """``{1e-50, 2e-50}`` was stored as ``[0.0, 0.0]`` and read back ``{0.0}``."""
        with pytest.raises(NarrowFloatKeyError, match="set element type float"):
            DictSource(
                [{"id": 1, "k": {1e-50, 2e-50}}],
                tag_columns=["id"],
                tag_only_columns=True,
                data_schema=pa.schema(
                    [pa.field("id", pa.int64()), pa.field("k", _live_set(pa.float32()))]
                ),
            )

    def test_a_float64_key_and_element_from_an_arrow_schema_keep_every_entry(
        self,
    ) -> None:
        # Register the native set decoder in the context used by source rows.
        converter = contexts.resolve_context(None).type_converter
        assert isinstance(converter, UniversalTypeConverter)
        set_type = converter.register_python_class(set[float])
        source = DictSource(
            [{"id": 1, "k": {1e-50: 1, 2e-50: 2}, "s": {1e-50, 2e-50}, "h": 0.5}],
            tag_columns=["id"],
            tag_only_columns=True,
            data_schema=pa.schema(
                [
                    pa.field("id", pa.int64()),
                    pa.field("k", _dict_of(pa.float64())),
                    pa.field("s", set_type),
                    pa.field("h", pa.float32()),
                ]
            ),
        )
        ((_, data),) = list(source.iter_data())
        assert data.as_dict() == {
            "k": {1e-50: 1, 2e-50: 2},
            "s": {1e-50, 2e-50},
            "h": 0.5,
        }

    @pytest.mark.parametrize(("build", "part"), ARROW_CASES)
    def test_an_arrow_table_source_refuses_it_in_every_role_and_tag_order(
        self, build: Callable[[pa.DataType], pa.DataType], part: pa.DataType
    ) -> None:
        table = _table(build(part))
        for tags, tag_only in (
            (["id", "g"], True),
            (["g", "id"], True),
            (["id", "g"], False),
            (["id", "k"], True),
            (["k", "id"], False),
        ):
            with pytest.raises(NarrowFloatKeyError) as raised:
                ArrowTableSource(table, tag_columns=tags, tag_only_columns=tag_only)
            assert str(raised.value).startswith(NOT_SUPPORTED)
            assert "'k'" in str(raised.value)

    def test_no_value_is_read(self) -> None:
        """A table with no rows is refused the same way: the types decide."""
        empty = _table(_dict_of(pa.float32())).slice(0, 0)
        with pytest.raises(NarrowFloatKeyError, match=NOT_SUPPORTED):
            ArrowTableSource(empty, tag_columns=["id", "g"])

    def test_a_data_frame_source_refuses_it(self) -> None:
        schema = pa.schema(
            [("id", pa.int64()), ("x", pa.int64()), ("k", _dict_of(pa.float32()))]
        )
        rows = {"id": [1], "x": [1], "k": [[{"key": 0.5, "value": 1}]]}
        with pytest.raises(NarrowFloatKeyError, match=NOT_SUPPORTED):
            DataFrameSource(
                rows, tag_columns=["id"], tag_only_columns=True, schema=schema
            )
        frame = pl.DataFrame(
            rows,
            schema={
                "id": pl.Int64,
                "x": pl.Int64,
                "k": pl.List(pl.Struct({"key": pl.Float32, "value": pl.Int64})),
            },
        )
        with pytest.raises(NarrowFloatKeyError, match=NOT_SUPPORTED):
            DataFrameSource(frame, tag_columns=["id"], tag_only_columns=True)

    def test_a_delta_table_source_refuses_it(self, tmp_path: Path) -> None:
        from deltalake import write_deltalake

        table = pa.table(
            {
                "id": pa.array([1], pa.int64()),
                "x": pa.array([1], pa.int64()),
                "k": pa.array(
                    [[{"key": 0.5, "value": 1}]],
                    pa.list_(pa.struct([("key", pa.float32()), ("value", pa.int64())])),
                ),
            }
        )
        path = str(tmp_path / "t")
        write_deltalake(path, table)
        with pytest.raises(NarrowFloatKeyError, match=NOT_SUPPORTED):
            DeltaTableSource(path, tag_columns=["id"], tag_only_columns=True)

    def test_a_narrow_float_that_is_no_key_passes_through_a_stream(self) -> None:
        """A plain float32 column, a list of them and a float32 dict value are kept."""
        table = pa.table(
            {
                "id": pa.array([1, 2], pa.int64()),
                "g": pa.array(["a", "b"], pa.large_string()),
                "plain": pa.array([0.5, 1.5], pa.float32()),
                "half": pa.array([0.5, 1.5], pa.float16()),
                "listed": pa.array([[0.5], [1.5]], pa.large_list(pa.float32())),
                "dict_value": pa.array(
                    [[{"key": "a", "value": 0.5}], []],
                    _dict_of(pa.large_string(), pa.float32()),
                ),
                "wide_key": pa.array(
                    [[{"key": 1e-50, "value": 1}, {"key": 2e-50, "value": 2}], []],
                    _dict_of(pa.float64()),
                ),
            }
        )
        for tags in (["id", "g"], ["g", "id"]):
            source = ArrowTableSource(table, tag_columns=tags, tag_only_columns=True)
            out = source.as_table()
            for name in ("plain", "half", "listed", "dict_value", "wide_key"):
                assert out.column(name).type == table.column(name).type
                assert out.column(name).to_pylist() == table.column(name).to_pylist()
            rows = [data.as_dict() for _, data in source.iter_data()]
            assert rows[0]["wide_key"] == {1e-50: 1, 2e-50: 2}
            assert rows[0]["dict_value"] == {"a": 0.5}

    def test_a_plain_arrow_declared_float32_value_is_still_narrowed(self) -> None:
        """Known limitation: a plain value (not a key or element) is narrowed as before."""
        source = DictSource(
            [{"id": 1, "h": 0.1}],
            tag_columns=["id"],
            tag_only_columns=True,
            data_schema=pa.schema([("id", pa.int64()), ("h", pa.float32())]),
        )
        assert source.as_table().column("h").to_pylist() == [float(np.float32(0.1))]


@pytest.mark.parametrize("cls", [Datagram, Tag, Data])
@pytest.mark.parametrize("declaration", ["python", "type", "field"])
def test_datagram_with_columns_refuses_declared_narrow_dict_key(cls, declaration):
    arrow_type = _dict_of(pa.float32())
    declared = {
        "python": dict[np.float32, int],
        "type": arrow_type,
        "field": pa.field("k", arrow_type),
    }[declaration]
    with pytest.raises(NarrowFloatKeyError, match="column 'k'|Column 'k'"):
        cls({"id": 1}).with_columns({"k": declared}, k={1e-50: 1, 2e-50: 2})


@pytest.mark.parametrize("arrow_type", NARROW)
@pytest.mark.parametrize("stored", [False, True])
@pytest.mark.parametrize("outer_set", [False, True])
def test_native_nested_set_refuses_narrow_element(
    arrow_type: pa.DataType, stored: bool, outer_set: bool
) -> None:
    from orcapod.logical_types.canonical_form import storage_form_schema
    from orcapod.logical_types.list_logical_type_factory import (
        ArrowElement,
        ListLogicalType,
    )

    inner = ListLogicalType(ArrowElement(float, arrow_type), is_set=True)
    outer = ListLogicalType(inner, is_set=outer_set).get_arrow_extension_type()
    storage = pa.array([[]], type=outer.storage_type)
    live = pa.ExtensionArray.from_storage(outer, storage)
    table = pa.table({"id": [1], "k": live})
    if stored:
        table = pa.Table.from_arrays(
            [table["id"], storage], schema=storage_form_schema(table.schema)
        )
    with pytest.raises(NarrowFloatKeyError, match="set element type"):
        ArrowTableSource(table, tag_columns="id", source_id="nested-set")


@pytest.mark.parametrize("operator", ["batch", "group_by", "merge_join"])
def test_struct_aggregation_keeps_narrow_float_as_data(operator: str) -> None:
    from orcapod.core.operators import Batch, GroupBy, MergeJoin

    pair = {"key": 0.5, "value": 1}
    pair_type = pa.struct([("key", pa.float32()), ("value", pa.int64())])
    table = pa.table({"id": [1], "pair": pa.array([pair], type=pair_type)})
    source = ArrowTableSource(
        table, tag_columns="id", tag_only_columns=True, source_id="pair"
    )
    if operator == "batch":
        result = Batch().static_process(source)
    elif operator == "group_by":
        result = GroupBy("id").static_process(source)
    else:
        result = MergeJoin().static_process(source, source)
    assert result.as_table()["pair"].to_pylist() == [
        [pair, pair] if operator == "merge_join" else [pair]
    ]
    assert next(result.iter_data())[1].as_table()["pair"].to_pylist() == (
        result.as_table()["pair"].to_pylist()
    )


def test_struct_aggregation_replays_from_delta(tmp_path: Path) -> None:
    from orcapod.core.nodes.operator_node import OperatorJobNode
    from orcapod.core.operators import Batch
    from orcapod.core.sources.derived_source import DerivedSource
    from orcapod.databases import DeltaTableDatabase
    from orcapod.pipeline import PipelineJob
    from orcapod.types import CacheMode

    pair = {"key": 0.5, "value": 1}
    pair_type = pa.struct([("key", pa.float32()), ("value", pa.int64())])
    table = pa.table({"id": [1], "pair": pa.array([pair], type=pair_type)})
    source = ArrowTableSource(
        table, tag_columns="id", tag_only_columns=True, source_id="pairs"
    )
    writer = OperatorJobNode(
        operator=Batch(),
        input_streams=(source,),
        pipeline_database=DeltaTableDatabase(tmp_path),
        cache_mode=CacheMode.LOG,
    )
    writer.run()
    replay = OperatorJobNode(
        operator=Batch(),
        input_streams=(source,),
        pipeline_database=DeltaTableDatabase(tmp_path),
        cache_mode=CacheMode.REPLAY,
    )
    replay.run()

    rows = replay.as_table()
    assert rows["pair"].type == pa.large_list(pair_type)
    assert rows["pair"].to_pylist() == [[pair]]
    assert next(replay.iter_data())[1].as_dict()["pair"] == {0.5: 1}
    derived = DerivedSource(replay, tags_as_data={"id": "copied_id"}, source_id="copy")
    assert derived.as_table()["pair"].to_pylist() == [[pair]]

    job = PipelineJob(database=DeltaTableDatabase(tmp_path / "job"))
    with job:
        derived.batch(label="batch")
    path = tmp_path / "job.json"
    job.save(path)
    assert PipelineJob.load(path).nodes["copy"].arrow_schemas[1].field("pair").type == (
        rows["pair"].type
    )


@pytest.mark.parametrize(
    "schema",
    [
        pa.schema([("id", pa.int64()), ("k", _dict_of(pa.float32()))]),
        {"id": int, "k": set[np.float16]},
    ],
)
def test_polling_source_refuses_declared_schema_without_fetch(
    schema: pa.Schema | dict[str, Any],
) -> None:
    from unittest.mock import Mock

    from orcapod.core.sources.polling_source import PollingSource
    from orcapod.protocols.core_protocols.sources import DynamicSourceProtocol

    impl = Mock(spec=DynamicSourceProtocol)
    impl.schema.return_value = schema
    with pytest.raises(NarrowFloatKeyError, match="column 'k'|Column 'k'"):
        PollingSource(impl, "id", source_id="poll", record_id_columns="id")
    impl.fetch.assert_not_called()


@pytest.mark.parametrize("width", NARROW)
@pytest.mark.parametrize("kind", ["dict", "set"])
def test_saved_arrow_schema_preserves_narrow_keys(
    width: pa.DataType, kind: str
) -> None:
    from orcapod import SourceNode
    from orcapod.pipeline.serialization import (
        arrow_type_texts,
        deserialize_arrow_schema,
        deserialize_schema,
    )

    arrow_type = _dict_of(width) if kind == "dict" else _live_set(width)
    schema = pa.schema([pa.field("k", arrow_type, nullable=False)])
    columns = arrow_type_texts(schema)
    restored = deserialize_arrow_schema({"columns": columns, "nullable": []})
    assert arrow_type_texts(restored) == columns
    assert not restored.field("k").nullable
    expected = dict[float, int] if kind == "dict" else set[float]
    assert deserialize_schema(columns, nullable=[]) == {"k": expected}

    with pytest.raises(NarrowFloatKeyError, match="column 'k'"):
        SourceNode("declared", pa.schema([("id", pa.int64())]), schema)


def test_saved_cached_source_keeps_its_legacy_identity(tmp_path: Path) -> None:
    """A saved inner-source identity can outlive the in-memory source."""
    from orcapod.pipeline.serialization import (
        arrow_type_texts,
        resolve_source_from_config,
    )
    from orcapod.databases import DeltaTableDatabase
    from orcapod.pipeline import PipelineJob
    from orcapod.sources import CachedSource

    @function_pod(output_keys="doubled")
    def double(v: int | None) -> int:
        return 2 * (v or 0)

    source = ArrowTableSource(
        pa.table({"id": [1], "v": [3], "k": [0.5]}),
        tag_columns="id",
        tag_only_columns=True,
        source_id="input",
    )
    job = PipelineJob(database=DeltaTableDatabase(tmp_path / "output"))
    with job:
        double.pod(
            CachedSource(source, cache_database=DeltaTableDatabase(tmp_path / "cache")),
            label="double",
        )
    path = tmp_path / "job.json"
    job.save(path)
    saved = json.loads(path.read_text())
    sources = saved["bindings"]["sources"]
    inner = sources["input"]["inner_source"]
    legacy = pa.schema([("k", _live_set(pa.float32()))])
    inner["data_schema"].update(arrow_type_texts(legacy))
    path.write_text(json.dumps(saved))

    proxy = resolve_source_from_config(inner, fallback_to_proxy=True)
    assert proxy.output_schema()[1]["k"] == set[float] | None
    resaved = tmp_path / "resaved.json"
    restored = PipelineJob.load(path)
    assert restored.unbound_sources == ["input"]
    restored.save(resaved)
    assert json.loads(resaved.read_text())["bindings"]["sources"] == sources


def test_legacy_delta_job_keeps_its_source_bound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from deltalake import write_deltalake

    from orcapod.core.sources import stream_builder
    from orcapod.databases import DeltaTableDatabase
    from orcapod.pipeline import PipelineJob

    delta_path = tmp_path / "input"
    values = pa.table(
        {"id": [1], "k": pa.array([[{"key": 0.5, "value": 1}]], _dict_of(pa.float32()))}
    )
    write_deltalake(delta_path, values)
    with monkeypatch.context() as legacy:
        legacy.setattr(
            stream_builder,
            "require_schema_without_narrow_float_keys",
            lambda *args, **kwargs: None,
        )
        source = DeltaTableSource(delta_path, tag_columns="id", tag_only_columns=True)
    job = PipelineJob(database=DeltaTableDatabase(tmp_path / "output"))
    with job:
        source.batch(label="batch")
    path = tmp_path / "job.json"
    job.save(path)

    restored = PipelineJob.load(path)
    assert not restored.unbound_sources
    reopened = restored.sources[source.source_name]
    assert isinstance(reopened, DeltaTableSource)
    write_deltalake(delta_path, values, mode="append")
    assert reopened.check_for_new_data()
    assert reopened.as_table().num_rows == 2
    with pytest.raises(NarrowFloatKeyError, match="column 'k'"):
        DeltaTableSource(delta_path, tag_columns="id", tag_only_columns=True)


def test_saved_delta_job_reports_new_narrow_schema(tmp_path: Path) -> None:
    from deltalake import write_deltalake

    from orcapod.databases import DeltaTableDatabase
    from orcapod.pipeline import PipelineJob

    delta_path = tmp_path / "input"

    def table(key_type: pa.DataType) -> pa.Table:
        return pa.table(
            {
                "id": [1],
                "k": pa.array([[{"key": 0.5, "value": 1}]], _dict_of(key_type)),
            }
        )

    write_deltalake(delta_path, table(pa.float64()))
    source = DeltaTableSource(delta_path, tag_columns="id", tag_only_columns=True)
    job = PipelineJob(database=DeltaTableDatabase(tmp_path / "output"))
    with job:
        source.batch(label="batch")
    path = tmp_path / "job.json"
    job.save(path)

    write_deltalake(
        delta_path, table(pa.float32()), mode="overwrite", schema_mode="overwrite"
    )
    with pytest.raises(NarrowFloatKeyError, match="column 'k'"):
        PipelineJob.load(path)


def test_legacy_spiral_job_keeps_its_source_bound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from orcapod.core.sources import SpiralDBTableSource, stream_builder
    from orcapod.databases import DeltaTableDatabase
    from orcapod.pipeline import PipelineJob
    from tests.test_databases import fake_spiral_sdk

    with fake_spiral_sdk.install(tmp_path / "spiral"):
        project = fake_spiral_sdk.ExternalProject("p")
        table = project.create_table(
            "default.pairs", key_schema=pa.schema([("id", pa.string())])
        )
        table.write(
            pa.table(
                {
                    "id": ["a"],
                    "k": pa.array([[{"key": 0.5, "value": 1}]], _dict_of(pa.float32())),
                }
            )
        )
        with monkeypatch.context() as legacy:
            legacy.setattr(
                stream_builder,
                "require_schema_without_narrow_float_keys",
                lambda *args, **kwargs: None,
            )
            source = SpiralDBTableSource(
                "p", "pairs", tag_columns="id", tag_only_columns=True
            )
        with source:
            job = PipelineJob(database=DeltaTableDatabase(tmp_path / "output"))
            with job:
                source.batch(label="batch")
            path = tmp_path / "job.json"
            job.save(path)

            restored = PipelineJob.load(path)
            assert not restored.unbound_sources
            reopened = restored.sources[source.source_name]
            assert isinstance(reopened, SpiralDBTableSource)
            with reopened:
                assert reopened.pipeline_hash() == source.pipeline_hash()
                assert reopened.as_table()["k"].to_pylist() == [
                    [{"key": 0.5, "value": 1}]
                ]


def test_direct_spiral_source_reports_narrow_schema(tmp_path: Path) -> None:
    from orcapod.sources import SpiralDBTableSource
    from tests.test_databases import fake_spiral_sdk

    with fake_spiral_sdk.install(tmp_path):
        project = fake_spiral_sdk.ExternalProject("p")
        table = project.create_table(
            "default.pairs", key_schema=pa.schema([("id", pa.string())])
        )
        table.write(
            pa.table(
                {
                    "id": ["a"],
                    "k": pa.array([[{"key": 0.5, "value": 1}]], _dict_of(pa.float32())),
                }
            )
        )
        with pytest.raises(NarrowFloatKeyError, match=r"(?s)table 'pairs'.*column 'k'"):
            SpiralDBTableSource("p", "pairs", tag_columns="id", tag_only_columns=True)


@pytest.mark.parametrize("declared_in_arrow", [False, True])
def test_pipeline_input_slot_refuses_declared_narrow_type(
    declared_in_arrow: bool,
) -> None:
    from orcapod.core.nodes.source_node import SourceNode
    from orcapod.types import Schema

    with pytest.raises(NarrowFloatKeyError, match="column 'k'|Column 'k'"):
        if declared_in_arrow:
            SourceNode(
                "inputs", pa.schema([]), pa.schema([("k", _dict_of(pa.float32()))])
            )
        else:
            SourceNode("inputs", Schema({}), Schema({"k": dict[np.float32, int]}))


@pytest.mark.parametrize("cls", [Datagram, Tag, Data])
@pytest.mark.parametrize("kind", ["dataclass", "structural", "pydantic"])
def test_datagram_refuses_declared_user_class_field(cls, kind):
    from orcapod import dataclass as structural_dataclass
    from pydantic import ConfigDict, create_model

    annotation = dict[np.float32, int]
    if kind == "pydantic":
        model_config = ConfigDict(arbitrary_types_allowed=True)
        model = create_model(
            "NarrowKeyModel", __config__=model_config, bad=(annotation, ...)
        )
    else:
        model = type("NarrowKeyClass", (), {"__annotations__": {"bad": annotation}})
        model = (
            structural_dataclass(model)
            if kind == "structural"
            else dataclasses.dataclass(model)
        )
    with pytest.raises(NarrowFloatKeyError, match=r"k.*bad|bad"):
        cls({"k": model(bad={})}, python_schema={"k": model})


@pytest.mark.parametrize("is_source", [False, True])
def test_plain_list_with_unrelated_extension_metadata_is_allowed(is_source):
    field = pa.field(
        "k",
        pa.large_list(pa.float32()),
        metadata={b"ARROW:extension:metadata": b'{"category":"set"}'},
    )
    table = pa.Table.from_arrays(
        [pa.array([1]), pa.array([[0.5]], type=field.type)],
        schema=pa.schema([pa.field("id", pa.int64()), field]),
    )
    result = ArrowTableSource(table, tag_columns="id") if is_source else Datagram(table)
    assert result.as_table()["k"].to_pylist() == [[0.5]]


@pytest.mark.parametrize("container", ["union", "dictionary", "list_view", "run_end"])
def test_declared_mutation_refuses_map_through_other_arrow_containers(
    container: str,
) -> None:
    inner = pa.map_(pa.float32(), pa.int64())
    if container == "union":
        outer = pa.union([pa.field("map", inner)], mode="sparse")
    elif container == "dictionary":
        outer = pa.dictionary(pa.int8(), inner)  # pyright: ignore[reportArgumentType]  # Arrow accepts map values
    elif container == "list_view":
        outer = pa.large_list_view(inner)
    else:
        outer = pa.run_end_encoded(pa.int16(), inner)  # pyright: ignore[reportArgumentType]  # Arrow accepts map values
    with pytest.raises(NarrowFloatKeyError, match="dict key type"):
        Datagram({"id": 1}).with_columns({"k": outer}, k=[])


@pytest.mark.parametrize("source", ["dict", "frame", "csv"])
def test_narrow_key_diagnostic_precedes_source_value_conversion(
    tmp_path: Path, source: str
) -> None:
    from orcapod.core.sources.csv_source import CSVSource

    schema = pa.schema([("id", pa.int64()), ("k", _dict_of(pa.float32()))])
    with pytest.raises(NarrowFloatKeyError, match="float64"):
        if source == "dict":
            DictSource([{"id": 1, "k": "oops"}], "id", data_schema=schema)
        elif source == "frame":
            DataFrameSource({"id": [1], "k": ["oops"]}, "id", schema=schema)
        else:
            path = tmp_path / "narrow.csv"
            path.write_text("id,k\n1,oops\n")
            CSVSource(str(path), "id", schema=schema)


@pytest.mark.parametrize("annotation", [set[np.float16], dict[np.float16, int]])
def test_pod_refuses_python_float16_key_or_element(annotation):
    def run(k):
        return len(k)

    run.__annotations__ = {"k": annotation, "return": int}
    with pytest.raises(NarrowFloatKeyError, match="float64"):
        function_pod(output_keys="n")(run)


def test_duplicate_key_struct_is_not_dict_shape() -> None:
    pair = pa.struct(
        [("key", pa.float32()), ("key", pa.int64()), ("value", pa.int64())]
    )
    arrow_type = pa.large_list(pair)
    assert dict_entry_fields(arrow_type) is None
    table = pa.schema([("id", pa.int64()), ("k", arrow_type)]).empty_table()
    with pytest.raises(ValueError, match=r"column 'k'|Column 'k'"):
        ArrowTableSource(table, tag_columns="id")
    with pytest.raises(ValueError, match=r"column 'k'|Column 'k'"):
        DictSource([{"id": 1, "k": []}], "id", data_schema=table.schema)


@pytest.mark.parametrize(
    "derived", [False, True], ids=["static-batch", "derived-source"]
)
@pytest.mark.parametrize(
    "legacy", [False, True], ids=["current-blueprint", "old-provenance-marker"]
)
def test_standalone_blueprint_loads_inherited_batch_input(
    tmp_path: Path, derived: bool, legacy: bool
) -> None:
    from orcapod import SourceNode
    from orcapod.core.operators import Batch
    from orcapod.databases import DeltaTableDatabase
    from orcapod.pipeline import Pipeline, PipelineJob

    pair_type = pa.struct([("key", pa.float32()), ("value", pa.int64())])
    table = pa.table(
        {"id": [1], "pair": pa.array([{"key": 0.5, "value": 1}], type=pair_type)}
    )
    source = ArrowTableSource(
        table, tag_columns="id", tag_only_columns=True, source_id="pairs"
    )
    if derived:
        job = PipelineJob(
            name="parent", database=DeltaTableDatabase(tmp_path / "cache")
        )
        with job:
            source.batch(label="parent")
        job.run()
        stream = job.nodes["parent"].as_source(
            tags_as_data={"id": "copied_id"}, source_id="derived_pairs"
        )
    else:
        stream = Batch().static_process(source)

    pipeline = Pipeline("child")
    with pipeline:
        Batch()(stream, label="child")
    path = tmp_path / "blueprint.json"
    pipeline.save(path)
    saved = json.loads(path.read_text())
    slot_config = next(
        node["source_config"]
        for node in saved["nodes"].values()
        if node["node_type"] == "source"
    )
    if legacy:
        slot_config["inherited_types"] = False
        path.write_text(json.dumps(saved))

    restored = Pipeline.load(path)
    slot = next(node for node in restored.nodes.values() if node.node_type == "source")
    assert isinstance(slot, SourceNode)
    assert slot.arrow_schemas[1].field("pair").type == pa.large_list(pair_type)
    assert slot.pipeline_hash() == pipeline.nodes[slot.name].pipeline_hash()
    restored.save(path)
    assert len(Pipeline.load(path).nodes) == 2


@pytest.mark.parametrize("width", NARROW)
@pytest.mark.parametrize("storage_form", [False, True], ids=["live", "storage"])
@pytest.mark.parametrize("polling", [False, True], ids=["dataframe", "polling"])
def test_arrow_sources_refuse_narrow_set_before_polars(
    width: pa.DataType, storage_form: bool, polling: bool
) -> None:
    from unittest.mock import Mock

    from orcapod.core.sources.polling_source import PollingSource
    from orcapod.protocols.core_protocols.sources import DynamicSourceProtocol
    from orcapod.types import Cursor

    extension = _live_set(width)
    values = pa.array([[0.5]], type=extension.storage_type)
    if storage_form:
        schema = pa.schema(
            [pa.field("id", pa.int64()), _set_storage_field(width).with_name("k")]
        )
        table = pa.Table.from_arrays([pa.array([1]), values], schema=schema)
    else:
        table = pa.table(
            {"id": [1], "k": pa.ExtensionArray.from_storage(extension, values)}
        )

    if polling:
        impl = Mock(spec=DynamicSourceProtocol)
        impl.schema.return_value = None
        impl.fetch.return_value = (Cursor(value=1), table)
        source = PollingSource(impl, "id", source_id="poll", record_id_columns="id")
        with pytest.raises(NarrowFloatKeyError, match="column 'k'.*set element type"):
            source.check_for_new_data()
    else:
        with pytest.raises(NarrowFloatKeyError, match="column 'k'.*set element type"):
            DataFrameSource(table, tag_columns="id", source_id="dataframe")


def _polars_source_table(data: Any, *, polling: bool) -> pa.Table:
    from unittest.mock import Mock

    from orcapod.sources import PollingSource
    from orcapod.protocols.core_protocols.sources import DynamicSourceProtocol
    from orcapod.types import Cursor

    if polling:
        impl = Mock(spec=DynamicSourceProtocol)
        impl.schema.return_value = None
        impl.fetch.return_value = (Cursor(value=1), data)
        source = PollingSource(impl, "id", source_id="poll", record_id_columns="id")
    else:
        source = DataFrameSource(
            data, tag_columns="id", source_id="dataframe", tag_only_columns=True
        )
    return source.as_table()


@pytest.mark.parametrize("polling", [False, True], ids=["dataframe", "polling"])
@pytest.mark.parametrize(
    "nested_mapping", [False, True], ids=["table", "nested-mapping"]
)
def test_portable_native_list_of_pairs_keeps_its_rows(
    polling: bool, nested_mapping: bool
) -> None:
    written = subprocess.check_output(
        [
            sys.executable,
            "-c",
            """
from dataclasses import dataclass
import sys

import numpy as np
import pyarrow as pa
from orcapod import contexts

@dataclass(frozen=True)
class PortablePair:
    key: np.float32
    value: int

table = contexts.resolve_context(None).type_converter.python_dicts_to_arrow_table(
    [{"id": 1, "k": [PortablePair(np.float32(0.5), 1)]}],
    python_schema={"id": int, "k": list[PortablePair]},
)
with pa.ipc.new_file(sys.stdout.buffer, table.schema) as writer:
    writer.write(table)
""",
        ]
    )
    table = pa.ipc.open_file(pa.BufferReader(written)).read_all()
    metadata = table.schema.field("k").metadata
    assert metadata is not None
    assert bytes(metadata[b"ARROW:extension:name"]).startswith(b"list[")
    pairs = [{"key": 0.5, "value": 1}]
    if nested_mapping:
        struct = pa.StructArray.from_arrays(
            [table["k"].combine_chunks()], fields=[table.schema.field("k")]
        )
        data = {"id": [1], "outer": {"nested": struct, "other": [2]}}
        result = _polars_source_table(data, polling=polling)
        assert result["outer"].to_pylist() == [{"nested": {"k": pairs}, "other": 2}]
    else:
        result = _polars_source_table(table, polling=polling)
        assert result["k"].type == table["k"].type
        assert result["k"].to_pylist() == [pairs]


@pytest.mark.parametrize("polling", [False, True], ids=["dataframe", "polling"])
@pytest.mark.parametrize("width", NARROW, ids=str)
@pytest.mark.parametrize(
    "shape", ["array", "pandas", "set-in-struct", "set-in-list", "map-in-struct"]
)
def test_nested_mapping_checks_arrow_declarations(
    polling: bool, width: pa.DataType, shape: str
) -> None:
    set_field = _set_storage_field(width)
    set_storage = pa.array([[0.5]], type=set_field.type)
    diagnostic = "set element type"
    if shape == "set-in-struct":
        column = pa.StructArray.from_arrays([set_storage], fields=[set_field])
    elif shape == "set-in-list":
        column = pa.LargeListArray.from_arrays(
            pa.array([0, 1], type=pa.int64()),
            set_storage,
            type=pa.large_list(set_field),
        )
    elif shape == "map-in-struct":
        mapping = pa.array([[(0.5, 1)]], type=pa.map_(width, pa.int64()))
        column = pa.StructArray.from_arrays([mapping], names=["mapping"])
        diagnostic = "dict key type"
    else:
        extension = _live_set(width)
        array = pa.ExtensionArray.from_storage(extension, set_storage)
        column = (
            pd.Series(array, dtype=pd.ArrowDtype(extension))
            if shape == "pandas"
            else array
        )
    data = {"id": [1], "outer": {"column": column}}
    with pytest.raises(
        NarrowFloatKeyError, match=f"column 'outer'.*{diagnostic} {width}"
    ):
        _polars_source_table(data, polling=polling)


@pytest.mark.parametrize("polling", [False, True], ids=["dataframe", "polling"])
def test_pandas_python_string_is_exported_once(
    polling: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = pd.DataFrame(
        {"id": [1, 2], "k": pd.Series(["a", None], dtype="string[python]")}
    )
    string_array = pd.arrays.StringArray
    export = string_array.__arrow_array__
    exports = []

    def count_export(array, *args, **kwargs):
        exports.append(len(array))
        return export(array, *args, **kwargs)

    monkeypatch.setattr(string_array, "__arrow_array__", count_export)
    assert _polars_source_table(data, polling=polling)["k"].to_pylist() == ["a", None]
    assert exports == [2]


@pytest.mark.parametrize(
    "python_narrow,arrow_narrow", [(True, True), (True, False), (False, True)]
)
def test_source_node_validates_both_schema_declarations_with_arrow_override(
    python_narrow: bool, arrow_narrow: bool
) -> None:
    from orcapod import SourceNode
    from orcapod.types import Schema

    with pytest.raises(NarrowFloatKeyError, match="[Cc]olumn 'k'"):
        SourceNode(
            "slot",
            Schema({"id": int}),
            Schema({"k": dict[np.float32, int] if python_narrow else dict[float, int]}),
            arrow_schemas=(
                pa.schema([("id", pa.int64())]),
                pa.schema(
                    [("k", _dict_of(pa.float32() if arrow_narrow else pa.float64()))]
                ),
            ),
        )


@pytest.mark.parametrize("nonnullable", [False, True], ids=["mixed", "nonnullable"])
def test_datagram_checks_narrow_arrow_declaration_before_values(
    nonnullable: bool,
) -> None:
    narrow = _dict_of(pa.float32())
    row = Data({"id": 1})
    with pytest.raises(NarrowFloatKeyError, match="column 'k'"):
        if nonnullable:
            row.with_columns({"k": pa.field("k", narrow, nullable=False)}, k=None)
        else:
            row.with_columns({"m": int, "k": narrow}, m="invalid integer", k={})


@pytest.mark.parametrize("width", NARROW)
@pytest.mark.parametrize(
    "input_kind",
    [
        "reader",
        "mapping",
        "capsule",
        "array_capsule",
        "pandas",
        "pandas_nested",
        "pandas_in_mapping",
        "pandas_sequence",
        "pandas_iterator",
    ],
)
@pytest.mark.parametrize("polling", [False, True], ids=["dataframe", "polling"])
def test_arrow_sources_check_readers_and_column_mappings(width, input_kind, polling):
    from unittest.mock import Mock

    from orcapod.core.sources import PollingSource
    from orcapod.protocols.core_protocols.sources import DynamicSourceProtocol
    from orcapod.types import Cursor

    extension = _live_set(width)
    values = pa.array([[0.5]], type=extension.storage_type)
    table = pa.table(
        {"id": [1], "k": pa.ExtensionArray.from_storage(extension, values)}
    )

    class ArrowStream:
        def __arrow_c_stream__(self, requested_schema=None):
            return table.__arrow_c_stream__(requested_schema)

    class ArrowArray:
        def __arrow_c_array__(self, requested_schema=None):
            return table.to_batches()[0].__arrow_c_array__(requested_schema)

    if input_kind == "mapping":
        data = {"id": [1], "k": table["k"]}
    elif input_kind == "reader":
        data = table.to_reader()
    elif input_kind.startswith("pandas") and input_kind != "pandas_nested":
        series = pd.Series(table["k"], name="k", dtype=pd.ArrowDtype(extension))
        if input_kind in {"pandas_sequence", "pandas_iterator"}:
            series_columns = [pd.Series([1], name="id"), series]
            data = (
                iter(series_columns)
                if input_kind == "pandas_iterator"
                else series_columns
            )
        else:
            columns = {"id": [1], "k": series}
            data = pd.DataFrame(columns) if input_kind == "pandas" else columns
    elif input_kind == "pandas_nested":
        nested = pa.StructArray.from_arrays(
            [values], fields=[_set_storage_field(width)]
        )
        data = pd.DataFrame(
            {"id": [1], "k": pd.Series(nested, dtype=pd.ArrowDtype(nested.type))}
        )
    elif input_kind == "array_capsule":
        data = ArrowArray()
    else:
        data = ArrowStream()

    with pytest.raises(NarrowFloatKeyError, match="column 'k'.*set element type"):
        if polling:
            impl = Mock(spec=DynamicSourceProtocol)
            impl.schema.return_value = None
            impl.fetch.return_value = (Cursor(value=1), data)
            source = PollingSource(impl, "id", source_id="poll", record_id_columns="id")
            source.check_for_new_data()
        else:
            DataFrameSource(data, tag_columns="id", source_id="dataframe")


@pytest.mark.parametrize("entry", ["converter", "source", "datagram"])
def test_registry_free_converter_refuses_narrow_set(entry):
    from orcapod.semantic_types import UniversalTypeConverter

    converter = UniversalTypeConverter()
    context = dataclasses.replace(
        contexts.resolve_context(None), type_converter=converter
    )
    with pytest.raises(NarrowFloatKeyError, match="set element type"):
        if entry == "converter":
            converter.python_type_to_arrow_type(set[np.float32])
        elif entry == "source":
            DictSource(
                [{"id": 1, "k": {1e-50, 2e-50}}],
                data_schema={"id": int, "k": set[np.float32]},
                tag_columns="id",
                data_context=context,
            )
        else:
            Data(
                {"k": {1e-50, 2e-50}},
                python_schema={"k": set[np.float32]},
                data_context=context,
            ).as_table()


@pytest.mark.parametrize("narrow_declaration", ["arrow", "python"])
def test_partially_inherited_job_slot_validates_explicit_override(narrow_declaration):
    from orcapod.core.nodes import SourceJobNode
    from orcapod.core.operators import Batch
    from orcapod.core.streams.base import typed_arrow_schemas
    from orcapod.types import Schema

    pair = pa.struct([("key", pa.float32()), ("value", pa.int64())])
    source = ArrowTableSource(
        pa.table({"id": [1], "k": pa.array([{"key": 0.5, "value": 1}], type=pair)}),
        tag_columns="id",
        tag_only_columns=True,
        source_id="pair",
    )
    batched = Batch().static_process(source)
    tag_arrow, data_arrow = typed_arrow_schemas(batched)
    # Both fully and partially inferred schemas retain the operator's layout.
    assert SourceJobNode("all", bound_source=batched).arrow_schemas[1] == data_arrow
    assert (
        SourceJobNode(
            "partial", tag_schema=Schema({"id": list[int]}), bound_source=batched
        ).arrow_schemas[1]
        == data_arrow
    )

    key_type = np.float32 if narrow_declaration == "python" else float
    declared_arrow = (
        data_arrow
        if narrow_declaration == "arrow"
        else pa.schema([pa.field("k", _dict_of(pa.float64()), nullable=False)])
    )
    with pytest.raises(NarrowFloatKeyError, match="[Cc]olumn 'k'"):
        SourceJobNode(
            "override",
            data_schema=Schema({"k": dict[key_type, int]}),
            bound_source=batched,
            arrow_schemas=(tag_arrow, declared_arrow),
        )


@pytest.mark.parametrize("width", NARROW)
def test_direct_converter_checks_explicit_arrow_schema(width):
    with pytest.raises(NarrowFloatKeyError, match="column 'k'.*dict key type"):
        _converter().python_dicts_to_arrow_table(
            [{"k": {1e-50: 1, 2e-50: 2}}],
            arrow_schema=pa.schema([("k", _dict_of(width))]),
        )


def test_arrow_held_datagram_update_preserves_existing_schema():
    table = pa.table({"k": pa.array([[]], type=_dict_of(pa.float32()))})
    assert Data(table).update(k={1e-50: 1, 2e-50: 2}).as_dict()["k"] == {0.0: 2}


def test_datagram_checks_new_arrow_declaration_before_materializing_existing_data():
    row = Data({"m": "invalid integer"}, python_schema={"m": int})
    with pytest.raises(NarrowFloatKeyError, match="column 'k'"):
        row.with_columns({"k": _dict_of(pa.float32())}, k={})


@dataclasses.dataclass(frozen=True)
class _CustomStringContainers:
    pairs: _StringDict
    items: _StringSet


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["dict", "arrow", "metadata"])
async def test_nested_custom_string_containers_own_storage(route: str) -> None:
    from orcapod.logical_types.canonical_form import storage_form_schema

    context = contexts.create_registry().get_context("v1")
    converter = context.type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_logical_type(
        _make_logical_type(
            "test.narrow_keys.nested_string_dict",
            _StringDict,
            pa.struct([("values", _dict_of(pa.float32()))]),
            lambda value: {
                "values": [
                    {"key": float(key), "value": item}
                    for key, item in value.values.items()
                ]
            },
            lambda stored: _StringDict(
                {str(row["key"]): row["value"] for row in stored["values"]}
            ),
        )
    )
    converter.register_logical_type(
        _make_logical_type(
            "test.narrow_keys.nested_string_set",
            _StringSet,
            pa.struct([("values", pa.large_list(pa.float32()))]),
            lambda value: {"values": [float(item) for item in value.values]},
            lambda stored: _StringSet({str(item) for item in stored["values"]}),
        )
    )
    item = _CustomStringContainers(_StringDict({"0.5": 1}), _StringSet({"0.5"}))
    rows: list[dict[str, Any]] = [{"id": 1, "k": item}]
    schema = {"id": int, "k": _CustomStringContainers}
    if route == "dict":
        source = DictSource(rows, "id", data_schema=schema, data_context=context)
    else:
        table = converter.python_dicts_to_arrow_table(rows, python_schema=schema)
        if route == "metadata":
            table = table.cast(storage_form_schema(table.schema))
        source = ArrowTableSource(table, "id", data_context=context)
    stored = [
        {
            "pairs": {"values": [{"key": 0.5, "value": 1}]},
            "items": {"values": [0.5]},
        }
    ]
    assert source.as_table()["k"].to_pylist() == stored
    assert [
        data.as_table()["k"].to_pylist() async for _, data in source.async_iter_data()
    ] == [stored]
    assert [data.as_table()["k"].to_pylist() for _, data in source.iter_data()] == [
        stored
    ]

    # The same boundary applies under bare Arrow containers and both native
    # logical containers, no matter which form carries the identifiers.
    nested = pa.schema(
        [
            (
                "bare_list",
                pa.list_(converter.register_python_class(_CustomStringContainers)),
            ),
            (
                "bare_struct",
                pa.struct(
                    [("v", converter.register_python_class(_CustomStringContainers))]
                ),
            ),
            (
                "native_list",
                converter.register_python_class(list[_CustomStringContainers]),
            ),
            (
                "native_set",
                converter.register_python_class(set[_CustomStringContainers]),
            ),
        ]
    )
    for arrow_schema in (nested, storage_form_schema(nested)):
        require_schema_without_narrow_float_keys(arrow_schema, converter=converter)


@dataclasses.dataclass
class _HalfDictField:
    values: list[dict[np.float16, int]]


@dataclasses.dataclass
class _HalfSetField:
    values: set[np.float16]


@pytest.mark.parametrize(
    "instance",
    [_HalfDictField([{np.float16(0.5): 1}]), _HalfSetField({np.float16(0.5)})],
)
def test_datagram_refuses_declared_half_float_field(instance: Any) -> None:
    with pytest.raises(NarrowFloatKeyError, match=r"Column 'k'.*values"):
        Data({"k": instance}, python_schema={"k": type(instance)})


@pytest.mark.parametrize(
    ("value", "annotation"),
    [
        ({np.float32(0.5): 1}, dict[np.float32, int]),
        ({np.float32(0.5)}, set[np.float32]),
    ],
)
@pytest.mark.parametrize("route", ["data", "converter"])
def test_undeclared_float32_dict_and_set_are_accepted(
    value: Any, annotation: Any, route: str
) -> None:
    context = contexts.create_registry().get_context("v1")
    converter = context.type_converter
    rows = [{"k": value}]
    if route == "data":
        row = Data(rows[0], data_context=context)
        table = row.as_table()
    else:
        table = converter.python_dicts_to_arrow_table(rows)
    assert converter.arrow_table_to_python_dicts(table) == rows
    with pytest.raises(NarrowFloatKeyError):
        converter.python_dicts_to_arrow_table(rows, python_schema={"k": annotation})


def test_polars_source_accepts_undeclared_python_object_dict() -> None:
    columns = {
        "id": [1],
        "k": pl.Series("k", [{np.float32(0.5): 1}], dtype=pl.Object),
    }
    table = DataFrameSource(columns, "id").as_table()
    assert table["k"].type == _dict_of(pa.float32())
    assert table["k"].to_pylist() == [[{"key": 0.5, "value": 1}]]


_USER_CLASS_IPC_WRITER = """
import sys
from dataclasses import make_dataclass
from pathlib import Path

import numpy as np
import pyarrow as pa
from pydantic import ConfigDict, create_model

from orcapod import contexts, dataclass
from orcapod.semantic_types.narrow_float_keys import converting_existing_types


def make_class(kind, name, field, annotation):
    if kind == "pydantic":
        cls = create_model(
            name,
            __config__=ConfigDict(arbitrary_types_allowed=True),
            __module__=__name__,
            **{field: (annotation, ...)},
        )
    elif kind == "structural":
        cls = dataclass(name=f"test.ipc.{name}")(
            type(name, (), {"__module__": __name__, "__annotations__": {field: annotation}})
        )
    else:
        cls = make_dataclass(
            name, [(field, annotation)], namespace={"__module__": __name__}
        )
    globals()[name] = cls
    return cls


def write(name, item):
    with converting_existing_types():
        table = converter.python_dicts_to_arrow_table(
            [{"id": 1, "k": item}], python_schema={"id": int, "k": type(item)}
        )
    with pa.ipc.new_file(Path(sys.argv[1]) / f"{name}.arrow", table.schema) as writer:
        writer.write_table(table)


converter = contexts.resolve_context(None).type_converter
wide = make_class("dataclass", "Wide", "entries", dict[str, int])
write("wide", wide(entries={"string": 4}))
for inner_kind, outer_kind in [
    ("dataclass", "dataclass"),
    ("dataclass", "pydantic"),
    ("pydantic", "dataclass"),
    ("pydantic", "pydantic"),
    ("structural", "dataclass"),
    ("structural", "pydantic"),
    ("structural", "structural"),
]:
    for container, annotation, value in [
        ("dict", dict[np.float32, int], {np.float32(0.5): 4}),
        ("set", set[np.float32], {np.float32(0.5)}),
    ]:
        inner = make_class(inner_kind, f"{inner_kind.title()}{container}Inner",
                           "entries", annotation)
        outer = make_class(outer_kind, f"{outer_kind.title()}{container}Outer",
                           "nested", inner)
        write(f"{inner_kind}-{outer_kind}-{container}", outer(nested=inner(entries=value)))
"""

_USER_CLASS_IPC_READER = """
import asyncio
import sys
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pyarrow as pa

from orcapod.semantic_types.narrow_float_keys import NarrowFloatKeyError
from orcapod.sources import ArrowTableSource, DataFrameSource, PollingSource
from orcapod.types import Cursor, PollingConfig


@dataclass
class Wide:
    entries: dict[np.float32, int]


class Poll:
    def schema(self):
        return None

    async def fetch(self, cursor=None):
        return Cursor(value=1), table

    async def poll(self, cursor=None):
        return cursor is None

    async def close(self):
        pass

    def identity(self):
        return ("user-class-ipc",)


async def read_async(source):
    rows = source.async_iter_data()
    try:
        _, data = await asyncio.wait_for(anext(rows), timeout=5)
        return data.as_table()["k"].to_pylist()
    finally:
        await rows.aclose()


def read(route):
    if route in ("arrow", "dataframe"):
        cls = ArrowTableSource if route == "arrow" else DataFrameSource
        return cls(table, "id", source_id=route).as_table()["k"].to_pylist()
    source = PollingSource(
        Poll(), "id", source_id=route, record_id_columns="id",
        polling_config=PollingConfig(interval=0.01, duration=0.5),
    )
    if route == "polling-async":
        return asyncio.run(read_async(source))
    source.check_for_new_data()
    return source.as_table()["k"].to_pylist()


route, directory, container = sys.argv[1:]
directory = Path(directory)
paths = [directory / "wide.arrow"] if container == "wide" else sorted(
    directory.glob(f"*-{container}.arrow")
)
assert len(paths) == (1 if container == "wide" else 7)
for path in paths:
    table = pa.ipc.open_file(path).read_all()
    if container == "wide":
        assert read(route) == [{"entries": [{"key": "string", "value": 4}]}]
    else:
        try:
            read(route)
        except NarrowFloatKeyError as exc:
            expected = "dict key type float" if container == "dict" else "set element type float"
            assert expected in str(exc), str(exc)
            assert ".nested:" in str(exc) and ".entries:" in str(exc), str(exc)
        else:
            raise AssertionError(f"{route} accepted {path.name}")
"""


@pytest.fixture(scope="module")
def user_class_ipc(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("user-class-ipc")
    subprocess.run(
        [sys.executable, "-c", _USER_CLASS_IPC_WRITER, str(path)], check=True
    )
    return path


@pytest.mark.parametrize("route", ["arrow", "dataframe", "polling", "polling-async"])
def test_arrow_user_class_uses_stored_fields(user_class_ipc: Path, route: str) -> None:
    subprocess.run(
        [
            sys.executable,
            "-c",
            _USER_CLASS_IPC_READER,
            route,
            str(user_class_ipc),
            "wide",
        ],
        check=True,
    )


@pytest.mark.parametrize("route", ["arrow", "dataframe", "polling", "polling-async"])
@pytest.mark.parametrize("container", ["dict", "set"])
def test_arrow_nested_user_class_uses_stored_fields(
    user_class_ipc: Path, route: str, container: str
) -> None:
    subprocess.run(
        [
            sys.executable,
            "-c",
            _USER_CLASS_IPC_READER,
            route,
            str(user_class_ipc),
            container,
        ],
        check=True,
    )
