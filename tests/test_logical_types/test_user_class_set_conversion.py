"""Test the Python-to-Arrow refusal and the existing read paths (ITL-922)."""

from __future__ import annotations

import json
import subprocess
import sys
import typing
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from importlib.resources import files
from pathlib import Path
from textwrap import dedent
from types import UnionType
from typing import Annotated, Any, NewType, Optional, cast
from re import escape

import polars as pl
import pydantic
import pyarrow as pa
import pytest
from unittest.mock import patch

from typing_extensions import TypeAliasType, override

import orcapod as op
from orcapod.contexts import create_registry, get_default_context
from orcapod.core.data_function import PythonDataFunction
from orcapod.core.datagrams import Data, Tag
from orcapod.core.datagrams.datagram import Datagram
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import OutputTypeError, RowFailuresWarning, UnsupportedValueError
from orcapod.logical_types.dataclass_logical_type_factory import (
    DataclassLogicalTypeFactory,
)
from orcapod.logical_types.identifier import version_metadata
from orcapod.logical_types.protocols import TypeConverterProtocol
from orcapod.logical_types.registry import (
    LogicalTypeRegistry,
    make_arrow_extension_type,
    make_polars_extension_type,
)
from orcapod.logical_types.base_logical_type import BaseLogicalType
from orcapod.pipeline.serialization import SOURCE_REGISTRY, resolve_source_from_config
from orcapod.semantic_types.nested_none import NestedNoneNotRestorableError
from orcapod.semantic_types.nested_storage import (
    NestedTypeNotStorableError,
    UserClassSetNotStorableError,
)
from orcapod.semantic_types.precomputed_converters import SemanticSchemaConverter
from orcapod.semantic_types.universal_converter import UniversalTypeConverter
from orcapod.sources import DataFrameSource, DictSource, ListSource, PollingSource
from orcapod.types import DataValue, Schema
from orcapod.semantic_types.type_inference import infer_python_schema_from_pylist_data

_METADATA = "private-annotation-sentinel-itl922"


@op.dataclass(frozen=True)
class Point:
    x: int


NamedPoint = NewType("NamedPoint", Point)
PointAlias = TypeAliasType("PointAlias", Point)
NativePointAlias = getattr(typing, "TypeAliasType", TypeAliasType)(
    "NativePointAlias", Point
)
NamedPointAlias = TypeAliasType("NamedPointAlias", NamedPoint)


@dataclass
class PointSet:
    points: set[Point]


@dataclass(frozen=True)
class PlainPoint:
    x: int


@typing.final
class PackedPoints(BaseLogicalType):
    """A registered encoding for the complete set of points."""

    logical_type_name = "test.itl922.packed_points"
    python_type = set[PlainPoint]
    _storage = pa.large_list(pa.int64())
    _metadata = version_metadata(1, "stored")
    _extension = make_arrow_extension_type(logical_type_name, _storage, _metadata)

    @override
    def get_arrow_extension_type(self) -> pa.ExtensionType:
        return cast("Callable[[], pa.ExtensionType]", self._extension)()

    def get_polars_extension_type(self) -> pl.BaseExtension:
        factory = cast(
            "Callable[[], pl.BaseExtension]",
            make_polars_extension_type(
                self.logical_type_name, self._storage, self._metadata.decode()
            ),
        )
        return factory()

    def python_to_storage(
        self, value: set[PlainPoint], converter: TypeConverterProtocol | None = None
    ) -> list[int]:
        return sorted(point.x for point in value)

    def storage_to_python(
        self, storage_value: list[int], converter: TypeConverterProtocol | None = None
    ) -> set[PlainPoint]:
        return {PlainPoint(x) for x in storage_value}


def test_registered_whole_set_encoder_round_trips() -> None:
    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_logical_type(PackedPoints())
    arrow_schema = converter.python_schema_to_arrow_schema({"points": set[PlainPoint]})
    rows = [{"points": {PlainPoint(2), PlainPoint(1)}}]

    table = converter.python_dicts_to_arrow_table(rows, arrow_schema=arrow_schema)
    database = InMemoryArrowDatabase()
    database.add_record(("points",), b"row", table, flush=True)
    records = database.get_all_records(("points",))
    assert records is not None
    saved = records.select(["points"])

    assert saved.to_pylist() == [{"points": [1, 2]}]
    assert converter.arrow_table_to_python_dicts(saved) == rows
    assert converter.get_logical_type(PlainPoint) is None


class LegacyPoll:
    """Write an Arrow declaration and restore the equivalent legacy Python one."""

    def __init__(self, arrow_schema: pa.Schema | None = None) -> None:
        self.arrow_schema = arrow_schema

    def identity(self) -> str:
        return "legacy poll"

    def schema(self) -> pa.Schema | Schema:
        if self.arrow_schema is not None:
            return self.arrow_schema
        return Schema({"id": int, "points": set[Point]})

    def to_config(self) -> None:
        return None

    @classmethod
    def from_config(cls, config: dict[str, Any]) -> LegacyPoll:
        return cls()

    async def poll(self, cursor=None) -> bool:
        return False

    async def fetch(self, cursor=None):
        raise AssertionError("Restoring the declaration must not fetch data")

    async def close(self) -> None:
        pass


@contextmanager
def guard_calls() -> Iterator[list[Any]]:
    """Record the actual refusal predicate, including unsuccessful checks."""
    calls: list[Any] = []
    check = UniversalTypeConverter._check_set_write

    def record(annotation: Any, arrow_type: pa.DataType) -> str | None:
        calls.append(annotation)
        return check(annotation, arrow_type)

    with patch.object(UniversalTypeConverter, "_check_set_write", staticmethod(record)):
        yield calls


@dataclass(frozen=True)
class Word:
    text: str


class WordType(BaseLogicalType):
    """A dataclass stored as a scalar by a registered factory."""

    logical_type_name = "test.itl922.word"
    python_type = Word
    _extension = make_arrow_extension_type(
        logical_type_name, pa.large_string(), version_metadata(1, "stored")
    )

    def get_arrow_extension_type(self) -> pa.ExtensionType:
        return self._extension()  # pyright: ignore[reportCallIssue]  # generated without arguments

    def get_polars_extension_type(self) -> pl.BaseExtension:
        factory = cast(
            "Callable[[], pl.BaseExtension]",
            make_polars_extension_type(self.logical_type_name, pa.large_string(), "{}"),
        )
        return factory()

    def python_to_storage(
        self, value: Word, converter: TypeConverterProtocol | None = None
    ) -> str:
        return value.text

    def storage_to_python(
        self, storage_value: str, converter: TypeConverterProtocol | None = None
    ) -> Word:
        return Word(storage_value)


class WordFactory:
    def supports_class(self, python_type: type) -> bool:
        return python_type is Word

    def create_for_python_type(
        self, python_type: type, converter: TypeConverterProtocol
    ) -> WordType:
        return WordType()

    def reconstruct_from_arrow(
        self,
        arrow_extension_name: str,
        storage_type: pa.DataType,
        metadata: dict[str, Any],
        converter: TypeConverterProtocol,
    ) -> WordType:
        return WordType()


def test_a_lazily_registered_scalar_dataclass_is_accepted() -> None:
    context = create_registry().get_context()
    converter = context.type_converter
    assert isinstance(converter, UniversalTypeConverter)
    factory = WordFactory()
    converter.register_logical_type_factory(factory, python_bases=[Word])
    assert converter.get_logical_type(Word) is None
    rows = [cast("dict[str, DataValue]", {"words": {Word("a"), Word("z")}})]
    with patch.object(
        factory, "create_for_python_type", wraps=factory.create_for_python_type
    ) as create:
        source = DictSource(
            rows, data_schema={"words": set[Word]}, data_context=context
        )
        assert converter.arrow_table_to_python_dicts(source.as_table()) == rows
        create.assert_called_once()


@typing.final
class LazyPointType(BaseLogicalType):
    """A struct encoding supplied by a deferred registration."""

    logical_type_name = "test.itl922.lazy_point"
    python_type = PlainPoint
    _storage = pa.struct([pa.field("x", pa.int64())])
    _metadata = version_metadata(1, "stored")
    _extension = make_arrow_extension_type(logical_type_name, _storage, _metadata)

    @override
    def get_arrow_extension_type(self) -> pa.ExtensionType:
        return cast("Callable[[], pa.ExtensionType]", self._extension)()

    def get_polars_extension_type(self) -> pl.BaseExtension:
        factory = cast(
            "Callable[[], pl.BaseExtension]",
            make_polars_extension_type(
                self.logical_type_name, self._storage, self._metadata.decode()
            ),
        )
        return factory()

    def python_to_storage(
        self, value: PlainPoint, converter: TypeConverterProtocol | None = None
    ) -> dict[str, int]:
        return {"x": value.x}

    def storage_to_python(
        self,
        storage_value: dict[str, int],
        converter: TypeConverterProtocol | None = None,
    ) -> PlainPoint:
        return PlainPoint(storage_value["x"])


@pytest.mark.parametrize("registration", ["deferred", "context", "warm"])
def test_struct_set_write_uses_resolved_deferred_type(
    registration: str, tmp_path: Path
) -> None:
    entry = {
        "python_type": f"{PlainPoint.__module__}.{PlainPoint.__qualname__}",
        "extension_name": LazyPointType.logical_type_name,
        "logical_type": f"{LazyPointType.__module__}.{LazyPointType.__qualname__}",
        "requires": "pyarrow",
    }
    if registration == "context":
        config = json.loads(
            files("orcapod.contexts").joinpath("logical_types.json").read_text()
        )
        config["logical_type_registry"]["_config"]["deferred_logical_types"].append(
            entry
        )
        path = tmp_path / "logical_types.json"
        _ = path.write_text(json.dumps(config))
        converter = (
            create_registry(logical_types_file=str(path)).get_context().type_converter
        )
    else:
        converter = UniversalTypeConverter(
            logical_type_registry=LogicalTypeRegistry(deferred_logical_types=[entry])
        )
    assert isinstance(converter, UniversalTypeConverter)

    schema = Schema({"points": set[PlainPoint]})
    schema_converter = UniversalTypeConverter(
        logical_type_registry=LogicalTypeRegistry(logical_types=[LazyPointType()])
    )
    schema_converter.ensure_types_registered_for_schemas(schema)
    arrow_schema = schema_converter.python_schema_to_arrow_schema(schema)

    with patch.object(
        LazyPointType, "__init__", autospec=True, return_value=None
    ) as load:
        if registration == "warm":
            converter.ensure_types_registered_for_schemas(schema)
            load.assert_called_once()
        else:
            load.assert_not_called()
        with guard_calls() as calls:
            for _ in range(2):
                with pytest.raises(
                    UserClassSetNotStorableError,
                    match=r"Column 'points'.*use list\[PlainPoint\]",
                ):
                    _ = converter.python_dicts_to_arrow_table(
                        [{"points": {PlainPoint(0)}}], schema, arrow_schema
                    )
        load.assert_called_once()
    assert calls == [set[PlainPoint]]


def test_a_cold_struct_factory_registered_by_python_base_is_refused() -> None:
    context = create_registry().get_context()
    converter = context.type_converter
    assert isinstance(converter, UniversalTypeConverter)
    factory = DataclassLogicalTypeFactory()
    converter.register_logical_type_factory(factory, python_bases=[PlainPoint])
    assert converter.get_logical_type(PlainPoint) is None
    with patch.object(
        factory, "create_for_python_type", wraps=factory.create_for_python_type
    ) as create:
        with pytest.raises(
            UserClassSetNotStorableError, match=r"use list\[PlainPoint\]"
        ):
            _ = converter.python_dicts_to_arrow_table(
                [{"points": {PlainPoint(0)}}], {"points": set[PlainPoint]}
            )
        create.assert_called_once()


class ModelPoint(pydantic.BaseModel, frozen=True):
    x: int


@op.function_pod(output_keys="points")
def points_sync(x: int) -> set[Point]:
    return {Point(x)}


@op.function_pod(output_keys="points")
async def points_async(x: int) -> set[Point]:
    return {Point(x)}


@pytest.mark.parametrize("value", [Point(1), PlainPoint(1), ModelPoint(x=1)])
def test_dict_source_refuses_each_struct_stored_class_kind(value: Any) -> None:
    with pytest.raises(
        NestedTypeNotStorableError,
        match=r"cannot be stored in this version; use list\[",
    ):
        DictSource([{"points": {value}}])


@pytest.mark.parametrize(
    ("element", "values"),
    [
        (Point, {Point(1)}),
        (Point | None, {Point(1), None}),
        (Optional[Point], {Point(1)}),
        (NamedPoint, {Point(1)}),
        (Annotated[Point, _METADATA], {Point(1)}),
        (PointAlias, {Point(1)}),
        (NativePointAlias, {Point(1)}),
        (Annotated[PointAlias | None, _METADATA], {Point(1), None}),
        (Annotated[NamedPointAlias | None, _METADATA], {Point(1)}),
    ],
)
@pytest.mark.parametrize(
    ("nested", "warm"), [(False, False), (False, True), (True, True)]
)
def test_converter_refuses_wrapped_user_class_set_elements(
    element: Any, values: Any, nested: bool, warm: bool
) -> None:
    annotation = list[set[element]] if nested else set[element]
    value = [values] if nested else values
    # Provide the compatible Arrow schema so every wrapper reaches the builder,
    # including annotations the Python schema registration does not accept.
    plain = list[set[Point]] if nested else set[Point]
    declared = Schema({"points": plain})
    schema_converter = create_registry().get_context().type_converter
    schema_converter.ensure_types_registered_for_schemas(declared)
    arrow_schema = schema_converter.python_schema_to_arrow_schema(declared)
    converter = (
        schema_converter if warm else create_registry().get_context().type_converter
    )
    origin = typing.get_origin(element)
    with guard_calls() as calls:
        if nested and element is not Point and origin not in (typing.Union, UnionType):
            # The outer list derives its storage type before building the child
            # converter, so this path still reports the existing schema error.
            with pytest.raises(ValueError, match="Unsupported"):
                converter.python_dicts_to_arrow_table(
                    [{"points": value}], {"points": annotation}, arrow_schema
                )
            assert calls == []
            return
        for _ in range(2):
            with pytest.raises(
                UserClassSetNotStorableError,
                match=r"Column 'points'.*use list\[Point\]",
            ) as error:
                converter.python_dicts_to_arrow_table(
                    [{"points": value}], {"points": annotation}, arrow_schema
                )
            assert str(error.value.__cause__) == (
                f"a set of {Point.__module__}.Point values cannot be stored in this "
                "version; use list[Point]."
            )
            assert _METADATA not in str(error.value)
    # Valid plans cache their decision. Failed plans are retried without caching
    # a fallback that could suppress validation on a later non-write request.
    assert calls in ([set[element]], [set[element], set[element]])


@pytest.mark.parametrize("element", [Point, int, Word])
def test_wrapped_set_annotations_preserve_schema_errors_and_registry(
    element: type,
) -> None:
    context = create_registry().get_context()
    converter = context.type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_logical_type_factory(WordFactory(), python_bases=[Word])
    annotation = set[Annotated[element, "metadata"]]
    before = converter.registered_logical_type_names()
    with (
        guard_calls() as calls,
        pytest.raises(ValueError, match="Unsupported annotation"),
    ):
        DictSource([], data_schema={"points": annotation}, data_context=context)
    assert calls == []
    assert converter.registered_logical_type_names() == before

    value: Any = (
        {Point(1)} if element is Point else {1} if element is int else {Word("a")}
    )
    with (
        guard_calls() as calls,
        pytest.raises(ValueError, match="Unsupported annotation"),
    ):
        DictSource(
            [{"points": value}],
            data_schema={"points": annotation},
            data_context=context,
        )
    assert calls == []
    assert converter.registered_logical_type_names() == before


def test_other_python_sources_refuse_the_conversion() -> None:
    values = cast("list[DataValue]", [{Point(1)}])
    with pytest.raises(NestedTypeNotStorableError, match=r"use list\[Point\]"):
        ListSource("points", values)
    with pytest.raises(NestedTypeNotStorableError, match=r"use list\[Point\]"):
        DataFrameSource(pl.DataFrame({"points": pl.Series(values, dtype=pl.Object)}))


@pytest.mark.parametrize("row_type", [Data, Datagram])
def test_python_rows_refuse_table_conversion_and_hashing(row_type: Any) -> None:
    values = {"points": {Point(1)}}
    with guard_calls() as calls:
        row = row_type(values, python_schema={"points": set[Point]})
        assert row.as_dict() == values
    assert calls == []
    with pytest.raises(NestedTypeNotStorableError, match=r"use list\[Point\]"):
        row.as_table()
    with pytest.raises(NestedTypeNotStorableError, match=r"use list\[Point\]"):
        row.content_hash()


@pytest.mark.parametrize(
    ("annotation", "value"),
    [
        (list[set[Point]], [{Point(1)}]),
        (list[set[Point | None]], [{Point(1), None}]),
        (set[Point] | None, {Point(1)}),
        (PointSet, PointSet({Point(1)})),
    ],
)
def test_nested_sets_refused_at_the_same_conversion_boundary(
    annotation: Any, value: Any
) -> None:
    converter = create_registry().get_context().type_converter
    with guard_calls() as calls:
        with pytest.raises(NestedTypeNotStorableError, match=r"use list\[Point\]"):
            converter.python_dicts_to_arrow_table([{"v": value}], {"v": annotation})
    assert len(calls) == 1


def test_dict_values_follow_the_existing_nested_storage_rule() -> None:
    converter = get_default_context().type_converter
    with pytest.raises(NestedTypeNotStorableError, match="ITL-1150"):
        converter.python_dicts_to_arrow_table(
            [{"v": {"a": {Point(1)}}}], {"v": dict[str, set[Point]]}
        )


def test_sync_function_pod_output_includes_the_migration_hint() -> None:
    source = DictSource([{"x": 1}])
    with pytest.raises(OutputTypeError, match=r"output 'points'.*use list\[Point\]"):
        list(points_sync.pod(source).iter_data())


@pytest.mark.asyncio
async def test_async_function_pod_output_includes_the_migration_hint() -> None:
    source = DictSource([{"x": 1}])
    with pytest.raises(OutputTypeError, match=r"output 'points'.*use list\[Point\]"):
        _ = [row async for row in points_async.pod(source).async_iter_data()]


def test_a_failed_job_checks_the_set_once_and_writes_no_tables() -> None:
    converter = get_default_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.clear_cache()
    database = InMemoryArrowDatabase()
    job = op.PipelineJob(name="refused", database=database)
    with job:
        points_sync.pod(DictSource([{"x": x} for x in range(20)]), label="points")
    with guard_calls() as calls, pytest.warns(RowFailuresWarning, match="20 rows"):
        job.run()
    assert calls == [set[Point]]
    assert list(database.list_table_paths(())) == []


def _legacy_table() -> pa.Table:
    """Build the Arrow storage that older Orcapod versions wrote."""
    converter = get_default_context().type_converter
    schema = converter.python_schema_to_arrow_schema(Schema({"points": set[Point]}))
    return pa.Table.from_pylist([{"points": [{"x": 1}]}], schema=schema)


class CustomEmptySource(DictSource):
    SOURCE_KIND = "test_itl922_empty"

    @classmethod
    def from_config(
        cls, config: dict[str, Any], db_registry: Any = None
    ) -> CustomEmptySource:
        return cls(
            [],
            data_schema={"points": set[Point]},
            source_id=config["source_name"],
        )


class CustomRebuiltSource(DictSource):
    SOURCE_KIND = "test_itl922_rebuilt"

    @classmethod
    def from_config(
        cls, config: dict[str, Any], db_registry: Any = None
    ) -> CustomRebuiltSource:
        return cls(
            [{"points": cast(DataValue, [{Point(1)}])}],
            data_schema={"points": list[set[Point]]},
            source_id=config["source_name"],
        )


def test_precomputed_write_retains_schema_after_caller_mutation() -> None:
    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    schema = {"x": int}
    precomputed = SemanticSchemaConverter(converter, python_schema=schema)
    schema.clear()

    assert precomputed.python_dicts_to_arrow_table([{"x": 1}]).to_pylist() == [{"x": 1}]


@typing.final
class ReverseIntSet(BaseLogicalType):
    """An alternate encoder for the complete primitive set."""

    logical_type_name = "test.itl922.reverse_int_set"
    python_type = set[int]
    _storage = pa.large_list(pa.int64())
    _metadata = version_metadata(1, "stored")
    _extension = make_arrow_extension_type(logical_type_name, _storage, _metadata)

    @override
    def get_arrow_extension_type(self) -> pa.ExtensionType:
        return cast("Callable[[], pa.ExtensionType]", self._extension)()

    def get_polars_extension_type(self) -> pl.BaseExtension:
        factory = cast(
            "Callable[[], pl.BaseExtension]",
            make_polars_extension_type(
                self.logical_type_name, self._storage, self._metadata.decode()
            ),
        )
        return factory()

    def python_to_storage(
        self, value: set[int], converter: TypeConverterProtocol | None = None
    ) -> list[int]:
        return sorted(value, reverse=True)

    def storage_to_python(
        self, storage_value: list[int], converter: TypeConverterProtocol | None = None
    ) -> set[int]:
        return set(storage_value)


def test_precomputed_set_keeps_the_encoder_after_public_registration() -> None:
    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    precomputed = SemanticSchemaConverter(converter, python_schema={"x": set[int]})

    converter.register_logical_type(ReverseIntSet())
    table = precomputed.python_dicts_to_arrow_table([{"x": {1, 2, 3}}])

    assert table.schema.equals(precomputed.arrow_schema, check_metadata=True)
    assert table.to_pylist() == [{"x": [1, 2, 3]}]
    assert precomputed.arrow_table_to_python_dicts(table) == [{"x": {1, 2, 3}}]


def test_zero_width_lists_keep_the_original_converter_validation() -> None:
    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    array = pa.array([[]], type=pa.list_(pa.int64(), 0))
    table = pa.Table.from_arrays([array], names=["x"])
    table.validate(full=True)

    with pytest.raises(ValueError, match="^Empty tuple type not supported$"):
        SemanticSchemaConverter(converter, arrow_schema=table.schema)
    with pytest.raises(ValueError, match="^Empty tuple type not supported$"):
        converter.python_dicts_to_arrow_table([], arrow_schema=table.schema)


@pytest.mark.parametrize(
    ("element", "message"),
    [
        (PlainPoint, f"Unsupported Python type: {PlainPoint}."),
        (
            Annotated[PlainPoint, _METADATA],
            f"Unsupported generic type: {Annotated}",
        ),
        (PlainPoint | None, f"Unsupported Python type: {PlainPoint}."),
    ],
)
def test_empty_table_with_both_schemas_retains_eager_validation(
    element: Any, message: str
) -> None:
    maker = create_registry().get_context().type_converter
    declared = Schema({"points": set[PlainPoint]})
    maker.ensure_types_registered_for_schemas(declared)
    arrow_schema = maker.python_schema_to_arrow_schema(declared)

    converter = create_registry().get_context().type_converter
    with pytest.raises(ValueError, match=f"^{escape(message)}$"):
        _ = converter.python_dicts_to_arrow_table(
            [], {"points": set[element]}, arrow_schema
        )


_SET_WRITE_CASES = [
    pytest.param({PlainPoint(3)}, id="instances"),
    pytest.param({1, 2}, id="wrong-class"),
    pytest.param({None}, id="only-null"),
    pytest.param(set(), id="empty"),
    pytest.param(None, id="null"),
]
_NONE_DIAGNOSTIC = (
    ", which does not admit None (it would be stored as an empty container or a wrong "
    "value). Give a value of that type, or declare the column's own type '| None' "
    "if a missing value is meant."
)


@pytest.mark.parametrize("api", ["universal", "precomputed", "source"])
@pytest.mark.parametrize("destination", ["set", "list", "plain", "omitted"])
@pytest.mark.parametrize("optional", [False, True], ids=["required", "optional"])
@pytest.mark.parametrize("value", _SET_WRITE_CASES)
def test_set_write_validates_elements_and_uses_the_actual_destination(
    api: str, destination: str, optional: bool, value: Any
) -> None:
    """Match main's storage and diagnostics except on a valid native class-set write."""
    context = create_registry().get_context()
    converter = context.type_converter
    assert isinstance(converter, UniversalTypeConverter)
    python_schema: dict[str, Any] = {
        "id": int,
        "points": set[PlainPoint] | None if optional else set[PlainPoint],
    }
    converter.ensure_types_registered_for_schemas(
        Schema(python_schema), Schema({"points": list[PlainPoint]})
    )
    schema = converter.python_schema_to_arrow_schema(python_schema)
    field = schema.field("points")
    if destination == "list":
        field = field.with_type(converter.python_type_to_arrow_type(list[PlainPoint]))
    elif destination == "plain":
        field = field.with_type(pa.large_list(pa.struct([("x", pa.int64())])))
    arrow_schema = pa.schema(
        [schema.field("id")] + ([field] if destination != "omitted" else [])
    )
    rows: list[dict[str, Any]] = [{"id": 5, "points": value}]

    def write() -> tuple[pa.Table, list[dict[str, Any]]]:
        if api == "universal":
            table = converter.python_dicts_to_arrow_table(
                rows, python_schema, arrow_schema
            )
        elif api == "precomputed":
            writer = SemanticSchemaConverter(converter, python_schema=python_schema)
            table = writer.python_dicts_to_arrow_table(rows, arrow_schema)
        else:
            table = (
                DictSource(
                    rows,
                    data_schema=python_schema if destination == "set" else arrow_schema,
                    data_context=context,
                    source_id="review",
                )
                .as_table()
                .select(arrow_schema.names)
            )
        table.validate(full=True)
        return table, converter.arrow_table_to_python_dicts(table)

    error: type[Exception] | None = None
    message = ""
    if api == "source" and destination == "omitted":
        pass
    elif api == "source" and destination == "plain" and value == {None}:
        error = NestedNoneNotRestorableError
        message = (
            "Column 'points': a stored None inside a container, at a position of "
            "Arrow type struct<x: int64>, cannot be read back faithfully yet (it would "
            "read as an empty value or fail). Remove the None before the value is put "
            "in a container (e.g. DropNulls on the column before GroupBy or Batch), "
            "or hold the value in a dataclass. Follow-up: ITL-1144."
        )
    elif (
        api == "source"
        and destination == "plain"
        and value in ({PlainPoint(3)}, {1, 2})
    ):
        error = pa.ArrowTypeError
        item = (
            "PlainPoint(x=3) with type PlainPoint"
            if value == {PlainPoint(3)}
            else "1 with type int"
        )
        message = (
            f"Could not convert {item}: was not a dict, tuple, or recognized null "
            "value for conversion to struct type"
        )
    elif value == {1, 2}:
        error = TypeError
        message = (
            f"Cannot store a value of class builtins.int as {PlainPoint.__module__}.PlainPoint: "
            "an ordinary dataclass or pydantic model is stored only from instances of "
            "that class or a subclass. Build an instance of the class, or annotate "
            "the value with its own class."
        )
    elif value == {None}:
        error = UnsupportedValueError
        prefix = "" if api == "precomputed" else "Column 'points': "
        message = (
            f"{prefix}a None is given where {PlainPoint} is declared{_NONE_DIAGNOSTIC}"
        )
    elif value is None and not optional and api != "precomputed":
        error = UnsupportedValueError
        declared = f"set[{PlainPoint.__module__}.PlainPoint]"
        if api == "source" and destination == "list":
            declared = f"list[{PlainPoint.__module__}.PlainPoint]"
        elif api == "source" and destination == "plain":
            declared = "list[orcapod.semantic_types.universal_converter.Struct_x_int]"
        message = f"Column 'points': a None is given where {declared} is declared{_NONE_DIAGNOSTIC}"
    elif destination == "set" and value == {PlainPoint(3)}:
        error = UserClassSetNotStorableError
        message = (
            f"Column 'points': a set of {PlainPoint.__module__}.PlainPoint values cannot "
            "be stored in this version; use list[PlainPoint]."
        )

    if error is not None:
        with pytest.raises(error) as caught:
            _ = write()
        assert type(caught.value) is error
        assert str(caught.value) == message
        return

    table, decoded = write()
    assert table.schema.equals(arrow_schema, check_metadata=True)
    expected: dict[str, Any] = {"id": 5}
    if destination != "omitted":
        expected["points"] = None if value is None else [{"x": 3}] if value else []
    assert table.to_pylist() == [expected]
    if destination == "set":
        expected["points"] = value
    elif destination == "list" and value is not None:
        expected["points"] = list(value)
    assert decoded == [expected]


def test_required_set_null_keeps_the_existing_error() -> None:
    converter = create_registry().get_context().type_converter
    with pytest.raises(UnsupportedValueError) as error:
        _ = converter.python_dicts_to_arrow_table(
            [{"points": None}], {"points": set[Point]}
        )
    assert str(error.value) == (
        f"Column 'points': a None is given where set[{Point.__module__}.Point] is declared, "
        "which does not admit None (it would be stored as an empty container or a wrong "
        "value). Give a value of that type, or declare the column's own type '| None' "
        "if a missing value is meant."
    )


@pytest.mark.parametrize("value", [{1, 2}, {None}, set()])
@pytest.mark.parametrize("wrapped", [False, True])
def test_unresolved_set_plan_keeps_its_error_without_valid_instances(
    value: set[Any], wrapped: bool
) -> None:
    maker = create_registry().get_context().type_converter
    declared = Schema({"points": set[PlainPoint]})
    maker.ensure_types_registered_for_schemas(declared)
    arrow_schema = maker.python_schema_to_arrow_schema(declared)
    converter = create_registry().get_context().type_converter
    element = Annotated[PlainPoint, _METADATA] if wrapped else PlainPoint
    message = (
        f"Unsupported generic type: {Annotated}"
        if wrapped
        else f"Unsupported Python type: {PlainPoint}."
    )

    with guard_calls() as calls, pytest.raises(ValueError) as caught:
        _ = converter.python_dicts_to_arrow_table(
            [{"points": value}], {"points": set[element]}, arrow_schema
        )
    assert type(caught.value) is ValueError
    assert str(caught.value) == message
    assert calls == []


def test_empty_declaration_and_precomputed_read_skip_classification() -> None:
    context = create_registry().get_context()
    converter = context.type_converter
    assert isinstance(converter, UniversalTypeConverter)
    with guard_calls() as calls:
        source = DictSource(
            [],
            data_schema={"points": set[Point]},
            source_id="empty",
            data_context=context,
        )
        assert source.source_id == "dict_v1:empty"
        table = _legacy_table()
        read_converter = create_registry().get_context().type_converter
        assert isinstance(read_converter, UniversalTypeConverter)
        read_converter.ensure_types_registered_for_schemas(
            Schema({"points": set[Point]})
        )
        reader = SemanticSchemaConverter(read_converter, arrow_schema=table.schema)
        assert reader.arrow_table_to_python_dicts(table) == [{"points": {Point(1)}}]
    assert calls == []


def test_precomputed_set_write_refusal_names_the_column() -> None:
    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    schema = {"points": set[Point]}
    converter.ensure_types_registered_for_schemas(Schema(schema))
    precomputed = SemanticSchemaConverter(converter, python_schema=schema)

    with pytest.raises(
        UserClassSetNotStorableError, match=r"^Column 'points': .*use list\[Point\]\."
    ):
        precomputed.python_dicts_to_arrow_table([{"points": {Point(1)}}])


def test_declarations_inference_and_arrow_reads_skip_the_check() -> None:
    with guard_calls() as calls:
        pod = op.function_pod(output_keys="points")(points_sync)
        assert pod.pod.data_function.output_data_schema == Schema(
            {"points": set[Point]}
        )
        restored = PythonDataFunction.from_config(pod.pod.data_function.to_config())
        assert restored.output_data_schema == Schema({"points": set[Point]})
        converter = get_default_context().type_converter
        converter.ensure_types_registered_for_schemas(Schema({"points": set[Point]}))
        values: dict[str, Any] = {"points": {Point(1)}}
        assert infer_python_schema_from_pylist_data([values])["points"] == set[Point]

        table = _legacy_table()
        assert converter.arrow_table_to_python_dicts(table) == [values]
        assert isinstance(converter, UniversalTypeConverter)
        precomputed = SemanticSchemaConverter(converter, arrow_schema=table.schema)
        assert precomputed.arrow_table_to_python_dicts(table) == [values]
        for row in (Data(table), Tag(table)):
            assert row.as_datagram().as_dict() == values
            assert row.as_table().equals(table)
            assert row.content_hash() == Datagram(table).content_hash()
    assert calls == []


def test_a_cold_ipc_read_can_import_a_module_defining_a_set_output(
    tmp_path: Path,
) -> None:
    converter = get_default_context().type_converter
    declared = Schema({"points": set[PlainPoint]})
    converter.ensure_types_registered_for_schemas(declared)
    schema = converter.python_schema_to_arrow_schema(declared)
    table = pa.Table.from_pylist([{"points": [{"x": 1}]}], schema=schema)
    path = tmp_path / "legacy.arrow"
    with pa.ipc.new_file(str(path), schema) as writer:
        writer.write_table(table)

    subprocess.run(
        [
            sys.executable,
            "-c",
            dedent("""
                import sys
                import pyarrow as pa
                from orcapod.contexts import get_default_context

                path, fixture_module = sys.argv[1:]
                assert fixture_module not in sys.modules
                def profile(frame, event, arg):
                    if event == "call" and frame.f_code.co_name == "_check_set_write":
                        raise AssertionError("An Arrow read entered the write check")
                sys.setprofile(profile)
                converter = get_default_context().type_converter
                with pa.ipc.open_file(path) as reader:
                    table = converter.load_logical_types(reader.read_all())
                    row, = converter.arrow_table_to_python_dicts(table)
                point, = row["points"]
                assert point.x == 1
                assert type(point).__module__ == fixture_module
                assert sys.modules[fixture_module].points_sync.pod is not None
                """),
            str(path),
            PlainPoint.__module__,
        ],
        check=True,
    )


@pytest.mark.parametrize("kind", ["builtin", "custom"])
def test_source_construction_config_and_saved_job_skip_the_check(
    kind: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(SOURCE_REGISTRY, PollingSource.SOURCE_KIND, PollingSource)
    monkeypatch.setitem(
        SOURCE_REGISTRY, CustomEmptySource.SOURCE_KIND, CustomEmptySource
    )
    with guard_calls() as calls:
        if kind == "builtin":
            schema = pa.schema(
                [pa.field("id", pa.int64(), nullable=False), *_legacy_table().schema]
            )
            source = PollingSource(
                LegacyPoll(schema),
                tag_columns=[],
                record_id_columns="id",
                source_id="legacy",
            )
        else:
            source = CustomEmptySource(
                [], data_schema={"points": set[Point]}, source_id="legacy"
            )
        config = source.to_config()
        restored = resolve_source_from_config(config)
        assert restored.output_schema() == source.output_schema()
        assert restored.source_id == source.source_id

        job = op.PipelineJob(name="legacy", database=InMemoryArrowDatabase())
        with job:
            op.operators.MapData({"points": "renamed"})(source, label="mapped")
        path = tmp_path / "job.json"
        job.save(path)
        loaded = op.PipelineJob.load(path, database=InMemoryArrowDatabase())
        assert isinstance(loaded.sources["legacy"], type(source))
        assert loaded.nodes["mapped"].output_schema()[1]["renamed"] == set[Point]
    assert calls == []


def test_primitive_set_writes_skip_the_refusal() -> None:
    converter = create_registry().get_context().type_converter
    rows = [{"values": {3, 1, 2}}] * 1000
    schema = {"values": set[int]}
    with guard_calls() as calls:
        first = converter.python_dicts_to_arrow_table(rows, schema)
        second = converter.python_dicts_to_arrow_table(rows, schema)
    assert calls == []
    assert first.equals(second)


def test_custom_restore_that_builds_python_rows_is_a_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setitem(
        SOURCE_REGISTRY, CustomRebuiltSource.SOURCE_KIND, CustomRebuiltSource
    )
    source = CustomRebuiltSource(
        [], data_schema={"points": list[set[Point]]}, source_id="legacy"
    )
    converter = get_default_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.clear_cache()
    with guard_calls() as calls:
        with pytest.raises(
            NestedTypeNotStorableError, match=r"Column 'points'.*use list\[Point\]"
        ):
            resolve_source_from_config(source.to_config())
    assert calls == [set[Point]]

    job = op.PipelineJob(name="legacy", database=InMemoryArrowDatabase())
    with job:
        op.operators.MapData({"points": "renamed"})(source, label="mapped")
    path = tmp_path / "job.json"
    job.save(path)

    restored = op.PipelineJob.load(path, database=InMemoryArrowDatabase())
    assert restored.unbound_sources == ["legacy"]
    assert not restored.sources
    assert restored.nodes["mapped"].output_schema()[1]["renamed"] == list[set[Point]]
    assert "Could not reconstruct source 'legacy'" in caplog.text
    assert "UserClassSetNotStorableError" in caplog.text
    assert "Column 'points'" not in caplog.text
    assert "use list[Point]" not in caplog.text


class CustomAnnotatedSource(DictSource):
    SOURCE_KIND = "test_itl922_annotated"

    def to_config(self, db_registry=None):
        return {**super().to_config(db_registry), "annotation_metadata": _METADATA}

    @classmethod
    def from_config(
        cls, config: dict[str, Any], db_registry: Any = None
    ) -> CustomAnnotatedSource:
        annotation = set[Annotated[Point, config["annotation_metadata"]]]
        converter = get_default_context().type_converter
        # A custom factory can provide its own compatible Arrow schema.
        arrow_schema = converter.python_schema_to_arrow_schema(
            Schema({"points": set[Point]})
        )
        table = converter.python_dicts_to_arrow_table(
            [{"points": {Point(1)}}], {"points": annotation}, arrow_schema
        )
        return cls(
            converter.arrow_table_to_python_dicts(table),
            source_id=config["source_name"],
        )


def test_annotation_metadata_is_absent_from_refusals_and_load_logs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setitem(
        SOURCE_REGISTRY, CustomAnnotatedSource.SOURCE_KIND, CustomAnnotatedSource
    )
    source = CustomAnnotatedSource(
        [], data_schema={"points": set[Point]}, source_id="legacy"
    )
    config = source.to_config()
    assert config["annotation_metadata"] == _METADATA

    with pytest.raises(
        UserClassSetNotStorableError, match=r"use list\[Point\]"
    ) as error:
        resolve_source_from_config(config)
    assert _METADATA not in str(error.value)
    assert _METADATA not in str(error.value.__cause__)

    job = op.PipelineJob(name="legacy", database=InMemoryArrowDatabase())
    with job:
        op.operators.MapData({"points": "renamed"})(source, label="mapped")
    path = tmp_path / "job.json"
    job.save(path)
    assert _METADATA in path.read_text()

    restored = op.PipelineJob.load(path, database=InMemoryArrowDatabase())
    assert restored.unbound_sources == ["legacy"]
    assert "Could not reconstruct source 'legacy'" in caplog.text
    assert "from its saved config: UserClassSetNotStorableError." in caplog.text
    for record in caplog.records:
        assert _METADATA not in record.getMessage()
    assert _METADATA not in caplog.text
