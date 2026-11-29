"""Exercise the ITL-922 rule at declarations and across saved and inferred data."""

from __future__ import annotations

import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from types import FrameType
from typing import Any, cast

import polars as pl
import pyarrow as pa
import pytest

import orcapod as op
from orcapod.contexts import create_registry, get_default_context
from orcapod.core.data_function import PythonDataFunction
from orcapod.core.datagrams import Data, Tag
from orcapod.core.datagrams.datagram import Datagram
from orcapod.core.function_pod import FunctionPod
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.databases import InMemoryArrowDatabase
from orcapod.logical_types.dataclass_logical_type_factory import (
    DataclassLogicalTypeFactory,
)
from orcapod.logical_types.list_logical_type_factory import ListLogicalTypeFactory
from orcapod.logical_types.protocols import TypeConverterProtocol
from orcapod.logical_types.registry import (
    make_arrow_extension_type,
    make_polars_extension_type,
)
from orcapod.logical_types.base_logical_type import BaseLogicalType
from orcapod.pipeline.serialization import SOURCE_REGISTRY
from orcapod.semantic_types.nested_storage import NestedTypeNotStorableError
from orcapod.semantic_types.universal_converter import UniversalTypeConverter
from orcapod.sources import DictSource, ListSource, PollingSource
from orcapod.types import DataValue, Schema


@op.dataclass(frozen=True)
class Point:
    x: int


@dataclass
class PointSet:
    points: set[Point]


@dataclass(frozen=True)
class PlainPoint:
    x: int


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
def guard_calls() -> Iterator[list[str]]:
    """Count calls through every imported reference to the same guard."""
    calls: list[str] = []

    def record(frame: FrameType, event: str, arg: object) -> None:
        if event == "call" and frame.f_code.co_name == "require_supported_sets":
            calls.append(frame.f_code.co_name)

    previous = sys.getprofile()
    sys.setprofile(record)
    try:
        yield calls
    finally:
        sys.setprofile(previous)


def _inc(x: int) -> int:
    return x + 1


def _consume(points: set[Point]) -> int:
    return len(points)


def _legacy_table() -> pa.Table:
    return get_default_context().type_converter.python_dicts_to_arrow_table(
        [{"id": 1, "points": {Point(1)}}]
    )


def test_each_definition_calls_the_guard_once() -> None:
    converter = get_default_context().type_converter
    assert isinstance(converter, TypeConverterProtocol)
    arrow = _legacy_table().schema.field("points").with_nullable(False)
    schema = Schema({"points": set[Point]})
    companion = (pa.schema([]), pa.schema([arrow]))
    value = cast("dict[str, DataValue]", {"points": {Point(1)}})
    for define in (
        lambda: Datagram(value, python_schema=schema),
        lambda: Tag(value, python_schema=schema),
        lambda: Data(value, python_schema=schema),
        lambda: DictSource([value], data_schema=schema),
        lambda: ListSource("points", [{Point(1)}], data_schema=schema),
        lambda: PollingSource(LegacyPoll(), tag_columns=[], record_id_columns="id"),
        lambda: op.SourceNode("node", Schema(), schema),
        lambda: op.SourceNode("node", Schema(), schema, arrow_schemas=companion),
        lambda: SourceJobNode("node", Schema(), schema, arrow_schemas=companion),
        lambda: op.function_pod(output_keys="n")(_consume),
        lambda: FunctionPod.from_fn(_consume, output_keys="n"),
        lambda: PythonDataFunction(_inc, output_schema=schema, output_keys="points"),
        lambda: converter.register_python_class(set[Point]),
        lambda: DataclassLogicalTypeFactory().create_for_python_type(
            PointSet, converter
        ),
        lambda: ListLogicalTypeFactory().create_for_python_type(set[Point], converter),
    ):
        with (
            guard_calls() as calls,
            pytest.raises(NestedTypeNotStorableError, match=r"Use list\[Point\]"),
        ):
            _ = define()
        assert len(calls) == 1


@pytest.mark.parametrize("row_type", [Datagram, Data, Tag])
@pytest.mark.parametrize("arrow_backed", [False, True])
def test_with_columns_checks_only_new_python_declarations(
    row_type: type[Datagram], arrow_backed: bool
) -> None:
    legacy = cast("dict[str, DataValue]", {"id": 1, "points": {Point(1)}})
    row = row_type(_legacy_table() if arrow_backed else legacy)
    value = cast("dict[str, DataValue]", {"new": {Point(2)}})
    with (
        guard_calls() as calls,
        pytest.raises(
            NestedTypeNotStorableError, match=r"Column 'new'.*Use list\[Point\]"
        ),
    ):
        row.with_columns({"new": set[Point]}, **value)
    assert len(calls) == 1

    with guard_calls() as calls:
        expanded = row.with_columns(
            {"new": int, "unused": set[Point], "arrow": pa.int64()},
            new=2,
            arrow=3,
            **cast("dict[str, DataValue]", {"inferred": {Point(3)}}),
        )
        assert expanded.as_dict()["inferred"] == {Point(3)}
    assert len(calls) == 1

    with guard_calls() as calls:
        updated = row.with_columns({"new": pa.int64()}, new=2)
        assert updated.as_dict()["new"] == 2
    assert not calls


def test_public_schema_registration_checks_the_batch_once() -> None:
    converter = create_registry().get_context().type_converter
    with guard_calls() as calls:
        converter.ensure_types_registered_for_schemas(
            Schema({"ids": set[int]}), Schema({"names": list[str]})
        )
    assert len(calls) == 1

    with (
        guard_calls() as calls,
        pytest.raises(
            NestedTypeNotStorableError, match=r"Column 'points'.*Use list\[Point\]"
        ),
    ):
        converter.ensure_types_registered_for_schemas(
            Schema({"ids": set[int]}), Schema({"points": set[Point]})
        )
    assert len(calls) == 1


def test_dataclass_factory_uses_public_converter_protocol() -> None:
    converter = create_registry().get_context().type_converter
    members = {
        name: staticmethod(getattr(converter, name))
        for name, method in vars(TypeConverterProtocol).items()
        if not name.startswith("_") and callable(method)
    }
    adapter = type("PublicConverterAdapter", (), members)()
    # The adapter exposes only the public factory protocol, with no fallback.
    with guard_calls() as calls:
        logical_type = DataclassLogicalTypeFactory().create_for_python_type(
            PlainPoint, cast(TypeConverterProtocol, cast(object, adapter))
        )
    assert isinstance(adapter, TypeConverterProtocol)
    assert logical_type.get_arrow_extension_type().storage_type == pa.struct(
        [pa.field("x", pa.int64())]
    )
    assert len(calls) == 1


def test_rows_and_inference_never_call_the_guard() -> None:
    with guard_calls() as calls:
        pod = FunctionPod.from_fn(_inc, output_keys="out")
    assert len(calls) == 1
    tag = Tag({"k": 0})
    data = Data({"x": 1})
    output = None
    with guard_calls() as calls:
        for _ in range(10_000):
            _, output = pod.process_data(tag, data)
        assert output is not None
        assert output.as_dict() == {"out": 2}

        value = cast("dict[str, DataValue]", {"points": {Point(1)}})
        assert Data(value).as_table().num_rows == 1
        assert DictSource([value]).as_table().num_rows == 1
        table = _legacy_table().select(["points"])
        assert Tag(table).as_datagram().as_dict() == value
        assert Data(table).as_datagram().as_dict() == value
    assert calls == []


def test_restoring_source_and_job_never_calls_the_guard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(SOURCE_REGISTRY, PollingSource.SOURCE_KIND, PollingSource)
    schema = pa.schema([f.with_nullable(False) for f in _legacy_table().schema])
    source = PollingSource(
        LegacyPoll(schema), tag_columns=[], record_id_columns="id", source_id="legacy"
    )
    pod = FunctionPod.from_fn(_inc, output_keys="out")
    job = op.PipelineJob(name="legacy", database=InMemoryArrowDatabase())
    with job:
        op.operators.MapData({"points": "renamed"})(source, label="mapped")
    path = tmp_path / "job.json"
    job.save(path)

    with guard_calls() as calls:
        restored = PollingSource.from_config(source.to_config())
        assert restored.output_schema()[1]["points"] == set[Point]
        assert PythonDataFunction.from_config(
            pod.data_function.to_config()
        ).output_data_schema == (pod.data_function.output_data_schema)
        assert (
            FunctionPod.from_config(pod.to_config()).data_function.output_data_schema
            == pod.data_function.output_data_schema
        )
        loaded = op.PipelineJob.load(path, database=InMemoryArrowDatabase())
        assert loaded.nodes["mapped"].output_schema()[1]["renamed"] == set[Point]
        assert isinstance(loaded.sources["legacy"], PollingSource)
    assert calls == []


@dataclass(frozen=True)
class Word:
    text: str


class WordType(BaseLogicalType):
    """A dataclass stored as a scalar by a registered factory."""

    logical_type_name = "test.itl922.word"
    python_type = Word
    _extension = make_arrow_extension_type(logical_type_name, pa.large_string(), b"{}")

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
    converter.register_logical_type_factory(WordFactory(), python_bases=[Word])
    assert converter.get_logical_type(Word) is None
    rows = [cast("dict[str, DataValue]", {"words": {Word("a"), Word("z")}})]
    source = DictSource(rows, data_schema={"words": set[Word]}, data_context=context)
    assert converter.arrow_table_to_python_dicts(source.as_table()) == rows


def test_an_unresolved_class_does_not_trigger_the_refusal() -> None:
    # Exact classes declared locally cannot be resolved by the built-in factory.
    @dataclass(frozen=True)
    class LocalPoint:
        x: int

    row = cast("dict[str, DataValue]", {"points": {LocalPoint(1)}})
    assert Data(row, python_schema={"points": set[LocalPoint]}).as_dict() == row
