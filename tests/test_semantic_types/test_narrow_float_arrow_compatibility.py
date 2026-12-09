"""Arrow inputs preserve source behavior captured on main before ITL-1591."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass, make_dataclass
from pathlib import Path
from typing import Any, cast, final

import numpy as np
import pyarrow as pa
import pytest
from typing_extensions import override

from orcapod import contexts
from orcapod.core.data_function import PYTHON_FUNCTION
from orcapod.core.function_pod import FunctionPod
from orcapod.core.sources import ArrowTableSource, DataFrameSource, PollingSource
from orcapod.errors import SchemaInconsistencyError
from orcapod.logical_types import make_arrow_extension_type, make_polars_extension_type
from orcapod.logical_types.base_logical_type import BaseLogicalType
from orcapod.logical_types.canonical_form import storage_form_schema
from orcapod.logical_types.protocols import TypeConverterProtocol
from orcapod.pipeline.serialization import arrow_type_texts
from orcapod.protocols.core_protocols import DataProtocol, TagProtocol
from orcapod.semantic_types import UniversalTypeConverter
from orcapod.types import Cursor, PollingConfig

SOURCES = ("arrow", "frame", "polling")
CASES = [
    f"{shape}-{width}"
    for shape in ("list", "large", "fixed", "map", "declared-map")
    for width in ("float16", "float32")
] + [
    "declared-list-float16",
    "declared-list-float32",
    "custom-live",
    "custom-metadata",
    "newer-class",
    "missing-dict",
    "missing-set",
]


@dataclass(frozen=True)
class _CustomInteger:
    entries: dict[np.float32, int]


@dataclass
class _NativeWrapper:
    nested: _CustomInteger


_INT_STORAGE = pa.struct([("value", pa.int64())])
_CUSTOM_NAME = "test.itl1591.custom-integer"
_CUSTOM_METADATA = b'{"value_hash":"stored"}'


@final
class _CustomIntegerCodec(BaseLogicalType):
    logical_type_name = _CUSTOM_NAME
    python_type = _CustomInteger

    @override
    def get_arrow_extension_type(self) -> pa.ExtensionType:
        factory = make_arrow_extension_type(
            _CUSTOM_NAME, _INT_STORAGE, _CUSTOM_METADATA
        )
        return cast("Callable[[], pa.ExtensionType]", factory)()

    def get_polars_extension_type(self) -> Any:
        factory = make_polars_extension_type(
            _CUSTOM_NAME, _INT_STORAGE, _CUSTOM_METADATA.decode("ascii")
        )
        return cast("Callable[[], Any]", factory)()

    def python_to_storage(
        self, value: _CustomInteger, converter: TypeConverterProtocol | None
    ) -> dict[str, int]:
        return {"value": value.entries[np.float32(0.5)]}

    def storage_to_python(
        self, storage_value: dict[str, int], converter: TypeConverterProtocol | None
    ) -> _CustomInteger:
        return _CustomInteger({np.float32(0.5): storage_value["value"]})


def _context() -> contexts.DataContext:
    return contexts.create_registry().get_context("v1")


def _ipc_storage_round_trip(table: pa.Table) -> pa.Table:
    """Use the field-metadata representation carried by IPC without registration."""
    plain = table.cast(storage_form_schema(table.schema))
    buffer = pa.BufferOutputStream()
    with pa.ipc.new_file(buffer, plain.schema) as writer:
        writer.write_table(plain)
    return pa.ipc.open_file(buffer.getvalue()).read_all()


def _snapshot_dataclass(name: str, fields: list[tuple[str, object]]) -> type:
    """Create a class with the module name embedded in the main snapshot."""
    cls = make_dataclass(name, fields)
    # make_dataclass handles namespace["__module__"] differently on 3.11 and
    # newer Python versions. Set the identity explicitly after construction.
    cls.__module__ = "tests.test_semantic_types.test_narrow_float_arrow_compatibility"
    return cls


def _arrow_input(case: str) -> tuple[pa.Table, contexts.DataContext]:
    context = _context()
    if case.startswith("custom"):
        converter = context.type_converter
        assert isinstance(converter, UniversalTypeConverter)
        converter.register_logical_type(_CustomIntegerCodec())
        # The custom class's Python implementation contains a narrow key. Its
        # registered codec presents an integer field in the Arrow declaration.
        table = converter.python_dicts_to_arrow_table(
            [
                {
                    "id": 1,
                    "k": cast(
                        Any, _NativeWrapper(_CustomInteger({np.float32(0.5): 4}))
                    ),
                }
            ],
            python_schema={"id": int, "k": _NativeWrapper},
        )
        return (
            _ipc_storage_round_trip(table) if case.endswith("metadata") else table
        ), context

    if case == "newer-class" or case.startswith("missing"):
        # The writer owns the original class registrations. The reader either
        # registers an incompatible class of the same name or has neither class.
        writer = _context().type_converter
        if case == "newer-class":
            original = _snapshot_dataclass("Entries", [("entries", dict[str, int])])
            item = original(entries={"string": 4})
            replacement = _snapshot_dataclass(
                "Entries", [("entries", dict[np.float32, int])]
            )
            assert (replacement.__module__, replacement.__qualname__) == (
                original.__module__,
                original.__qualname__,
            )
            converter = context.type_converter
            assert isinstance(converter, UniversalTypeConverter)
            converter.register_python_class(replacement)
        else:
            annotation = (
                set[np.float32] if case.endswith("set") else dict[np.float32, int]
            )
            value = {np.float32(0.5)} if case.endswith("set") else {np.float32(0.5): 4}
            inner = _snapshot_dataclass("Inner", [("entries", annotation)])
            outer = _snapshot_dataclass("Outer", [("nested", inner)])
            item = outer(nested=inner(entries=value))
        table = writer.python_dicts_to_arrow_table([{"id": 1, "k": item}])
        return _ipc_storage_round_trip(table), context

    shape, width = case.rsplit("-", 1)
    if width == "float16":
        key, scalar = pa.float16(), np.float16(0.5)
    else:
        key, scalar = pa.float32(), np.float32(0.5)
    if shape.endswith("map"):
        values = pa.array([[(scalar, 4)]], type=pa.map_(key, pa.int64()))
    else:
        pair = pa.struct([("key", key), ("value", pa.int64())])
        column = {
            "list": pa.list_(pair),
            "large": pa.large_list(pair),
            "fixed": pa.list_(pair, 1),
        }[shape.removeprefix("declared-")]
        values = pa.array([[{"key": scalar, "value": 4}]], type=column)
    return pa.table({"id": [1], "k": values}), context


@dataclass
class _PollOnce:
    table: pa.Table
    declared: pa.Schema | None

    def schema(self) -> pa.Schema | None:
        return self.declared

    def identity(self) -> tuple[str]:
        return ("itl1591-arrow-compatibility",)

    async def poll(self, cursor: Cursor[int] | None = None) -> bool:
        return cursor is None

    async def fetch(
        self, cursor: Cursor[int] | None = None
    ) -> tuple[Cursor[int], pa.Table]:
        assert cursor is None
        return Cursor(value=1), self.table

    def to_config(self) -> None:
        return None

    @classmethod
    def from_config(cls, config: dict[str, Any]) -> _PollOnce:
        raise NotImplementedError

    async def close(self) -> None:
        pass


async def _read_async(
    source: ArrowTableSource | DataFrameSource | PollingSource[int],
) -> tuple[TagProtocol, DataProtocol]:
    rows = cast(
        "AsyncGenerator[tuple[TagProtocol, DataProtocol], None]",
        source.async_iter_data(),
    )
    try:
        return await asyncio.wait_for(anext(rows), timeout=5)
    finally:
        await rows.aclose()


def _source_result(case: str, kind: str, asynchronous: bool) -> dict[str, Any]:
    table, context = _arrow_input(case)
    declared = table.schema if case.startswith("declared-") else None
    source: ArrowTableSource | DataFrameSource | PollingSource[int]
    try:
        if kind == "arrow":
            source = ArrowTableSource(table, "id", source_id=kind, data_context=context)
        elif kind == "frame":
            source = DataFrameSource(
                table, "id", source_id=kind, data_context=context, schema=declared
            )
        else:
            source = PollingSource(
                _PollOnce(table, declared),
                "id",
                source_id=kind,
                data_context=context,
                tag_only_columns=True,
                record_id_columns="id",
                polling_config=PollingConfig(interval=0.01, duration=0.5),
            )
            if not asynchronous:
                _ = source.check_for_new_data()
        tag, data = (
            asyncio.run(_read_async(source))
            if asynchronous
            else next(source.iter_data())
        )
        return {
            "rows": source.as_table().select(["id", "k"]).to_pylist(),
            "data": data.as_table()["k"].to_pylist(),
            "pipeline_hash": str(source.pipeline_hash()),
            "content_hash": str(source.content_hash()),
            "tag_hash": str(tag.content_hash()),
            "data_hash": str(data.content_hash()),
        }
    except (
        ValueError,
        pa.ArrowNotImplementedError,
        SchemaInconsistencyError,
        StopAsyncIteration,
    ) as exc:
        # Main already rejects retained Arrow maps during hashing or schema casts.
        # Record the baseline diagnostic as well as the successful reads.
        return {"error": type(exc).__name__, "message": str(exc)}


@pytest.fixture(scope="module")
def main_results() -> dict[str, Any]:
    """Rows, hashes and source diagnostics recorded on main at 2b4d30dc."""
    return json.loads(
        Path(__file__).with_name("narrow_float_arrow_main.json").read_text()
    )


@pytest.mark.parametrize("case", CASES)
@pytest.mark.parametrize("kind", SOURCES)
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_arrow_input_matches_main(
    case: str, kind: str, asynchronous: bool, main_results: dict[str, Any]
) -> None:
    observed = _source_result(case, kind, asynchronous)
    # Convert Arrow map tuples to JSON arrays before comparison.
    assert json.loads(json.dumps(observed)) == main_results[case][kind]


@dataclass
class _SavedPayload:
    entries: dict[np.float32, int]


def test_proxy_keeps_its_saved_arrow_schema() -> None:
    converter = contexts.resolve_context(None).type_converter
    table = converter.python_dicts_to_arrow_table(
        [{"payload": cast(Any, _SavedPayload({np.float32(0.5): 4}))}]
    )
    pod = FunctionPod.from_config(
        {
            "data_function": {
                "data_function_type_id": PYTHON_FUNCTION.type_id,
                "uri": ["saved", "saved-schema-hash", "v1", PYTHON_FUNCTION.type_id],
                "config": {
                    "module_path": "missing_itl1591_function",
                    "callable_name": "saved",
                    "version": "v1.0",
                    "input_data_schema": {},
                    "output_data_schema": arrow_type_texts(table.schema),
                },
            }
        },
        fallback_to_proxy=True,
    )
    assert pod.data_function.output_data_schema["payload"] is _SavedPayload
