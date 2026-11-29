"""Column hashing enforces the value hash declared by a logical type."""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl
import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

import orcapod.contexts as contexts
from orcapod import Directory, File, function_pod
from orcapod.contexts.core import DataContext
from orcapod.core.sources import ArrowTableSource, DictSource
from orcapod.core.sources.stream_builder import SourceStreamBuilder
from orcapod.core.streams import ArrowTableStream
from orcapod.hashing.arrow_hashers import ARROW_STRICT_HASH_LABEL
from orcapod.hashing.directory_hashers import DIRECTORY_HASH_LABEL
from orcapod.hashing.hash_utils import SHA256_ALGORITHM
from orcapod.hashing.orcapod_table import OrcapodTable
from orcapod.hashing.semantic_hashing.type_handler_registry import (
    PythonTypeHandlerRegistry,
)
from orcapod.logical_types import ValueHashMismatchError
from orcapod.logical_types.base_logical_type import BaseLogicalType
from orcapod.logical_types.identifier import (
    arrow_type_identifier,
    declared_value_hash,
    version_metadata,
)
from orcapod.logical_types.registry import (
    make_arrow_extension_type,
    make_polars_extension_type,
)
from orcapod.semantic_types.universal_converter import UniversalTypeConverter
from orcapod.types import ContentHash
from orcapod.utils.arrow_utils import normalize_extension_columns
from tests.test_logical_types.ignore_list_toy import (
    LABELLED_HASH_LABEL,
    Labelled,
    LabelledHandler,
    LogicalLabelled,
)

OTHER_LABEL = "other_v1"
UNEXPECTED_LABEL = "unexpected_v1"


class WrongLabelHandler:
    """Return the correct digest with the wrong label on each handler interface."""

    algorithm = hash_algorithm = SHA256_ALGORITHM

    def __init__(self, correct: ContentHash) -> None:
        self.HASH_LABEL = correct.method
        self.result = ContentHash(UNEXPECTED_LABEL, correct.digest)

    def handle(self, obj: object, hasher: object) -> ContentHash:
        return self.result

    def hash_file(self, path: object) -> ContentHash:
        return self.result

    def hash_directory(self, path: object, ignore: object = None) -> ContentHash:
        return self.result


@dataclass(frozen=True)
class Stored:
    value: int


class LogicalStored(BaseLogicalType):
    logical_type_name = "orcapod.test.value_hash_stored"
    python_type = Stored
    metadata = version_metadata(1, "stored")
    arrow = make_arrow_extension_type(logical_type_name, pa.int64(), metadata)()  # pyright: ignore[reportCallIssue]  # synthesized class takes no arguments
    polars = make_polars_extension_type(
        logical_type_name, pa.int64(), metadata.decode()
    )()  # pyright: ignore[reportCallIssue]  # synthesized class takes no arguments

    def get_arrow_extension_type(self) -> pa.ExtensionType:
        return self.arrow

    def get_polars_extension_type(self) -> pl.BaseExtension:
        return self.polars

    def python_to_storage(self, value: Stored, converter: Any = None) -> int:
        return value.value

    def storage_to_python(self, storage_value: int, converter: Any = None) -> Stored:
        return Stored(storage_value)


class DifferentDeclaration(LabelledHandler):
    HASH_LABEL = OTHER_LABEL


class DifferentResult(LabelledHandler):
    def hash_ignoring(self, obj: Any, ignore: Iterable[str]) -> ContentHash:
        return ContentHash(OTHER_LABEL, super().hash_ignoring(obj, ignore).digest)


@pytest.fixture
def context() -> DataContext:
    result = contexts.create_registry().get_context()
    converter = result.type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_logical_type(LogicalLabelled(ignore=["label"]))
    converter.register_logical_type(LogicalStored())
    result.semantic_hasher.type_handler_registry.register(Labelled, LabelledHandler())
    return result


@pytest.mark.parametrize("tag_only", [True, ("tag_b",)])
@pytest.mark.asyncio
async def test_custom_type_columns_and_containers(
    context: DataContext, tag_only: bool | tuple[str, ...]
) -> None:
    def source(label: str, stored: int, *, reverse: bool) -> DictSource:
        values: dict[str, Any] = {
            "tag_a": Labelled(2, label),
            "tag_b": Stored(stored),
            "data_a": [Labelled(3, label)],
            "data_b": {Stored(stored)},
            "data_c": {Labelled(4, label)},
            "data_d": [[Stored(stored)]],
        }
        columns = ["tag_a", "tag_b"]
        return DictSource(
            [dict(reversed(values.items())) if reverse else values],
            tag_columns=list(reversed(columns)) if reverse else columns,
            tag_only_columns=tag_only,
            data_context=context,
        )

    first = source("one", 5, reverse=False)
    reordered = source("two", 5, reverse=True)
    changed = source("two", 6, reverse=True)
    assert first.source_id == reordered.source_id
    assert first.pipeline_hash() == reordered.pipeline_hash()
    assert first.source_id != changed.source_id
    for stream in (first, reordered, changed):
        assert [data.content_hash() for _, data in stream.iter_data()] == [
            data.content_hash() async for _, data in stream.async_iter_data()
        ]
    assert (
        next(first.iter_data())[1].content_hash()
        == next(reordered.iter_data())[1].content_hash()
    )
    assert (
        next(first.iter_data())[1].content_hash()
        != next(changed.iter_data())[1].content_hash()
    )


def _mismatch(context: DataContext, case: str) -> tuple[type, Any, str, str]:
    handlers = context.semantic_hasher.type_handler_registry
    assert isinstance(handlers, PythonTypeHandlerRegistry)
    if case == "stored":
        handlers.register(Stored, LabelledHandler())
        return Stored, Stored(7), "stored", LABELLED_HASH_LABEL
    if case == "missing":
        handlers.unregister(Labelled)
        found = "no handler"
    elif case == "declared":
        handlers.register(Labelled, DifferentDeclaration())
        found = OTHER_LABEL
    else:
        handlers.register(Labelled, DifferentResult())
        found = OTHER_LABEL
    return Labelled, Labelled(7, "seven"), LABELLED_HASH_LABEL, found


def _assert_mismatch(
    error: ValueHashMismatchError,
    column: str,
    identifier: pa.ExtensionType,
    declared: str,
    found: str,
) -> None:
    assert error.column == column
    assert error.stored == arrow_type_identifier(identifier)
    assert error.declared == declared
    assert found in error.found
    assert error.stored.text in str(error)


@pytest.mark.parametrize("reverse", [False, True], ids=["bad-first", "bad-last"])
@pytest.mark.parametrize("route", ["stream", "async-stream", "pod", "async-pod"])
@pytest.mark.asyncio
async def test_file_wrong_returned_label_on_public_rows(
    context: DataContext, tmp_path: Path, reverse: bool, route: str
) -> None:
    path = tmp_path / "sample"
    path.write_text("sample")
    value = File(path)
    hasher = context.semantic_hasher
    hasher.type_handler_registry.register(
        File, WrongLabelHandler(hasher.hash_object(value))
    )

    fields = {"bad": value, "good": 2, "tag": 1}
    table = context.type_converter.python_dicts_to_arrow_table(
        [dict(reversed(fields.items())) if reverse else fields]
    )
    identifier = table.schema.field("bad").type
    assert isinstance(identifier, pa.ExtensionType)
    stream = ArrowTableStream(table, tag_columns=["tag"], data_context=context)
    source = DictSource(
        [{"tag": 1, "x": 2}],
        tag_columns=["tag"],
        tag_only_columns=True,
        data_context=context,
    )

    def bad_first(x: int) -> tuple[File, int]:
        return value, x

    def bad_last(x: int) -> tuple[int, File]:
        return x, value

    output = bad_last if reverse else bad_first
    keys = ("good", "bad") if reverse else ("bad", "good")
    pod = function_pod(output_keys=keys, data_context=context)(output).pod
    with pytest.raises(ValueHashMismatchError) as raised:
        if route == "stream":
            next(stream.iter_data())[1].content_hash()
        elif route == "async-stream":
            async for _, row in stream.async_iter_data():
                row.content_hash()
        elif route == "pod":
            next(pod(source).iter_data())[1].content_hash()
        else:
            tag, data = next(source.iter_data())
            _, row = await pod.async_process_data(tag, data)
            assert row is not None
            row.content_hash()
    _assert_mismatch(
        raised.value, "bad", identifier, SHA256_ALGORITHM, UNEXPECTED_LABEL
    )


@pytest.fixture(
    params=[
        "ndarray",
        "tensor",
        "pandas-frame",
        "pandas-series",
        "polars-frame",
        "polars-series",
        "arrow-table",
        "arrow-batch",
        "file",
        "directory",
    ]
)
def library_value(request: pytest.FixtureRequest, tmp_path: Path) -> Any:
    """Produce one representative value for each built-in value hash."""
    kind = request.param
    if kind == "tensor":
        return pytest.importorskip("torch").arange(3)
    if kind in ("file", "directory"):
        path = tmp_path / "sample"
        path.write_text("sample")
        return File(path) if kind == "file" else Directory(tmp_path)
    return {
        "ndarray": lambda: np.arange(3),
        "pandas-frame": lambda: pd.DataFrame({"x": [1]}),
        "pandas-series": lambda: pd.Series([1], name="x"),
        "polars-frame": lambda: pl.DataFrame({"x": [1]}),
        "polars-series": lambda: pl.Series("x", [1]),
        "arrow-table": lambda: pa.table({"x": [1]}),
        "arrow-batch": lambda: pa.record_batch({"x": [1]}),
    }[kind]()


@pytest.mark.parametrize("route", ["bare", "table", "semantic-table"])
def test_library_values_refuse_wrong_returned_label(
    context: DataContext, library_value: Any, route: str
) -> None:
    hasher = context.semantic_hasher
    correct = hasher.hash_object(library_value)
    table = None
    identifier = None
    if isinstance(library_value, (pa.Table, pa.RecordBatch)):
        if route != "bare":
            pytest.skip(
                "Arrow tables and batches are semantic values without a column type"
            )
        assert correct.method == ARROW_STRICT_HASH_LABEL
    else:
        table = context.type_converter.python_dicts_to_arrow_table(
            [{"bad": library_value}]
        )
        extension = table.schema.field("bad").type
        assert isinstance(extension, pa.ExtensionType)
        identifier = arrow_type_identifier(extension)
        assert correct.method == declared_value_hash(identifier)
    if isinstance(library_value, Directory):
        assert correct.method == DIRECTORY_HASH_LABEL

    hasher.type_handler_registry.register(
        type(library_value), WrongLabelHandler(correct)
    )
    with pytest.raises(ValueHashMismatchError) as raised:
        if route == "bare":
            hasher.hash_object(library_value)
        else:
            assert table is not None
            if route == "table":
                context.arrow_hasher.hash_table(table)
            else:
                hasher.hash_object(OrcapodTable(table))
    assert raised.value.declared == correct.method
    assert raised.value.found == f"a handler returning label {UNEXPECTED_LABEL!r}"
    if identifier is not None:
        assert raised.value.stored == identifier
    assert raised.value.column == (None if route == "bare" else "bad")


@pytest.mark.parametrize("case", ["missing", "declared", "returned", "stored"])
@pytest.mark.parametrize("reverse", [False, True])
def test_source_refuses_incompatible_column_handler(
    context: DataContext, case: str, reverse: bool
) -> None:
    value_type, value, declared, found = _mismatch(context, case)
    fields = {"tag_a": 1, "tag_b": 2, "data_a": 3, "bad": [value]}
    tags = ["tag_a", "bad"] if reverse else ["tag_a", "tag_b"]
    identifier = context.type_converter.python_type_to_arrow_type(list[value_type])
    assert isinstance(identifier, pa.ExtensionType)
    with pytest.raises(ValueHashMismatchError) as error:
        DictSource(
            [dict(reversed(fields.items())) if reverse else fields],
            tag_columns=tags,
            tag_only_columns=True,
            data_context=context,
        )
    _assert_mismatch(error.value, "bad", identifier, declared, found)
    element = context.type_converter.python_type_to_arrow_type(value_type)
    assert isinstance(element, pa.ExtensionType)
    assert error.value.element_identifier == arrow_type_identifier(element)
    assert error.value.field_path == ("bad", "[*]")


@pytest.mark.parametrize("case", ["missing", "declared", "returned", "stored"])
@pytest.mark.asyncio
async def test_function_pod_output_refuses_incompatible_column_handler(
    context: DataContext, case: str
) -> None:
    value_type, value, declared, found = _mismatch(context, case)
    source = DictSource(
        [{"tag_b": 2, "x": 3, "tag_a": 1, "y": 4}],
        tag_columns=["tag_a", "tag_b"],
        tag_only_columns=True,
        data_context=context,
    )

    def output(x: int, y: int) -> tuple[Any, int]:
        return value, x + y

    output.__annotations__["return"] = tuple[value_type, int]
    pod = function_pod(output_keys=("bad", "good"), data_context=context)(output).pod
    identifier = context.type_converter.python_type_to_arrow_type(value_type)
    assert isinstance(identifier, pa.ExtensionType)

    with pytest.raises(ValueHashMismatchError) as sync_error:
        for _, row in pod(source).iter_data():
            row.content_hash()
    _assert_mismatch(sync_error.value, "bad", identifier, declared, found)
    with pytest.raises(ValueHashMismatchError) as async_error:
        tag, data = next(source.iter_data())
        _, row = await pod.async_process_data(tag, data)
        assert row is not None
        row.content_hash()
    _assert_mismatch(async_error.value, "bad", identifier, declared, found)


@pytest.mark.parametrize("row_count", [0, 1])
def test_source_refuses_labelled_column_in_storage_form(
    context: DataContext, row_count: int
) -> None:
    table = context.type_converter.python_dicts_to_arrow_table(
        [{"tag_a": 1, "tag_b": 2, "bad": [Labelled(3, "three")], "data_b": 4}]
    )
    identifier = table.schema.field("bad").type
    assert isinstance(identifier, pa.ExtensionType)
    with pytest.raises(ValueHashMismatchError) as error:
        SourceStreamBuilder(context).build(
            normalize_extension_columns(table.slice(0, row_count)),
            tag_columns=["tag_b", "tag_a"],
            kind_part="arrow_table_v1",
            from_origin=True,
        )
    _assert_mismatch(
        error.value, "bad", identifier, LABELLED_HASH_LABEL, "storage type"
    )


def test_stored_columns_hash_the_same_in_live_and_storage_form(
    context: DataContext,
) -> None:
    table = context.type_converter.python_dicts_to_arrow_table(
        [
            {
                "tag_a": 1,
                "tag_b": Stored(2),
                "data_a": Stored(3),
                "data_b": [Stored(4)],
            },
            {
                "tag_a": 5,
                "tag_b": Stored(6),
                "data_a": Stored(7),
                "data_b": [Stored(8)],
            },
        ]
    )
    live = ArrowTableSource(
        table,
        tag_columns=["tag_a", "tag_b"],
        tag_only_columns=True,
        data_context=context,
    )
    stored = SourceStreamBuilder(context).build(
        normalize_extension_columns(table),
        tag_columns=["tag_b", "tag_a"],
        kind_part="arrow_table_v1",
        from_origin=True,
    )
    assert live.source_id == stored.source_id
    context.semantic_hasher.type_handler_registry.register(Stored, LabelledHandler())
    with pytest.raises(ValueHashMismatchError, match="declares value_hash 'stored'"):
        SourceStreamBuilder(context).build(
            normalize_extension_columns(table),
            tag_columns=["tag_b", "tag_a"],
            kind_part="arrow_table_v1",
            from_origin=True,
        )


@pytest.mark.parametrize("case", ["missing", "mismatched", "stored"])
def test_context_checks_configured_value_handlers(tmp_path: Path, case: str) -> None:
    shipped = contexts.create_registry().logical_types_file
    registration = json.loads(shipped.read_text())
    handlers = registration["value_handlers"]
    directory_handler = next(
        handler
        for type_spec, handler in handlers
        if type_spec["_type"] == "orcapod.logical_types.directory_type.Directory"
    )
    if case in ("missing", "mismatched"):
        file_index = next(
            index
            for index, (type_spec, _) in enumerate(handlers)
            if type_spec["_type"] == "orcapod.logical_types.file_type.File"
        )
        file_type, _ = handlers.pop(file_index)
        if case == "mismatched":
            handlers.append([file_type, directory_handler])
        name, declared = "orcapod.file", SHA256_ALGORITHM
    else:
        handlers.append([{"_type": "pathlib.Path"}, directory_handler])
        name, declared = "orcapod.path", "stored"

    config = tmp_path / "logical_types.json"
    config.write_text(json.dumps(registration))
    registry = contexts.create_registry(logical_types_file=str(config))
    with pytest.raises(ValueHashMismatchError) as error:
        registry.get_context()
    assert error.value.stored.name == name
    assert error.value.declared == declared
    assert error.value.column is None
    if case != "missing":
        assert f"label {DIRECTORY_HASH_LABEL!r}" in error.value.found


def test_context_checks_an_inline_logical_type_registry(tmp_path: Path) -> None:
    shipped = contexts.create_registry()
    spec = json.loads((shipped.contexts_dir / "v1.json").read_text())
    spec["type_converter"]["_config"]["logical_type_registry"] = {
        "_class": "orcapod.logical_types.registry.LogicalTypeRegistry",
        "_config": {
            "logical_types": [{"_class": "orcapod.logical_types.file_type.LogicalFile"}]
        },
    }
    spec["python_type_handler_registry"]["_config"]["handlers"].append(
        [
            {"_type": "orcapod.logical_types.file_type.File"},
            {
                "_class": (
                    "orcapod.hashing.semantic_hashing.builtin_handlers.DirectoryHandler"
                ),
                "_config": {"directory_hasher": {"_ref": "directory_hasher"}},
            },
        ]
    )
    (tmp_path / "v1.json").write_text(json.dumps(spec))
    registry = contexts.create_registry(
        contexts_dir=str(tmp_path), schema_file=str(shipped.schema_file)
    )
    with pytest.raises(ValueHashMismatchError) as error:
        registry.get_context()
    assert error.value.stored.name == "orcapod.file"
    assert error.value.declared == SHA256_ALGORITHM
    assert f"label {DIRECTORY_HASH_LABEL!r}" in error.value.found


def test_deferred_logical_type_checks_configured_value_handler(tmp_path: Path) -> None:
    torch = pytest.importorskip("torch")
    shipped = contexts.create_registry().logical_types_file
    registration = json.loads(shipped.read_text())
    registration["deferred_value_handlers"].clear()
    config = tmp_path / "logical_types.json"
    config.write_text(json.dumps(registration))
    context = contexts.create_registry(logical_types_file=str(config)).get_context()
    with pytest.raises(ValueHashMismatchError, match="no handler") as error:
        context.type_converter.python_type_to_arrow_type(torch.Tensor)
    assert error.value.stored.name == "orcapod.torch.tensor"


@pytest.mark.parametrize("kind", ["list", "nested_list", "set", "deferred"])
def test_cold_native_container_hashes_by_element(kind: str, tmp_path: Path) -> None:
    writer = contexts.get_default_context()
    reader = contexts.create_registry().get_context()
    if kind == "list":
        value = [np.arange(3)]
    elif kind == "nested_list":
        value = [[np.arange(3)], []]
    elif kind == "set":
        path = tmp_path / "value.txt"
        path.write_text("contents")
        value = {File(path)}
    else:
        torch = pytest.importorskip("torch")
        value = [[torch.arange(3)]]
    table = writer.type_converter.python_dicts_to_arrow_table(
        [{"key": 1, "value": value, "other": 2}]
    )

    def source_hash(context: DataContext) -> str:
        return ArrowTableSource(
            table, tag_columns=["key"], tag_only_columns=True, data_context=context
        ).source_id

    assert source_hash(reader) == source_hash(writer)
    assert reader.arrow_hasher.hash_table(table) == writer.arrow_hasher.hash_table(
        table
    )


@pytest.mark.parametrize("reverse", [False, True])
def test_cold_native_container_rejects_handler_for_stored_element(
    reverse: bool,
) -> None:
    writer = contexts.get_default_context()
    reader = contexts.create_registry().get_context()
    reader.semantic_hasher.type_handler_registry.register(Path, DifferentDeclaration())
    fields = {"key": 1, "bad": [Path("example")], "other": 2}
    table = writer.type_converter.python_dicts_to_arrow_table(
        [dict(reversed(fields.items())) if reverse else fields]
    )
    identifier = table.schema.field("bad").type
    assert isinstance(identifier, pa.ExtensionType)
    with pytest.raises(ValueHashMismatchError) as error:
        ArrowTableSource(
            table, tag_columns=["key"], tag_only_columns=True, data_context=reader
        )
    _assert_mismatch(error.value, "bad", identifier, "stored", OTHER_LABEL)


@pytest.mark.parametrize("deferred", [False, True])
def test_runtime_tensor_handler_is_checked_when_hashing_column(deferred: bool) -> None:
    torch = pytest.importorskip("torch")
    context = contexts.create_registry().get_context()
    handlers = context.semantic_hasher.type_handler_registry
    assert isinstance(handlers, PythonTypeHandlerRegistry)
    if deferred:
        handlers.register_deferred("torch.Tensor", f"{__name__}.DifferentDeclaration")
    else:
        handlers.register(torch.Tensor, DifferentDeclaration())

    identifier = context.type_converter.python_type_to_arrow_type(torch.Tensor)
    assert isinstance(identifier, pa.ExtensionType)
    with pytest.raises(ValueHashMismatchError) as error:
        DictSource(
            [{"key": 1, "bad": torch.arange(3)}],
            tag_columns=["key"],
            tag_only_columns=True,
            data_context=context,
        )
    _assert_mismatch(error.value, "bad", identifier, "torch_tensor_v1", OTHER_LABEL)


@pytest.mark.parametrize("nested_field", [False, True])
@pytest.mark.parametrize("reverse", [False, True])
def test_storage_form_tensor_mismatch_names_faulting_field(
    tmp_path: Path, nested_field: bool, reverse: bool
) -> None:
    torch = pytest.importorskip("torch")
    registry = contexts.create_registry()
    registration = json.loads(registry.logical_types_file.read_text())
    registration["deferred_value_handlers"].clear()
    config = tmp_path / "logical_types.json"
    config.write_text(json.dumps(registration))
    reader = contexts.create_registry(logical_types_file=str(config)).get_context()
    writer = contexts.get_default_context()
    table = writer.type_converter.python_dicts_to_arrow_table(
        [{"key": 1, "bad": [[torch.arange(3)]], "other": 2}]
    )
    identifier = table.schema.field("bad").type
    assert isinstance(identifier, pa.ExtensionType)
    stored = normalize_extension_columns(table)
    if nested_field:
        payload = pa.StructArray.from_arrays(
            [stored["bad"].combine_chunks(), stored["other"].combine_chunks()],
            fields=[stored.schema.field("bad"), stored.schema.field("other")],
        )
        stored = pa.table(
            [stored["key"].combine_chunks(), payload], names=["key", "payload"]
        )
    if reverse:
        stored = stored.select(list(reversed(stored.column_names)))
    path = ("payload", "bad") if nested_field else ("bad",)
    element_type = writer.type_converter.python_type_to_arrow_type(torch.Tensor)
    assert isinstance(element_type, pa.ExtensionType)

    with pytest.raises(ValueHashMismatchError) as source_error:
        SourceStreamBuilder(reader).build(
            stored, tag_columns=["key"], kind_part="arrow_table_v1", from_origin=True
        )
    with pytest.raises(ValueHashMismatchError) as semantic_error:
        reader.semantic_hasher.hash_object(OrcapodTable(stored))
    with pytest.raises(ValueHashMismatchError) as bare_error:
        reader.semantic_hasher.hash_object(stored)
    for error in (source_error.value, semantic_error.value, bare_error.value):
        _assert_mismatch(error, path[0], identifier, "torch_tensor_v1", "storage type")
        assert error.field_path == (*path, "[*]", "[*]")
        assert error.element_identifier == arrow_type_identifier(element_type)
        assert ".".join(path) + "[*][*]" in str(error)


@pytest.mark.parametrize("route", ["source", "semantic", "bare"])
@pytest.mark.parametrize("reverse", [False, True])
def test_live_tensor_container_mismatch_names_column_and_element(
    tmp_path: Path, route: str, reverse: bool
) -> None:
    torch = pytest.importorskip("torch")
    registry = contexts.create_registry()
    registration = json.loads(registry.logical_types_file.read_text())
    registration["deferred_value_handlers"].clear()
    config = tmp_path / "logical_types.json"
    config.write_text(json.dumps(registration))
    reader = contexts.create_registry(logical_types_file=str(config)).get_context()
    writer = registry.get_context()
    fields = {"key": 1, "bad": [[torch.arange(3)]], "other": 2}
    table = writer.type_converter.python_dicts_to_arrow_table(
        [dict(reversed(fields.items())) if reverse else fields]
    )
    identifier = table.schema.field("bad").type
    assert isinstance(identifier, pa.ExtensionType)
    element_type = writer.type_converter.python_type_to_arrow_type(torch.Tensor)
    assert isinstance(element_type, pa.ExtensionType)

    with pytest.raises(ValueHashMismatchError) as raised:
        if route == "source":
            ArrowTableSource(
                table, tag_columns=["key"], tag_only_columns=True, data_context=reader
            )
        elif route == "semantic":
            reader.semantic_hasher.hash_object(OrcapodTable(table))
        else:
            reader.semantic_hasher.hash_object(table)

    error = raised.value
    _assert_mismatch(error, "bad", identifier, "torch_tensor_v1", "no handler")
    assert error.field_path == ("bad", "[*]", "[*]")
    assert error.element_identifier == arrow_type_identifier(element_type)
    assert "bad[*][*]" in str(error)
    assert error.element_identifier.text in str(error)
