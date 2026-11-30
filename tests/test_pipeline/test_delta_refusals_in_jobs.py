"""Job-level checks for an unstable operator schema and Delta column names.

The cache refuses a value-derived output type before the write. A function with
output keys ``a`` and ``A`` is refused because Delta names are case-insensitive.
Both cases exercise the sync and async orchestrators (ITL-1403).
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.core.operators.base import UnaryOperator
from orcapod.core.sources import ArrowTableSource
from orcapod.core.streams.arrow_table_stream import ArrowTableStream
from orcapod.databases import DeltaTableDatabase
from orcapod.errors import (
    InputValidationError,
    OrcapodDatabaseWriteError,
    UnstorableColumnError,
)
from orcapod.types import CacheMode


class _ItemNullabilityFromValues(UnaryOperator):
    """Lists whose items' Arrow nullability follows the values (a buggy operator)."""

    def validate_unary_input(self, stream: Any) -> None:
        pass

    def identity_structure(self) -> Any:
        return ("itl1403-item-nullability-from-values",)

    def unary_output_schema(self, stream: Any, **kwargs: Any) -> Any:
        tags, _ = stream.output_schema(**kwargs)
        values = pa.array([], type=pa.large_list(pa.field("item", pa.uint8())))
        _, data = ArrowTableStream(pa.table({"v": values})).output_schema(**kwargs)
        return tags, data

    def unary_static_process(self, stream: Any) -> Any:
        table = stream.as_table(columns={"source": True, "system_tags": True})
        values = table["v"].to_pylist()
        nullable = any(v > 10 for v in values)
        shape = pa.large_list(pa.field("item", pa.uint8(), nullable=nullable))
        wrapped = pa.array([[v] for v in values], shape)
        table = table.set_column(table.schema.get_field_index("v"), "v", wrapped)
        return ArrowTableStream._from_derived_table(table, tag_columns=stream.keys()[0])


def _source(keys: list[int], values: list[int]) -> ArrowTableSource:
    return ArrowTableSource(
        pa.table({"k": keys, "v": values}),
        tag_columns=["k"],
        tag_only_columns=True,
        source_id="input",
        record_id_columns=["k"],
    )


def _run(job: PipelineJob, use_async: bool) -> None:
    if use_async:
        asyncio.run(job.run_async())
    else:
        job.run()


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
def test_an_operator_whose_result_type_follows_its_data_fails_before_the_write(
    tmp_path: Path, use_async: bool
) -> None:
    database = DeltaTableDatabase(tmp_path)

    def run(keys: list[int], values: list[int]) -> None:
        job = PipelineJob(name="itl1403", database=database)
        with job:
            _ItemNullabilityFromValues()(_source(keys, values), label="shape")
        job.nodes["shape"].attach_databases(database, cache_mode=CacheMode.LOG)
        _run(job, use_async)
        database.flush()

    run([1, 2], [1, 2])
    [path] = database.list_table_paths()
    with pytest.raises(InputValidationError, match=r"output field 'v'.*nullability"):
        run([3, 4], [11, 12])
    database.flush()
    stored = database.get_all_records(path, record_id_column="_record_hash")
    assert stored is not None
    assert stored.num_rows == 2


@function_pod(output_keys=["a", "A"])
def _pair(v: int | None) -> tuple[int, int]:
    return v or 0, (v or 0) + 10


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
def test_a_function_with_output_keys_differing_in_case_stops(
    tmp_path: Path, use_async: bool
) -> None:
    # Refused when the job attaches the database to the node, before anything runs.
    with pytest.raises(UnstorableColumnError, match="differ only in case"):
        database = DeltaTableDatabase(tmp_path)
        job = PipelineJob(name="itl1403", database=database)
        with job:
            _pair.pod(_source([1, 2], [1, 2]), label="fn")
        _run(job, use_async)
    assert not (tmp_path / "itl1403").exists()


@pytest.mark.parametrize(
    "registered", [False, True], ids=["unregistered", "registered"]
)
@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
def test_annotated_list_reaches_delta_operator_log(
    tmp_path: Path, use_async: bool, registered: bool
) -> None:
    """A raw Arrow stream carries annotated storage to the logging operator."""
    from orcapod.contexts import get_default_context

    path_type: Any = get_default_context().type_converter.python_type_to_arrow_type(
        Path
    )
    metadata = {
        b"ARROW:extension:name": (
            path_type.extension_name.encode() if registered else b"itl1372.missing"
        ),
        b"ARROW:extension:metadata": path_type.__arrow_ext_serialize__(),
    }
    item = pa.field("item", path_type.storage_type, metadata=metadata)
    extra = pa.LargeListArray.from_arrays(
        pa.array([0, 1, 2], pa.int64()),
        pa.array(["/one", "/two"], item.type),
        type=pa.large_list(item),
    )
    source = ArrowTableSource(
        pa.table({"k": [1, 2], "x": [10, 20]}),
        tag_columns=["k"],
        tag_only_columns=True,
        record_id_columns=["k"],
        source_id="input",
        infer_nullable=True,
    )
    table = source.as_table(columns={"source": True, "system_tags": True})
    stream = ArrowTableStream._from_derived_table(
        table.append_column(pa.field("extra", extra.type, nullable=False), extra),
        tag_columns=["k"],
    )
    database = DeltaTableDatabase(tmp_path)
    job = PipelineJob(name="itl1372", database=database)
    with job:
        stream.map_data({"x": "z"}, label="renamed")
    job.nodes["renamed"].attach_databases(database, cache_mode=CacheMode.LOG)
    with pytest.raises(OrcapodDatabaseWriteError) as error:
        _run(job, use_async)
    cause = error.value.__cause__
    assert isinstance(cause, UnstorableColumnError)
    assert cause.column == "extra"
    assert "logical type nested in another type" in cause.reason
    assert "extra[]" in cause.reason
    database.flush()
    assert database.list_table_paths() == []


def test_nested_logical_function_output_is_refused_at_declaration(
    tmp_path: Path,
) -> None:
    """A Python dict with logical values is refused before Delta gets a schema."""
    from orcapod.semantic_types.nested_storage import NestedTypeNotStorableError

    def nested(v: int) -> dict[str, Path]:
        return {"path": Path(str(v))}

    database = DeltaTableDatabase(tmp_path)
    job = PipelineJob(name="itl1372", database=database)
    with (
        job,
        pytest.raises(
            NestedTypeNotStorableError, match=r"Column 'payload'.*orcapod.path"
        ),
    ):
        function_pod(output_keys="payload")(nested).pod(
            _source([1], [2]), label="nested"
        )
    database.flush()
    assert database.list_table_paths() == []


class _NestedStorageResult(str):
    """A function result whose custom logical type declares annotated storage."""


def test_delta_refuses_nested_logical_storage_in_function_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A custom logical output that reaches Delta is refused when attaching the store."""
    from orcapod.contexts import create_registry, get_default_context
    from orcapod.logical_types.base_logical_type import BaseLogicalType
    from orcapod.logical_types.registry import (
        make_arrow_extension_type,
        make_polars_extension_type,
    )
    from orcapod.semantic_types.universal_converter import UniversalTypeConverter

    label = "itl1372.nested-output"
    storage = pa.struct(
        [
            pa.field(
                "leaf",
                pa.large_string(),
                metadata={
                    b"ARROW:extension:name": b"itl1372.nested-leaf",
                    b"ARROW:extension:metadata": b'{"value_hash":"stored"}',
                },
            )
        ]
    )
    arrow_extension: Any = make_arrow_extension_type(
        label, storage, b'{"value_hash":"stored"}'
    )
    polars_extension: Any = make_polars_extension_type(
        label, pa.struct([("leaf", pa.large_string())])
    )

    class LogicalResult(BaseLogicalType):
        logical_type_name = label
        python_type = _NestedStorageResult

        def get_arrow_extension_type(self) -> pa.ExtensionType:
            return arrow_extension()

        def get_polars_extension_type(self) -> Any:
            return polars_extension()

        def python_to_storage(
            self, value: _NestedStorageResult, converter: Any
        ) -> dict[str, str]:
            return {"leaf": str(value)}

        def storage_to_python(
            self, storage_value: dict[str, str], converter: Any
        ) -> _NestedStorageResult:
            return _NestedStorageResult(storage_value["leaf"])

    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_logical_type(LogicalResult())
    monkeypatch.setattr(get_default_context(), "type_converter", converter)

    @function_pod(output_keys="payload")
    def nested(v: int | None) -> _NestedStorageResult:
        return _NestedStorageResult(str(v))

    database = DeltaTableDatabase(tmp_path)
    job = PipelineJob(name="itl1372", database=database)
    try:
        with pytest.raises(
            UnstorableColumnError, match=r"payload<storage>\.leaf"
        ) as error:
            with job:
                nested.pod(_source([1], [2]), label="nested")
            job.run()
        assert error.value.column == "payload"
        assert error.value.node_label == "nested"
        database.flush()
        assert database.list_table_paths() == []
    finally:
        pa.unregister_extension_type(label)
