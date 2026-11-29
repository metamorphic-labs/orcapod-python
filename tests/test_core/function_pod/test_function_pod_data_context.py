"""Function pod entry points use the same data context for identity and execution."""

from __future__ import annotations

from dataclasses import replace
from typing import Any, cast

import pyarrow as pa
import pytest

from orcapod import FunctionPod, PipelineJob, contexts
from orcapod.core.data_function import PythonDataFunction
from orcapod.core.function_pod import side_effect_function_pod
from orcapod.databases import InMemoryArrowDatabase
from orcapod.hashing.semantic_hashing.semantic_hasher import SemanticAwarePythonHasher
from orcapod.invocation import InvocationContext
from orcapod.logical_types.base_logical_type import BaseLogicalType
from orcapod.logical_types.registry import (
    make_arrow_extension_type,
    make_polars_extension_type,
)
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.protocols.core_protocols import DataFunctionProtocol
from orcapod.semantic_types.universal_converter import UniversalTypeConverter
from orcapod.side_effects import SideEffectPod, SideEffectPodConfig
from orcapod.sources import DictSource


class Result:
    """A return type registered only in the custom context."""

    def __init__(self, value: str) -> None:
        self.value = value


class ResultType(BaseLogicalType):
    """Store a Result as a string."""

    logical_type_name = "test.function_pod.context_result"
    python_type = Result
    arrow_type: Any = make_arrow_extension_type(
        logical_type_name, pa.large_string(), b'{"value_hash":"stored"}'
    )
    polars_type: Any = make_polars_extension_type(logical_type_name, pa.large_string())

    def get_arrow_extension_type(self) -> pa.ExtensionType:
        return self.arrow_type()

    def get_polars_extension_type(self) -> Any:
        return self.polars_type()

    def python_to_storage(self, value: Result, converter: Any = None) -> str:
        return value.value

    def storage_to_python(self, storage_value: str, converter: Any = None) -> Result:
        return Result(storage_value)


@pytest.fixture(scope="module")
def custom_context() -> contexts.DataContext:
    """Build an isolated context that can convert Result values."""
    base = contexts.create_registry().get_context()
    converter = base.type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_logical_type(ResultType())
    hasher = SemanticAwarePythonHasher(
        hasher_id="test_function_pod_semantic",
        type_handler_registry=base.semantic_hasher.type_handler_registry,
    )
    hasher.bind_type_converter(converter)
    return replace(base, context_key="test:function-pod", semantic_hasher=hasher)


def transform(x: int) -> Result:
    """Turn an integer into a Result."""
    return Result(str(x + 1))


def contextual_transform(x: int, ctx: InvocationContext) -> Result:
    """Accept an injected context and produce a Result."""
    assert isinstance(ctx, InvocationContext)
    return transform(x)


def _identity(
    pod: FunctionPod,
) -> tuple[object, ...]:
    """Read the URI, signature hash, and both pod hashes through public methods."""
    return (
        pod.uri,
        pod.data_function.get_function_variation_data()["function_signature_hash"],
        pod.pipeline_hash(),
        pod.content_hash(),
    )


@pytest.mark.parametrize("entry", ["from_fn", "legacy"])
def test_callable_construction_uses_custom_context(
    entry: str, custom_context: contexts.DataContext
) -> None:
    """Use the supplied converter and hasher when constructing the function."""
    if entry == "from_fn":
        pod = FunctionPod.from_fn(transform, "out", data_context=custom_context)
        fn, ctx_arg = transform, None
    else:
        pod = side_effect_function_pod(
            contextual_transform, output_keys="out", data_context=custom_context
        )
        assert isinstance(pod, FunctionPod)
        fn, ctx_arg = contextual_transform, "ctx"

    leaf = cast(
        DataFunctionProtocol,
        cast(
            object,
            PythonDataFunction(fn, output_keys="out", data_context=custom_context),
        ),
    )
    explicit = FunctionPod(leaf, ctx_arg_name=ctx_arg, data_context=custom_context)
    assert pod.data_context is custom_context
    assert _identity(pod) == _identity(explicit)
    source = DictSource([{"x": 1}], source_id="input", data_context=custom_context)
    assert pod(source).data_context is custom_context


def test_ready_function_accepts_context_with_updated_metadata(
    custom_context: contexts.DataContext,
) -> None:
    """Keep accepting an explicit pod context with the same key and new metadata."""
    function = cast(
        DataFunctionProtocol,
        cast(
            object,
            PythonDataFunction(
                transform, output_keys="out", data_context=custom_context
            ),
        ),
    )
    pod_context = replace(custom_context, description="Updated description")
    pod = FunctionPod(function, data_context=pod_context)
    assert pod.data_context is pod_context


@pytest.mark.parametrize(
    "orchestrator", [SyncPipelineOrchestrator, AsyncPipelineOrchestrator]
)
def test_custom_context_survives_persisted_job_cache(
    orchestrator: type[SyncPipelineOrchestrator] | type[AsyncPipelineOrchestrator],
    custom_context: contexts.DataContext,
) -> None:
    """A fresh job reads the stored rows in the original context."""
    calls: list[int] = []

    def compute(x: int) -> Result:
        calls.append(x)
        return transform(x)

    store = InMemoryArrowDatabase()
    # Repeat the same source to hit the pipeline cache, then use a different
    # source with the same values to hit the shared result cache by data hash.
    for source_id, expected_calls in (("a", [2, 4, 8]), ("a", []), ("b", [])):
        calls.clear()
        job = PipelineJob(name="custom_context", database=store)
        with job:
            source = DictSource(
                [{"x": x} for x in (2, 4, 8)],
                source_id=source_id,
                data_context=custom_context,
            )
            FunctionPod.from_fn(compute, "out", data_context=custom_context)(
                source, label="transformed"
            )

        job.run(orchestrator=orchestrator())
        rows = [data for _, data in job.nodes["transformed"].iter_data()]
        assert sorted(calls) == expected_calls
        assert [data.data_context_key for data in rows] == [
            custom_context.context_key
        ] * 3
        values = [cast(Result, data.as_dict()["out"]).value for data in rows]
        assert sorted(values) == ["3", "5", "9"]


def test_tracked_side_effect_keeps_its_existing_log_context(
    custom_context: contexts.DataContext,
) -> None:
    """A custom delivery context leaves the tracked node's log identity intact."""
    seen: list[int] = []

    def deliver(x: int, ctx: InvocationContext) -> None:
        seen.append(x)

    pod = SideEffectPod(
        deliver,
        config=SideEffectPodConfig(track_completion=True),
        data_context=custom_context,
    )
    store = InMemoryArrowDatabase()
    for expected_deliveries in ([2, 4, 8], []):
        seen.clear()
        job = PipelineJob(name="tracked_effect", database=store)
        with job:
            source = DictSource(
                [{"x": x} for x in (2, 4, 8)],
                source_id="input",
                data_context=custom_context,
            )
            pod(source, label="effect")
        # The node uses the default hasher for its log path, as on main.
        assert (
            job.nodes["effect"].data_context_key == contexts.get_default_context_key()
        )
        job.run(orchestrator=AsyncPipelineOrchestrator())
        assert sorted(seen) == expected_deliveries

    assert len([path for path in store.list_sources() if path[-1] == "tdb_v2"]) == 1
