"""Function pod entry points use the same data context for identity and execution."""

from __future__ import annotations

from dataclasses import replace
from typing import Any, cast

import pyarrow as pa
import pytest

from orcapod import FunctionPod, PipelineJob, contexts, function_pod
from orcapod.core.cached_function_pod import CachedFunctionPod
from orcapod.core.data_function import CachedDataFunction, PythonDataFunction
from orcapod.core.function_pod import FallThroughPod, side_effect_function_pod
from orcapod.databases import InMemoryArrowDatabase
from orcapod.hashing.semantic_hashing.semantic_hasher import SemanticAwarePythonHasher
from orcapod.invocation import InvocationContext
from orcapod.logical_types.base_logical_type import BaseLogicalType
from orcapod.logical_types.registry import (
    make_arrow_extension_type,
    make_polars_extension_type,
)
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.pipeline.serialization import serialize_schema
from orcapod.protocols.core_protocols import DataFunctionProtocol
from orcapod.semantic_types.universal_converter import UniversalTypeConverter
from orcapod.side_effects import SideEffectPod, side_effect_pod, sink_pod, tap_pod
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
    pod: FunctionPod | CachedFunctionPod | FallThroughPod,
) -> tuple[object, ...]:
    """Read the URI, signature hash, and both pod hashes through public methods."""
    return (
        pod.uri,
        pod.data_function.get_function_variation_data()["function_signature_hash"],
        pod.pipeline_hash(),
        pod.content_hash(),
    )


@pytest.mark.parametrize(
    "entry",
    [
        "from_fn",
        "decorator",
        "data_cache",
        "pod_cache",
        "from_config",
        "legacy",
        "contextual_decorator",
    ],
)
@pytest.mark.parametrize("async_run", [False, True], ids=["sync", "async"])
def test_custom_context_function_identity_and_storage(
    entry: str, async_run: bool, custom_context: contexts.DataContext
) -> None:
    """Every callable-building entry point agrees with explicit construction."""
    ctx_arg = "ctx" if entry in ("legacy", "contextual_decorator") else None
    fn = contextual_transform if ctx_arg else transform
    data_function = cast(
        DataFunctionProtocol,
        cast(
            object,
            PythonDataFunction(fn, output_keys="out", data_context=custom_context),
        ),
    )
    expected = FunctionPod(data_function, ctx_arg_name=ctx_arg)
    store = InMemoryArrowDatabase()
    cache = InMemoryArrowDatabase()
    if entry == "from_fn":
        pod = FunctionPod.from_fn(fn, "out", data_context=custom_context)
    elif entry == "from_config":
        pod = FunctionPod.from_config(expected.to_config(), data_context=custom_context)
    elif entry == "legacy":
        pod = side_effect_function_pod(
            fn, output_keys="out", data_context=custom_context
        )
        assert isinstance(pod, FunctionPod)
    else:
        pod = function_pod(
            output_keys="out",
            data_context=custom_context,
            ctx_arg=ctx_arg,
            result_database=cache if entry == "data_cache" else None,
            pod_cache_database=cache if entry == "pod_cache" else None,
        )(fn).pod

    assert isinstance(pod, (FunctionPod, CachedFunctionPod))
    assert pod.data_context_key == custom_context.context_key
    assert _identity(pod) == _identity(expected)
    with pytest.raises(TypeError, match="No LogicalType or LogicalTypeFactory"):
        FunctionPod.from_fn(fn, "out", data_context=contexts.get_default_context())

    job = PipelineJob(name="custom_context", database=store)
    with job:
        source = DictSource([{"x": 2}], source_id="input", data_context=custom_context)
        stream = pod.process(source, label="transformed")
    assert stream.data_context_key == custom_context.context_key

    orchestrator = (
        AsyncPipelineOrchestrator() if async_run else SyncPipelineOrchestrator()
    )
    job.run(orchestrator=orchestrator)
    result_node = job.nodes["transformed"]
    _, result = next(iter(result_node.iter_data()))
    assert result.data_context_key == custom_context.context_key
    value: object = result.as_dict()["out"]
    assert isinstance(value, Result) and value.value == "3"
    result_paths = [path for path in store.list_sources() if path[-1] == "rdb_v1"]
    assert len(result_paths) == 1
    schema_hash = expected.data_function.uri[1]
    expected_path_part = f"{schema_hash}:v0:ctx:ctx" if ctx_arg else schema_hash
    assert expected_path_part in result_paths[0]
    records = store.get_all_records(result_paths[0])
    assert records is not None
    assert records["__data_context"].to_pylist() == [custom_context.context_key]

    if entry in ("data_cache", "pod_cache"):
        tag, data = next(iter(source.iter_data()))
        if entry == "data_cache":
            assert isinstance(pod.data_function, CachedDataFunction)
            cached_function = pod.data_function
            path = cached_function.record_path
            # Exercise the decorator cache directly, independently of the job cache.
            cached_function.call(data)
            hit = cached_function.call(data)
        else:
            assert isinstance(pod, CachedFunctionPod)
            path = pod.record_path
            pod.process_data(tag, data)
            _, hit = pod.process_data(tag, data)
        assert hit is not None
        assert hit.data_context_key == custom_context.context_key
        cached_value: object = hit.as_dict()["out"]
        assert isinstance(cached_value, Result) and cached_value.value == "3"
        cached_records = cache.get_all_records(path)
        assert cached_records is not None
        assert cached_records["__data_context"].to_pylist() == [
            custom_context.context_key
        ]


def test_explicit_context_must_agree_with_existing_function(
    custom_context: contexts.DataContext,
) -> None:
    """Reject a mismatch before validating the schemas or building a cache."""
    function = cast(
        DataFunctionProtocol,
        cast(
            object,
            PythonDataFunction(
                transform, output_keys="out", data_context=custom_context
            ),
        ),
    )
    with pytest.raises(ValueError, match="pod's data context .* differs .* function"):
        FunctionPod(function, data_context=contexts.get_default_context())
    pod = FunctionPod(function, data_context=custom_context)
    with pytest.raises(ValueError, match="pod's data context .* differs .* function"):
        CachedFunctionPod(
            pod, InMemoryArrowDatabase(), data_context=contexts.get_default_context()
        )


def test_loaders_pass_the_context(custom_context: contexts.DataContext) -> None:
    """Data-function, wrapper, fall-through, and proxy loaders forward the context."""
    pod = FunctionPod.from_fn(transform, "out", data_context=custom_context)
    config = pod.data_function.to_config()
    restored = PythonDataFunction.from_config(config, data_context=custom_context)
    assert restored.data_context is custom_context
    cached_config_restore = CachedDataFunction.from_config(
        config, data_context=custom_context
    )
    assert isinstance(cached_config_restore, PythonDataFunction)
    assert cached_config_restore.data_context is custom_context

    fall_through = FallThroughPod(pod, ["group"])
    restored_fall_through = FallThroughPod.from_config(
        fall_through.to_config(), data_context=custom_context
    )
    assert _identity(restored_fall_through) == _identity(fall_through)
    assert restored_fall_through.data_context is custom_context

    proxy_config = pod.to_config()
    proxy_config["data_function"]["config"]["module_path"] = "unavailable_context_test"
    proxy_config["data_function"]["config"]["output_data_schema"] = serialize_schema(
        pod.data_function.output_data_schema, custom_context.type_converter
    )
    proxy = FunctionPod.from_config(
        proxy_config, fallback_to_proxy=True, data_context=custom_context
    )
    assert proxy.data_context is custom_context
    assert proxy.data_function.uri == pod.data_function.uri
    assert (
        proxy.data_function.output_data_schema == pod.data_function.output_data_schema
    )


@pytest.mark.parametrize("entry", [side_effect_pod, sink_pod, tap_pod])
@pytest.mark.parametrize("async_run", [False, True], ids=["sync", "async"])
def test_side_effect_decorators_forward_data_context(
    entry: Any, async_run: bool, custom_context: contexts.DataContext
) -> None:
    """Side-effect pods use the supplied context for input and invocation log rows."""
    seen: list[int] = []

    def deliver(x: int, ctx: InvocationContext) -> None:
        seen.append(x)

    pod = entry(data_context=custom_context)(deliver)
    assert isinstance(pod, SideEffectPod)
    assert pod.data_context is custom_context

    store = InMemoryArrowDatabase()
    job = PipelineJob(name="side_effect_context", database=store)
    with job:
        source = DictSource([{"x": 4}], source_id="input", data_context=custom_context)
        stream = pod.process(source, label="effect")
    assert stream.data_context_key == custom_context.context_key
    orchestrator = (
        AsyncPipelineOrchestrator() if async_run else SyncPipelineOrchestrator()
    )
    job.run(orchestrator=orchestrator)
    assert seen == [4]
    if pod.pod_config.track_completion:
        paths = [path for path in store.list_sources() if "side_effects" in path]
        assert len(paths) == 1
        rows = store.get_all_records(paths[0])
        assert rows is not None
        assert rows["__data_context"].to_pylist() == [custom_context.context_key]
