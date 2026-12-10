"""Retained execution outputs cannot be used across source-slot bindings."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

import pytest
from typing_extensions import override

from orcapod import Pipeline, PipelineJob, SourceNode, function_pod
from orcapod.channels import Channel
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.core.operators.static_output_pod import RowsOnRead, rows_on_read
from orcapod.core.record_batch_channels import OutputChannel
from orcapod.core.streams.base import CompleteStreamFeed
from orcapod.core.streams.view import preview_html
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import StaleOutputError
from orcapod.invocation import InvocationContext
from orcapod.operators import Join, SelectDataColumns
from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
from orcapod.pipeline.result import OrchestratorResult
from orcapod.side_effects import SideEffectJobNode, SideEffectPod
from orcapod.sources import CachedSource, DictSource
from orcapod.system_constants import OPERATOR_DB_SCHEMA_VERSION
from orcapod.types import CacheMode

if TYPE_CHECKING:
    from orcapod.protocols.core_protocols import (
        DataProtocol,
        StreamProtocol,
        TagProtocol,
    )
    from orcapod.protocols.core_protocols.streams import StreamWithOperationsProtocol


class CaptureOutputs(AsyncPipelineOrchestrator):
    """Expose the stock orchestrator's collected outputs to the test."""

    result: OrchestratorResult | None = None

    @override
    async def run_async(self, *args: Any, **kwargs: Any) -> OrchestratorResult:
        self.result = await super().run_async(*args, **kwargs)
        return self.result


@function_pod(output_keys=("value", "other"))
def add(x: int, y: int) -> tuple[int, int]:
    """Return two data fields over the same tags."""
    return x + y, y


def _source(name: str, x: int) -> DictSource:
    return DictSource(
        [{"region": "north", "item": 1, "x": x, "y": 7}],
        tag_columns=["region", "item"],
        tag_only_columns=True,
        source_id=name,
    )


def _job(
    as_function: bool,
) -> tuple[Pipeline, PipelineJob, DictSource, DictSource, str, str]:
    a, b = _source("a", 5), _source("b", 105)
    with Pipeline(name="retained") as pipeline:
        slot = SourceNode.from_stream(a, name="input")
        if as_function:
            first = add.pod(slot, label="step")
            name, other = "value", "other"
        else:
            first = SelectDataColumns(["x", "y"])(slot, label="step")
            name, other = "x", "y"
        SelectDataColumns([name, other])(first, label="consumer")
    job = PipelineJob.from_pipeline(
        pipeline, database=InMemoryArrowDatabase(), sources={"input": a}
    )
    return pipeline, job, a, b, name, other


def _outputs(job: PipelineJob, run_async: bool) -> Callable[[], StreamProtocol]:
    node = job.nodes["step"]
    if run_async:
        capture = CaptureOutputs()
        _ = asyncio.run(job.run_async(orchestrator=capture))
        result = capture.result
        assert result is not None
        return lambda: result.node_outputs[node]
    assert isinstance(node, (FunctionJobNode, OperatorJobNode))
    slot = job.nodes["input"]
    assert isinstance(slot, SourceJobNode)
    output = node.execute(slot.execute())
    return lambda: output


async def _read_async(stream: StreamProtocol) -> list[tuple[TagProtocol, DataProtocol]]:
    return [row async for row in stream.async_iter_data()]


async def _execute_async(
    node: OperatorJobNode, stream: StreamProtocol
) -> list[tuple[TagProtocol, DataProtocol]]:
    inputs: Channel[tuple[TagProtocol, DataProtocol]] = Channel()
    outputs: Channel[tuple[TagProtocol, DataProtocol]] = Channel()

    async def send() -> None:
        try:
            async for row in stream.async_iter_data():
                await inputs.writer.send(row)
        finally:
            await inputs.writer.close()

    _, _, rows = await asyncio.gather(
        send(),
        node.async_execute([inputs.reader], outputs.writer),
        outputs.reader.collect(),
    )
    return rows


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("run_async", [False, True])
@pytest.mark.parametrize("as_function", [False, True])
def test_retained_output_cannot_write_or_replay_as_a_new_binding(
    as_function: bool, run_async: bool, warm: bool
) -> None:
    """Reject a retained A output before the downstream LOG path can write it as B."""
    pipeline, job, _, b, name, _ = _job(as_function)
    get_held = _outputs(job, run_async)
    if warm:
        held = get_held()
        assert held.content_hash() == job.nodes["step"].content_hash()
        assert held.as_table()[name].to_pylist() == [12 if as_function else 5]

    job.bind(sources={"input": b})
    fresh = _outputs(job, run_async)()
    assert fresh.as_table()[name].to_pylist() == [112 if as_function else 105]
    held = get_held()  # A cold async output is first accessed after the rebind.
    db = InMemoryArrowDatabase()
    writer = job.nodes["consumer"]
    assert isinstance(writer, OperatorJobNode)
    writer.attach_databases(db, cache_mode=CacheMode.LOG)
    with pytest.raises(
        StaleOutputError, match="slot 'input'.*rebound.*read the node again"
    ):
        if run_async:
            _ = asyncio.run(_execute_async(writer, held))
        else:
            _ = writer.execute(held)
    db.flush()
    assert not any(
        path[-1] == OPERATOR_DB_SCHEMA_VERSION for path in db.list_table_paths()
    )

    reader = PipelineJob.from_pipeline(pipeline, database=db, sources={"input": b})
    replay = reader.nodes["consumer"]
    assert isinstance(replay, OperatorJobNode)
    replay.attach_databases(db, cache_mode=CacheMode.REPLAY)
    assert replay.content_hash() == writer.content_hash()
    if run_async:
        assert asyncio.run(_execute_async(replay, fresh)) == []
    else:
        assert replay.execute(fresh).as_table().num_rows == 0


@pytest.mark.parametrize("run_async", [False, True])
@pytest.mark.parametrize("as_function", [False, True])
def test_retained_output_accessors_after_binding_round_trip(
    as_function: bool, run_async: bool
) -> None:
    """A→B→A invalidates outputs and already-built Arrow views, even with equal hashes."""
    _, job, a, b, name, other = _job(as_function)
    held = _outputs(job, run_async)()
    old_hash = held.content_hash()
    assert old_hash == job.nodes["step"].content_hash()
    expected = [12 if as_function else 5]
    assert held.as_table()[name].to_pylist() == expected
    built = held.built() if isinstance(held, RowsOnRead) else held
    downstream = SelectDataColumns([name, other])(built)
    assert downstream.as_table()[name].to_pylist() == expected
    _ = downstream.content_hash(), downstream.pipeline_hash(), downstream.node_hash()
    channel = held.open_channel()

    job.bind(sources={"input": b})
    job.bind(sources={"input": a})
    fresh = _outputs(job, run_async)()
    assert fresh.as_table()[name].to_pylist() == expected
    assert fresh.content_hash() == old_hash

    async def read_channel() -> StreamProtocol:
        return await channel.to_stream()

    with pytest.raises(StaleOutputError, match="slot 'input'"):
        _ = asyncio.run(read_channel())
    for stream in (held, built, downstream):
        access = cast("StreamWithOperationsProtocol", stream)
        for read in (
            lambda: list(stream.iter_data()),
            lambda: asyncio.run(_read_async(stream)),
            lambda: access.as_table(),
            lambda: access.as_df(),
            lambda: access.as_polars_df(),
            lambda: access.as_pandas_df(),
            lambda: access.as_lazy_frame(),
            lambda: access.flow(),
            lambda: access.run(),
            lambda: access.head(),
            lambda: access.open_channel(),
            lambda: stream.last_modified,
            lambda: access.content_hash(),
            lambda: access.pipeline_hash(),
            lambda: access.node_hash(),
            lambda: access.name_chain(),
            lambda: access.source_chain(),
            lambda: getattr(stream, "identity_structure")(),
            lambda: access.pipeline_identity_structure(),
        ):
            with pytest.raises(
                StaleOutputError, match="slot 'input'.*rebound.*read the node again"
            ):
                _ = read()
        html = preview_html(stream)
        assert "read the node again" in html and "<table" not in html


@pytest.mark.parametrize("changed", ["left", "right"])
def test_output_tracks_each_contributing_slot(changed: str) -> None:
    """Either input invalidates the join output, while an independent output stays current."""
    left = _source("left", 5)
    right = DictSource(
        [{"region": "north", "item": 1, "u": 11, "v": 13}],
        tag_columns=["region", "item"],
        tag_only_columns=True,
        source_id="right",
    )
    with Pipeline(name="two_inputs") as pipeline:
        left_slot = SourceNode.from_stream(left, name="left")
        right_slot = SourceNode.from_stream(right, name="right")
        Join()(left_slot, right_slot, label="join")
    sources: dict[str, StreamProtocol] = {"left": left, "right": right}
    job = PipelineJob.from_pipeline(
        pipeline, database=InMemoryArrowDatabase(), sources=sources
    )
    left_input, right_input, join = (
        job.nodes[label] for label in ("left", "right", "join")
    )
    assert isinstance(left_input, SourceJobNode)
    assert isinstance(right_input, SourceJobNode)
    assert isinstance(join, OperatorJobNode)
    left_rows, right_rows = left_input.execute(), right_input.execute()
    output = join.execute(left_rows, right_rows)
    original = output.as_table()
    original_hash = output.content_hash()
    # Explicitly binding the same object is still a new generation.
    job.bind(sources={changed: sources[changed]})

    with pytest.raises(StaleOutputError, match=f"slot {changed!r}"):
        _ = output.content_hash()
    independent, name, value = (
        (right_rows, "u", 11) if changed == "left" else (left_rows, "x", 5)
    )
    assert independent.as_table()[name].to_pylist() == [value]
    assert sources[changed].as_table().num_rows == 1
    current = join.execute(left_input.execute(), right_input.execute())
    assert current.as_table() == original
    assert current.content_hash() == original_hash


@function_pod(output_keys=("doubled",))
def double(value: int) -> int:
    """Use the job node's selected data in a standalone function pod."""
    return 2 * value


def _run(job: PipelineJob, run_async: bool) -> None:
    if run_async:
        _ = asyncio.run(job.run_async())
    else:
        _ = job.run()


def _write_or_replay(
    node: StreamProtocol,
    rows: StreamProtocol,
    db: InMemoryArrowDatabase,
    mode: CacheMode,
    run_async: bool,
) -> int:
    assert isinstance(node, OperatorJobNode)
    node.attach_databases(db, cache_mode=mode)
    if run_async:
        return len(asyncio.run(_execute_async(node, rows)))
    return node.execute(rows).as_table().num_rows


@pytest.mark.parametrize("run_async", [False, True])
@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("form", ["operator", "method", "function"])
def test_lazy_stream_over_job_node_refreshes_after_rebind(
    run_async: bool, warm: bool, form: str
) -> None:
    a, b = _source("a", 5), _source("b", 105)
    with Pipeline(name="lazy") as pipeline:
        step = add.pod(SourceNode.from_stream(a, name="input"), label="step")
        selected = SelectDataColumns(["value"])(step, label="selected")
        mid = double.pod(selected, label="mid") if form == "function" else selected
        key = "doubled" if form == "function" else "value"
        SelectDataColumns([key])(mid, label="final")
    job = PipelineJob.from_pipeline(
        pipeline, database=InMemoryArrowDatabase(), sources={"input": a}
    )
    _run(job, run_async)
    first = cast("StreamWithOperationsProtocol", job.nodes["step"])
    lazy = (
        SelectDataColumns(["value"])(first)
        if form == "operator"
        else first.select_data_columns(["value"])
    )
    if form == "function":
        lazy = double.pod(lazy)
    if warm:
        assert lazy.as_table()[key].to_pylist() == [24 if form == "function" else 12]

    job.bind(sources={"input": b})
    db = InMemoryArrowDatabase()
    assert _write_or_replay(job.nodes["final"], lazy, db, CacheMode.LOG, run_async) == 0
    db.flush()
    reader = PipelineJob.from_pipeline(pipeline, database=db, sources={"input": b})
    assert (
        lazy.content_hash()
        == reader.nodes["mid" if form == "function" else "selected"].content_hash()
    )
    assert (
        _write_or_replay(reader.nodes["final"], lazy, db, CacheMode.REPLAY, run_async)
        == 0
    )
    assert lazy.as_table()[key].to_pylist() == []

    _run(job, run_async)
    assert lazy.as_table()[key].to_pylist() == [224 if form == "function" else 112]


@pytest.mark.parametrize("run_async", [False, True])
@pytest.mark.parametrize("cache", ["none", "default", "fixed_path"])
def test_job_over_stored_results_refreshes_after_origin_rebind(
    run_async: bool, cache: str
) -> None:
    _, j1, _, b, _, _ = _job(as_function=True)
    _run(j1, run_async)
    origin = j1.nodes["step"]
    assert isinstance(origin, FunctionJobNode)
    stored = origin.stored_source()
    if cache == "none":
        source = stored
    else:
        path = ("derived",) if cache == "fixed_path" else None
        source = CachedSource(stored, InMemoryArrowDatabase(), cache_path=path)
    old_hash = source.content_hash()
    with Pipeline(name="stored") as pipeline:
        slot = SourceNode.from_stream(source, name="stored")
        selected = SelectDataColumns(["value", "other"])(slot, label="selected")
        SelectDataColumns(["value"])(selected, label="final")
    j2 = PipelineJob.from_pipeline(
        pipeline, database=InMemoryArrowDatabase(), sources={"stored": source}
    )
    _run(j2, run_async)
    node = j2.nodes["selected"]
    assert node.as_table()["value"].to_pylist() == [12]

    j1.bind(sources={"input": b})
    assert node.is_stale
    assert source.content_hash() != old_hash
    fresh: StreamProtocol = origin.stored_source()
    if cache != "none":
        fresh = CachedSource(origin.stored_source(), InMemoryArrowDatabase())
    db = InMemoryArrowDatabase()
    j3 = PipelineJob.from_pipeline(pipeline, database=db, sources={"stored": fresh})
    assert node.content_hash() == j3.nodes["selected"].content_hash()
    assert _write_or_replay(j2.nodes["final"], node, db, CacheMode.LOG, run_async) == 0
    db.flush()
    assert (
        _write_or_replay(j3.nodes["final"], fresh, db, CacheMode.REPLAY, run_async) == 0
    )
    assert source.as_table()["value"].to_pylist() == []
    _run(j2, run_async)
    assert node.as_table()["value"].to_pylist() == []

    _run(j1, run_async)
    assert source.as_table()["value"].to_pylist() == [112]
    _run(j2, run_async)
    assert node.as_table()["value"].to_pylist() == [112]


@pytest.mark.asyncio
async def test_complete_feed_rejects_buffered_batches_after_rebind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, job, _, b, _, _ = _job(as_function=False)
    slot = job.nodes["input"]
    assert isinstance(slot, SourceJobNode)
    source = DictSource(
        [{"region": "north", "item": i, "x": i, "y": 7} for i in range(2)],
        tag_columns=["region", "item"],
        tag_only_columns=True,
        source_id="feed",
    )
    job.bind(sources={"input": source})
    monkeypatch.setattr("orcapod.core.streams.base.SOURCE_BATCH_ROWS", 1)
    feed = CompleteStreamFeed(slot)
    first = await feed.next()
    assert first is not None and first["x"].to_pylist() == [0]

    job.bind(sources={"input": b})

    with pytest.raises(StaleOutputError, match="slot 'input'"):
        _ = await feed.next()


@pytest.mark.parametrize("run_async", [False, True])
def test_cached_head_after_rebind_discards_warm_view(run_async: bool) -> None:
    _, job, _, b, _, _ = _job(as_function=True)
    _run(job, run_async)
    origin = job.nodes["step"]
    assert isinstance(origin, FunctionJobNode)
    stored = origin.stored_source()
    cached = CachedSource(stored, InMemoryArrowDatabase())
    assert cached.as_table()["value"].to_pylist() == [12]
    assert cached.head().table["value"].to_pylist() == [12]
    held = cached._cached_stream
    bindings = cached._source_bindings
    active_path = cached._active_cache_path
    assert held is not None
    assert active_path is not None

    job.bind(sources={"input": b})
    _run(job, run_async)
    _ = stored.last_modified

    assert cached.head().table["value"].to_pylist() == []
    assert cached._cached_stream is held
    assert cached._source_bindings is bindings
    assert cached._active_cache_path == active_path
    assert active_path not in cached._previous_cache_paths
    assert cached.as_table()["value"].to_pylist() == [112]
    assert cached.head().table["value"].to_pylist() == [112]


def test_cold_cached_head_leaves_an_unused_fixed_path_available() -> None:
    """Leave an empty fixed cache path available after a preview and rebind."""
    _, job, _, b, _, _ = _job(as_function=True)
    job.run()
    origin = job.nodes["step"]
    assert isinstance(origin, FunctionJobNode)
    database = InMemoryArrowDatabase()
    cached = CachedSource(origin.stored_source(), database, cache_path=("fixed",))

    assert cached.head().table.num_rows == 0
    assert not database.table_exists(cached.cache_path)

    job.bind(sources={"input": b})
    job.run()
    assert cached.as_table()["value"].to_pylist() == [112]
    stored = database.get_all_records(cached.cache_path)
    assert stored is not None
    assert stored["value"].to_pylist() == [112]


@pytest.mark.parametrize("load_only", [False, True])
@pytest.mark.parametrize("kind", ["function", "operator", "side_effect"])
def test_rejected_stale_input_clears_held_rows(kind: str, load_only: bool) -> None:
    a, b = _source("a", 5), _source("b", 105)
    deliveries: list[tuple[int, int]] = []

    def deliver(ctx: InvocationContext, x: int, y: int) -> None:
        """Record which rows were delivered."""
        del ctx
        deliveries.append((x, y))

    with Pipeline(name="failed_run") as pipeline:
        source = SourceNode.from_stream(a, name="input")
        if kind == "function":
            _ = add.pod(source, label="consumer")
        elif kind == "operator":
            _ = SelectDataColumns(["x", "y"])(source, label="consumer")
        else:
            _ = SideEffectPod(deliver)(source, label="consumer")
    job = PipelineJob.from_pipeline(
        pipeline, database=InMemoryArrowDatabase(), sources={"input": a}
    )
    slot = job.nodes["input"]
    node = job.nodes["consumer"]
    assert isinstance(slot, SourceJobNode)
    assert isinstance(node, (FunctionJobNode, OperatorJobNode, SideEffectJobNode))
    retained = slot.execute()
    job.bind(sources={"input": b})
    _run(job, run_async=False)
    assert node.as_table().num_rows == 1

    with pytest.raises(StaleOutputError, match="slot 'input'"):
        _ = node.execute(retained, load_only=load_only)

    assert list(node.iter_data()) == []
    assert node.as_table().num_rows == 0
    assert node.head().table.num_rows == 0
    if kind == "side_effect":
        assert deliveries == [(105, 7)]


@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize("built", [False, True])
def test_retained_iterator_checks_binding_at_exhaustion(
    empty: bool, built: bool
) -> None:
    _, job, _, b, _, _ = _job(as_function=True)
    slot = job.nodes["input"]
    held = rows_on_read(slot.iter_data() if not empty else (), slot)
    assert isinstance(held, RowsOnRead)
    output = held.built() if built else held
    rows = output.iter_data()
    if not empty:
        _ = next(rows)

    job.bind(sources={"input": b})

    with pytest.raises(StaleOutputError, match="slot 'input'"):
        _ = next(rows)


@pytest.mark.asyncio
@pytest.mark.parametrize("built", [False, True])
@pytest.mark.parametrize("warm", [False, True])
async def test_retained_async_iterator_checks_binding_at_exhaustion(
    built: bool, warm: bool
) -> None:
    _, job, _, b, _, _ = _job(as_function=True)
    slot = job.nodes["input"]
    output: StreamProtocol = rows_on_read(slot.iter_data(), slot)
    if built:
        assert isinstance(output, RowsOnRead)
        output = output.built()
    if warm:
        assert len(list(output.iter_data())) == 1
    rows = output.async_iter_data()
    _ = await anext(rows)

    job.bind(sources={"input": b})

    with pytest.raises(StaleOutputError, match="slot 'input'"):
        _ = await anext(rows)


@pytest.mark.asyncio
@pytest.mark.parametrize("read", ["retaining_reader", "streaming_reader", "result"])
async def test_output_channel_refuses_batches_sent_before_rebind(read: str) -> None:
    _, job, _, b, _, _ = _job(as_function=False)
    slot = job.nodes["input"]
    assert isinstance(slot, SourceJobNode)
    channel = OutputChannel(slot, retain=read != "streaming_reader")
    reader = channel.open_reader()
    batch = await CompleteStreamFeed(slot).next()
    assert batch is not None
    await channel.send(batch)
    await channel.close()

    job.bind(sources={"input": b})

    with pytest.raises(StaleOutputError, match="slot 'input'"):
        if read.endswith("reader"):
            _ = await reader.to_stream()
        else:
            _ = channel.result()


def _buffered_stream(job: PipelineJob, kind: str) -> StreamProtocol:
    _run(job, run_async=False)
    origin = job.nodes["step"]
    assert isinstance(origin, FunctionJobNode)
    stream: StreamProtocol = origin.stored_source()
    if kind == "cached":
        return CachedSource(stream, InMemoryArrowDatabase())
    if kind == "dynamic":
        return SelectDataColumns(["value"])(origin)
    return stream


@pytest.mark.parametrize("kind", ["cached", "derived", "dynamic"])
def test_buffered_source_iterator_checks_producing_binding(kind: str) -> None:
    _, job, _, b, _, _ = _job(as_function=True)
    stream = _buffered_stream(job, kind)
    rows = stream.iter_data()
    job.bind(sources={"input": b})

    with pytest.raises(StaleOutputError, match="slot 'input'"):
        _ = next(rows)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["cached", "derived", "dynamic"])
async def test_buffered_async_iterator_checks_binding_at_exhaustion(kind: str) -> None:
    _, job, _, b, _, _ = _job(as_function=True)
    stream = _buffered_stream(job, kind)
    rows = stream.async_iter_data()
    _ = await anext(rows)
    job.bind(sources={"input": b})

    with pytest.raises(StaleOutputError, match="slot 'input'"):
        _ = await anext(rows)


@pytest.mark.parametrize("run_async", [False, True], ids=["sync", "async"])
def test_derived_source_tracks_slot_added_by_upstream_replacement(
    run_async: bool,
) -> None:
    _, job, a, b, _, _ = _job(as_function=True)
    origin = job.nodes["step"]
    slot = job.nodes["input"]
    assert isinstance(origin, FunctionJobNode)
    assert isinstance(slot, SourceJobNode)
    origin.upstreams = (a,)
    _run(job, run_async)
    derived = origin.stored_source()
    assert derived.as_table()["value"].to_pylist() == [12]

    origin.upstreams = (slot,)
    job.bind(sources={"input": b})
    _run(job, run_async)
    assert derived.check_for_new_data()
    assert derived.as_table()["value"].to_pylist() == [112]
    rows = derived.iter_data()

    job.bind(sources={"input": a})
    with pytest.raises(StaleOutputError, match="slot 'input'"):
        _ = next(rows)


def test_derived_head_reads_stored_results_after_rebound_origin_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, job, _, b, _, _ = _job(as_function=True)
    origin = job.nodes["step"]
    assert isinstance(origin, FunctionJobNode)
    _run(job, run_async=False)
    derived = origin.stored_source()
    assert derived.as_table()["value"].to_pylist() == [12]

    job.bind(sources={"input": b})
    assert derived.as_table().num_rows == 0
    assert derived.head().table.num_rows == 0
    _run(job, run_async=False)

    def unexpected_read() -> None:
        pytest.fail("head() must use the stored-result preview")

    monkeypatch.setattr(derived, "_get_stream", unexpected_read)
    assert derived.head().table["value"].to_pylist() == [112]


@pytest.mark.asyncio
async def test_operator_async_preflight_rejection_clears_held_rows() -> None:
    _, job, _, _, _, _ = _job(as_function=False)
    _, other_job, _, b, _, _ = _job(as_function=False)
    consumer = job.nodes["step"]
    external = other_job.nodes["input"]
    assert isinstance(consumer, OperatorJobNode)
    assert isinstance(external, SourceJobNode)
    _run(job, run_async=False)
    assert consumer.as_table().num_rows == 1

    upstreams = consumer.upstreams
    consumer.upstreams = (external.execute(),)
    other_job.bind(sources={"input": b})
    inputs: Channel[tuple[TagProtocol, DataProtocol]] = Channel()
    outputs: Channel[tuple[TagProtocol, DataProtocol]] = Channel()
    await inputs.writer.close()
    with pytest.raises(StaleOutputError, match="slot 'input'"):
        await consumer.async_execute([inputs.reader], outputs.writer)
    assert await outputs.reader.collect() == []

    consumer.upstreams = upstreams
    assert consumer.as_table().num_rows == 0
