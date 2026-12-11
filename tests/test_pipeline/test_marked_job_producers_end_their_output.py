"""A producer refused on a marked job ends its output (ITL-2210, review of 9769a18).

Each node's ``async_execute`` (row channels) and ``async_execute_batches`` (record
batch channels) checks the job as its first statement. The review found that the
check raised before the cleanup that closes or fails the output, so a direct
caller's reader waited forever on a producer that had already refused. Each test
below awaits a reader with a timeout: it must end (closed, or failed with
``UpstreamFailedError``), never block. The same review found four routes that
still served a row or called user code after the mark; they are tested at the end.
"""

from __future__ import annotations

import asyncio
import warnings
from pathlib import Path
from typing import Any

import pytest

from orcapod import PipelineJob
from orcapod.channels import Channel
from orcapod.core.operators import SelectDataColumns
from orcapod.core.record_batch_channels import OutputChannel
from orcapod.core.sources.cached_source import CachedSource
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import UpstreamFailedError
from orcapod.utils.provisional import reset_provisional_use_warnings
from tests.test_pipeline.interrupted_jobs import refused
from tests.test_pipeline.test_marked_job_refuses_every_member import (
    DELIVERED,
    READ,
    _interrupt_a_bind,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _job_of_every_kind,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _loaded_job_of_every_kind,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _slot_source,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _tap,  # pyright: ignore[reportPrivateUsage]  # shared fixture
)
from tests.test_pipeline.test_recompile_keeps_attached_nodes import BIND, CALLS

# A reader that has not ended within this many seconds is blocked for good.
_WAIT = 5.0


@pytest.fixture(autouse=True)
def _reset_calls() -> None:
    """Start every test with no recorded function calls or deliveries."""
    CALLS.clear()
    DELIVERED.clear()


async def _ended(reader: Any) -> list[Any]:
    """The rows ``reader`` collects, or a timeout failure if it blocks."""
    return await asyncio.wait_for(reader.collect(), _WAIT)


def _refuses_and_closes(job: PipelineJob, label: str) -> list[Any]:
    """Await ``label``'s row-channel ``async_execute`` on marked ``job``.

    Returns:
        What a reader of the node's output collected after the refusal.
    """
    node: Any = job.nodes[label]
    inputs: Channel[Any] = Channel(buffer_size=16)
    output: Channel[Any] = Channel(buffer_size=16)

    async def go() -> list[Any]:
        if label == "input":
            pending = node.async_execute(output.writer)
        elif label == "total":
            pending = node.async_execute(inputs.reader, output.writer)
        else:
            pending = node.async_execute([inputs.reader], output.writer)
        with pytest.raises(RuntimeError, match=refused("run", BIND)):
            await pending
        return await _ended(output.reader)

    return asyncio.run(go())


@pytest.mark.parametrize("label", ["input", "total", "selected", "tap"])
def test_a_refused_row_producer_closes_its_output(label: str) -> None:
    """Slot (finding at source_node 1622), function, operator and side-effect node."""
    job = _job_of_every_kind(InMemoryArrowDatabase())
    _interrupt_a_bind(job)
    assert _refuses_and_closes(job, label) == []
    assert CALLS == []


@pytest.mark.parametrize("label", ["total", "selected", "tap"])
def test_a_refused_row_consumer_leaves_no_blocked_producer_in_a_task_group(
    label: str,
) -> None:
    """A producer blocked on a full input of a refused node is cancelled, not left.

    CodeRabbit on 46d96ca (function_node 6287): a refused node does not read its
    row input, so a producer with more rows than the input buffer holds blocks on
    ``send``. A row channel has no reader-side release; the caller's task group,
    as the orchestrator's, cancels the producer when the node raises. The group
    ends within the timeout and raises the refusal.
    """
    job = _job_of_every_kind(InMemoryArrowDatabase())
    _interrupt_a_bind(job)
    node: Any = job.nodes[label]
    inputs: Channel[Any] = Channel(buffer_size=1)
    output: Channel[Any] = Channel(buffer_size=1)
    rows = list(_slot_source("fresh", [1, 2, 3]).iter_data())  # three rows, buffer one

    async def produce() -> None:
        """Send more rows than the input buffer holds, then close it."""
        for row in rows:
            await inputs.writer.send(row)
        await inputs.writer.close()

    async def go() -> None:
        """Run the producer and the refused node in one task group."""
        async with asyncio.TaskGroup() as group:
            group.create_task(produce())
            if label == "total":
                group.create_task(node.async_execute(inputs.reader, output.writer))
            else:
                group.create_task(node.async_execute([inputs.reader], output.writer))

    with pytest.raises(ExceptionGroup) as raised:
        asyncio.run(asyncio.wait_for(go(), _WAIT))
    assert raised.group_contains(RuntimeError, match=refused("run", BIND))
    assert CALLS == []
    assert DELIVERED == []


def test_a_refused_loaded_side_effect_node_closes_its_output(tmp_path: Path) -> None:
    """The loaded side-effect node's override closes its output too (finding at
    loaded_side_effects 322)."""
    job = _loaded_job_of_every_kind(tmp_path)
    _interrupt_a_bind(job)
    assert _refuses_and_closes(job, "tap") == []


def test_a_refused_slot_batch_producer_fails_its_output_and_closes_its_streams() -> (
    None
):
    """Finding at source_node 1829: the output fails and the unsent snapshot
    streams close."""
    job = _job_of_every_kind(InMemoryArrowDatabase())
    node: Any = job.nodes["input"]
    output = OutputChannel(node)
    reader = output.open_reader()
    closed: list[bool] = []

    def snapshot() -> Any:
        try:
            yield node
        finally:
            closed.append(True)

    streams = snapshot()
    _ = next(streams)  # started, so closing it runs its ``finally``
    _interrupt_a_bind(job)

    async def go() -> None:
        with pytest.raises(RuntimeError, match=refused("run", BIND)):
            await node.async_execute_batches(output, snapshot_streams=streams)
        with pytest.raises(UpstreamFailedError):
            await _ended(reader)

    asyncio.run(go())
    assert closed == [True]


def test_a_refused_operator_batch_producer_fails_its_output_and_closes_its_inputs() -> (
    None
):
    """Finding at operator_node 2795: the output fails and every input closes."""
    job = _job_of_every_kind(InMemoryArrowDatabase())
    upstream: Any = job.nodes["total"]
    node: Any = job.nodes["selected"]
    upstream_output = OutputChannel(upstream)
    output = OutputChannel(node)
    reader = output.open_reader()
    _interrupt_a_bind(job)

    async def go() -> None:
        with pytest.raises(RuntimeError, match=refused("run", BIND)):
            await node.async_execute_batches([upstream_output.open_reader()], output)
        with pytest.raises(UpstreamFailedError):
            await _ended(reader)

    asyncio.run(go())
    assert CALLS == []


# ----------------------------------------------------------------------------
# Review of 9769a18: no row or user callback is reachable after the mark
# ----------------------------------------------------------------------------


def test_an_operator_iterator_taken_before_the_mark_refuses_its_first_row() -> None:
    """Finding at operator_node 2338: ``iter_data`` taken after a run, advanced
    after an interrupted bind, yielded the held row. It checks when advanced."""
    job = _job_of_every_kind(InMemoryArrowDatabase())
    job.run()
    rows = job.nodes["selected"].iter_data()
    _interrupt_a_bind(job)
    with pytest.raises(RuntimeError, match=refused(READ, BIND)):
        next(rows)


def test_a_stream_over_a_marked_slot_does_not_serve_its_kept_rows() -> None:
    """Finding at source_node 2476: a stream built over a slot kept its rows and
    served them after the slot's job was marked (no binding changed)."""
    job = _job_of_every_kind(InMemoryArrowDatabase())
    slot: Any = job.nodes["input"]
    selected = SelectDataColumns(["x"])(slot)
    assert selected.as_table().num_rows == 3  # kept
    rows = selected.iter_data()  # taken before the mark
    _interrupt_a_bind(job)
    with pytest.raises(RuntimeError, match=refused(READ, BIND)):
        selected.as_table()
    with pytest.raises(RuntimeError, match=refused(READ, BIND)):
        list(selected.iter_data())
    with pytest.raises(RuntimeError, match=refused(READ, BIND)):
        selected.head()
    with pytest.raises(RuntimeError, match=refused(READ, BIND)):
        next(rows)


class _UserCache(CachedSource):
    """A user's subclass of ``CachedSource``, adding nothing."""


@pytest.mark.parametrize("wrapper", ["none", "cache subclass"])
def test_a_marked_polling_slot_does_not_call_its_identity_callback(
    wrapper: str,
) -> None:
    """Finding at source_node 2418: ``identity_structure`` of a slot bound to a
    polling source called the implementation's ``identity()`` on a marked job.
    It refuses; the memoized hashes still answer without calling it.

    CodeRabbit on 46d96ca: a subclass of ``CachedSource`` over the polling source
    was not unwrapped, so its slot called the callback on a marked job.
    """
    import pyarrow as pa

    from orcapod.sources import PollingSource
    from tests.test_channels.test_polling_source import FakeDynamicSource
    from tests.test_pipeline.test_recompile_keeps_attached_nodes import counted_total

    schema = pa.schema(
        [
            pa.field("k", pa.int64(), nullable=False),
            pa.field("x", pa.int64(), nullable=False),
            pa.field("y", pa.int64(), nullable=False),
        ]
    )
    table = pa.Table.from_pylist([{"k": 1, "x": 4, "y": 5}], schema=schema)
    impl = FakeDynamicSource([table], schema_override=schema)
    calls: list[int] = []
    identity = impl.identity

    def counted_identity() -> Any:
        calls.append(1)
        return identity()

    impl.identity = counted_identity  # pyright: ignore[reportAttributeAccessIssue]  # counts the callback
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")  # provisional: warned once per process
            source: Any = PollingSource(
                impl,
                tag_columns="k",
                record_id_columns="k",
                source_id="poll",
                tag_only_columns=True,
            )
            if wrapper == "cache subclass":
                source = _UserCache(source, InMemoryArrowDatabase())
            job = PipelineJob("poll_job", InMemoryArrowDatabase())
            with job:
                counted_total.pod(source, label="total")
            slot: Any = job.nodes["poll"]
            _interrupt_a_bind(job)
            calls.clear()
            with pytest.raises(RuntimeError, match=refused(READ, BIND)):
                slot.identity_structure()
            slot.content_hash()
            slot.pipeline_hash()
    finally:
        # The once-per-process warning stays unspent for later tests.
        reset_provisional_use_warnings()
    assert calls == []


def test_a_standalone_tap_does_not_serve_held_rows_of_a_marked_slot() -> None:
    """Finding at staleness 78: a standalone side-effect node over a job's slot
    kept serving the rows a load-only run held after the slot's job was marked."""
    from orcapod.side_effects import SideEffectJobNode

    job = _job_of_every_kind(InMemoryArrowDatabase())
    slot: Any = job.nodes["input"]
    node = SideEffectJobNode(_tap(), slot)
    node.execute(slot, load_only=True)
    assert len(list(node.iter_data())) == 3
    _interrupt_a_bind(job)
    with pytest.raises(RuntimeError, match=refused(READ, BIND)):
        list(node.iter_data())
    assert DELIVERED == []
