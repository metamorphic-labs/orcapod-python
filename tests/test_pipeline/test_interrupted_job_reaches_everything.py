"""Everything reachable through a marked job refuses (ITL-2210, review of #756).

Developer decision INTERRUPT-B: an operation that changes a job and is
interrupted leaves the job marked, and a marked job is unusable. The review of
07d72af found routes that still reached a marked job's nodes: a stored-result
source in another job, a stream built over a slot outside recording, a slot a
stopped compile had detached, ``prepare_invocation`` and the nodes' own setters.
One check (``source_consistency.refuse_use_of_interrupted_job``) refuses them,
reached from the live binding walk every read goes through; every public member
of a node asks the job too (``test_marked_job_refuses_every_member``).

The review also found that a loaded job's restoration refused a step only after
the mark was set, so a user error made the job unusable for good: every check
now comes before the mark.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from orcapod import PipelineJob
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.core.operators import SelectDataColumns
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import InconsistentSourceError
from orcapod.pipeline.pod_invocation import OperatorInvocation
from orcapod.types import CacheMode
from tests.test_pipeline.interrupted_jobs import marked, refused
from tests.test_pipeline.test_interruption_marks_first import (
    BIND_LINES,
    EXTENSION_LINES,
    _compiled_job,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _extend,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _loaded_logging,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _new_sources,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _saved_operators,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _stopped,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _stopping_at_line,  # pyright: ignore[reportPrivateUsage]  # shared fixture
)
from tests.test_pipeline.test_recompile_keeps_attached_nodes import (
    BIND,
    CALLS,
    COMPILING,
    _run,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _source,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    counted_doubled,
    counted_total,
)

RUNNERS = ["sync", "run_async"]
# The compile's lines, with the release of the slots it replaced.
RELEASE_LINES = EXTENSION_LINES | {
    ("job.py", "_release_slots"),
    ("source_node.py", "_retire_from"),
}
READ = "read a node of"
CHANGE = "change a node of"


@pytest.fixture(autouse=True)
def _reset_calls() -> None:
    """Start every test with no recorded function calls."""
    CALLS.clear()


def _interrupt_a_bind(job: PipelineJob) -> None:
    """Stop a database bind of ``job`` inside its mark, as a ``KeyboardInterrupt``."""
    with _stopping_at_line({("job.py", "_attach_database_views")}, 1):
        with pytest.raises(KeyboardInterrupt):
            job.bind(database=InMemoryArrowDatabase())
    assert marked(job)


def _rows(stream: Any) -> list[Any]:
    """Every row of ``stream`` read on the async path."""

    async def collect() -> list[Any]:
        """Collect the stream's rows through its async iterator."""
        return [row async for row in stream.async_iter_data()]

    return asyncio.run(collect())


# ----------------------------------------------------------------------------
# Finding 1: a stored-result source over a node of a marked job
# ----------------------------------------------------------------------------


def _producer_and_receiver() -> tuple[PipelineJob, PipelineJob]:
    """Job A computes ``total``; job B doubles A's stored totals."""
    producer = PipelineJob("producer", InMemoryArrowDatabase(), auto_compile=False)
    with producer:
        counted_total.pod(_source(), label="total")
    producer.compile()
    producer.run()
    receiver = PipelineJob("receiver", InMemoryArrowDatabase(), auto_compile=False)
    with receiver:
        counted_doubled.pod(producer.nodes["total"].stored_source(), label="doubled")
    receiver.compile()
    return producer, receiver


@pytest.mark.parametrize("runner", RUNNERS)
def test_a_stored_result_source_over_a_marked_job_refuses(runner: str) -> None:
    """Another job reading a marked job's stored results refuses, naming it.

    Review of #756, finding 1: after the producer's bind was interrupted while it
    attached its new database views, the receiver reported success with zero
    rows; it read the producer's node through its half-attached databases.
    """
    producer, receiver = _producer_and_receiver()
    _interrupt_a_bind(producer)
    CALLS.clear()
    with pytest.raises(RuntimeError, match=refused(READ, BIND)) as raised:
        _run(receiver, runner)
    assert "'producer'" in str(raised.value)
    assert CALLS == []
    source = receiver.nodes["doubled"].upstreams[0]
    with pytest.raises(RuntimeError, match=refused(READ, BIND)):
        source.as_table()


@pytest.mark.parametrize("runner", RUNNERS)
def test_a_stored_result_source_over_a_usable_job_reads_its_rows(runner: str) -> None:
    """The same receiver over a producer that was not interrupted reads its rows."""
    _, receiver = _producer_and_receiver()
    _run(receiver, runner)
    doubled = receiver.nodes["doubled"].as_table().column("doubled").to_pylist()
    assert sorted(doubled) == [10, 14, 18]


# ----------------------------------------------------------------------------
# Finding 3: a stream built over a slot outside recording
# ----------------------------------------------------------------------------


def test_a_prebuilt_stream_over_a_slot_of_a_marked_job_refuses() -> None:
    """A stream over a marked job's slot refuses every read, at every stop.

    Review of #756, finding 3: ``counted_total.pod(job.nodes["input"])`` built
    outside recording computed from a half-installed binding after the bind was
    stopped (the slot already held the replacement, ``job.sources`` the
    original). Every stop that marks the job now refuses the stream's reads,
    sync and async, and the function is never called.
    """
    line = 0
    marked_stops = 0
    while True:
        line += 1
        job = _compiled_job(InMemoryArrowDatabase())
        stream = counted_total.pod(job.nodes["input"])
        CALLS.clear()

        def bind(job: PipelineJob = job) -> None:
            """Bind the new sources (the call stopped)."""
            job.bind(sources=_new_sources())

        if not _stopped(bind, BIND_LINES, line):
            break
        if not marked(job):
            continue
        marked_stops += 1
        reads: list[Callable[[], object]] = [
            stream.as_table,
            lambda stream=stream: list(stream.iter_data()),
            lambda stream=stream: _rows(stream),
            job.nodes["input"].as_table,
        ]
        for read in reads:
            with pytest.raises(RuntimeError, match=refused(READ, BIND)):
                read()
        assert CALLS == [], line
    assert marked_stops > 5


def test_a_prebuilt_stream_over_a_slot_of_a_usable_job_computes() -> None:
    """The same stream over a job that was not interrupted computes as before."""
    job = _compiled_job(InMemoryArrowDatabase())
    stream = counted_total.pod(job.nodes["input"])
    assert set(stream.as_table().column("total").to_pylist()) == {5, 7, 9}
    assert len(_rows(stream)) == 3


# ----------------------------------------------------------------------------
# Finding 4: a refused restoration leaves the loaded job usable
# ----------------------------------------------------------------------------


def _saved(tmp_path: Path, step: str) -> Path:
    """Save a job over an in-memory source with one operator or function step."""
    job = PipelineJob("job", InMemoryArrowDatabase(), auto_compile=False)
    with job:
        if step == "operator":
            SelectDataColumns(["x", "y"])(_source(), label="step")
        else:
            counted_total.pod(_source(), label="step")
    job.compile()
    path = tmp_path / "job.json"
    job.save(path)
    return path


def test_extending_before_restoring_the_source_leaves_the_job_usable(
    tmp_path: Path,
) -> None:
    """A loaded job refused for an unrestored source binds, extends and runs.

    Review of #756, finding 4: the refusal told the caller to restore the source
    with ``bind``, and that bind was refused because the check ran inside the
    mark.
    """
    job = PipelineJob.load(_saved(tmp_path, "operator"), InMemoryArrowDatabase())
    with pytest.raises(InconsistentSourceError, match="saved source bindings"):
        with job:
            SelectDataColumns("x")(job.nodes["step"], label="more")
    assert not marked(job)
    job.bind(sources={"input": _source()})
    with job:
        SelectDataColumns("x")(job.nodes["step"], label="more")
    job.run()
    assert sorted(job.nodes["more"].as_table().column("x").to_pylist()) == [1, 2, 3]


def test_extending_an_unsupported_saved_graph_leaves_the_job_usable(
    tmp_path: Path,
) -> None:
    """A loaded job refused for a function step it cannot extend still runs."""
    job = PipelineJob.load(_saved(tmp_path, "function"), InMemoryArrowDatabase())
    job.bind(sources={"input": _source()})
    with pytest.raises(InconsistentSourceError, match="fully restored operator"):
        with job:
            SelectDataColumns("total")(job.nodes["step"], label="more")
    assert not marked(job)
    job.run()
    assert sorted(job.nodes["step"].as_table().column("total").to_pylist()) == [
        5,
        7,
        9,
    ]


def test_a_restoration_refused_for_shared_graph_keys_leaves_the_job_usable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The graph-key check refuses before the mark; the job still extends and runs.

    Two restored nodes under one graph key cannot be built from a saved file
    without editing it, so the check is made to refuse here: what is under test
    is that its refusal comes before the job's first change.
    """
    job = PipelineJob.load(_saved(tmp_path, "operator"), InMemoryArrowDatabase())
    job.bind(sources={"input": _source()})

    def refuse(*_: Any) -> None:
        """Refuse the graph-key check, as a validation failure the test injects."""
        raise InconsistentSourceError("two nodes under one graph key")

    monkeypatch.setattr(PipelineJob, "_require_one_node_per_graph_key", refuse)
    with pytest.raises(InconsistentSourceError, match="one graph key"):
        with job:
            SelectDataColumns("x")(job.nodes["step"], label="more")
    monkeypatch.undo()
    assert not marked(job)
    with job:
        SelectDataColumns("x")(job.nodes["step"], label="more")
    job.run()
    assert sorted(job.nodes["more"].as_table().column("x").to_pylist()) == [1, 2, 3]


# ----------------------------------------------------------------------------
# Finding 5: a slot a stopped compile detached
# ----------------------------------------------------------------------------


@pytest.mark.parametrize("order", ["given", "reversed"])
def test_a_slot_replaced_by_a_stopped_compile_refuses(
    order: str, tmp_path: Path
) -> None:
    """At every stop of a loaded extension, the slot held from before refuses.

    Review of #756, finding 5: a stop after the compile released the replaced
    slot left it ownerless, so ``old_slot.run()`` returned its rows from a
    marked job. Review of 4c3ab8f, finding 2: one stop, in the mark's own
    cleanup after the release, still read. A released slot keeps the job's
    refusals while the mark of the compile that released it stands, so every
    stop that marks the job refuses; a slot released by a completed compile runs
    as before, outside the job.
    """
    path = _saved_operators(tmp_path)
    line = 0
    marked_stops = 0
    while True:
        line += 1
        job = _loaded_logging(path, InMemoryArrowDatabase())
        old_slot = job.nodes["input"]
        assert isinstance(old_slot, SourceJobNode)
        if not _stopped(
            lambda job=job: _extend(job, order), RELEASE_LINES, line, COMPILING
        ):
            break
        if not marked(job):
            continue
        marked_stops += 1
        with pytest.raises(RuntimeError, match=refused("run", COMPILING)):
            old_slot.run()
        with pytest.raises(RuntimeError, match=refused(READ, COMPILING)):
            old_slot.as_table()
    assert marked_stops > 20

    job = _loaded_logging(path, InMemoryArrowDatabase())
    old_slot = job.nodes["input"]
    _extend(job, order)
    assert job.nodes["input"] is not old_slot  # the extension replaced it
    assert old_slot.run().as_table().num_rows == 2


# ----------------------------------------------------------------------------
# Finding 6: prepare_invocation
# ----------------------------------------------------------------------------


def test_prepare_invocation_on_a_marked_job_refuses(tmp_path: Path) -> None:
    """``prepare_invocation`` refuses a marked job before it changes the graph.

    Review of #756, finding 6: on a loaded job marked by a bind, it restored the
    saved steps into the capture graph and returned a callback.
    """
    job = _loaded_logging(_saved_operators(tmp_path), InMemoryArrowDatabase())
    _interrupt_a_bind(job)
    graph = job._hash_graph  # pyright: ignore[reportPrivateUsage]  # the state under test
    invocation = OperatorInvocation(
        SelectDataColumns("x"), (job.nodes["left"],), "extra"
    )
    with pytest.raises(RuntimeError, match=refused("record a step into", BIND)):
        job.prepare_invocation(invocation)
    assert job._hash_graph is graph  # pyright: ignore[reportPrivateUsage]
    assert not job._invocation_lut  # pyright: ignore[reportPrivateUsage]


# ----------------------------------------------------------------------------
# Finding 7: a node's own setters
# ----------------------------------------------------------------------------


def test_a_marked_jobs_node_settings_refuse() -> None:
    """A node's ``set_ephemeral_database`` and ``attach_databases`` refuse on a marked job.

    Review of #756, finding 7: both succeeded on a marked job. The node's own
    ephemeral setter (ITL-2184) takes the place of the removed ``node_config``.
    """
    job = PipelineJob("job", InMemoryArrowDatabase(), auto_compile=False)
    with job:
        total = counted_total.pod(_source(), label="total")
        SelectDataColumns(["total"])(total, label="selected")
    job.compile()
    function_node = job.nodes["total"]
    operator_node = job.nodes["selected"]
    assert isinstance(function_node, FunctionJobNode)
    assert isinstance(operator_node, OperatorJobNode)
    ephemeral = function_node.ephemeral_result_database
    _interrupt_a_bind(job)
    with pytest.raises(RuntimeError, match=refused(CHANGE, BIND)):
        function_node.set_ephemeral_database(InMemoryArrowDatabase())
    assert function_node.ephemeral_result_database is ephemeral
    with pytest.raises(RuntimeError, match=refused(CHANGE, BIND)):
        function_node.attach_databases(InMemoryArrowDatabase())
    with pytest.raises(RuntimeError, match=refused(CHANGE, BIND)):
        operator_node.attach_databases(InMemoryArrowDatabase(), CacheMode.LOG)
    assert operator_node.cache_mode == CacheMode.OFF


def test_a_usable_jobs_node_settings_apply() -> None:
    """The same settings apply on a job that was not interrupted."""
    job = PipelineJob("job", InMemoryArrowDatabase(), auto_compile=False)
    with job:
        total = counted_total.pod(_source(), label="total")
        SelectDataColumns(["total"])(total, label="selected")
    job.compile()
    function_node = job.nodes["total"]
    operator_node = job.nodes["selected"]
    assert isinstance(function_node, FunctionJobNode)
    assert isinstance(operator_node, OperatorJobNode)
    given = InMemoryArrowDatabase()
    function_node.set_ephemeral_database(given)
    assert function_node.ephemeral_result_database is given
    operator_node.attach_databases(InMemoryArrowDatabase(), CacheMode.LOG)
    assert operator_node.cache_mode == CacheMode.LOG
