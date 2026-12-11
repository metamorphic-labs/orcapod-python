"""An interrupted bind or compile leaves a job that refuses every operation.

ITL-2206: a compile released every slot of the previous graph before owning the
slots of the new one, kept slots included. Stopped between the two, a kept slot
had no owner, so its own ``run()`` and ``run(load_only=True)`` ran while the job
refused every run. ITL-2208: ``job.save`` and repository publish accepted a job
marked by an interrupted compile and wrote a partial graph that a load refuses.
ITL-2210 (developer decision INTERRUPT-B): there is no recovery; a job an
interrupted operation marked refuses every operation for good and is rebuilt.
These tests recovered by a bind and a compile before ITL-2210; each now checks the
refusals and runs the job built again.
"""

from __future__ import annotations

import asyncio
import inspect
import sys
from pathlib import Path
from types import FrameType
from typing import Any

import pytest

from orcapod import PipelineJob
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.databases import InMemoryArrowDatabase
from orcapod.pipeline import PipelineRepository
from tests.test_pipeline.interrupted_jobs import (
    assert_no_lock_left_held,
    can_stop_here,
    marked,
    refused,
    refuses_every_operation,
)
from tests.test_pipeline.test_loaded_extension_refused_database import (
    _source as _view_source,  # pyright: ignore[reportPrivateUsage]  # shared fixture
)
from tests.test_pipeline.test_recompile_keeps_attached_nodes import (
    BIND,
    CALLS,
    COMPILING,
    PUBLISH_STOPS,
    _interrupt_publishing,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _job_with_pending_steps,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _run,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _stops_at_call,  # pyright: ignore[reportPrivateUsage]  # shared fixture
)

LABELS = ("input", "other", "total", "doubled", "product")


# The job's compile and the wiring after its publication, in that order.
COMPILE_FRAMES = ("_compile_job", "_finish_compile")


def _compile_stopping_at_line(job: PipelineJob, line: int) -> bool:
    """Compile ``job``, stopping at the ``line``-th line its ``COMPILE_FRAMES`` run.

    Args:
        job: The job to compile.
        line: Which line event of ``PipelineJob._compile_job`` and
            ``_finish_compile`` raises ``KeyboardInterrupt``, counted from 1.

    Returns:
        Whether the compile was stopped (false: it completed first).
    """
    seen = 0

    def trace(frame: FrameType, event: str, arg: Any) -> Any:
        nonlocal seen
        if frame.f_code.co_name not in COMPILE_FRAMES:
            return None
        if event == "line" and can_stop_here(frame):
            seen += 1
            if seen == line:
                raise KeyboardInterrupt
        return trace

    previous = sys.gettrace()
    sys.settrace(trace)
    try:
        job.compile()
    except KeyboardInterrupt:
        assert_no_lock_left_held()
        return True
    finally:
        sys.settrace(previous)
    return False


def _computes_the_graph(
    job: PipelineJob, database: InMemoryArrowDatabase | None, runner: str
) -> None:
    """``job`` compiles and runs (given a database if it has none), every slot its own."""
    job.compile()
    if database is None:
        # A job without a database gets one to run (its own refusal, not a mark).
        job.bind(database=InMemoryArrowDatabase())
    _run(job, runner)
    doubled = job.nodes["doubled"].as_table().sort_by([("site", "ascending")])
    assert sorted(doubled.column("doubled").to_pylist()) == [10, 14, 18]
    for label in ("input", "other"):
        slot = job.nodes[label]
        assert isinstance(slot, SourceJobNode)
        assert slot._get_binding_owner() is job  # pyright: ignore[reportPrivateUsage]  # every published slot is the job's


@pytest.mark.parametrize("with_database", [True, False], ids=["database", "none"])
@pytest.mark.parametrize("runner", ["sync", "run_async"])
def test_a_compile_stopped_at_any_line_refuses_every_operation(
    runner: str, with_database: bool
) -> None:
    """Wherever the compile stops after its first change, the job refuses everything.

    Review of #749 (ITL-2206): stopped after the previous slots were released, the
    kept slot ``input`` had no owner and its own ``run()`` and load-only run went
    ahead. ITL-2208: save and publish wrote the partial graph. A stop before the
    compile's first change leaves the job as it was: it compiles and runs. Every
    other stop leaves it refusing every operation (ITL-2210), and the job built
    again runs.
    """
    line = 0
    marked_stops = unmarked_stops = 0
    while True:
        line += 1
        CALLS.clear()
        database = InMemoryArrowDatabase() if with_database else None
        job = _job_with_pending_steps(database)
        if not _compile_stopping_at_line(job, line):
            break
        if not marked(job):
            unmarked_stops += 1
            _computes_the_graph(job, database, runner)
            continue
        marked_stops += 1
        assert set(job.nodes) <= set(LABELS)
        refuses_every_operation(job, COMPILING)
        assert CALLS == []
    assert unmarked_stops > 3  # the sweep stopped before the first change
    assert marked_stops > 10  # and past the end of publication
    CALLS.clear()
    database = InMemoryArrowDatabase() if with_database else None
    _computes_the_graph(_job_with_pending_steps(database), database, runner)


@pytest.mark.parametrize("stop", sorted(PUBLISH_STOPS))
def test_save_and_publish_refuse_after_a_stopped_publication(
    stop: str, tmp_path: Path
) -> None:
    """ITL-2208: after a compile stopped while publishing, save and publish refuse
    and write nothing; the job built again saves, loads and publishes."""
    database = InMemoryArrowDatabase()
    job = _job_with_pending_steps(database)
    _interrupt_publishing(job, stop)

    with pytest.raises(RuntimeError, match=refused("save", COMPILING)):
        job.save(tmp_path / "job.json")
    assert not (tmp_path / "job.json").exists()
    repository = PipelineRepository(InMemoryArrowDatabase())
    with pytest.raises(RuntimeError, match=refused("publish", COMPILING)):
        repository.publish(job)
    assert repository.list_pipelines() == []
    refuses_every_operation(job, COMPILING)

    rebuilt = _job_with_pending_steps(database)
    rebuilt.compile()
    rebuilt.save(tmp_path / "job.json")
    restored = PipelineJob.load(tmp_path / "job.json", database)
    assert set(restored.nodes) == set(LABELS)
    assert repository.publish(rebuilt).version == 1


def test_save_and_publish_refuse_after_an_interrupted_bind(tmp_path: Path) -> None:
    """A bind stopped while giving nodes another database refuses save and publish."""
    database = InMemoryArrowDatabase()
    job = _job_with_pending_steps(database)
    job.compile()
    patch, _ = _stops_at_call("orcapod.pipeline.job.PipelineJob._install_job_views", 1)
    with patch, pytest.raises(KeyboardInterrupt):
        job.bind(database=InMemoryArrowDatabase())

    with pytest.raises(RuntimeError, match=refused("save", BIND)):
        job.save(tmp_path / "job.json")
    with pytest.raises(RuntimeError, match=refused("publish", BIND)):
        PipelineRepository(InMemoryArrowDatabase()).publish(job)
    assert not (tmp_path / "job.json").exists()
    refuses_every_operation(job, BIND)

    rebuilt = _job_with_pending_steps(database)
    rebuilt.compile()
    rebuilt.save(tmp_path / "job.json")


def _loaded_view(tmp_path: Path) -> tuple[PipelineJob, InMemoryArrowDatabase]:
    """A loaded operator view, bound again to its source.

    Returns:
        The loaded job and its database.
    """
    database = InMemoryArrowDatabase()
    source = _view_source()
    with PipelineJob("view", database) as original:
        _ = source.map_data(x="signal", y="load", label="first")
    _ = original.run()
    original.save(tmp_path / "view.json")
    job = PipelineJob.load(tmp_path / "view.json", database)
    job.bind(sources={"input": source})
    return job, database


def _extend(job: PipelineJob) -> None:
    """Record a second operator step over the job's bound source."""
    source = job.nodes["input"].bound_source  # pyright: ignore[reportAttributeAccessIssue]  # a slot
    assert source is not None
    with job:
        _ = source.map_data(x="renamed", label="second")


def _owner(slot: SourceJobNode) -> PipelineJob | None:
    return slot._get_binding_owner()  # pyright: ignore[reportPrivateUsage]  # the state under test


def _extended_view_runs(tmp_path: Path, use_async: bool = False) -> None:
    """The view loaded again and extended runs both steps."""
    job, _ = _loaded_view(tmp_path)
    _extend(job)
    if use_async:
        asyncio.run(job.run_async())
    else:
        job.run()
    assert job.nodes["second"].as_table().num_rows == 2


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "run_async"])
def test_a_slot_a_completed_compile_replaced_is_released(
    tmp_path: Path, use_async: bool
) -> None:
    """Extending a loaded job rebuilds its slot; the replaced slot leaves the job.

    Its own run then does not follow the job: a later interrupted bind marks the
    job, and the replaced slot still runs as a slot outside any job.
    """
    job, _ = _loaded_view(tmp_path)
    replaced = job.nodes["input"]
    assert isinstance(replaced, SourceJobNode)
    _extend(job)

    current = job.nodes["input"]
    assert current is not replaced
    assert _owner(replaced) is None
    assert _owner(current) is job

    patch, _ = _stops_at_call("orcapod.pipeline.job.PipelineJob._install_job_views", 1)
    with patch, pytest.raises(KeyboardInterrupt):
        job.bind(database=InMemoryArrowDatabase())
    with pytest.raises(RuntimeError, match=refused("run", BIND)):
        current.run()
    assert replaced.run().as_table().num_rows == 2
    refuses_every_operation(job, BIND)

    _extended_view_runs(tmp_path / "again", use_async)


def _compile_stopping_at_line_of_extension(job: PipelineJob, line: int) -> bool:
    """Extend ``job``, stopping its compile at the ``line``-th line of its
    ``COMPILE_FRAMES``; see ``_compile_stopping_at_line``."""
    job._auto_compile = False  # pyright: ignore[reportPrivateUsage]  # compile under the tracer
    _extend(job)
    return _compile_stopping_at_line(job, line)


def test_a_compile_stopped_before_releasing_refuses_the_replaced_slot(
    tmp_path: Path,
) -> None:
    """At every stop of an extension's compile, the replaced slot follows the job.

    A compile stopped after publishing its new slot but before releasing the old
    one keeps the old slot owned by the job, so its own run refuses as the job
    does; nothing finishes the compile (ITL-2210), and the job loaded again runs.
    """
    line = 0
    released_late = 0
    while True:
        line += 1
        job, _ = _loaded_view(tmp_path / str(line))
        replaced = job.nodes["input"]
        assert isinstance(replaced, SourceJobNode)
        if not _compile_stopping_at_line_of_extension(job, line):
            break
        if not marked(job):
            continue
        if _owner(replaced) is job and job.nodes["input"] is not replaced:
            released_late += 1
            for load_only in (False, True):
                with pytest.raises(RuntimeError, match=refused("run", COMPILING)):
                    replaced.run(load_only=load_only)
        refuses_every_operation(job, COMPILING)
    assert released_late > 0  # the sweep stopped between publishing and releasing
    _extended_view_runs(tmp_path / "again")


def _compile_stopping_at_publication(job: PipelineJob) -> bool:
    """Compile ``job``, stopping at the line that publishes its plan.

    The stop falls right after the compile set its mark, before it changes
    anything else (ITL-2210).

    Returns:
        Whether the compile was stopped (false: it completed first).
    """
    lines, first = inspect.getsourcelines(PipelineJob._compile_job)  # pyright: ignore[reportPrivateUsage]  # the stop is placed in this method
    publication = first + next(
        index
        for index, text in enumerate(lines)
        if text.strip() == "self._publish_compile(plan)"
    )

    def trace(frame: FrameType, event: str, arg: Any) -> Any:
        if frame.f_code.co_name != "_compile_job":
            return None
        if event == "line" and frame.f_lineno == publication:
            raise KeyboardInterrupt
        return trace

    previous = sys.gettrace()
    sys.settrace(trace)
    try:
        job.compile()
    except KeyboardInterrupt:
        return True
    finally:
        sys.settrace(previous)
    return False


def test_retried_compiles_after_a_stop_are_refused_and_release_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A compile retried after a stopped one is refused before it changes anything.

    Before ITL-2210 each retry carried the replaced slots again, and once piled up
    copies of them. Now no retry runs: every compile is refused, no slot is
    released, and the job loaded again runs.
    """
    job, _ = _loaded_view(tmp_path)
    replaced = job.nodes["input"]
    assert isinstance(replaced, SourceJobNode)
    job._auto_compile = False  # pyright: ignore[reportPrivateUsage]  # compile under the tracer
    _extend(job)
    assert _compile_stopping_at_publication(job)
    assert job.nodes["input"] is replaced  # nothing was published

    released: list[SourceJobNode] = []
    set_owner = SourceJobNode._set_binding_owner  # pyright: ignore[reportPrivateUsage]  # counted, then called

    def counting(self: SourceJobNode, owner: PipelineJob | None) -> None:
        if owner is None:
            released.append(self)
        set_owner(self, owner)

    monkeypatch.setattr(SourceJobNode, "_set_binding_owner", counting)
    for _ in range(5):
        with pytest.raises(RuntimeError, match=refused("compile", COMPILING)):
            job.compile()
    assert released == []
    assert _owner(replaced) is job
    refuses_every_operation(job, COMPILING)
    monkeypatch.undo()

    _extended_view_runs(tmp_path / "again")


@pytest.mark.parametrize("value", ["unbind", "rebind"])
def test_a_carried_replaced_slot_refuses_a_binding_change(
    tmp_path: Path, value: str
) -> None:
    """A replaced slot the interrupted compile did not release refuses its setter.

    Review of #752 (ITL-2206): the slot still pointed to the job, so
    ``slot.bound_source = None`` entered the job's binding transaction, cleared the
    slot's binding and raised ``KeyError``: the slot is not in the job's graph. The
    setter refuses with the interrupted job's message before changing anything
    (ITL-2210). A slot a completed compile replaced binds as a slot outside the job.
    """
    line = 0
    carried = 0
    while True:
        line += 1
        job, _ = _loaded_view(tmp_path / str(line))
        replaced = job.nodes["input"]
        assert isinstance(replaced, SourceJobNode)
        source = replaced.bound_source
        if not _compile_stopping_at_line_of_extension(job, line):
            break
        if not (_owner(replaced) is job and job.nodes["input"] is not replaced):
            continue
        carried += 1
        new_value = None if value == "unbind" else _view_source()
        with pytest.raises(
            RuntimeError, match=refused("change a slot binding of", COMPILING)
        ):
            replaced.bound_source = new_value
        assert replaced.bound_source is source
        assert _owner(replaced) is job
        refuses_every_operation(job, COMPILING)
    assert carried > 0  # the sweep stopped between publishing and releasing

    job, _ = _loaded_view(tmp_path / "again")
    replaced = job.nodes["input"]
    assert isinstance(replaced, SourceJobNode)
    source = replaced.bound_source
    _extend(job)
    assert _owner(replaced) is None
    new_value = None if value == "unbind" else _view_source()
    replaced.bound_source = new_value
    assert replaced.bound_source is new_value
    assert job.nodes["input"].bound_source is source  # pyright: ignore[reportAttributeAccessIssue]  # a slot
    job.run()
    assert job.nodes["second"].as_table().num_rows == 2


@pytest.mark.parametrize(
    ("helper", "stops"),
    [("at_line", True), ("at_line", False), ("at_publication", True)],
    ids=["at-line-stopped", "at-line-completed", "at-publication-stopped"],
)
def test_the_compile_helpers_restore_the_previous_trace_hook(
    tmp_path: Path, helper: str, stops: bool
) -> None:
    """Both interruption helpers give back the trace hook they found (review of
    PR 752): clearing it stopped coverage for later code on the same thread."""
    job, _ = _loaded_view(tmp_path)
    job._auto_compile = False  # pyright: ignore[reportPrivateUsage]  # compile under the tracer
    _extend(job)

    def hook(frame: FrameType, event: str, arg: Any) -> Any:
        return None

    previous = sys.gettrace()
    sys.settrace(hook)
    try:
        if helper == "at_line":
            assert _compile_stopping_at_line(job, 1 if stops else 10**6) is stops
        else:
            assert _compile_stopping_at_publication(job) is stops
        assert sys.gettrace() is hook
    finally:
        sys.settrace(previous)
