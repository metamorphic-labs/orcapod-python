"""An interrupted bind or compile is refused by every run kind, save and publish.

ITL-2206: a compile released every slot of the previous graph before owning the
slots of the new one, kept slots included. Stopped between the two, a kept slot
had no owner, so its own ``run()`` and ``run(load_only=True)`` ran while the job
refused every run. ITL-2208: ``job.save`` and repository publish accepted a job
marked by an interrupted compile and wrote a partial graph that a load refuses.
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
from tests.test_pipeline.test_loaded_extension_refused_database import (
    _source as _view_source,  # pyright: ignore[reportPrivateUsage]  # shared fixture
)
from tests.test_pipeline.test_recompile_keeps_attached_nodes import (
    CALLS,
    PUBLISH_STOPS,
    _interrupt_publishing,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _job_with_pending_steps,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _run,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _stops_at_call,  # pyright: ignore[reportPrivateUsage]  # shared fixture
)

INTERRUPTED = "Cannot {action} job [^:]*.*interrupted"
LABELS = ("input", "other", "total", "doubled", "product")


def _compile_stopping_at_line(job: PipelineJob, line: int) -> bool:
    """Compile ``job``, stopping at the ``line``-th line ``_compile_job`` runs.

    Args:
        job: The job to compile.
        line: Which line event of ``PipelineJob._compile_job`` raises
            ``KeyboardInterrupt``, counted from 1.

    Returns:
        Whether the compile was stopped (false: it completed first).
    """
    seen = 0

    def trace(frame: FrameType, event: str, arg: Any) -> Any:
        nonlocal seen
        if frame.f_code.co_name != "_compile_job":
            return None
        if event == "line":
            seen += 1
            if seen == line:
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


def _marked(job: PipelineJob) -> bool:
    """Whether an interrupted bind or compile marks ``job``."""
    return job._interrupted_install is not None or job._interrupted_compile  # pyright: ignore[reportPrivateUsage]  # the state under test


def _refuses_every_run_save_and_publish(job: PipelineJob, tmp_path: Path) -> None:
    """Every run kind, every node's run, save and publish refuse; nothing is written."""
    _refuses_every_run(job)
    _refuses_save_and_publish(job, tmp_path)


def _refuses_every_run(job: PipelineJob) -> None:
    """Every run kind and every node's run, load-only too, refuse; nothing runs."""
    run = INTERRUPTED.format(action="run")
    for runner in ("sync", "run_async"):
        with pytest.raises(RuntimeError, match=run):
            _run(job, runner)
    with pytest.raises(RuntimeError, match=run):
        job.run(load_only=True)
    # A compile marks the job before it publishes its nodes (ITL-2210): every
    # node the job shows refuses, whichever graph it shows.
    assert set(job.nodes) <= set(LABELS)
    for label in job.nodes:
        for load_only in (False, True):
            with pytest.raises(RuntimeError, match=run):
                job.nodes[label].run(load_only=load_only)
    assert CALLS == []


def _refuses_save_and_publish(job: PipelineJob, tmp_path: Path) -> None:
    """Save and publish refuse; nothing is written."""
    saved = tmp_path / "job.json"
    with pytest.raises(RuntimeError, match=INTERRUPTED.format(action="save")):
        job.save(saved)
    assert not saved.exists()
    repository_db = InMemoryArrowDatabase()
    repository = PipelineRepository(repository_db)
    with pytest.raises(RuntimeError, match=INTERRUPTED.format(action="publish")):
        repository.publish(job)
    assert repository.list_pipelines() == []
    assert CALLS == []


def _recovers(
    job: PipelineJob, database: InMemoryArrowDatabase | None, runner: str
) -> None:
    """A completed bind (with a database) and compile finish the graph; the run works."""
    if database is None:
        job.compile()
        # A job without a database gets one to run (its own refusal, not a mark).
        database = InMemoryArrowDatabase()
    job.bind(database=database)
    job.compile()
    _run(job, runner)
    doubled = job.nodes["doubled"].as_table().sort_by([("site", "ascending")])
    assert sorted(doubled.column("doubled").to_pylist()) == [10, 14, 18]
    for label in ("input", "other"):
        slot = job.nodes[label]
        assert isinstance(slot, SourceJobNode)
        assert slot._get_binding_owner() is job  # pyright: ignore[reportPrivateUsage]  # every published slot is the job's


@pytest.mark.parametrize("with_database", [True, False], ids=["database", "none"])
@pytest.mark.parametrize("refused", ["runs", "save-and-publish"])
@pytest.mark.parametrize("runner", ["sync", "run_async"])
def test_a_compile_stopped_at_any_line_refuses_every_run_save_and_publish(
    runner: str, refused: str, with_database: bool, tmp_path: Path
) -> None:
    """Wherever the compile stops, a marked job refuses every run, save and publish.

    Review of #749 (ITL-2206): stopped after the previous slots were released, the
    kept slot ``input`` had no owner and its own ``run()`` and load-only run went
    ahead. ITL-2208: save and publish wrote the partial graph.
    """
    line = 0
    marked_stops = 0
    while True:
        line += 1
        CALLS.clear()
        database = InMemoryArrowDatabase() if with_database else None
        job = _job_with_pending_steps(database)
        if not _compile_stopping_at_line(job, line):
            break
        if not _marked(job):
            continue  # stopped before the compile began publishing
        marked_stops += 1
        if refused == "runs":
            _refuses_every_run(job)
        else:
            _refuses_save_and_publish(job, tmp_path / str(line))
        _recovers(job, database, runner)
    assert marked_stops > 10  # the sweep reached past the end of publication


@pytest.mark.parametrize("stop", sorted(PUBLISH_STOPS))
def test_save_and_publish_refuse_until_a_compile_completes(
    stop: str, tmp_path: Path
) -> None:
    """ITL-2208: after a compile stopped while publishing and a completed bind,
    save and publish still refuse, naming the compile to finish; after the
    compile, the saved job loads and runs."""
    database = InMemoryArrowDatabase()
    job = _job_with_pending_steps(database)
    _interrupt_publishing(job, stop)
    job.bind(database=database)

    _refuses_every_run_save_and_publish(job, tmp_path)
    with pytest.raises(RuntimeError, match=r"Call job\.compile\(\)"):
        job.save(tmp_path / "job.json")

    job.compile()
    job.save(tmp_path / "job.json")
    restored = PipelineJob.load(tmp_path / "job.json", database)
    assert set(restored.nodes) == set(LABELS)
    repository = PipelineRepository(InMemoryArrowDatabase())
    assert repository.publish(job).version == 1


def test_save_and_publish_refuse_after_an_interrupted_bind(tmp_path: Path) -> None:
    """A bind stopped while giving nodes another database refuses save and publish."""
    database = InMemoryArrowDatabase()
    job = _job_with_pending_steps(database)
    job.compile()
    patch, _ = _stops_at_call("orcapod.pipeline.job.PipelineJob._install_job_views", 1)
    with patch, pytest.raises(KeyboardInterrupt):
        job.bind(database=InMemoryArrowDatabase())

    with pytest.raises(RuntimeError, match=r"Cannot save job [^:]*.*bind"):
        job.save(tmp_path / "job.json")
    with pytest.raises(RuntimeError, match=r"Cannot publish job [^:]*.*bind"):
        PipelineRepository(InMemoryArrowDatabase()).publish(job)
    assert not (tmp_path / "job.json").exists()

    job.bind(database=database)
    job.save(tmp_path / "job.json")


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


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "run_async"])
def test_a_slot_a_completed_compile_replaced_is_released(
    tmp_path: Path, use_async: bool
) -> None:
    """Extending a loaded job rebuilds its slot; the replaced slot leaves the job.

    Its own run then does not follow the job: a later interrupted bind marks the
    job, and the replaced slot still runs as a slot outside any job.
    """
    job, database = _loaded_view(tmp_path)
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
    with pytest.raises(RuntimeError, match="Cannot run job [^:]*"):
        current.run()
    assert replaced.run().as_table().num_rows == 2

    job.bind(database=database)
    if use_async:
        asyncio.run(job.run_async())
    else:
        job.run()
    assert job.nodes["second"].as_table().num_rows == 2


def test_a_compile_stopped_before_releasing_leaves_no_stale_owner(
    tmp_path: Path,
) -> None:
    """At every stop of an extension's compile, recovery releases the replaced slot.

    A compile stopped after publishing its new slot but before releasing the old
    one kept the old slot owned; the recovery compile no longer saw it, so it kept
    a stale owner. The next completed compile releases it.
    """
    line = 0
    released_late = 0
    while True:
        line += 1
        job, database = _loaded_view(tmp_path / str(line))
        replaced = job.nodes["input"]
        assert isinstance(replaced, SourceJobNode)
        if not _compile_stopping_at_line_of_extension(job, line):
            break
        if not _marked(job):
            continue
        if _owner(replaced) is job and job.nodes["input"] is not replaced:
            released_late += 1
            with pytest.raises(RuntimeError, match="Cannot run job [^:]*"):
                replaced.run()
        job.bind(database=database)
        job.compile()
        assert job.nodes["input"] is not replaced
        assert _owner(replaced) is None
        assert _owner(job.nodes["input"]) is job  # pyright: ignore[reportArgumentType]  # a slot
        job.run()
        assert job.nodes["second"].as_table().num_rows == 2
    assert released_late > 0  # the sweep stopped between publishing and releasing


def _compile_stopping_at_line_of_extension(job: PipelineJob, line: int) -> bool:
    """Extend ``job``, stopping its compile at the ``line``-th line of
    ``_compile_job``; see ``_compile_stopping_at_line``."""
    job._auto_compile = False  # pyright: ignore[reportPrivateUsage]  # compile under the tracer
    _extend(job)
    return _compile_stopping_at_line(job, line)


def _compile_stopping_after_carrying_slots(job: PipelineJob) -> bool:
    """Compile ``job``, stopping right after it stores the slots it carries.

    The stop falls after ``_compile_job`` stores the previous slots and before
    the handler that restores them is active, so nothing is rolled back.

    Returns:
        Whether the compile was stopped (false: it completed first).
    """
    lines, first = inspect.getsourcelines(PipelineJob._compile_job)  # pyright: ignore[reportPrivateUsage]  # the stop is placed in this method
    stored = first + next(
        index
        for index, text in enumerate(lines)
        if text.strip() == "self._unreleased_slots = previous_slots"
    )
    stored_once = False

    def trace(frame: FrameType, event: str, arg: Any) -> Any:
        nonlocal stored_once
        if frame.f_code.co_name != "_compile_job":
            return None
        if event == "line":
            if stored_once:
                raise KeyboardInterrupt
            stored_once = frame.f_lineno == stored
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


def test_retried_interrupted_compiles_carry_each_slot_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Compiles stopped before their rollback carry each replaced slot only once.

    Each retry used to append the slots it carried to those the stopped compile
    had stored, so five stops left five copies of each. A completed compile then
    releases every replaced slot once and keeps the current one owned.
    """
    job, database = _loaded_view(tmp_path)
    replaced = job.nodes["input"]
    assert isinstance(replaced, SourceJobNode)
    job._auto_compile = False  # pyright: ignore[reportPrivateUsage]  # compile under the tracer
    _extend(job)
    for _ in range(5):
        # The compile marks the job before its first change (ITL-2210), so a
        # stopped compile leaves the database mark: a completed bind clears it
        # before each retry.
        job.bind(database=database)
        assert _compile_stopping_after_carrying_slots(job)
    # Read the carried slots: no public view shows them before a compile completes.
    carried = job._unreleased_slots  # pyright: ignore[reportPrivateUsage]  # the state under test
    assert len(carried) == len({id(slot) for slot in carried}) == 1
    job.bind(database=database)

    released: list[SourceJobNode] = []
    set_owner = SourceJobNode._set_binding_owner  # pyright: ignore[reportPrivateUsage]  # counted, then called

    def counting(self: SourceJobNode, owner: PipelineJob | None) -> None:
        if owner is None:
            released.append(self)
        set_owner(self, owner)

    monkeypatch.setattr(SourceJobNode, "_set_binding_owner", counting)
    job.compile()
    assert released == [replaced]
    assert _owner(replaced) is None
    assert _owner(job.nodes["input"]) is job  # pyright: ignore[reportArgumentType]  # a slot
    job.run()
    assert job.nodes["second"].as_table().num_rows == 2


@pytest.mark.parametrize("value", ["unbind", "rebind"])
def test_a_carried_replaced_slot_refuses_a_binding_change(
    tmp_path: Path, value: str
) -> None:
    """A replaced slot the interrupted compile did not release refuses its setter.

    Review of #752 (ITL-2206): the slot still pointed to the job, so
    ``slot.bound_source = None`` entered the job's binding transaction, cleared the
    slot's binding and raised ``KeyError``: the slot is not in the job's graph. The
    setter now refuses with the interrupted job's message before changing anything,
    and once a compile completes the released slot binds as a slot outside the job.
    """
    line = 0
    carried = 0
    while True:
        line += 1
        job, database = _loaded_view(tmp_path / str(line))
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
            RuntimeError,
            match="Cannot change the binding of a replaced slot of job [^:]*.*interrupted",
        ):
            replaced.bound_source = new_value
        assert replaced.bound_source is source
        assert _owner(replaced) is job

        job.bind(database=database)
        job.compile()
        assert _owner(replaced) is None
        replaced.bound_source = new_value
        assert replaced.bound_source is new_value
        assert job.nodes["input"].bound_source is source  # pyright: ignore[reportAttributeAccessIssue]  # a slot
        job.run()
        assert job.nodes["second"].as_table().num_rows == 2
    assert carried > 0  # the sweep stopped between publishing and releasing


@pytest.mark.parametrize(
    ("helper", "stops"),
    [("at_line", True), ("at_line", False), ("after_carrying_slots", True)],
    ids=["at-line-stopped", "at-line-completed", "after-carrying-slots-stopped"],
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
            assert _compile_stopping_after_carrying_slots(job) is stops
        assert sys.gettrace() is hook
    finally:
        sys.settrace(previous)
