"""An operation that changes a job marks it before its first change (ITL-2210).

Review of #752: two windows changed a job before any mark was set. A bind that
changes no database replaced its slots one by one and set no mark, so a bind
stopped after its first slot ran the job over the new source in one slot and the
old one in another (wrong values), and save and publish accepted it. A compile
stopped after resetting its kept nodes' labels left two steps with one label,
unmarked: runs went ahead and save wrote both under one label. ITL-2207 (#751): a
loaded job's first extension stopped while it published its nodes, or while it
restored the saved steps, came back with its operators no longer logging.

Developer decision INTERRUPT-B: every operation that changes a job (bind,
compile, the ``bound_source`` setter, ``set_ephemeral_database``, a template
import, a recording) sets the job's one mark as its first change and clears it only when it
completes. A call refused by its checks leaves no mark. A marked job refuses every
operation for good; it is rebuilt (``PipelineJob.load`` or the script run again),
and stored results are unaffected.

Each sweep stops an operation at every line it runs. A stop before the first
change leaves the job as it was, usable; every other stop leaves it refusing every
operation, sync and async, and the job rebuilt runs with the right values.
"""

from __future__ import annotations

import asyncio
import json
import re
import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from types import FrameType
from typing import Any

import pyarrow as pa
import pytest

from orcapod import PipelineJob
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.core.operators import SelectDataColumns
from orcapod.core.sources import ArrowTableSource
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import InconsistentSourceError, SourceSpecMismatchError
from orcapod.sources import CSVSource
from orcapod.system_constants import OPERATOR_DB_SCHEMA_VERSION
from orcapod.types import CacheMode
from tests.test_pipeline.interrupted_jobs import (
    assert_no_lock_left_held,
    can_stop_here,
    marked,
    refused,
    refuses_every_operation,
)
from tests.test_pipeline.test_recompile_keeps_attached_nodes import (
    BIND,
    CALLS,
    COMPILING,
    _job_with_pending_steps,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _run,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _source,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    counted_doubled,
    counted_product,
    counted_total,
)

RUNNERS = ["sync", "run_async"]
# The values of the new sources below: ``input`` with x = 100, 200, 300 and
# ``other`` with x = 1, 2, 3 (y = 4, 5, 6 in both).
NEW_DOUBLED = [208, 410, 612]
NEW_PRODUCT = [4, 10, 18]
# Every mark is set and cleared here; a stop inside it counts as a stop of the
# operation.
MARK = ("job.py", "_marked_block")


@pytest.fixture(autouse=True)
def _reset_calls() -> None:
    """Start every test with no recorded function calls."""
    CALLS.clear()


def _slot_source(source_id: str, xs: list[int]) -> ArrowTableSource:
    """A three-row source fitting both slots of ``_job_with_pending_steps``.

    Args:
        source_id: The source's name.
        xs: The three values of ``x``.

    Returns:
        The source.
    """
    schema = pa.schema(
        [
            pa.field("site", pa.large_string(), nullable=False),
            pa.field("trial", pa.int64(), nullable=False),
            pa.field("x", pa.int64(), nullable=False),
            pa.field("y", pa.int64(), nullable=False),
        ]
    )
    table = pa.table(
        {"site": ["a", "b", "a"], "trial": [1, 1, 2], "x": xs, "y": [4, 5, 6]},
        schema=schema,
    )
    return ArrowTableSource(
        table, tag_columns=["trial", "site"], tag_only_columns=True, source_id=source_id
    )


# The name of the unbound slot for each installation order: a job keeps its slots
# in name order, and ``bind`` replaces them in that order, so ``aux`` is replaced
# before ``input`` and ``other`` after it.
UNBOUND_SLOT = {"bound-slot-first": "other", "unbound-slot-first": "aux"}


def _new_sources(order: str = "bound-slot-first") -> dict[str, Any]:
    """New sources for both slots of the job built for ``order``."""
    return {
        "input": _slot_source("new_input", [100, 200, 300]),
        UNBOUND_SLOT[order]: _slot_source("new_other", [1, 2, 3]),
    }


def _compiled_job(
    database: InMemoryArrowDatabase | None, order: str = "bound-slot-first"
) -> PipelineJob:
    """The two-slot job compiled: ``input`` bound, the other slot unbound.

    Args:
        database: The job's database, or ``None``.
        order: Which slot ``bind`` replaces first (``UNBOUND_SLOT``).
    """
    job = _job_with_pending_steps(database, UNBOUND_SLOT[order])
    job.compile()
    return job


def _installation_order(job: PipelineJob) -> list[str]:
    """The slots in the order ``bind`` replaces them: the job's node order."""
    return [
        node.name
        for node in job._persistent_node_map.values()  # pyright: ignore[reportPrivateUsage]  # the order bind walks
        if isinstance(node, SourceJobNode)
    ]


def _state(job: PipelineJob) -> tuple[Any, ...]:
    """What a bind changes: each slot's source, the job's sources and databases."""
    slots = tuple(
        (name, node.bound_source)
        for name, node in sorted(job.nodes.items())
        if isinstance(node, SourceJobNode)
    )
    return (slots, tuple(sorted(job.sources.items())), job.database)


def _same_state(left: tuple[Any, ...], right: tuple[Any, ...]) -> bool:
    """Whether two states hold the very same objects."""
    (slots_l, sources_l, db_l), (slots_r, sources_r, db_r) = left, right
    return (
        db_l is db_r
        and [(n, id(s)) for n, s in slots_l] == [(n, id(s)) for n, s in slots_r]
        and [(n, id(s)) for n, s in sources_l] == [(n, id(s)) for n, s in sources_r]
    )


@contextmanager
def _stopping_at_line(
    lines: set[tuple[str, str]], line: int, operation: str | None = None
) -> Iterator[list[bool]]:
    """Raise ``KeyboardInterrupt`` at the ``line``-th line event of ``lines``.

    The trace hook active before (a coverage tracer, for one) is restored
    afterwards, also on failure.

    Args:
        lines: The (file name, function name) pairs whose line events count.
        line: Which counted line event raises, counted from 1.
        operation: When given, only the mark of this operation counts among
            ``MARK``'s lines (an operation can contain the marks of others).

    Yields:
        A one-item list, true once the stop was raised.
    """
    seen = 0
    stopped = [False]

    def trace(frame: FrameType, event: str, arg: Any) -> Any:
        """Count line events of ``lines``; raise ``KeyboardInterrupt`` at the chosen one."""
        nonlocal seen
        code = frame.f_code
        if (Path(code.co_filename).name, code.co_name) not in lines:
            return None
        if (
            operation is not None
            and (Path(code.co_filename).name, code.co_name) == MARK
            and frame.f_locals.get("operation") != operation
        ):
            return None
        if event == "line" and can_stop_here(frame):
            seen += 1
            if seen == line:
                stopped[0] = True
                raise KeyboardInterrupt
        return trace

    previous = sys.gettrace()
    sys.settrace(trace)
    try:
        yield stopped
    finally:
        sys.settrace(previous)


def _stopped(
    call: Callable[[], object],
    lines: set[tuple[str, str]],
    line: int,
    operation: str | None = None,
) -> bool:
    """Call ``call`` stopping at a line; see ``_stopping_at_line``.

    Returns:
        Whether it was stopped (false: it completed first). A stop the call
        caught and returned from still counts: the sweep checks that job too.
    """
    with _stopping_at_line(lines, line, operation) as stopped:
        try:
            call()
        except KeyboardInterrupt:
            assert stopped[0]
            assert_no_lock_left_held()
            return True
    if stopped[0]:
        assert_no_lock_left_held()
        return True
    return False


def _runs_on_new_sources(job: PipelineJob, runner: str) -> None:
    """The job runs, every value from the new sources; nothing marks it."""
    assert not marked(job)
    _run(job, runner)
    doubled = job.nodes["doubled"].as_table().column("doubled").to_pylist()
    product = job.nodes["product"].as_table().column("product").to_pylist()
    assert sorted(doubled) == NEW_DOUBLED
    assert sorted(product) == NEW_PRODUCT


def test_the_stop_helper_restores_the_previous_trace_hook() -> None:
    """``_stopping_at_line`` gives back the trace hook it found."""

    def hook(frame: FrameType, event: str, arg: Any) -> Any:
        """A trace hook that observes nothing, to be restored afterwards."""
        return None

    previous = sys.gettrace()
    sys.settrace(hook)
    try:
        job = _compiled_job(InMemoryArrowDatabase())
        assert _stopped(lambda: job.bind(sources={}), {("job.py", "bind")}, 1)
        assert sys.gettrace() is hook
    finally:
        sys.settrace(previous)


def test_the_stop_helper_counts_a_stop_the_call_caught() -> None:
    """A stop the call catches and returns from still counts as a stop.

    CodeRabbit on 46d96ca: ``_stopped`` returned false when the call caught the
    injected ``KeyboardInterrupt``, so a sweep ended there without checking the
    job; an operation that swallowed a late stop and left partial state unmarked
    could pass.
    """
    job = _compiled_job(InMemoryArrowDatabase())

    def bind_and_catch() -> None:
        """Bind, catching the stop as a swallowing operation would."""
        try:
            job.bind(sources={})
        except KeyboardInterrupt:
            pass

    assert _stopped(bind_and_catch, {("job.py", "bind")}, 1)
    # A run that never reaches the selected line is still not a stop.
    assert not _stopped(lambda: None, {("job.py", "bind")}, 1)


# ----------------------------------------------------------------------------
# Bind and the bound_source setter
# ----------------------------------------------------------------------------

BIND_LINES = {
    ("job.py", "bind"),
    ("job.py", "_apply_source_bindings"),
    ("job.py", "_attach_database_views"),
    ("job.py", "_replace_source_binding"),
    ("source_node.py", "bound_source"),
    ("source_node.py", "_apply_binding"),
    ("source_node.py", "_update_modified_time"),
    MARK,
}


@pytest.mark.parametrize("runner", RUNNERS)
@pytest.mark.parametrize("order", ["bound-slot-first", "unbound-slot-first"])
@pytest.mark.parametrize(
    "database", ["unchanged", "changed", "none"], ids=["same-db", "new-db", "no-db"]
)
def test_a_bind_stopped_at_any_line_leaves_the_job_unchanged_or_refusing(
    database: str, order: str, runner: str
) -> None:
    """Wherever a bind of two slots stops, the job is as it was or refuses all.

    Review of #752: a source-only bind stopped after its first slot left the job
    unmarked over one new and one old source; runs gave wrong values and save and
    publish accepted it. A stop before the bind's first change leaves the job
    unchanged, and the bind given again completes; every other stop leaves the
    job refusing every operation, and the job built again runs on the new
    sources.
    """
    line = 0
    marked_stops = unmarked_stops = 0
    while True:
        line += 1
        CALLS.clear()
        db = None if database == "none" else InMemoryArrowDatabase()
        job = _compiled_job(db, order)
        # Each order replaces its own slot first: the sweep reaches a partial
        # batch with either binding installed alone.
        expected = ["input", UNBOUND_SLOT[order]]
        if order == "unbound-slot-first":
            expected.reverse()
        assert _installation_order(job) == expected
        before = _state(job)
        new_db = InMemoryArrowDatabase() if database == "changed" else None

        def bind(job: PipelineJob = job, new_db: Any = new_db) -> None:
            """Bind the new sources and database (the call stopped)."""
            job.bind(sources=_new_sources(order), database=new_db)

        if not _stopped(bind, BIND_LINES, line):
            break
        if not marked(job):
            unmarked_stops += 1
            assert _same_state(_state(job), before), f"unmarked change at {line}"
            bind()
            if db is None:
                job.bind(database=InMemoryArrowDatabase())  # a job needs one to run
            _runs_on_new_sources(job, runner)
            continue
        marked_stops += 1
        refuses_every_operation(job, BIND)
        assert CALLS == []
    assert unmarked_stops > 3  # the sweep stopped before the first change
    assert marked_stops > 5  # and at the slot changes

    rebuilt = _compiled_job(InMemoryArrowDatabase(), order)
    rebuilt.bind(sources=_new_sources(order))
    _runs_on_new_sources(rebuilt, runner)


@pytest.mark.parametrize("runner", RUNNERS)
@pytest.mark.parametrize("slot_name", ["input", "other"])
def test_a_bound_source_setter_stopped_at_any_line_leaves_the_job_unchanged_or_refusing(
    slot_name: str, runner: str
) -> None:
    """The ``bound_source`` setter of a job's slot, stopped anywhere, is a bind.

    A stop before its first change leaves the slot as it was and the setter given
    again completes; every other stop leaves the job refusing every operation,
    naming the slot.
    """
    operation = f"setting the bound source of slot {slot_name!r}"
    line = 0
    marked_stops = unmarked_stops = 0
    while True:
        line += 1
        CALLS.clear()
        job = _compiled_job(InMemoryArrowDatabase())
        new = _new_sources()
        job.bind(sources={name: new[name] for name in new if name != slot_name})
        before = _state(job)
        slot = job.nodes[slot_name]
        assert isinstance(slot, SourceJobNode)

        def assign(slot: SourceJobNode = slot, new: dict[str, Any] = new) -> None:
            """Bind the new source to ``slot`` (the call stopped)."""
            slot.bound_source = new[slot_name]

        if not _stopped(assign, BIND_LINES, line):
            break
        if not marked(job):
            unmarked_stops += 1
            assert _same_state(_state(job), before), f"unmarked change at {line}"
            assign()
            _runs_on_new_sources(job, runner)
            continue
        marked_stops += 1
        refuses_every_operation(job, operation)
    assert unmarked_stops > 0
    assert marked_stops > 3


def test_a_bind_refused_by_its_checks_leaves_no_mark() -> None:
    """A bind or a setter refused before it changes anything leaves the job usable."""
    database = InMemoryArrowDatabase()
    job = _compiled_job(database)
    before = _state(job)
    wrong = ArrowTableSource(
        pa.table({"site": ["a"], "trial": [1], "z": [1]}),
        tag_columns=["trial", "site"],
        tag_only_columns=True,
        source_id="wrong",
    )
    with pytest.raises(SourceSpecMismatchError):
        job.bind(sources={"input": _new_sources()["input"], "other": wrong})
    with pytest.raises(ValueError, match="no matching source slot"):
        job.bind(sources={"missing": wrong})
    slot = job.nodes["other"]
    assert isinstance(slot, SourceJobNode)
    with pytest.raises(SourceSpecMismatchError):
        slot.bound_source = wrong
    assert not marked(job)
    assert _same_state(_state(job), before)
    job.bind(sources=_new_sources())
    _runs_on_new_sources(job, "sync")


# ----------------------------------------------------------------------------
# Compile: kept labels
# ----------------------------------------------------------------------------

COMPILE_LINES = {
    ("base.py", "_compile_nodes"),
    ("base.py", "_prepare_compile"),
    ("base.py", "_suffixed_and_checked"),
    ("base.py", "_publish_compile"),
    ("base.py", "_publish_compiled_nodes"),
    ("job.py", "_compile_job"),
    ("job.py", "_finish_compile"),
    MARK,
}


def _job_with_one_label(database: InMemoryArrowDatabase | None) -> PipelineJob:
    """A compiled job with two steps labelled ``same`` and a pending extension.

    The first compile gives them ``same_1`` and ``same_2``; the next compile keeps
    both and gives them their recorded label ``same`` before the suffix pass.
    """
    source = _source()
    job = PipelineJob("job", database, auto_compile=False)
    with job:
        total = counted_total.pod(source, label="same")
        counted_doubled.pod(total, label="same")
    job.compile()
    assert sorted(job.nodes) == ["input", "same_1", "same_2"]
    with job:
        counted_product.pod(source, label="extra")
    return job


def _labels(job: PipelineJob) -> list[str]:
    """Every compiled node's label."""
    return sorted(node.label for node in job.nodes.values())


def _saved_labels(path: Path) -> list[str]:
    """The labels a saved job file gives its nodes."""
    return sorted(
        value
        for key, value in _pairs(json.loads(path.read_text()))
        if key == "label" and isinstance(value, str)
    )


def _pairs(value: Any) -> Iterator[tuple[str, Any]]:
    """Every key and value of a JSON document's objects, at any depth."""
    if isinstance(value, dict):
        for key, item in value.items():
            yield key, item
            yield from _pairs(item)
    elif isinstance(value, list):
        for item in value:
            yield from _pairs(item)


def _compiles_runs_and_saves(
    job: PipelineJob, runner: str, saved: Path, *, has_database: bool
) -> None:
    """The extension compiles under four labels, runs and saves them."""
    job.compile()
    if not has_database:
        job.bind(database=InMemoryArrowDatabase())
    assert not marked(job)
    assert sorted(job.nodes) == ["extra", "input", "same_1", "same_2"]
    _run(job, runner)
    saved.parent.mkdir(parents=True, exist_ok=True)
    job.save(saved)
    assert _saved_labels(saved) == ["extra", "input", "same_1", "same_2"]


@pytest.mark.parametrize("runner", RUNNERS)
@pytest.mark.parametrize("with_database", [True, False], ids=["database", "none"])
def test_a_compile_stopped_at_any_line_keeps_its_labels_or_refuses(
    with_database: bool, runner: str, tmp_path: Path
) -> None:
    """Wherever the compile stops, the labels are as they were or the job refuses.

    Review of #752: stopped after the kept labels were reset to ``same`` and
    before the handler that restored them, the job was unmarked; runs went ahead
    and save wrote two steps labelled ``same``. Every check now runs before the
    first change: a stop there leaves the labels and nodes as they were, and the
    compile given again completes. Every other stop leaves the job refusing every
    operation, and the job built again compiles, runs and saves four labels.
    """
    line = 0
    marked_stops = unmarked_stops = 0
    while True:
        line += 1
        CALLS.clear()
        database = InMemoryArrowDatabase() if with_database else None
        job = _job_with_one_label(database)
        before = _labels(job)
        if not _stopped(job.compile, COMPILE_LINES, line):
            break
        if not marked(job):
            unmarked_stops += 1
            assert _labels(job) == before, f"unmarked relabel at {line}"
            assert sorted(job.nodes) == ["input", "same_1", "same_2"]
            _compiles_runs_and_saves(
                job,
                runner,
                tmp_path / str(line) / "job.json",
                has_database=with_database,
            )
            continue
        marked_stops += 1
        refuses_every_operation(job, COMPILING)
        assert CALLS == []
    assert unmarked_stops > 10  # the sweep went through the checks
    assert marked_stops > 10  # and through the publication

    database = InMemoryArrowDatabase() if with_database else None
    _compiles_runs_and_saves(
        _job_with_one_label(database),
        runner,
        tmp_path / "rebuilt.json",
        has_database=with_database,
    )


def _total_of(x: int, y: int) -> int:
    """Add the inputs."""
    return x + y


def _refused_by_an_ephemeral_database(database: InMemoryArrowDatabase) -> PipelineJob:
    """A job whose next compile rebuilds a node holding an ephemeral database.

    Two steps share the label ``same``; the step ``total`` is recorded again with
    another pod object of the same identity.
    """
    from orcapod import function_pod

    source = _source()
    first = function_pod(output_keys="total")(_total_of)
    job = PipelineJob("job", database, auto_compile=False)
    with job:
        total = first.pod(source, label="same")
        counted_doubled.pod(total, label="same")
    job.compile()
    node = next(n for n in job.nodes.values() if n.producer is first.pod)  # pyright: ignore[reportAttributeAccessIssue]  # a step
    node.set_ephemeral_database(InMemoryArrowDatabase())  # pyright: ignore[reportAttributeAccessIssue]  # a function node
    again = function_pod(output_keys="total")(_total_of)
    with job:
        again.pod(source, label="same")
    return job


@pytest.mark.parametrize("refusal", ["ephemeral-database", "shadowed-steps"])
def test_a_compile_refused_by_its_checks_leaves_no_mark(refusal: str) -> None:
    """A compile refused by its checks keeps the labels and leaves no mark.

    The checks run while the kept nodes still show their labels, so a refusal
    changes nothing the job shows and the job stays usable.
    """
    database = InMemoryArrowDatabase()
    if refusal == "ephemeral-database":
        job = _refused_by_an_ephemeral_database(database)
        message = "set_ephemeral_database"
    else:
        from tests.test_pipeline.test_shadowed_job_steps import (
            _capture,  # pyright: ignore[reportPrivateUsage]  # shared fixture
            _refusal_message,  # pyright: ignore[reportPrivateUsage]  # shared fixture
        )

        job = PipelineJob("shadowed", database)
        bindings = _capture(job, "unary")
        job.bind(sources=bindings)
        message = _refusal_message("unary")
    before = _labels(job)
    with pytest.raises(ValueError, match=message):
        job.compile()
    assert _labels(job) == before
    assert not marked(job)
    with pytest.raises(ValueError, match=message):
        job.compile()  # refused again by its checks, not by a mark


def test_no_line_of_a_compile_shows_two_steps_under_one_label(tmp_path: Path) -> None:
    """The state of the review never exists: no line shows two steps labelled ``same``.

    Review of #752: the compile reset both kept steps to their recorded label
    ``same`` before its suffix pass, so a stop there saved two steps under one
    label. The suffixes are now chosen before any kept node changes, and a kept
    node takes its final label when the new graph is published.
    """
    job = _job_with_one_label(InMemoryArrowDatabase())
    shown: list[list[str | None]] = []

    def watch(frame: FrameType, event: str, arg: Any) -> Any:
        """At each compile line, record the labels of the job's nodes; raise nothing."""
        code = frame.f_code
        if (Path(code.co_filename).name, code.co_name) not in COMPILE_LINES:
            return None
        if event == "line":
            shown.append(
                [node._label for node in job._persistent_node_map.values()]  # pyright: ignore[reportPrivateUsage]  # the state under test
            )
        return watch

    previous = sys.gettrace()
    sys.settrace(watch)
    try:
        job.compile()
    finally:
        sys.settrace(previous)
    assert len(shown) > 50
    assert all(labels.count("same") < 2 for labels in shown)
    job.save(tmp_path / "job.json")
    assert _saved_labels(tmp_path / "job.json") == [
        "extra",
        "input",
        "same_1",
        "same_2",
    ]


# ----------------------------------------------------------------------------
# Recording, node configs and template imports
# ----------------------------------------------------------------------------

RECORD_LINES = {
    ("base.py", "_record_invocation"),
    ("base.py", "_remember_invocation"),
    ("base.py", "commit"),
    ("base.py", "_commit_capture_leaves"),
    ("job.py", "_record_invocation"),
    ("job.py", "_invocation_recorded"),
    MARK,
}


@pytest.mark.parametrize("runner", RUNNERS)
def test_a_recording_stopped_at_any_line_leaves_the_job_unchanged_or_refusing(
    runner: str,
) -> None:
    """A step recorded into a compiled job, stopped anywhere, is a change.

    A stop before the recording's first change records nothing, and the step
    recorded again compiles; every other stop leaves the job refusing every
    operation, and the job built again runs with the new step.
    """

    def record(job: PipelineJob) -> None:
        """Record a step over the slot; the block's exit compiles it."""
        with job:
            counted_product.pod(job.nodes["input"], label="extra")

    line = 0
    marked_stops = unmarked_stops = 0
    while True:
        line += 1
        CALLS.clear()
        job = _compiled_job(InMemoryArrowDatabase())
        before = sorted(job.nodes)
        if not _stopped(lambda job=job: record(job), RECORD_LINES, line):
            break
        if not marked(job):
            unmarked_stops += 1
            job.compile()
            assert sorted(job.nodes) == before, f"unmarked recording at {line}"
            record(job)
            job.compile()
            assert sorted(job.nodes) == sorted([*before, "extra"])
            _run(job, runner)
            continue
        marked_stops += 1
        refuses_every_operation(job, "recording a step")
    assert unmarked_stops > 0
    assert marked_stops > 3

    rebuilt = _compiled_job(InMemoryArrowDatabase())
    record(rebuilt)
    rebuilt.compile()
    _run(rebuilt, runner)
    assert rebuilt.nodes["extra"].as_table().num_rows == 3


def test_a_recording_refused_by_its_checks_leaves_no_mark() -> None:
    """A step refused before it is recorded leaves the job usable."""
    job = _compiled_job(InMemoryArrowDatabase())
    other = _compiled_job(InMemoryArrowDatabase())
    with pytest.raises(InconsistentSourceError, match="from outside this job"):
        with job:
            counted_product.pod(other.nodes["input"], label="extra")
    assert not marked(job)
    job.compile()
    job.run()


EPHEMERAL_SWITCH_LINES = {
    ("job.py", "set_ephemeral_database"),
    ("function_node.py", "set_ephemeral_database"),
    ("function_node.py", "_switch_ephemeral_database"),
    MARK,
}


@pytest.mark.parametrize("level", ["job", "node"])
def test_an_ephemeral_database_switch_stopped_at_any_line_refuses(level: str) -> None:
    """An ephemeral database switch stopped after its first change marks the job.

    The job's ``set_ephemeral_database`` and a node's own (ITL-2184) are
    operations that change the job, as ``apply_node_config`` was: a stop before
    the first change leaves the job usable, every other stop leaves it refusing
    every operation.
    """
    line = 0
    marked_stops = unmarked_stops = 0
    while True:
        line += 1
        job = _compiled_job(InMemoryArrowDatabase())

        def switch(job: PipelineJob = job) -> None:
            """Set a new ephemeral database on the job or its node (the call stopped)."""
            if level == "job":
                job.set_ephemeral_database(InMemoryArrowDatabase())
            else:
                node = job.nodes["total"]
                assert isinstance(node, FunctionJobNode)
                node.set_ephemeral_database(InMemoryArrowDatabase())

        if not _stopped(switch, EPHEMERAL_SWITCH_LINES, line):
            break
        if not marked(job):
            unmarked_stops += 1
            switch()
            job.run()
            continue
        marked_stops += 1
        refuses_every_operation(job)
    assert unmarked_stops > 0
    assert marked_stops > 0


ATTACH_LINES = {
    ("function_node.py", "attach_databases"),
    ("function_node.py", "_attach_databases"),
    ("function_node.py", "_ephemeral_writer"),
    ("function_node.py", "clear_cache"),
    MARK,
}


def _stored_tables(database: InMemoryArrowDatabase) -> int:
    """How many tables ``database`` (its whole root) holds."""
    return len(database.list_table_paths())


def _root(database: Any) -> int | None:
    """The store a database view writes to: views of one root share its tables."""
    return None if database is None else id(database._tables)  # pyright: ignore[reportPrivateUsage]  # the store under test


def _references(node: FunctionJobNode) -> tuple[int | None, ...]:
    """The stores of the node's result writer, pipeline and ephemeral databases."""
    writer = node._cached_function_pod  # pyright: ignore[reportPrivateUsage]  # the writer under test
    ephemeral_writer = node._ephemeral_cached_pod  # pyright: ignore[reportPrivateUsage]  # the writer under test
    return (
        _root(None if writer is None else writer.result_database),
        _root(node._pipeline_database),  # pyright: ignore[reportPrivateUsage]  # the reference under test
        _root(node.ephemeral_result_database),
        _root(None if ephemeral_writer is None else ephemeral_writer.result_database),
    )


@pytest.mark.parametrize("owner", ["job", "none"])
def test_a_database_attachment_stopped_at_any_line_never_mixes_stores(
    owner: str,
) -> None:
    """A node's attachment stopped anywhere never writes to two sets of stores.

    Review of #756: ``attach_databases(B)`` on a node attached to A, stopped after
    replacing the result writer but before the pipeline database, left the node
    usable with a writer for B and a pipeline database of A; a later run wrote to
    both. A node a job owns marks its job for the whole installation, the
    ephemeral database included: a stop before the first change leaves the
    previous databases, every other stop leaves the job refusing every use. A
    node no job owns installs atomically: every stop leaves the previous
    databases or the new ones, and a run writes to that one set only.
    """
    line = 0
    marked_stops = previous_stops = new_stops = 0
    while True:
        line += 1
        old_db, new_db, new_ephemeral = (
            InMemoryArrowDatabase(),
            InMemoryArrowDatabase(),
            InMemoryArrowDatabase(),
        )
        if owner == "job":
            job: PipelineJob | None = _compiled_job(old_db)
            node = job.nodes["total"]
        else:
            job = None
            node = FunctionJobNode(
                counted_total.pod,  # pyright: ignore[reportArgumentType]  # a function pod; the protocol's to_config is not declared on its base
                _source(),
                pipeline_database=old_db,
            )
        assert isinstance(node, FunctionJobNode)
        previous = (_root(old_db), _root(old_db), None, None)
        new = (_root(new_db), _root(new_db), _root(new_ephemeral), _root(new_ephemeral))
        assert _references(node) == previous

        def attach(node: FunctionJobNode = node) -> None:
            """Attach the new databases to ``node`` (the call stopped)."""
            node.attach_databases(new_db, ephemeral_database=new_ephemeral)

        if not _stopped(attach, ATTACH_LINES, line):
            assert _references(node) == new
            break
        if job is not None and marked(job):
            marked_stops += 1
            refuses_every_operation(job)
            continue
        after = _references(node)
        if after == previous:
            previous_stops += 1
            node.run()
            assert _stored_tables(new_db) == 0
            assert _stored_tables(new_ephemeral) == 0
            assert _stored_tables(old_db) > 0
            continue
        # Only a node no job owns may stop with its databases changed, and then
        # every reference names the new set.
        assert job is None, f"unmarked change at {line}"
        assert after == new, f"mixed stores at {line}"
        new_stops += 1
        node.run()
        assert _stored_tables(old_db) == 0
        assert _stored_tables(new_db) > 0
    if owner == "job":
        assert previous_stops > 0
        assert marked_stops > 5  # the sweep stopped inside the installation
    else:
        assert previous_stops > 5  # every stop before the one statement
        assert new_stops > 0  # and after it


def _template_file(tmp_path: Path) -> Path:
    """A saved job with one step over its own slot, to import as a template."""
    path = tmp_path / "template.json"
    template = PipelineJob("template", InMemoryArrowDatabase())
    with template:
        counted_total.pod(_slot_source("t_input", [7, 8, 9]), label="t_total")
    template.save(path)
    return path


@pytest.mark.parametrize("runner", RUNNERS)
def test_a_template_import_stopped_at_any_line_leaves_the_job_unchanged_or_refusing(
    runner: str, tmp_path: Path
) -> None:
    """A template import stopped anywhere leaves the job as it was or refusing.

    Its checks run on a staged copy; a stop there changes nothing and the import
    given again completes (a stop after it completed leaves it imported). A stop
    after it began changing the job leaves the job refusing every operation, and
    the job built again imports and runs.
    """
    template = _template_file(tmp_path)
    lines = {("job.py", "add_from_template"), ("job.py", "_add_saved_template"), MARK}
    line = 0
    marked_stops = unmarked_stops = 0
    while True:
        line += 1
        job = _compiled_job(InMemoryArrowDatabase())
        before = sorted(job.nodes)
        if not _stopped(lambda job=job: job.add_from_template(template), lines, line):
            break
        if not marked(job):
            # Stopped before the import's first change (nothing imported) or
            # after it completed (all imported): either way the job is usable.
            unmarked_stops += 1
            imported = sorted([*before, "t_input", "t_total"])
            assert sorted(job.nodes) in (before, imported), f"partial import at {line}"
            if sorted(job.nodes) == before:
                job.add_from_template(template)
            assert sorted(job.nodes) == imported
            _run(job, runner)
            continue
        marked_stops += 1
        refuses_every_operation(job, "adding a template")
    assert unmarked_stops > 5
    assert marked_stops > 5

    rebuilt = _compiled_job(InMemoryArrowDatabase())
    rebuilt.add_from_template(template)
    _run(rebuilt, runner)


def test_a_template_import_refused_by_its_checks_leaves_no_mark(
    tmp_path: Path,
) -> None:
    """A template import refused before it changes the job leaves it usable."""
    template = _template_file(tmp_path)
    job = _compiled_job(None)
    with pytest.raises(ValueError, match="requires a job with a database"):
        job.add_from_template(template)
    assert not marked(job)
    job.bind(database=InMemoryArrowDatabase())
    job.add_from_template(template)
    job.run()


# ----------------------------------------------------------------------------
# A job no operation interrupted
# ----------------------------------------------------------------------------


def test_completed_operations_leave_no_mark(tmp_path: Path) -> None:
    """Every operation that completes leaves the job unmarked and runnable."""
    job = _job_with_pending_steps(InMemoryArrowDatabase())
    job.compile()
    assert not marked(job)
    assert all(job.is_runnable(label) for label in ("input", "total", "doubled"))
    # A step is recorded while the slots hold their captured bindings (ITL-1559).
    with job:
        counted_product.pod(job.nodes["input"], label="extra")
    job.compile()
    job.add_from_template(_template_file(tmp_path))
    job.set_ephemeral_database(InMemoryArrowDatabase())
    job.bind(sources=_new_sources())
    job.bind(sources=_new_sources(), database=InMemoryArrowDatabase())
    slot = job.nodes["other"]
    assert isinstance(slot, SourceJobNode)
    slot.bound_source = _new_sources()["other"]
    assert not marked(job)
    assert all(job.is_runnable(label) for label in ("doubled", "product", "extra"))
    _runs_on_new_sources(job, "sync")
    job.save(tmp_path / "job.json")


def test_is_runnable_is_false_for_every_node_of_a_marked_job() -> None:
    """ITL-2211: ``is_runnable`` says false for every node of a marked job."""
    job = _compiled_job(InMemoryArrowDatabase())
    job.bind(sources=_new_sources())
    assert all(job.is_runnable(label) for label in job.nodes)
    slot = job.nodes["other"]
    assert isinstance(slot, SourceJobNode)
    with _stopping_at_line({("job.py", "_apply_source_bindings")}, 1):
        with pytest.raises(KeyboardInterrupt):
            slot.bound_source = _new_sources()["other"]
    assert marked(job)
    assert not any(job.is_runnable(label) for label in job.nodes)


# ----------------------------------------------------------------------------
# ITL-2207 (#751): a loaded job's first extension with logging operators
# ----------------------------------------------------------------------------

OPERATORS = {"left": ["x", "y"], "right": ["y", "z"]}
PENDING = {"left_x": ("left", "x"), "right_z": ("right", "z")}
EXTENSION_LINES = {
    ("job.py", "_compile_job"),
    ("job.py", "_finish_compile"),
    ("base.py", "_publish_compiled_nodes"),
    MARK,
}
RESTORATION_LINES = {
    ("job.py", "_restore_operator_recording"),
    ("job.py", "_apply_operator_recording"),
    MARK,
}
RESTORING = "restoring the saved steps for a new step"


def _saved_operators(tmp_path: Path) -> Path:
    """Save a job with two operators over one CSV source with two tags."""
    csv = tmp_path / "data.csv"
    csv.write_text("site,trial,x,y,z\na,1,1,2,3\nb,2,4,5,6\n")
    source = CSVSource(
        csv, source_id="input", tag_columns=["site", "trial"], tag_only_columns=True
    )
    job = PipelineJob("job", InMemoryArrowDatabase(), auto_compile=False)
    with job:
        for label, columns in OPERATORS.items():
            SelectDataColumns(columns)(source, label=label)
    job.compile()
    path = tmp_path / "job.json"
    job.save(path)
    return path


def _loaded_logging(path: Path, database: InMemoryArrowDatabase) -> PipelineJob:
    """Load the job and set both operators to log.

    A saved job keeps no cache mode, and the first extension refuses a database
    attached with ``attach_databases`` that is not the job's own view; the job's
    own view, ``_node_database_views``, is the one non-public entry point used.
    """
    job = PipelineJob.load(path, database)
    for label in OPERATORS:
        node = job.nodes[label]
        assert isinstance(node, OperatorJobNode)
        node.attach_databases(job._node_database_views[0], CacheMode.LOG)  # pyright: ignore[reportPrivateUsage]
    return job


def _extend(job: PipelineJob, order: str) -> None:
    """Record one step over each operator; the block's exit compiles them."""
    with job:
        for label in sorted(PENDING, reverse=order == "reversed"):
            upstream, column = PENDING[label]
            SelectDataColumns(column)(job.nodes[upstream], label=label)


def _logs_and_computes(job: PipelineJob, database: InMemoryArrowDatabase) -> None:
    """Both operators log to the job's database; every step has its rows."""
    for label in OPERATORS:
        assert job.nodes[label].cache_mode == CacheMode.LOG, label  # pyright: ignore[reportAttributeAccessIssue]  # an operator node
    logged = [
        path
        for path in database.list_table_paths()
        if path[-1] == OPERATOR_DB_SCHEMA_VERSION
    ]
    assert len(logged) == len(OPERATORS)
    for label, (_, column) in PENDING.items():
        table = job.nodes[label].as_table()
        assert sorted(table.column(column).to_pylist()) == (
            [1, 4] if column == "x" else [3, 6]
        )


def _rebuilt_extension_logs(path: Path, order: str, runner: str) -> None:
    """The job loaded again and extended runs with its operators still logging."""
    database = InMemoryArrowDatabase()
    rebuilt = _loaded_logging(path, database)
    _extend(rebuilt, order)
    _run(rebuilt, runner)
    _logs_and_computes(rebuilt, database)


@pytest.mark.parametrize("runner", RUNNERS)
@pytest.mark.parametrize("order", ["given", "reversed"])
@pytest.mark.parametrize(
    "lines", ["compile", "restoration"], ids=["compile", "restoration"]
)
def test_a_loaded_extension_stopped_at_any_line_refuses_or_keeps_logging(
    lines: str, order: str, runner: str, tmp_path: Path
) -> None:
    """A loaded job's first extension, stopped anywhere, refuses or still logs.

    ITL-2207 (#751): stopped while its compile published the new nodes, or while
    it restored the saved steps, the recovery rebuilt the operators with
    ``CacheMode.OFF``. A stop before the first change leaves the pending steps,
    and the compile given again keeps both operators logging; every other stop
    leaves the job refusing every operation, and the job loaded again logs.
    """
    path = _saved_operators(tmp_path)
    if lines == "compile":
        stops, operation = EXTENSION_LINES, COMPILING
    else:
        stops, operation = RESTORATION_LINES, RESTORING
    line = 0
    marked_stops = unmarked_stops = 0
    while True:
        line += 1
        database = InMemoryArrowDatabase()
        job = _loaded_logging(path, database)
        if not _stopped(lambda job=job: _extend(job, order), stops, line, operation):
            break
        if not marked(job):
            unmarked_stops += 1
            if lines == "compile":
                job.compile()  # the steps are recorded: compile them
            else:
                _extend(job, order)  # stopped before restoring: record again
            _run(job, runner)
            _logs_and_computes(job, database)
            continue
        marked_stops += 1
        refuses_every_operation(job, operation)
    assert marked_stops > (20 if lines == "compile" else 10)
    assert unmarked_stops > 0

    _rebuilt_extension_logs(path, order, runner)


@pytest.mark.parametrize("runner", RUNNERS)
def test_a_marked_job_refuses_a_step_recorded_over_its_nodes(
    runner: str, tmp_path: Path
) -> None:
    """After a stopped extension, recording another step is refused (#751).

    #751 compiled a step recorded over ``job.nodes[...]`` after the interruption
    and a bind; now the recording block and the step's record are refused.
    """
    path = _saved_operators(tmp_path)
    job = _loaded_logging(path, InMemoryArrowDatabase())
    with _stopping_at_line({("job.py", "_finish_compile")}, 1):
        with pytest.raises(KeyboardInterrupt):
            _extend(job, "given")
    with pytest.raises(RuntimeError, match=refused("record steps into", COMPILING)):
        with job:
            SelectDataColumns("y")(job.nodes["right"], label="right_y")
    with pytest.raises(RuntimeError, match=refused("record a step into", COMPILING)):
        job.record_operator_pod_invocation(
            SelectDataColumns("y"), (job.nodes["right"],), label="right_y"
        )
    assert "right_y" not in job.nodes
    refuses_every_operation(job, COMPILING)
    _rebuilt_extension_logs(path, "given", runner)


def test_an_async_run_of_a_marked_job_refuses() -> None:
    """``run_async`` refuses a job an interrupted bind left marked; nothing runs."""
    job = _compiled_job(InMemoryArrowDatabase())
    with _stopping_at_line({("job.py", "_apply_source_bindings")}, 1):
        with pytest.raises(KeyboardInterrupt):
            job.bind(sources=_new_sources())
    with pytest.raises(RuntimeError, match=refused("run", BIND)):
        asyncio.run(job.run_async())
    assert CALLS == []


# ----------------------------------------------------------------------------
# Nested operations (review of #745)
# ----------------------------------------------------------------------------

NESTED = "a nested change"
# A method each outer operation calls inside its own mark.
INSIDE_THE_MARK = {
    "bind": (SourceJobNode, "_update_modified_time"),
    "setter": (SourceJobNode, "_update_modified_time"),
    "compile": (PipelineJob, "_finish_compile"),
}


@pytest.mark.parametrize("outer", ["bind", "setter", "compile"])
def test_an_outer_operation_does_not_clear_a_nested_interruption(
    outer: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A nested change interrupted inside an operation leaves the job marked.

    Review of #745: an operation that set the mark cleared it at its normal end
    even when a nested change (a call from a callback, say) was interrupted
    meanwhile and its exception caught by the callback. A marked block left by
    an exception makes the mark final: the outer operation completes, or is
    refused where it uses a node after the nested interruption (review of
    4c3ab8f, finding 6: no operation in progress uses the nodes of a job whose
    mark is final), and the job still refuses every operation, naming the
    nested change.
    """
    job = _job_with_pending_steps(InMemoryArrowDatabase())
    if outer != "compile":
        job.compile()
    owner, name = INSIDE_THE_MARK[outer]
    original = getattr(owner, name)
    nested_calls: list[bool] = []

    def with_a_caught_nested_interruption(self: Any, *args: Any, **kwargs: Any) -> Any:
        """On the first call, interrupt a nested operation and catch it, then delegate."""
        if not nested_calls:
            nested_calls.append(True)
            assert marked(job)  # inside the outer operation's mark
            try:
                with job._mark_interrupted(NESTED):  # pyright: ignore[reportPrivateUsage]  # the helper under test
                    raise KeyboardInterrupt
            except KeyboardInterrupt:
                pass  # the callback catches it; the outer operation goes on
        return original(self, *args, **kwargs)

    monkeypatch.setattr(owner, name, with_a_caught_nested_interruption)
    new = _new_sources()
    try:
        if outer == "bind":
            job.bind(sources=new)
        elif outer == "setter":
            slot = job.nodes["other"]
            assert isinstance(slot, SourceJobNode)
            slot.bound_source = new["other"]
        else:
            job.compile()
    except RuntimeError as refusal:
        # The compile attaches the job's databases to its nodes after the nested
        # interruption, through their public ``attach_databases``.
        assert outer == "compile"
        assert re.fullmatch(refused("change a node of", NESTED), str(refusal))
    monkeypatch.undo()
    assert nested_calls
    refuses_every_operation(job, NESTED)
