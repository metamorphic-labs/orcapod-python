"""Every public member of a marked job and of its nodes refuses (ITL-2210).

Review of 4c3ab8f (#756): each round found another public entry point of a job
node that a marked job still served (``execute``, ``attach_databases`` of a
side-effect node, ``get_all_records``, ``set_ephemeral_database``). Every public
method and property setter of each job node class and of ``PipelineJob`` now
calls the job's check as its first statement (in an ``async def`` or a
generator, the first statement of its body), except a short list of inspection
members that read no data and change nothing. The tests below enumerate the
members from the classes and call each on a marked job, so a public member added
later without the check fails them.

The same review found three gaps in the mark itself, also tested here: a slot a
stopped compile released read freely, another thread shared the exemption of the
operation in progress, and an outer operation still used the nodes (or cleared
the mark) after a nested block was interrupted. The review of cbb61d4 found that
wrapping the members automatically changed what they are (coroutine and
generator functions, method resolution, error timing) and missed a coroutine
created before the mark; those findings are tested at the end.
"""

from __future__ import annotations

import asyncio
import functools
import gc
import inspect
import re
import sys
import threading
import weakref
from abc import ABC
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path
from types import FrameType
from typing import Any

import pytest
from typing_extensions import override

import orcapod.pipeline.loaded_side_effects  # noqa: F401  # registers LoadedSideEffectJobNode for the class walk
from orcapod import PipelineJob, function_pod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.marked_job_refusal import (
    JOB_NODE_INSPECTION,
    RefusesWhenJobMarked,
)
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.core.nodes.staleness import RunHoldingNode
from orcapod.core.operators import SelectDataColumns
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import RowFailuresWarning, UnboundSourceError
from orcapod.pipeline.job import PIPELINE_JOB_INSPECTION
from orcapod.side_effects import SideEffectJobNode, SideEffectPod, tap_pod
from orcapod.sources import CSVSource, PollingSource
from tests.test_pipeline.interrupted_jobs import marked, refused
from tests.test_pipeline.test_interruption_marks_first import (
    EXTENSION_LINES,
    MARK,
    _compiled_job,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _new_sources,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _slot_source,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _stopped,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _stopping_at_line,  # pyright: ignore[reportPrivateUsage]  # shared fixture
)
from tests.test_pipeline.test_recompile_keeps_attached_nodes import (
    BIND,
    CALLS,
    COMPILING,
    counted_total,
)

READ = "read a node of"
CHANGE = "change a node of"
DELIVERED: list[int] = []
# A refusal of any action, naming the interrupted bind.
ANY_REFUSAL_OF_THE_BIND = (
    f"^Cannot .+ job .*: it was interrupted while {re.escape(BIND)},"
)


# Seconds another thread may take to be refused while a bind is paused.
_WORKER_WAIT = 10.0


@pytest.fixture(autouse=True)
def _reset_calls() -> None:
    """Start every test with no recorded function calls or deliveries."""
    CALLS.clear()
    DELIVERED.clear()


def _deliver(x: int, y: int, ctx: Any) -> None:
    """A side effect: record the sum."""
    DELIVERED.append(x + y)


def _tap() -> SideEffectPod:
    """A tap pod delivering ``_deliver``."""
    tap = tap_pod(_deliver)
    assert isinstance(tap, SideEffectPod)
    return tap


def _interrupt_a_bind(job: PipelineJob) -> None:
    """Stop a database bind of ``job`` inside its mark, as a ``KeyboardInterrupt``."""
    with _stopping_at_line({("job.py", "_attach_database_views")}, 1):
        with pytest.raises(KeyboardInterrupt):
            job.bind(database=InMemoryArrowDatabase())
    assert marked(job)


def _job_of_every_kind(database: InMemoryArrowDatabase) -> PipelineJob:
    """A compiled job with a slot, a function, an operator and a side-effect node."""
    job = PipelineJob("every_kind", database, auto_compile=False)
    with job:
        source = _slot_source("input", [1, 2, 3])
        total = counted_total.pod(source, label="total")
        SelectDataColumns(["total"])(total, label="selected")
        _tap().process(source, label="tap")
    job.compile()
    return job


def _public_members(cls: type) -> Iterator[tuple[str, Any]]:
    """Every public method and property of ``cls``, inherited ones included."""
    for name in sorted(dir(cls)):
        if name.startswith("_"):
            continue
        member = inspect.getattr_static(cls, name)
        if isinstance(member, (type, classmethod, staticmethod)):
            continue  # a class held as data, or a member that uses no instance
        if isinstance(member, property) or callable(member):
            yield name, member
        elif hasattr(type(member), "__get__"):
            yield name, member  # a descriptor of another kind: must be classified


def _job_node_classes() -> list[type]:
    """Every library job node class, found from ``RefusesWhenJobMarked``."""
    found: list[type] = []
    pending = list(RefusesWhenJobMarked.__subclasses__())
    while pending:
        cls = pending.pop()
        # ``RunHoldingNode`` is the mixin of the run-holding node classes, not one.
        if cls.__module__.startswith("orcapod.") and cls is not RunHoldingNode:
            found.append(cls)
        pending.extend(cls.__subclasses__())
    return found


# What a refused job node member's message names: these run or execute the node,
# these change it, and every other one reads it.
_RUNS = {
    "async_execute",
    "async_execute_batches",
    "execute",
    "execute_data",
    "execute_restricted_to_keys",
    "run",
}
_CHANGES = {
    "add_pipeline_record",
    "attach_databases",
    "clear_cache",
    "set_ephemeral_database",
}


def _node_action(name: str) -> str:
    """The action a refused job node method names."""
    return "run" if name in _RUNS else CHANGE if name in _CHANGES else READ


def _setter_action(name: str) -> str:
    """The action a refused job node property setter names."""
    return "change a slot binding of" if name == "bound_source" else CHANGE


async def _first(rows: Any) -> Any:
    """The first item of an async iterator."""
    return await anext(rows)


def _started(result: Any) -> Any:
    """Start the work ``result`` stands for: await it, or take its first item."""
    if inspect.iscoroutine(result):
        return asyncio.run(result)
    if inspect.isasyncgen(result):
        return asyncio.run(_first(result))
    if inspect.isgenerator(result):
        return next(result)
    return result


def _called(method: Any) -> Any:
    """Call ``method`` with ``None`` for each required argument and start it.

    The check is a member's first statement, so it refuses before an argument
    is read.
    """
    args: list[None] = []
    kwargs: dict[str, None] = {}
    for parameter in inspect.signature(method).parameters.values():
        if parameter.default is not inspect.Parameter.empty or parameter.kind in (
            inspect.Parameter.VAR_POSITIONAL,
            inspect.Parameter.VAR_KEYWORD,
        ):
            continue
        if parameter.kind is inspect.Parameter.KEYWORD_ONLY:
            kwargs[parameter.name] = None
        else:
            args.append(None)
    return _started(method(*args, **kwargs))


def _loaded_job_of_every_kind(tmp_path: Path) -> PipelineJob:
    """``_job_of_every_kind`` saved and loaded: its side-effect node is a loaded one."""
    path = tmp_path / "every_kind.json"
    _job_of_every_kind(InMemoryArrowDatabase()).save(path)
    return PipelineJob.load(path, InMemoryArrowDatabase())


# ----------------------------------------------------------------------------
# The classification, enumerated from the classes
# ----------------------------------------------------------------------------


def test_the_inspection_lists_are_the_decided_ones() -> None:
    """The members a marked job still answers are exactly these (ITL-2210).

    Changing either list is a decision: each member must read no data and
    change nothing.
    """
    assert JOB_NODE_INSPECTION == {
        "arrow_schema",
        "computed_label",
        "content_hash",
        "declared_data_tags",
        "held_row_count",
        "holds_current_run",
        "identity_structure",
        "keys",
        "name_chain",
        "node_hash",
        "output_schema",
        "pipeline_hash",
        "pipeline_identity_structure",
        "saved_type_texts",
        "source_chain",
        "updated_since",
    }
    assert PIPELINE_JOB_INSPECTION == {
        "diagram",
        "is_active",
        "is_complete",
        "is_runnable",
        # A constant answer added by #745 (ITL-2184): no I/O, no change.
        "records_pipeline_steps",
        "reset",
        "set_active",
    }


def test_every_public_member_of_every_job_node_class_refuses_on_a_marked_job(
    tmp_path: Path,
) -> None:
    """Each library job node class, found from its base, refuses every member.

    Every public method outside the inspection list is called (with ``None``
    for each required argument, then awaited or advanced), and every property
    setter assigned, on a node of each class in a marked job: each refuses,
    naming the interrupted bind, before it reads its arguments. A public member
    added without the check fails here. Nothing is computed, delivered or
    written.
    """
    database = InMemoryArrowDatabase()
    live = _job_of_every_kind(database)
    loaded = _loaded_job_of_every_kind(tmp_path)
    nodes: dict[type, tuple[PipelineJob, Any]] = {}
    for job in (live, loaded):
        for node in job.nodes.values():
            nodes.setdefault(type(node), (job, node))
    classes = _job_node_classes()
    assert {cls.__name__ for cls in classes} >= {
        "SourceJobNode",
        "FunctionJobNode",
        "OperatorJobNode",
        "SideEffectJobNode",
        "LoadedSideEffectJobNode",
    }
    assert set(classes) <= set(nodes), "a job node class has no node to call"
    _interrupt_a_bind(live)
    _interrupt_a_bind(loaded)
    tables = database.list_table_paths()
    checked = 0
    for cls in classes:
        job, node = nodes[cls]
        for name, member in _public_members(cls):
            if name in JOB_NODE_INSPECTION:
                continue
            where = f"{cls.__name__}.{name}"
            if isinstance(member, property):
                if member.fset is None:
                    continue
                with pytest.raises(
                    RuntimeError, match=refused(_setter_action(name), BIND)
                ):
                    setattr(node, name, None)
            else:
                assert inspect.isfunction(member), where
                with pytest.raises(
                    RuntimeError, match=refused(_node_action(name), BIND)
                ):
                    _called(getattr(node, name))
            checked += 1
            assert marked(job), where
    assert checked > 150
    assert CALLS == []
    assert DELIVERED == []
    assert database.list_table_paths() == tables


def test_every_public_method_of_a_marked_job_refuses() -> None:
    """Each public method of a marked job outside the inspection list refuses."""
    job = _job_of_every_kind(InMemoryArrowDatabase())
    _interrupt_a_bind(job)
    checked = 0
    for name, member in _public_members(PipelineJob):
        if name in PIPELINE_JOB_INSPECTION or isinstance(member, property):
            assert not isinstance(member, property) or member.fset is None, name
            continue
        assert inspect.isfunction(member), name
        with pytest.raises(RuntimeError, match=ANY_REFUSAL_OF_THE_BIND):
            _called(getattr(job, name))
        checked += 1
    # apply_node_config left with #745 (ITL-2184); set_ephemeral_database counts.
    assert checked >= 13
    assert marked(job)


# ----------------------------------------------------------------------------
# Finding 1: direct execution and attachment
# ----------------------------------------------------------------------------


def test_a_marked_jobs_function_node_executes_nothing() -> None:
    """``execute`` on a marked job's function node refuses; nothing computed.

    Review of 4c3ab8f, finding 1: it computed ``[15, 27, 39]`` from an
    independent source and wrote two tables to the job's original database.
    """
    database = InMemoryArrowDatabase()
    job = PipelineJob("standalone_execution", database, auto_compile=False)
    with job:
        counted_total.pod(_slot_source("input", [1, 2, 3]), label="total")
    job.compile()
    _interrupt_a_bind(job)
    with pytest.raises(RuntimeError, match=refused("run", BIND)):
        job.nodes["total"].execute(_slot_source("external", [11, 22, 33]))
    assert CALLS == []
    assert database.list_table_paths() == []


def test_a_marked_jobs_side_effect_node_attaches_and_delivers_nothing() -> None:
    """A side-effect node of a marked job refuses a new database and execution.

    Review of 4c3ab8f, finding 1: ``attach_databases`` took a new log database,
    and ``execute`` over an independent source delivered three effects and
    wrote an invocation log table to it.
    """
    job = PipelineJob("sink", InMemoryArrowDatabase(), auto_compile=False)
    source = _slot_source("input", [1, 2, 3])
    with job:
        _tap().process(source, label="tap")
    job.compile()
    _interrupt_a_bind(job)
    target = InMemoryArrowDatabase()
    sink = job.nodes["tap"]
    with pytest.raises(RuntimeError, match=refused(CHANGE, BIND)):
        sink.attach_databases(target)
    with pytest.raises(RuntimeError, match=refused("run", BIND)):
        sink.execute(source)
    with pytest.raises(RuntimeError, match=refused("run", BIND)):
        sink.run()
    assert DELIVERED == []
    assert target.list_table_paths() == []


def test_the_same_nodes_of_a_usable_job_execute_and_attach() -> None:
    """Without an interruption, the same calls compute, deliver and attach."""
    job = PipelineJob("usable", InMemoryArrowDatabase(), auto_compile=False)
    source = _slot_source("input", [1, 2, 3])
    with job:
        counted_total.pod(source, label="total")
        _tap().process(source, label="tap")
    job.compile()
    out = job.nodes["total"].execute(_slot_source("external", [11, 22, 33]))
    assert sorted(out.as_table().column("total").to_pylist()) == [15, 27, 39]
    target = InMemoryArrowDatabase()
    job.nodes["tap"].attach_databases(target)
    job.nodes["tap"].execute(source)
    assert sorted(DELIVERED) == [5, 7, 9]


# ----------------------------------------------------------------------------
# Findings 4 and 5: stored records and the per-node ephemeral database
# ----------------------------------------------------------------------------


def _stored_producer(database: InMemoryArrowDatabase) -> PipelineJob:
    """A job that computed and stored three totals."""
    job = PipelineJob("producer", database, auto_compile=False)
    with job:
        counted_total.pod(_slot_source("input", [1, 2, 3]), label="total")
    job.compile()
    job.run()
    return job


def test_a_marked_jobs_stored_records_are_not_read() -> None:
    """``get_all_records`` refuses on a marked job (review of 4c3ab8f, finding 4).

    It returned ``None`` from the half-installed database while the original
    database still held the results.
    """
    job = _stored_producer(InMemoryArrowDatabase())
    node = job.nodes["total"]
    assert isinstance(node, FunctionJobNode)
    assert node.get_all_records() is not None
    _interrupt_a_bind(job)
    with pytest.raises(RuntimeError, match=refused(READ, BIND)):
        node.get_all_records()


def test_a_marked_jobs_function_node_keeps_its_ephemeral_database() -> None:
    """``set_ephemeral_database`` refuses on a marked job (finding 5)."""
    job = _stored_producer(InMemoryArrowDatabase())
    node = job.nodes["total"]
    assert isinstance(node, FunctionJobNode)
    before = node.ephemeral_result_database
    _interrupt_a_bind(job)
    with pytest.raises(RuntimeError, match=refused(CHANGE, BIND)):
        node.set_ephemeral_database(InMemoryArrowDatabase())
    assert node.ephemeral_result_database is before


def test_a_marked_jobs_ephemeral_setters_refuse_and_change_nothing() -> None:
    """Both ephemeral setters of #745 (ITL-2184) refuse on a marked job.

    Merge of main after #745: the job's ``set_ephemeral_database`` and a function
    node's own drop the node's held run and in-memory results and move its
    modified time. On a marked job each refuses first, with ``None`` as with a
    database, so the held run, the results, the modified time and both
    databases stay as they were.
    """
    job = PipelineJob("ephemeral", InMemoryArrowDatabase(), auto_compile=False)
    with job:
        counted_total.pod(
            _slot_source("input", [1, 2, 3]), label="total", ephemeral=True
        )
    job.compile()
    job.run()
    node = job.nodes["total"]
    assert isinstance(node, FunctionJobNode)
    job_database = job.ephemeral_database
    node_database = node.ephemeral_result_database
    assert node_database is not None and node_database is job_database
    held = node.held_row_count()
    results = dict(node._cached_output_datas)  # pyright: ignore[reportPrivateUsage]  # what the switch would drop
    modified = node.last_modified
    tables = node_database.list_table_paths()
    assert node.holds_current_run() and held == 3 and results and modified
    _interrupt_a_bind(job)
    for database in (InMemoryArrowDatabase(), None):
        with pytest.raises(
            RuntimeError, match=refused("change the ephemeral database of", BIND)
        ):
            job.set_ephemeral_database(database)
        with pytest.raises(RuntimeError, match=refused(CHANGE, BIND)):
            node.set_ephemeral_database(database)
    assert job.ephemeral_database is job_database
    assert node.ephemeral_result_database is node_database
    assert node.holds_current_run()
    assert node.held_row_count() == held
    assert node._cached_output_datas == results  # pyright: ignore[reportPrivateUsage]  # nothing dropped
    assert node.last_modified == modified
    assert node_database.list_table_paths() == tables
    assert marked(job)


# ----------------------------------------------------------------------------
# Finding 2: slots a stopped compile released
# ----------------------------------------------------------------------------

RELEASE_LINES = EXTENSION_LINES | {
    ("job.py", "_release_slots"),
    ("source_node.py", "_retire_from"),
    ("source_node.py", "_set_binding_owner"),
}


def _saved_two_slots(folder: Path) -> Path:
    """Save a job with two operators, each over its own CSV source."""
    job = PipelineJob("two_slots", InMemoryArrowDatabase(), auto_compile=False)
    with job:
        for i in range(2):
            csv = folder / f"{i}.csv"
            csv.write_text(f"id,x,y\n1,{i + 5},8\n")
            source = CSVSource(
                csv, source_id=f"input_{i}", tag_columns=["id"], tag_only_columns=True
            )
            SelectDataColumns(["x", "y"])(source, label=f"select_{i}")
    job.compile()
    path = folder / "job.json"
    job.save(path)
    return path


def _extend_two_slots(job: PipelineJob) -> None:
    """Record a step over the first operator; the block's exit compiles it."""
    with job:
        SelectDataColumns("x")(job.nodes["select_0"], label="extra")


def test_every_slot_a_stopped_compile_replaced_refuses_at_every_stop(
    tmp_path: Path,
) -> None:
    """At every stop of a loaded extension, both old slots refuse until it completes.

    Review of 4c3ab8f, finding 2: the compile released the replaced slots one by
    one, so a stop between them left the first ownerless (``run()`` returned
    ``[5]``) on a marked job. A released slot keeps the job's refusals while the
    mark of the compile that released it stands; one released by a completed
    compile runs as before.
    """
    path = _saved_two_slots(tmp_path)
    line = 0
    marked_stops = 0
    while True:
        line += 1
        job = PipelineJob.load(path, InMemoryArrowDatabase())
        old_slots = [job.nodes[f"input_{i}"] for i in range(2)]
        if not _stopped(
            lambda job=job: _extend_two_slots(job), RELEASE_LINES, line, COMPILING
        ):
            break
        if not marked(job):
            continue
        marked_stops += 1
        for slot in old_slots:
            assert isinstance(slot, SourceJobNode)
            with pytest.raises(RuntimeError, match=refused("run", COMPILING)):
                slot.run()
            with pytest.raises(RuntimeError, match=refused(READ, COMPILING)):
                slot.as_table()
    assert marked_stops > 20

    job = PipelineJob.load(path, InMemoryArrowDatabase())
    old_slots = [job.nodes[f"input_{i}"] for i in range(2)]
    _extend_two_slots(job)
    for i, slot in enumerate(old_slots):
        assert job.nodes[f"input_{i}"] is not slot  # the extension replaced it
        assert slot.run().as_table().column("x").to_pylist() == [i + 5]


def test_a_slot_released_by_a_completed_compile_ignores_a_later_mark(
    tmp_path: Path,
) -> None:
    """A slot released by a completed compile does not follow the job's next mark."""
    path = _saved_two_slots(tmp_path)
    job = PipelineJob.load(path, InMemoryArrowDatabase())
    old_slot = job.nodes["input_0"]
    _extend_two_slots(job)
    _interrupt_a_bind(job)
    assert old_slot.run().as_table().column("x").to_pylist() == [5]


# ----------------------------------------------------------------------------
# Finding 3: the exemption of an operation in progress is its own thread's
# ----------------------------------------------------------------------------


def test_another_thread_is_refused_while_an_operation_is_in_progress() -> None:
    """While a bind is paused inside its mark, another thread's uses refuse.

    Review of 4c3ab8f, finding 3: a second thread computed ``[104, 205, 306]``
    from a prebuilt stream over the slot and changed a function's settings
    (then ``node_config``, now its ephemeral database, ITL-2184) while the bind
    was in progress. The bind's own thread still
    reads the slot it changes.
    """
    job = _compiled_job(InMemoryArrowDatabase())
    replacement = _new_sources()["input"]
    slot = job.nodes["input"]
    assert isinstance(slot, SourceJobNode)
    prebuilt = counted_total.pod(slot)
    node = job.nodes["total"]
    assert isinstance(node, FunctionJobNode)
    ephemeral = node.ephemeral_result_database
    outcomes: dict[str, str] = {}
    same_thread: list[int] = []
    stuck: list[threading.Thread] = []

    def other_thread() -> None:
        """Try a read and a setting change from this thread, recording each outcome."""
        for what, use in (
            ("read", lambda: prebuilt.as_table()),
            (
                "setting",
                lambda: node.set_ephemeral_database(InMemoryArrowDatabase()),
            ),
        ):
            try:
                use()
            except RuntimeError as refusal:
                outcomes[what] = str(refusal)
            else:
                outcomes[what] = "accepted"

    def trace(frame: FrameType, event: str, arg: Any) -> Any:
        """At the bind's first line with the slot rebound, read, run ``other_thread``, then stop."""
        if frame.f_code.co_name != "_apply_source_bindings":
            return None
        if event == "line" and slot.bound_source is replacement and not same_thread:
            same_thread.append(slot.as_table().num_rows)
            worker = threading.Thread(target=other_thread, daemon=True)
            worker.start()
            worker.join(timeout=_WORKER_WAIT)
            if worker.is_alive():
                # Unwind the bind, so it releases what the worker waits for.
                stuck.append(worker)
            raise KeyboardInterrupt
        return trace

    previous = sys.gettrace()
    sys.settrace(trace)
    try:
        with pytest.raises(KeyboardInterrupt):
            job.bind(sources={"input": replacement})
    finally:
        sys.settrace(previous)
    for worker in stuck:
        worker.join(timeout=_WORKER_WAIT)
    assert not stuck, "the other thread did not end while the bind was paused"
    assert same_thread == [3]
    assert re.fullmatch(refused(READ, BIND), outcomes["read"]), outcomes
    assert re.fullmatch(refused(CHANGE, BIND), outcomes["setting"]), outcomes
    assert node.ephemeral_result_database is ephemeral
    assert CALLS == []
    assert marked(job)


# ----------------------------------------------------------------------------
# Finding 6: nested interruptions
# ----------------------------------------------------------------------------


def test_a_read_inside_an_outer_operation_refuses_after_a_nested_interruption() -> None:
    """Once a nested block was interrupted, the outer operation reads no node.

    Review of 4c3ab8f, finding 6: the slot returned three rows inside the outer
    block, although the inner failure had made the mark final.
    """
    job = _compiled_job(InMemoryArrowDatabase())
    slot = job.nodes["input"]
    with job._mark_interrupted("outer"):  # pyright: ignore[reportPrivateUsage]  # the helper under test
        assert slot.as_table().num_rows == 3  # an operation in progress
        try:
            with job._mark_interrupted("inner"):  # pyright: ignore[reportPrivateUsage]
                raise ValueError
        except ValueError:
            pass
        with pytest.raises(RuntimeError, match=refused(READ, "inner")):
            slot.as_table()
    assert marked(job)
    with pytest.raises(RuntimeError, match=refused(READ, "inner")):
        slot.as_table()


def _first_handler_line() -> int:
    """The line of the first statement in ``_marked_block``'s exception handler."""
    source, start = inspect.getsourcelines(PipelineJob._marked_block.__wrapped__)  # pyright: ignore[reportPrivateUsage, reportFunctionMemberAccess]  # the helper under test
    for offset, text in enumerate(source):
        if text.strip() == "except BaseException:":
            return start + offset + 1
    raise AssertionError("no handler in _marked_block")


def test_an_exception_in_the_inner_handler_does_not_let_the_outer_clear_the_mark() -> (
    None
):
    """A second exception at the inner handler's first line keeps the job marked.

    Review of 4c3ab8f, finding 6: a trace-injected exception before the inner
    handler finalized the mark let the outer operation, catching it, complete
    and clear the mark. A block is now uncounted only after its body completed,
    so no handler decides the finality.
    """
    job = _compiled_job(InMemoryArrowDatabase())
    handler = _first_handler_line()
    mark_file, mark_function = MARK

    def trace(frame: FrameType, event: str, arg: Any) -> Any:
        """Raise ``KeyboardInterrupt`` in the inner mark's exception handler."""
        code = frame.f_code
        if (Path(code.co_filename).name, code.co_name) != (mark_file, mark_function):
            return None
        if (
            event == "line"
            and frame.f_locals.get("operation") == "inner"
            and frame.f_lineno == handler
        ):
            raise KeyboardInterrupt
        return trace

    with job._mark_interrupted("outer"):  # pyright: ignore[reportPrivateUsage]
        previous = sys.gettrace()
        sys.settrace(trace)
        try:
            with pytest.raises(KeyboardInterrupt):
                with job._mark_interrupted("inner"):  # pyright: ignore[reportPrivateUsage]
                    raise ValueError
        finally:
            sys.settrace(previous)
    assert marked(job)
    # The inner handler was skipped, so the refusal names the outer operation.
    with pytest.raises(RuntimeError, match=refused("compile", "outer")):
        job.compile()


# ----------------------------------------------------------------------------
# Finding 7: a marked, unbound slot
# ----------------------------------------------------------------------------


def test_a_marked_unbound_slot_names_the_interruption() -> None:
    """An unbound slot of a marked job refuses for the mark, not for the binding.

    Review of 4c3ab8f, finding 7: it raised ``UnboundSourceError`` telling the
    caller to bind it, which the marked job refuses.
    """
    job = _compiled_job(InMemoryArrowDatabase())
    slot = job.nodes["input"]
    assert isinstance(slot, SourceJobNode)
    slot.bound_source = None
    _interrupt_a_bind(job)
    with pytest.raises(RuntimeError, match=refused(READ, BIND)):
        slot.as_table()
    with pytest.raises(RuntimeError, match=refused(READ, BIND)):
        asyncio.run(_first_row(slot))


async def _first_row(stream: Any) -> Any:
    """The first row ``stream`` yields on the async path."""
    async for row in stream.async_iter_data():
        return row
    return None


# ----------------------------------------------------------------------------
# Review of cbb61d4: the check is each member's own first statement
# ----------------------------------------------------------------------------


def test_a_side_effect_coroutine_created_before_the_mark_refuses_when_awaited() -> None:
    """A tap's ``async_execute`` coroutine made before the mark delivers nothing.

    Review of cbb61d4, finding 1: the wrapper checked when it returned the
    coroutine, so one created before an interrupted bind delivered ``[5, 7, 9]``,
    sent three rows and created an invocation log table when awaited. The check
    is the first statement of the coroutine's body, so it runs when awaited.
    """
    from orcapod.channels import Channel

    database = InMemoryArrowDatabase()
    job = PipelineJob("pending_tap", database, auto_compile=False)
    source = _slot_source("input", [1, 2, 3])
    with job:
        _tap().process(source, label="tap")
    job.compile()
    sink = job.nodes["tap"]
    inputs: Channel[Any] = Channel(buffer_size=16)
    outputs: Channel[Any] = Channel(buffer_size=16)
    pending = sink.async_execute([inputs.reader], outputs.writer)
    _interrupt_a_bind(job)
    tables = database.list_table_paths()

    async def deliver() -> list[Any]:
        """Send the rows of a fresh source into the input, then close it."""
        for row in _slot_source("independent", [1, 2, 3]).iter_data():
            await inputs.writer.send(row)
        await inputs.writer.close()
        with pytest.raises(RuntimeError, match=refused("run", BIND)):
            await pending
        await outputs.writer.close()
        return await outputs.reader.collect()

    assert asyncio.run(deliver()) == []
    assert DELIVERED == []
    assert database.list_table_paths() == tables


def test_coroutine_and_generator_members_keep_what_they_are() -> None:
    """``async def`` and generator members are still recognized as such.

    Review of cbb61d4, finding 2: the sync wrappers made
    ``inspect.iscoroutinefunction(job.run_async)`` false on Python 3.11 (no
    ``inspect.markcoroutinefunction``), and generator and async generator
    members plain functions on every version. The members are their own
    functions again.
    """
    job = _job_of_every_kind(InMemoryArrowDatabase())
    assert inspect.iscoroutinefunction(job.run_async)
    assert inspect.iscoroutinefunction(PipelineJob.run_async)
    for cls in (FunctionJobNode, OperatorJobNode, SideEffectJobNode, SourceJobNode):
        assert inspect.iscoroutinefunction(cls.async_execute), cls
    assert inspect.isgeneratorfunction(FunctionJobNode.iter_data)
    assert inspect.isgeneratorfunction(SideEffectJobNode.iter_data)
    assert inspect.isasyncgenfunction(SourceJobNode.async_iter_data)
    assert inspect.isasyncgenfunction(FunctionJobNode.async_iter_data)


def test_a_member_interposed_by_multiple_inheritance_is_the_one_called() -> None:
    """A job node subclass resolves an inherited member by its own MRO.

    Review of cbb61d4, finding 3: a wrapper copied onto ``SourceJobNode`` looked
    the member up in ``SourceJobNode``'s MRO, so ``Combined(SourceJobNode,
    Interposed)`` called ``SourceNodeBase.validate`` instead of
    ``Interposed.validate``.
    """
    from orcapod.core.nodes.source_node import SourceNodeBase

    seen: list[str] = []

    class Interposed(SourceNodeBase, ABC):
        @override
        def validate(self, source: Any) -> None:
            """Record that this interposed override, not the job node's, was called."""
            seen.append("interposed")

    class Combined(SourceJobNode, Interposed):  # pyright: ignore[reportIncompatibleMethodOverride, reportUnsafeMultipleInheritance]  # the arrangement under test
        pass

    source = _slot_source("input", [1, 2, 3])
    Combined.from_stream(source).validate(source)
    assert seen == ["interposed"]


def test_a_subclass_override_that_calls_its_base_refuses_with_it() -> None:
    """An override made with ``functools.wraps`` reaches the base's check.

    Review of cbb61d4, finding 4: the wrapper's marker, copied by
    ``functools.wraps``, made an override look already checked and skip the
    check. There is no marker now: an override that calls its base refuses
    there. A user subclass adding its own public methods calls the check in
    them itself (``RefusesWhenJobMarked``).
    """

    class WrappedRun(FunctionJobNode):
        @functools.wraps(FunctionJobNode.run)
        def run(self, *, load_only: bool = False) -> Any:  # pyright: ignore[reportIncompatibleMethodOverride]  # the wrapped override under test
            """Call the base ``run``, whose check refuses on a marked job."""
            return super().run(load_only=load_only)

    job = PipelineJob("wrapped", InMemoryArrowDatabase(), auto_compile=False)
    with job:
        counted_total.pod(_slot_source("input", [1, 2, 3]), label="total")
    job.compile()
    node = job.nodes["total"]
    node.__class__ = WrappedRun  # the job's own node, with the user's override
    _interrupt_a_bind(job)
    with pytest.raises(RuntimeError, match=refused("run", BIND)):
        node.run()
    assert CALLS == []


def test_a_subclass_may_add_a_cached_property_or_a_partial_method() -> None:
    """Defining a job node subclass runs no check of its members.

    Review of cbb61d4, finding 6: a public ``cached_property`` or
    ``partialmethod`` of a user subclass raised ``TypeError`` when the class was
    defined.
    """

    class WithExtras(FunctionJobNode):
        @functools.cached_property
        def extra(self) -> int:
            """A public cached property of a user subclass."""
            return 3

        def _scaled(self, factor: int) -> int:
            """Return ``factor``, the body of the partial method ``doubled``."""
            return factor

        doubled = functools.partialmethod(_scaled, 2)

    assert isinstance(WithExtras.__dict__["extra"], functools.cached_property)


def _cleanup_lines() -> list[int]:
    """The lines ``_marked_block`` runs after its body completed."""
    source, start = inspect.getsourcelines(PipelineJob._marked_block.__wrapped__)  # pyright: ignore[reportPrivateUsage, reportFunctionMemberAccess]  # the helper under test
    after = max(i for i, text in enumerate(source) if text.strip() == "raise")
    return [
        start + i
        for i, text in enumerate(source)
        if i > after and text.strip() and not text.strip().startswith(("#", "else:"))
    ]


def _stopping_block_cleanup(operation: str, line: int) -> Any:
    """A trace raising ``KeyboardInterrupt`` at ``line`` of ``operation``'s block."""
    mark_file, mark_function = MARK
    stops: list[int] = []

    def trace(frame: FrameType, event: str, arg: Any) -> Any:
        """Raise ``KeyboardInterrupt`` once, at ``line`` of the mark of ``operation``."""
        code = frame.f_code
        if (Path(code.co_filename).name, code.co_name) != (mark_file, mark_function):
            return None
        if (
            event == "line"
            and frame.f_locals.get("operation") == operation
            and frame.f_lineno == line
            and not stops
        ):
            stops.append(line)
            raise KeyboardInterrupt
        return trace

    return trace, stops


def test_a_stop_at_any_cleanup_line_of_an_inner_block_keeps_the_mark() -> None:
    """An inner block stopped in its cleanup leaves the job marked for good.

    Review of cbb61d4, finding 5: a stop after the inner block's decrement, caught
    by the outer operation, let the outer completion clear the mark. The count of
    a block is now dropped by its last statement, so a stop at any cleanup line
    leaves it counted.
    """
    stopped = 0
    for line in _cleanup_lines():
        job = _compiled_job(InMemoryArrowDatabase())
        slot = job.nodes["input"]
        trace, stops = _stopping_block_cleanup("inner", line)
        with job._mark_interrupted("outer"):  # pyright: ignore[reportPrivateUsage]  # the helper under test
            previous = sys.gettrace()
            sys.settrace(trace)
            try:
                with job._mark_interrupted("inner"):  # pyright: ignore[reportPrivateUsage]
                    pass
            except KeyboardInterrupt:
                pass
            finally:
                sys.settrace(previous)
        if not stops:
            continue  # a line of the outermost block's cleanup only
        stopped += 1
        assert marked(job), line
        with pytest.raises(RuntimeError, match=refused(READ)):
            slot.as_table()
    assert stopped >= 2


def test_a_stop_at_any_cleanup_line_of_the_outermost_block_keeps_the_mark() -> None:
    """The outermost block clears the mark by its last statement only."""
    stopped = 0
    for line in _cleanup_lines():
        job = _compiled_job(InMemoryArrowDatabase())
        trace, stops = _stopping_block_cleanup("only", line)
        previous = sys.gettrace()
        sys.settrace(trace)
        try:
            with job._mark_interrupted("only"):  # pyright: ignore[reportPrivateUsage]  # the helper under test
                pass
        except KeyboardInterrupt:
            pass
        finally:
            sys.settrace(previous)
        if not stops:
            continue  # a line of an inner block's cleanup only
        stopped += 1
        assert marked(job), line
    assert stopped >= 2


def test_lazy_members_refuse_when_they_start() -> None:
    """A generator or async generator member refuses when advanced, as before.

    Review of cbb61d4, finding 6: the wrappers made a function node's
    ``iter_data`` and a slot's ``async_iter_data`` raise when called. Their check
    is the first statement of their body, so the call returns the iterator and
    the first advance refuses.
    """
    job = _job_of_every_kind(InMemoryArrowDatabase())
    _interrupt_a_bind(job)
    rows = job.nodes["total"].iter_data()
    with pytest.raises(RuntimeError, match=refused(READ, BIND)):
        next(rows)
    slot_rows = job.nodes["input"].async_iter_data()
    with pytest.raises(RuntimeError, match=refused(READ, BIND)):
        asyncio.run(_first(slot_rows))
    assert CALLS == []


def test_a_slot_iterator_taken_before_the_mark_refuses_its_first_row() -> None:
    """A slot's sync iterator taken before an interruption reads nothing after it.

    Review of cbb61d4, finding 6: its first advance after the mark returned
    ``[1, 2, 3]``. The slot's row generator checks the job when it starts.
    """
    job = _job_of_every_kind(InMemoryArrowDatabase())
    rows = job.nodes["input"].iter_data()
    _interrupt_a_bind(job)
    with pytest.raises(RuntimeError, match=refused(READ, BIND)):
        next(rows)


_frames_taken: list[FrameType] | None = None


def _record_frames_taken(event: str, args: tuple[Any, ...]) -> None:
    """Audit hook: record each frame ``sys._getframe`` returns, while asked to."""
    if event == "sys._getframe" and _frames_taken is not None:
        _frames_taken.append(args[0])


@function_pod(output_keys="total")
def _total_failing_on_two(x: int, y: int) -> int:
    """Add the inputs; fail the row where ``x`` is 2."""
    if x == 2:
        raise ValueError("a failing row")
    return x + y


def _job_with_a_failing_row() -> PipelineJob:
    """A job whose one function node fails one of its three rows.

    A run that fails a row warns at its caller's line, and so takes that frame.
    """
    import pyarrow as pa

    from orcapod.core.sources import ArrowTableSource

    schema = pa.schema(
        [
            pa.field("k", pa.large_string(), nullable=False),
            pa.field("x", pa.int64(), nullable=False),
            pa.field("y", pa.int64(), nullable=False),
        ]
    )
    source = ArrowTableSource(
        pa.table({"k": ["a", "b", "c"], "x": [1, 2, 3], "y": [4, 5, 6]}, schema=schema),
        tag_columns=["k"],
        tag_only_columns=True,
        source_id="input",
    )
    job = PipelineJob("job", InMemoryArrowDatabase())
    with job:
        _total_failing_on_two.pod(source, label="total")
    return job


def test_runs_take_only_their_callers_frame() -> None:
    """A run asks ``sys._getframe`` for its caller's frame only, and once.

    Review of cbb61d4, finding 7: attribution past the guard wrapper took an
    intermediate frame first (``_warn_run_completion``), an extra audit event a
    hook could deny. With no wrapper, each run takes its caller's frame once.
    Review of #756: the test's own ``sys._getframe`` was recorded too, so it
    passed with runs that took no frame. ``here`` is now taken before recording
    starts, each run is recorded on its own, and each run fails a row, so it
    warns at its caller's line and must take exactly that frame.
    """
    global _frames_taken
    job = _job_with_a_failing_row()
    here = sys._getframe()  # pyright: ignore[reportPrivateUsage]  # the caller a run takes
    # An audit hook is permanent; this one records only while the list is set.
    sys.addaudithook(_record_frames_taken)
    node = job.nodes["total"]
    for run in (job.run, node.run):
        _frames_taken = taken = []
        try:
            with pytest.warns(RowFailuresWarning):
                run()
        finally:
            _frames_taken = None
        assert taken == [here], run


def _rows_source(rows: int) -> Any:
    """A source of ``rows`` rows fitting ``counted_total``."""
    from orcapod.core.sources import ArrowTableSource
    import pyarrow as pa

    schema = pa.schema(
        [pa.field(name, pa.int64(), nullable=False) for name in ("trial", "x", "y")]
    )
    table = pa.table(
        {"trial": list(range(rows)), "x": list(range(rows)), "y": [1] * rows},
        schema=schema,
    )
    return ArrowTableSource(
        table, tag_columns=["trial"], tag_only_columns=True, source_id="rows"
    )


@pytest.mark.parametrize("run", ["sync", "async"])
def test_a_run_checks_the_job_once_per_row_beyond_a_fixed_number(
    run: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A run's checks grow by one per row: ``compute_instance_id``'s, and no other.

    Review of cbb61d4 found the per-row check of ``compute_instance_id``; the final
    check of 92d199b showed it must stay (hashing a row can fetch a payload), and
    the cost is accepted. Every other check of a run is made a fixed number of
    times.
    """
    original = PipelineJob._refuse_use_if_interrupted  # pyright: ignore[reportPrivateUsage]  # the check under count
    counts: list[int] = []

    def counted(self: PipelineJob, action: str) -> None:
        """Count this check of the job, then make it."""
        counts[-1] += 1
        original(self, action)

    monkeypatch.setattr(PipelineJob, "_refuse_use_if_interrupted", counted)
    for rows in (3, 30):
        counts.append(0)
        job = PipelineJob(f"rows_{rows}", InMemoryArrowDatabase(), auto_compile=False)
        with job:
            counted_total.pod(_rows_source(rows), label="total")
        job.compile()
        if run == "sync":
            job.run()
        else:
            asyncio.run(job.run_async())
    assert counts[1] - counts[0] == 30 - 3
    assert len(CALLS) == 33


# ----------------------------------------------------------------------------
# CodeRabbit review of cbb61d4: inspection answers; a retired slot outlives its job
# ----------------------------------------------------------------------------


def _inspected(name: str, member: Any, job: PipelineJob) -> Any:
    """Use an inspection member: call it with the arguments it needs, or read it."""
    if not callable(member):
        return member
    if name == "updated_since":
        return member(datetime.now(timezone.utc))
    if name == "is_runnable":
        return member("total")
    if name == "set_active":
        return member(False)  # the job does not stay the active tracker
    try:
        return member()
    except UnboundSourceError:
        # A loaded job's in-memory source is not rebuilt: its slot is unbound, and
        # a slot's content identity is undefined then, marked or not.
        assert job.nodes["input"].bound_source is None
        return None


@pytest.mark.parametrize("ran", [False, True], ids=["never-run", "run"])
def test_every_inspection_member_answers_on_a_marked_job(
    tmp_path: Path, ran: bool
) -> None:
    """Each member of the inspection lists still answers on a marked job.

    CodeRabbit on cbb61d4: ``holds_current_run`` and the other run flags, the
    schemas of a node over a slot and ``PipelineJob.diagram`` reached the live
    binding walk, which refused on a marked job, so the inspection lists were
    not usable; ``diagram()`` asked a node that had run for ``is_stale``. They
    read no data and change nothing, so they answer.
    """
    live = _job_of_every_kind(InMemoryArrowDatabase())
    loaded = _loaded_job_of_every_kind(tmp_path)
    if ran:
        live.run()  # the nodes hold a run, so the run flags and the diagram ask is_stale
        CALLS.clear()
        DELIVERED.clear()
    for job in (live, loaded):
        _interrupt_a_bind(job)
        answered = 0
        for label, node in job.nodes.items():
            for name in sorted(JOB_NODE_INSPECTION):
                if inspect.getattr_static(type(node), name, None) is None:
                    continue
                _inspected(name, getattr(node, name), job)
                answered += 1
            if isinstance(node, RunHoldingNode):
                assert node.is_stale in (True, False), label
        for name in sorted(PIPELINE_JOB_INSPECTION):
            _inspected(name, getattr(job, name), job)
        assert answered > 50
        assert marked(job)
        with pytest.raises(RuntimeError, match=refused(READ, BIND)):
            job.nodes["input"].as_table()
    assert CALLS == []
    assert DELIVERED == []


def _retired(slot: Any) -> bool:
    """Whether ``_retire_from`` has run for ``slot``: retired and ownerless."""
    return (
        slot._retired_from is not None  # pyright: ignore[reportPrivateUsage]  # the retirement under test
        and slot._binding_owner is None  # pyright: ignore[reportPrivateUsage]  # the retirement under test
    )


def test_a_retired_slot_refuses_after_its_marked_job_is_collected(
    tmp_path: Path,
) -> None:
    """A slot a stopped compile released still refuses once the job is gone.

    CodeRabbit on cbb61d4: the slot held only a weak reference to the job, so
    collecting the marked job let the slot read again. It holds the mark of the
    operation that released it, a small object shared with the job, not the job.
    """
    path = _saved_two_slots(tmp_path)
    line = 0
    while True:
        line += 1
        job = PipelineJob.load(path, InMemoryArrowDatabase())
        slot = job.nodes["input_0"]
        if not _stopped(
            lambda job=job: _extend_two_slots(job), RELEASE_LINES, line, COMPILING
        ):
            raise AssertionError("no stop retired the slot under a standing mark")
        if marked(job) and job.nodes.get("input_0") is not slot and _retired(slot):
            break
    job_ref = weakref.ref(job)
    del job
    gc.collect()
    assert job_ref() is None
    assert isinstance(slot, SourceJobNode)
    with pytest.raises(RuntimeError, match=refused("run", COMPILING)):
        slot.run()
    with pytest.raises(RuntimeError, match=refused(READ, COMPILING)):
        slot.as_table()


# ----------------------------------------------------------------------------
# Codex re-check of 05a1305: inspection does no I/O, changes nothing, opens no door
# ----------------------------------------------------------------------------


def test_a_member_reached_while_a_marked_job_is_drawn_still_refuses() -> None:
    """Drawing a marked job lets no other member through (re-check of 05a1305, 1).

    ``diagram()`` used to set a context variable that every job's check obeyed,
    so a source's schema callback could read another marked job's slot and
    stored records and attach a database to the drawn job's own node. The
    diagram reads declared metadata only; every member reached meanwhile refuses
    as anywhere else.
    """
    drawn = _stored_producer(InMemoryArrowDatabase())
    other = _stored_producer(InMemoryArrowDatabase())
    _interrupt_a_bind(drawn)
    _interrupt_a_bind(other)
    source = drawn.nodes["input"].bound_source
    assert source is not None
    total = drawn.nodes["total"]
    foreign = other.nodes["total"]
    assert isinstance(total, FunctionJobNode)
    assert isinstance(foreign, FunctionJobNode)
    before = total.ephemeral_result_database
    replacement = InMemoryArrowDatabase()
    outcomes: list[str] = []
    schema_of = source.output_schema

    def attempt(use: Any) -> None:
        """Call ``use``, recording its refusal text or ``"served"``."""
        try:
            use()
        except RuntimeError as exc:
            outcomes.append(str(exc))
        else:
            outcomes.append("served")

    def schema(*args: Any, **kwargs: Any) -> Any:
        """Try three uses of marked jobs while the diagram reads the schema, then answer it."""
        attempt(lambda: other.nodes["input"].as_table())
        attempt(foreign.get_all_records)
        attempt(lambda: total.set_ephemeral_database(replacement))
        return schema_of(*args, **kwargs)

    with pytest.MonkeyPatch.context() as patched:
        patched.setattr(source, "output_schema", schema)
        drawn.diagram()
    assert outcomes, "the diagram asked the bound source for its schema"
    assert "served" not in outcomes
    assert all(re.match(ANY_REFUSAL_OF_THE_BIND, text) for text in outcomes)
    assert total.ephemeral_result_database is before


def test_a_task_scheduled_while_a_job_is_drawn_does_not_inherit_an_exemption() -> None:
    """A task created from a diagram callback reads no marked job (re-check, 1).

    The context variable was copied into an ``asyncio`` task created while an
    unmarked job was drawn, so the task read a marked job's stored records
    after the diagram returned.
    """
    drawn = _stored_producer(InMemoryArrowDatabase())
    other = _stored_producer(InMemoryArrowDatabase())
    _interrupt_a_bind(other)
    foreign = other.nodes["total"]
    assert isinstance(foreign, FunctionJobNode)
    source = drawn.nodes["input"].bound_source
    assert source is not None
    schema_of = source.output_schema

    async def read() -> Any:
        """Read the marked job's stored records, after the diagram returned."""
        return foreign.get_all_records()

    async def draw() -> list[Any]:
        tasks: list[asyncio.Task[Any]] = []

        def schema(*args: Any, **kwargs: Any) -> Any:
            """Schedule ``read`` as a task while the diagram reads the schema, then answer it."""
            tasks.append(asyncio.ensure_future(read()))
            return schema_of(*args, **kwargs)

        with pytest.MonkeyPatch.context() as patched:
            patched.setattr(source, "output_schema", schema)
            drawn.diagram()
        return await asyncio.gather(*tasks, return_exceptions=True)

    results = asyncio.run(draw())
    assert results
    for result in results:
        assert isinstance(result, RuntimeError)
        assert re.match(ANY_REFUSAL_OF_THE_BIND, str(result))


def test_a_marked_slots_schema_does_not_poll_its_source() -> None:
    """A slot's schema on a marked job never fetches (re-check of 05a1305, 2).

    A polling source not yet polled learns its system columns by fetching; the
    slot's ``output_schema`` and ``keys`` delegated to it on a marked job and
    fetched a batch. Where the schema needs I/O they refuse; the declared
    columns still answer.
    """
    import pyarrow as pa

    from orcapod.sources import PollingSource
    from tests.test_channels.test_polling_source import FakeDynamicSource

    schema = pa.schema(
        [
            pa.field("k", pa.int64(), nullable=False),
            pa.field("x", pa.int64(), nullable=False),
            pa.field("y", pa.int64(), nullable=False),
        ]
    )
    table = pa.Table.from_pylist([{"k": 1, "x": 4, "y": 5}], schema=schema)
    impl = FakeDynamicSource([table], schema_override=schema)
    with pytest.warns(Warning):
        source = PollingSource(
            impl,
            tag_columns="k",
            record_id_columns="k",
            source_id="poll",
            tag_only_columns=True,
        )
    job = PipelineJob("poll_job", InMemoryArrowDatabase())
    with job:
        counted_total.pod(source, label="total")
    assert impl.fetch_cursors == []
    _interrupt_a_bind(job)
    slot = job.nodes["poll"]
    for use in (
        lambda: slot.output_schema(all_info=True),
        lambda: slot.keys(all_info=True),
    ):
        with pytest.raises(RuntimeError, match=refused(READ, BIND)):
            use()
    assert slot.keys()[0] == ("k",)  # the declared columns answer
    assert impl.fetch_cursors == []


def test_a_marked_stale_nodes_held_row_count_changes_nothing() -> None:
    """``held_row_count`` of a stale node on a marked job clears nothing (re-check, 3).

    It prepared the held read, which cleared the node's cached results, its run
    counts and its modified time on a marked job.
    """
    job = _stored_producer(InMemoryArrowDatabase())
    node = job.nodes["total"]
    assert isinstance(node, FunctionJobNode)
    with _stopping_at_line({("job.py", "_attach_database_views")}, 1):
        with pytest.raises(KeyboardInterrupt):
            job.bind(
                database=InMemoryArrowDatabase(),
                sources={"input": _slot_source("input", [4, 5, 6])},
            )
    assert marked(job)
    assert node.is_stale

    def state() -> tuple[int, Any, Any]:
        """The node's cache, run counts and run time, to compare before and after."""
        return (
            len(node._cached_output_datas),  # pyright: ignore[reportPrivateUsage]  # the cache inspected
            node._run_entry_counts,  # pyright: ignore[reportPrivateUsage]  # the run counts inspected
            node.last_modified,
        )

    before = state()
    assert before[0] == 3
    assert node.held_row_count() == 0
    assert state() == before


def test_a_function_node_subclass_computes_the_instance_ids_of_a_run() -> None:
    """A run uses a configured node class's ``compute_instance_id`` (re-check, 4).

    The run paths called a private helper, so an override was used only by
    direct calls, not by sync or async runs.
    """
    calls: list[int] = []

    class CountingNode(FunctionJobNode):
        @override
        def compute_instance_id(self, tag: Any, input_data: Any) -> Any:
            """Record the input ``x`` of each instance id computed, then compute it."""
            calls.append(input_data["x"])
            return super().compute_instance_id(tag, input_data)

    class CountingJob(PipelineJob):
        function_node_class = CountingNode

    for asynchronous in (False, True):
        calls.clear()
        job = CountingJob("counting", InMemoryArrowDatabase(), auto_compile=False)
        with job:
            counted_total.pod(_slot_source("input", [1, 2, 3]), label="total")
        job.compile()
        assert isinstance(job.nodes["total"], CountingNode)
        if asynchronous:
            asyncio.run(job.run_async())
        else:
            job.run()
        assert sorted(calls) == [1, 2, 3], asynchronous


def test_a_shallow_copy_of_a_job_shares_its_mark() -> None:
    """``copy.copy(job)`` aliases the graph, so it shares the mark (re-check, 5).

    The copy holds the same nodes, slots and mark; an interruption of either
    marks both. A shallow copy is no way to recover a marked job: rebuild it.
    """
    import copy

    job = _stored_producer(InMemoryArrowDatabase())
    alias = copy.copy(job)
    _interrupt_a_bind(job)
    assert marked(alias)
    with pytest.raises(RuntimeError, match=refused("run", BIND)):
        alias.run()


_CHECKS = {
    "_refuse_if_interrupted",
    "_refuse_if_job_marked",
    "_refuse_use_if_interrupted",
}


def _first_statement_checks(function: Any) -> bool:
    """Whether ``function``'s first statement after its docstring is the job check."""
    import ast
    import textwrap

    tree = ast.parse(textwrap.dedent(inspect.getsource(function)))
    definition = tree.body[0]
    assert isinstance(definition, (ast.FunctionDef, ast.AsyncFunctionDef))
    body = definition.body
    if (
        body
        and isinstance(body[0], ast.Expr)
        and isinstance(body[0].value, ast.Constant)
        and isinstance(body[0].value.value, str)
    ):
        body = body[1:]
    first = body[0] if body else None
    # A producer may hold the check alone in a ``try`` whose handler closes or fails
    # its output, so no reader waits on a refused run (review of 9769a18).
    if isinstance(first, ast.Try) and len(first.body) == 1 and not first.orelse:
        first = first.body[0]
    return (
        isinstance(first, ast.Expr)
        and isinstance(first.value, ast.Call)
        and isinstance(first.value.func, ast.Attribute)
        and first.value.func.attr in _CHECKS
    )


def test_every_guarded_member_checks_the_job_as_its_first_statement() -> None:
    """The check comes before anything else, local imports included (re-check, 6).

    Four members imported a module before their check. Every public method and
    property setter of the library job node classes and of ``PipelineJob``,
    outside the inspection lists, now starts with the check.
    """
    late: list[str] = []
    targets: list[tuple[type, frozenset[str]]] = [
        (cls, JOB_NODE_INSPECTION) for cls in _job_node_classes()
    ]
    targets.append((PipelineJob, PIPELINE_JOB_INSPECTION))
    for cls, inspection in targets:
        for name, member in _public_members(cls):
            if name in inspection:
                continue
            function = member.fset if isinstance(member, property) else member
            if function is None or not inspect.isfunction(function):
                continue
            if not function.__module__.startswith("orcapod."):
                continue
            if not _first_statement_checks(function):
                late.append(f"{function.__qualname__}")
    assert sorted(set(late)) == []


# ----------------------------------------------------------------------------
# Final check of 92d199b: hashing a row can fetch; an unmarked count still prepares
# ----------------------------------------------------------------------------


def test_a_marked_job_refuses_an_instance_id_before_any_payload_scan(
    tmp_path: Path,
) -> None:
    """``compute_instance_id`` refuses on a marked job before hashing the row.

    Final check of 92d199b, finding 1: it was an inspection member, but hashing
    the input data can fetch a payload: a cold SpiralDB entry reference scans its
    keyed table for the payload. On a marked job the call scanned and returned an
    id; it now refuses first, and no payload is scanned.
    """
    from orcapod.core.datagrams import Data
    from tests.test_core.sources.test_spiraldb_table_source_encoded import (
        _entries,  # pyright: ignore[reportPrivateUsage]  # shared fixture
        _entry_scans,  # pyright: ignore[reportPrivateUsage]  # shared fixture
        _make_tables,  # pyright: ignore[reportPrivateUsage]  # shared fixture
        _source,  # pyright: ignore[reportPrivateUsage]  # shared fixture
        _table,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    )
    from tests.test_databases import fake_spiral_sdk

    with fake_spiral_sdk.install(tmp_path / "spiral"):
        _make_tables()
        reference = _entries(_table(_source()), "vector")[0]
        tag, _ = next(iter(_slot_source("outside", [4, 5, 6]).iter_data()))
        data = Data({"ref": reference})  # pyright: ignore[reportArgumentType]  # an entry reference is a value the data context stores
        job = _stored_producer(InMemoryArrowDatabase())
        _interrupt_a_bind(job)
        fake_spiral_sdk.count_log.clear()
        assert not _entry_scans()
        with pytest.raises(RuntimeError, match=refused(READ, BIND)):
            job.nodes["total"].compute_instance_id(tag, data)  # pyright: ignore[reportAttributeAccessIssue]  # a function node
        assert not _entry_scans()


def test_an_unmarked_stale_nodes_held_row_count_drops_its_stale_run() -> None:
    """On an unmarked job, ``held_row_count`` prepares the held read, as on main.

    Final check of 92d199b, finding 2: the count stopped preparing the read on
    every job, so after an ordinary poll made the node stale the count was zero
    but ``held_instance_ids()`` still gave the three old ids and
    ``last_modified`` kept the obsolete run time. Only a marked job keeps them
    (``test_a_marked_stale_nodes_held_row_count_changes_nothing``).
    """
    from tests.test_pipeline.test_run_checks_sources import (
        _GrowingImpl,  # pyright: ignore[reportPrivateUsage]  # shared fixture
        _polling_job,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    )

    impl = _GrowingImpl()
    job = _polling_job(impl)
    assert job.run().ok
    node = job.nodes["rowwise"]
    assert isinstance(node, FunctionJobNode)
    assert len(node.held_instance_ids()) == 3
    impl.rows.append({"k": 3, "x": 30})
    source = job.sources["growing"]
    assert isinstance(source, PollingSource)
    assert source.check_for_new_data()
    assert node.is_stale
    assert node.last_modified is not None
    assert not marked(job)
    assert node.held_row_count() == 0
    assert len(node.held_instance_ids()) == 0
    assert node.last_modified is None
