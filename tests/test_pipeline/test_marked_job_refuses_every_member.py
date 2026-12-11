"""Every public member of a marked job and of its nodes refuses (ITL-2210).

Review of 4c3ab8f (#756): each round found another public entry point of a job
node that a marked job still served (``execute``, ``attach_databases`` of a
side-effect node, ``get_all_records``, ``set_ephemeral_database``). The check is
now applied to each job node base as a whole (``RefusesWhenJobMarked``) and to
``PipelineJob``: every public method and property setter refuses on a marked
job, except a short list of inspection members that read no data and change
nothing. The tests below enumerate the members from the classes, so a public
member added later is checked without being named here.

The same review found three gaps in the mark itself, also tested here: a slot a
stopped compile released read freely, another thread shared the exemption of the
operation in progress, and an outer operation still used the nodes (or cleared
the mark) after a nested block was interrupted.
"""

from __future__ import annotations

import asyncio
import functools
import inspect
import re
import sys
import threading
from collections.abc import Iterator
from pathlib import Path
from types import FrameType
from typing import Any

import pytest

import orcapod.pipeline.loaded_side_effects  # noqa: F401  # registers LoadedSideEffectJobNode for the class walk
from orcapod import PipelineJob
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.marked_job_refusal import (
    JOB_NODE_INSPECTION,
    RefusesWhenJobMarked,
    job_node_action,
    job_node_setter_action,
)
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.core.operators import SelectDataColumns
from orcapod.databases import InMemoryArrowDatabase
from orcapod.pipeline.job import PIPELINE_JOB_INSPECTION
from orcapod.side_effects import SideEffectJobNode, SideEffectPod, tap_pod
from orcapod.sources import CSVSource
from orcapod.types import NodeConfig
from orcapod.utils.marked_job_guard import is_guarded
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
    """Every class guarded by ``RefusesWhenJobMarked``, found from the class."""
    found: list[type] = []
    pending = list(RefusesWhenJobMarked.__subclasses__())
    while pending:
        cls = pending.pop()
        found.append(cls)
        pending.extend(cls.__subclasses__())
    return found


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
        "reset",
        "set_active",
    }


def test_every_job_node_class_guards_every_member_outside_the_inspection_list() -> None:
    """Each job node class, found from the mixin, guards each public member.

    A public method or property setter not listed as inspection asks the guard
    first; a class or static method is in the inspection list (it does not use
    the node).
    """
    classes = _job_node_classes()
    names = {cls.__name__ for cls in classes}
    assert {
        "SourceJobNode",
        "FunctionJobNode",
        "OperatorJobNode",
        "SideEffectJobNode",
        "LoadedSideEffectJobNode",
    } <= names
    for cls in classes:
        for name, member in _public_members(cls):
            if name in JOB_NODE_INSPECTION:
                continue
            where = f"{cls.__name__}.{name}"
            if isinstance(member, property):
                assert member.fset is None or is_guarded(member.fset), where
            else:
                assert inspect.isfunction(member), where
                assert is_guarded(member), where


def test_a_new_public_method_of_a_job_node_is_guarded() -> None:
    """A subclass's new method refuses with the rest; an unclassified one fails.

    A new public method needs no listing to be refused. A public member the
    guard cannot wrap (a cached property here) must be classified when the class
    is made. A class method uses no instance and is left as it is.
    """

    class WithANewMethod(FunctionJobNode):
        def new_method(self) -> int:
            return 1

        @classmethod
        def new_constructor(cls) -> int:
            return 2

    assert is_guarded(WithANewMethod.new_method)
    assert WithANewMethod.new_constructor() == 2

    with pytest.raises(TypeError, match="new_value is neither a method"):

        class WithAnUnclassifiedMember(FunctionJobNode):
            @functools.cached_property
            def new_value(self) -> int:
                return 3


def test_a_guarded_inherited_method_calls_the_base_method_as_patched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The wrapper of an inherited method calls the base's method when called.

    A change of the base class's method after the job node class was made (a
    test's patch) is seen through the job node, as without the guard.
    """
    from orcapod.core.nodes.source_node import SourceNodeBase

    job = _compiled_job(InMemoryArrowDatabase())
    slot = job.nodes["input"]
    original = SourceNodeBase.execute
    seen: list[str] = []

    def execute(self: Any, **kwargs: Any) -> Any:
        seen.append(self.label)
        return original(self, **kwargs)

    monkeypatch.setattr(SourceNodeBase, "execute", execute)
    slot.execute()
    assert seen == [slot.label]


def test_every_public_member_of_every_node_of_a_marked_job_refuses() -> None:
    """Each node kind of a marked job refuses every guarded member when called.

    Every public method outside the inspection list is called, and every
    property setter assigned, on a slot, a function, an operator and a
    side-effect node of a marked job: each refuses, naming the interrupted bind,
    before it reads its arguments. Nothing is computed, delivered or written.
    """
    database = InMemoryArrowDatabase()
    job = _job_of_every_kind(database)
    _interrupt_a_bind(job)
    tables = database.list_table_paths()
    kinds = {
        type(node)
        for node in job.nodes.values()
        if isinstance(node, RefusesWhenJobMarked)
    }
    assert kinds == {SourceJobNode, FunctionJobNode, OperatorJobNode, SideEffectJobNode}
    checked = 0
    for label, node in job.nodes.items():
        for name, member in _public_members(type(node)):
            if name in JOB_NODE_INSPECTION:
                continue
            where = f"{label}.{name}"
            if isinstance(member, property):
                if member.fset is None:
                    continue
                action = job_node_setter_action(name)
                with pytest.raises(RuntimeError, match=refused(action, BIND)):
                    setattr(node, name, None)
            else:
                action = job_node_action(name)
                with pytest.raises(RuntimeError, match=refused(action, BIND)):
                    getattr(node, name)()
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
            getattr(job, name)()
        checked += 1
    assert checked >= 14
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
    from a prebuilt stream over the slot and assigned a function's
    ``node_config`` while the bind was in progress. The bind's own thread still
    reads the slot it changes.
    """
    job = _compiled_job(InMemoryArrowDatabase())
    replacement = _new_sources("input-first")["input"]
    slot = job.nodes["input"]
    assert isinstance(slot, SourceJobNode)
    prebuilt = counted_total.pod(slot)
    node = job.nodes["total"]
    assert isinstance(node, FunctionJobNode)
    config = node.node_config
    outcomes: dict[str, str] = {}
    same_thread: list[int] = []

    def other_thread() -> None:
        for what, use in (
            ("read", lambda: prebuilt.as_table()),
            ("setting", lambda: setattr(node, "node_config", NodeConfig())),
        ):
            try:
                use()
            except RuntimeError as refusal:
                outcomes[what] = str(refusal)
            else:
                outcomes[what] = "accepted"

    def trace(frame: FrameType, event: str, arg: Any) -> Any:
        if frame.f_code.co_name != "_apply_source_bindings":
            return None
        if event == "line" and slot.bound_source is replacement and not same_thread:
            same_thread.append(slot.as_table().num_rows)
            worker = threading.Thread(target=other_thread)
            worker.start()
            worker.join()
            raise KeyboardInterrupt
        return trace

    previous = sys.gettrace()
    sys.settrace(trace)
    try:
        with pytest.raises(KeyboardInterrupt):
            job.bind(sources={"input": replacement})
    finally:
        sys.settrace(previous)
    assert same_thread == [3]
    assert re.fullmatch(refused(READ, BIND), outcomes["read"]), outcomes
    assert re.fullmatch(refused(CHANGE, BIND), outcomes["setting"]), outcomes
    assert node.node_config is config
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
