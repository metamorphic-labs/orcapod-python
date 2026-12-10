"""A bind or a compile marks the job before it changes anything (ITL-2210).

Review of #752: two windows changed a job before any mark was set. A bind that
changes no database replaced its slots one by one and set no mark, so a bind
stopped after its first slot ran the job over the new source in one slot and the
old one in another (wrong values), and save and publish accepted it. A compile
stopped after resetting its kept nodes' labels and before the handler that
restores them left two steps with one label, unmarked: runs went ahead and save
wrote both under one label.

The rule: every bind and every compile sets its mark before its first change and
clears it only when it completes. A refused bind or compile leaves no mark. The
mark of an interrupted bind clears once completed binds have bound every slot it
was changing.
"""

from __future__ import annotations

import asyncio
import json
import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from types import FrameType
from typing import Any

import pyarrow as pa
import pytest

from orcapod import PipelineJob
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.core.sources import ArrowTableSource
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import SourceSpecMismatchError
from orcapod.pipeline import PipelineRepository
from orcapod.pipeline.execution_context import ExecutionContext
from orcapod.protocols.core_protocols import StreamProtocol
from tests.test_pipeline.test_interrupted_job_refuses_runs_and_saves import (
    _marked,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _refuses_every_run_save_and_publish,  # pyright: ignore[reportPrivateUsage]  # shared fixture
)
from tests.test_pipeline.test_recompile_keeps_attached_nodes import (
    CALLS,
    _job_with_pending_steps,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _run,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _source,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    _stops_at_call,  # pyright: ignore[reportPrivateUsage]  # shared fixture
    counted_doubled,
    counted_product,
    counted_total,
)

RUNNERS = ["sync", "run_async"]
# The values of the new sources below: ``input`` with x = 100, 200, 300 and
# ``other`` with x = 1, 2, 3 (y = 4, 5, 6 in both).
NEW_DOUBLED = [208, 410, 612]
NEW_PRODUCT = [4, 10, 18]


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


def _new_sources(order: str) -> dict[str, StreamProtocol]:
    """New sources for both slots, in the given mapping order."""
    sources: dict[str, StreamProtocol] = {
        "input": _slot_source("new_input", [100, 200, 300]),
        "other": _slot_source("new_other", [1, 2, 3]),
    }
    return sources if order == "input-first" else dict(reversed(sources.items()))


def _compiled_job(database: InMemoryArrowDatabase | None) -> PipelineJob:
    """The two-slot job compiled: ``input`` bound, ``other`` unbound."""
    job = _job_with_pending_steps(database)
    job.compile()
    return job


def _state(job: PipelineJob) -> tuple[Any, ...]:
    """What a bind changes: each slot's source, the job's sources and databases."""
    slots = tuple(
        (name, node.bound_source)
        for name, node in sorted(job.nodes.items())
        if isinstance(node, SourceJobNode)
    )
    return (
        slots,
        tuple(sorted(job._sources.items())),  # pyright: ignore[reportPrivateUsage]  # the state under test
        job._database,  # pyright: ignore[reportPrivateUsage]  # the state under test
    )


def _same_state(left: tuple[Any, ...], right: tuple[Any, ...]) -> bool:
    """Whether two states hold the very same objects."""
    (slots_l, sources_l, db_l), (slots_r, sources_r, db_r) = left, right
    return (
        db_l is db_r
        and [(n, id(s)) for n, s in slots_l] == [(n, id(s)) for n, s in slots_r]
        and [(n, id(s)) for n, s in sources_l] == [(n, id(s)) for n, s in sources_r]
    )


BIND_LINES = {
    ("job.py", "bind"),
    ("job.py", "_apply_source_bindings"),
    ("job.py", "_attach_database_views"),
    ("job.py", "_replace_source_binding"),
    ("source_node.py", "_apply_binding"),
    ("source_node.py", "_update_modified_time"),
}


@contextmanager
def _stopping_at_line(lines: set[tuple[str, str]], line: int) -> Iterator[list[bool]]:
    """Raise ``KeyboardInterrupt`` at the ``line``-th line event of ``lines``.

    Args:
        lines: The (file name, function name) pairs whose line events count.
        line: Which counted line event raises, counted from 1.

    Yields:
        A one-item list, true once the stop was raised.
    """
    seen = 0
    stopped = [False]

    def trace(frame: FrameType, event: str, arg: Any) -> Any:
        nonlocal seen
        code = frame.f_code
        if (Path(code.co_filename).name, code.co_name) not in lines:
            return None
        if event == "line":
            seen += 1
            if seen == line:
                stopped[0] = True
                raise KeyboardInterrupt
        return trace

    sys.settrace(trace)
    try:
        yield stopped
    finally:
        sys.settrace(None)


def _stopped(
    call: Callable[[], object], lines: set[tuple[str, str]], line: int
) -> bool:
    """Call ``call`` stopping at a line; see ``_stopping_at_line``.

    Returns:
        Whether it was stopped (false: it completed first).
    """
    with _stopping_at_line(lines, line) as stopped:
        try:
            call()
        except KeyboardInterrupt:
            assert stopped[0]
            return True
    return False


def _template(tmp_path: Path) -> Path:
    """A saved job with no steps, to import as a template."""
    path = tmp_path / "template.json"
    if not path.exists():
        empty = PipelineJob("empty", InMemoryArrowDatabase())
        empty.compile()
        empty.save(path)
    return path


def _refuses_everything(job: PipelineJob, tmp_path: Path) -> None:
    """Every run kind, node run, save, publish and template import refuse."""
    _refuses_every_run_save_and_publish(job, tmp_path)
    with pytest.raises(RuntimeError, match="Cannot add a template to job"):
        job.add_from_template(_template(tmp_path.parent))
    assert CALLS == []


def _runs_on_new_sources(job: PipelineJob, runner: str) -> None:
    """The job runs, every value from the new sources; nothing marks it."""
    assert not _marked(job)
    assert not _bind_marked(job)
    _run(job, runner)
    doubled = job.nodes["doubled"].as_table().column("doubled").to_pylist()
    product = job.nodes["product"].as_table().column("product").to_pylist()
    assert sorted(doubled) == NEW_DOUBLED
    assert sorted(product) == NEW_PRODUCT


def _bind_marked(job: PipelineJob) -> bool:
    """Whether ``job`` is marked by an interrupted bind or compile."""
    return _marked(job) or bool(getattr(job, "_unfinished_bind_slots", ()))


@pytest.mark.parametrize("runner", RUNNERS)
@pytest.mark.parametrize("order", ["input-first", "other-first"])
@pytest.mark.parametrize(
    "database", ["unchanged", "changed", "none"], ids=["same-db", "new-db", "no-db"]
)
def test_a_bind_stopped_at_any_line_leaves_the_job_unchanged_or_marked(
    database: str, order: str, runner: str, tmp_path: Path
) -> None:
    """Wherever a bind of two slots stops, the job is as it was or refuses.

    Review of #752: a source-only bind stopped after its first slot left the job
    unmarked over one new and one old source; runs gave wrong values and save
    and publish accepted it. Repeating the full bind recovers.
    """
    line = 0
    marked_stops = 0
    while True:
        line += 1
        CALLS.clear()
        db = None if database == "none" else InMemoryArrowDatabase()
        job = _compiled_job(db)
        before = _state(job)
        new_db = InMemoryArrowDatabase() if database == "changed" else None

        def bind(job: PipelineJob = job, new_db: Any = new_db) -> None:
            job.bind(sources=_new_sources(order), database=new_db)

        if not _stopped(bind, BIND_LINES, line):
            break
        if not _bind_marked(job):
            assert _same_state(_state(job), before), f"unmarked change at {line}"
            continue
        marked_stops += 1
        _refuses_everything(job, tmp_path / str(line))
        job.bind(sources=_new_sources(order), database=new_db)
        if db is None:
            job.bind(database=InMemoryArrowDatabase())  # a job needs one to run
        _runs_on_new_sources(job, runner)
    assert marked_stops > 5  # the sweep reached the slot changes


@pytest.mark.parametrize("runner", RUNNERS)
def test_the_mark_clears_only_when_every_interrupted_slot_is_bound(
    runner: str, tmp_path: Path
) -> None:
    """After a bind of two slots stopped after the first, binding one slot or
    changing the execution context leaves the job refusing, naming the slot left;
    binding the other slot too clears the mark."""
    database = InMemoryArrowDatabase()
    job = _compiled_job(database)
    new = _new_sources("input-first")
    patch, _ = _stops_at_call(
        "orcapod.core.nodes.source_node.SourceJobNode._update_modified_time", 1
    )
    with patch, pytest.raises(KeyboardInterrupt):
        job.bind(sources=new)
    assert job.nodes["input"].bound_source is new["input"]  # pyright: ignore[reportAttributeAccessIssue]  # a slot
    assert job.nodes["other"].bound_source is None  # pyright: ignore[reportAttributeAccessIssue]  # a slot

    refusal = r"Cannot run job [^:]*: a bind was interrupted.*'input', 'other'"
    with pytest.raises(RuntimeError, match=refusal):
        job.run()

    job.bind(sources={"input": new["input"]})
    left = r"Cannot {action} job [^:]*: a bind was interrupted.*Bind 'other' again"
    with pytest.raises(RuntimeError, match=left.format(action="run")):
        job.run()
    with pytest.raises(RuntimeError, match=left.format(action="save")):
        job.save(tmp_path / "job.json")
    assert not (tmp_path / "job.json").exists()

    job.bind(execution_context=ExecutionContext())
    with pytest.raises(RuntimeError, match=left.format(action="run")):
        job.run()
    assert CALLS == []

    job.bind(sources={"other": new["other"]})
    _runs_on_new_sources(job, runner)
    job.save(tmp_path / "job.json")


def test_an_interrupted_bound_source_setter_marks_the_job(tmp_path: Path) -> None:
    """A slot's ``bound_source`` setter stopped midway marks the job, too."""
    database = InMemoryArrowDatabase()
    job = _compiled_job(database)
    new = _new_sources("input-first")
    job.bind(sources={"input": new["input"]})
    patch, _ = _stops_at_call(
        "orcapod.core.nodes.source_node.SourceJobNode._update_modified_time", 1
    )
    slot = job.nodes["other"]
    assert isinstance(slot, SourceJobNode)
    with patch, pytest.raises(KeyboardInterrupt):
        slot.bound_source = new["other"]
    with pytest.raises(RuntimeError, match="a bind was interrupted.*Bind 'other'"):
        job.save(tmp_path / "job.json")

    slot.bound_source = new["other"]
    _runs_on_new_sources(job, "sync")


def test_a_bind_refused_by_validation_leaves_no_mark() -> None:
    """A bind refused before it changes anything leaves the job unmarked."""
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
        job.bind(
            sources={"input": _new_sources("input-first")["input"], "other": wrong}
        )
    with pytest.raises(ValueError, match="no matching source slot"):
        job.bind(sources={"missing": wrong})
    assert not _bind_marked(job)
    assert _same_state(_state(job), before)
    job.bind(sources={"other": _new_sources("input-first")["other"]})
    job.run()


def test_a_completed_bind_and_compile_leave_no_mark() -> None:
    """Completed operations, with and without a database change, leave no mark."""
    job = _job_with_pending_steps(InMemoryArrowDatabase())
    job.compile()
    assert not _bind_marked(job)
    job.bind(sources=_new_sources("other-first"))
    assert not _bind_marked(job)
    job.bind(sources=_new_sources("input-first"), database=InMemoryArrowDatabase())
    assert not _bind_marked(job)
    _runs_on_new_sources(job, "sync")


def test_a_compile_proceeds_while_a_bind_mark_remains() -> None:
    """A compile neither refuses nor clears the mark of an interrupted bind."""
    job = _job_with_pending_steps(InMemoryArrowDatabase())
    job.compile()
    patch, _ = _stops_at_call(
        "orcapod.core.nodes.source_node.SourceJobNode._update_modified_time", 1
    )
    with patch, pytest.raises(KeyboardInterrupt):
        job.bind(sources=_new_sources("input-first"))
    job.compile()
    with pytest.raises(RuntimeError, match="a bind was interrupted"):
        job.run()
    job.bind(sources=_new_sources("input-first"))
    _runs_on_new_sources(job, "sync")


# ----------------------------------------------------------------------------
# Compile: kept labels
# ----------------------------------------------------------------------------

COMPILE_LINES = {("base.py", "_compile_nodes"), ("job.py", "_compile_job")}


def _job_with_one_label(database: InMemoryArrowDatabase | None) -> PipelineJob:
    """A compiled job with two steps labelled ``same`` and a pending extension.

    The first compile gives them ``same_1`` and ``same_2``; the next compile keeps
    both, resetting their labels to ``same`` before the suffix pass.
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
    """Every compiled node's own label."""
    return sorted(
        str(node._label)  # pyright: ignore[reportAttributeAccessIssue]  # the state under test
        for node in job._persistent_node_map.values()  # pyright: ignore[reportPrivateUsage]  # the state under test
    )


@pytest.mark.parametrize("runner", RUNNERS)
@pytest.mark.parametrize("with_database", [True, False], ids=["database", "none"])
def test_a_compile_stopped_at_any_line_keeps_its_labels_or_marks_the_job(
    with_database: bool, runner: str, tmp_path: Path
) -> None:
    """Wherever the compile stops, the labels are as they were or the job refuses.

    Review of #752: stopped after the kept labels were reset to ``same`` and
    before the handler that restores them, the job was unmarked; runs went ahead
    and save wrote two steps labelled ``same``.
    """
    line = 0
    marked_stops = 0
    while True:
        line += 1
        CALLS.clear()
        database = InMemoryArrowDatabase() if with_database else None
        job = _job_with_one_label(database)
        before = _labels(job)
        if not _stopped(job.compile, COMPILE_LINES, line):
            break
        if not _marked(job):
            assert _labels(job) == before, f"unmarked relabel at {line}"
            assert sorted(job.nodes) == ["input", "same_1", "same_2"]
            continue
        marked_stops += 1
        _refuses_save_publish_and_runs(job, tmp_path / str(line))
        if database is not None:
            job.bind(database=database)  # the compile may have left nodes without it
        job.compile()
        if database is None:
            job.bind(database=InMemoryArrowDatabase())
        assert not _marked(job)
        assert sorted(job.nodes) == ["extra", "input", "same_1", "same_2"]
        _run(job, runner)
        saved = tmp_path / str(line) / "after.json"
        job.save(saved)
        assert _saved_labels(saved) == ["extra", "input", "same_1", "same_2"]
    assert marked_stops > 10


def _refuses_save_publish_and_runs(job: PipelineJob, tmp_path: Path) -> None:
    """Runs, node runs, save, publish and template import refuse; nothing written."""
    run = "Cannot run job [^:]*.*interrupted"
    for runner in RUNNERS:
        with pytest.raises(RuntimeError, match=run):
            _run(job, runner)
    with pytest.raises(RuntimeError, match=run):
        job.run(load_only=True)
    for node in job.nodes.values():
        for load_only in (False, True):
            with pytest.raises(RuntimeError, match=run):
                node.run(load_only=load_only)  # pyright: ignore[reportCallIssue]  # job nodes take load_only
    saved = tmp_path / "job.json"
    with pytest.raises(RuntimeError, match="Cannot save job [^:]*.*interrupted"):
        job.save(saved)
    assert not saved.exists()
    repository = PipelineRepository(InMemoryArrowDatabase())
    with pytest.raises(RuntimeError, match="Cannot publish job [^:]*.*interrupted"):
        repository.publish(job)
    assert repository.list_pipelines() == []
    with pytest.raises(RuntimeError, match="Cannot add a template to job"):
        job.add_from_template(_template(tmp_path.parent))
    assert CALLS == []


def _saved_labels(path: Path) -> list[str]:
    """The labels a saved job file gives its nodes."""
    text = path.read_text()
    return sorted(
        value
        for key, value in _pairs(json.loads(text))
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


def test_the_reviewed_compile_stop_leaves_the_labels_as_they_were(
    tmp_path: Path,
) -> None:
    """The stop of the review, just after the kept labels are reset to ``same``.

    The reset is now inside the compile's handler, which restores the labels
    before the job is left unmarked; save writes the labels as they were.
    """
    job = _job_with_one_label(InMemoryArrowDatabase())
    before = _labels(job)

    def after_reset(frame: FrameType, event: str, arg: Any) -> Any:
        if frame.f_code.co_name != "_compile_nodes":
            return None
        if event == "line":
            labels = [
                node._label  # pyright: ignore[reportAttributeAccessIssue]  # the state under test
                for node in job._persistent_node_map.values()  # pyright: ignore[reportPrivateUsage]  # the state under test
            ]
            if labels.count("same") == 2:
                raise KeyboardInterrupt
        return after_reset

    sys.settrace(after_reset)
    try:
        with pytest.raises(KeyboardInterrupt):
            job.compile()
    finally:
        sys.settrace(None)
    assert not _marked(job)
    assert _labels(job) == before
    job.save(tmp_path / "job.json")
    assert _saved_labels(tmp_path / "job.json") == ["input", "same_1", "same_2"]
    job.compile()
    assert sorted(job.nodes) == ["extra", "input", "same_1", "same_2"]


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
@pytest.mark.parametrize("marked_before", [False, True], ids=["clean", "marked"])
def test_a_refused_compile_leaves_the_marks_as_they_were(
    refusal: str, marked_before: bool
) -> None:
    """A compile refused by its checks keeps the labels and the job's marks."""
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
    if marked_before:
        # As an earlier interrupted compile leaves it; a compile is allowed then.
        job._interrupted_compile = True  # pyright: ignore[reportPrivateUsage]  # a mark set before
    before_labels = _labels(job)
    before_marks = (
        job._interrupted_install,  # pyright: ignore[reportPrivateUsage]  # the state under test
        job._interrupted_compile,  # pyright: ignore[reportPrivateUsage]  # the state under test
    )
    with pytest.raises(ValueError, match=message):
        job.compile()
    assert _labels(job) == before_labels
    assert (
        job._interrupted_install,  # pyright: ignore[reportPrivateUsage]  # the state under test
        job._interrupted_compile,  # pyright: ignore[reportPrivateUsage]  # the state under test
    ) == before_marks
    if not marked_before:
        assert not _bind_marked(job)


def test_a_compile_refused_while_marked_changes_no_mark() -> None:
    """A compile refused by the database mark changes nothing."""
    database = InMemoryArrowDatabase()
    job = _compiled_job(database)
    patch, _ = _stops_at_call("orcapod.pipeline.job.PipelineJob._install_job_views", 1)
    with patch, pytest.raises(KeyboardInterrupt):
        job.bind(database=InMemoryArrowDatabase())
    marks = (job._interrupted_install, job._interrupted_compile)  # pyright: ignore[reportPrivateUsage]  # the state under test
    with pytest.raises(RuntimeError, match="Cannot compile job"):
        job.compile()
    assert (job._interrupted_install, job._interrupted_compile) == marks  # pyright: ignore[reportPrivateUsage]  # the state under test


def test_async_run_of_a_marked_job_refuses() -> None:
    """``run_async`` refuses a job an interrupted bind left marked."""
    job = _compiled_job(InMemoryArrowDatabase())
    patch, _ = _stops_at_call(
        "orcapod.core.nodes.source_node.SourceJobNode._update_modified_time", 1
    )
    with patch, pytest.raises(KeyboardInterrupt):
        job.bind(sources=_new_sources("input-first"))
    with pytest.raises(RuntimeError, match="a bind was interrupted"):
        asyncio.run(job.run_async())
    assert CALLS == []
