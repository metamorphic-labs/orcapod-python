"""A loaded job's operators keep their cache mode across an interrupted compile.

ITL-2207: the first extension of a loaded job rebuilds its restored operator nodes
with their table scope and cache mode. It recognised a restored step by the
``id()`` of the node it replaced, refreshed only when a compile completed. A
compile interrupted after it published its new nodes left the new node ids
unknown, so the recovery (``job.bind(database=...)`` then ``job.compile()``)
rebuilt the operators with ``CacheMode.OFF``, and their runs no longer logged.

No public call gives a loaded operator a cache mode that survives the first
extension today: a saved job does not keep an operator's cache mode (``LOG``
loads as ``OFF``), and the first extension refuses a database attached with
``attach_databases`` that is not the job's own view. The tests therefore attach
``CacheMode.LOG`` with the job's own view, ``_node_database_views``, the one
non-public entry point they use.
"""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from types import FrameType
from typing import Any, Callable

import pytest

from orcapod import PipelineJob
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.operators import SelectDataColumns
from orcapod.databases import InMemoryArrowDatabase
from orcapod.sources import CSVSource
from orcapod.types import CacheMode

# The frames a compile publishes from: the job's compile, which publishes and then
# refreshes its record of the restored steps, and the graph's publication.
FRAMES = ["_compile_job", "_publish_compiled_nodes"]
OPERATORS = {"left": ["x", "y"], "right": ["y", "z"]}
PENDING = {"left_x": ("left", "x"), "right_z": ("right", "z")}


def _saved_job(tmp_path: Path, database: InMemoryArrowDatabase) -> Path:
    """Save a job with two operators over one CSV source with two tags."""
    csv = tmp_path / "data.csv"
    csv.write_text("site,trial,x,y,z\na,1,1,2,3\nb,2,4,5,6\n")
    source = CSVSource(
        csv, source_id="input", tag_columns=["site", "trial"], tag_only_columns=True
    )
    job = PipelineJob("job", database, auto_compile=False)
    with job:
        for label, columns in OPERATORS.items():
            SelectDataColumns(columns)(source, label=label)
    job.compile()
    path = tmp_path / "job.json"
    job.save(path)
    return path


def _loaded_job(path: Path, database: InMemoryArrowDatabase) -> PipelineJob:
    """Load the job and set both operators to log."""
    job = PipelineJob.load(path, database)
    for label in OPERATORS:
        node = job.nodes[label]
        assert isinstance(node, OperatorJobNode)
        assert node.cache_mode == CacheMode.OFF  # a saved job keeps no cache mode
        # No public call gives a loaded operator a cache mode that its first
        # extension keeps: only the job's own view counts as the job's database.
        node.attach_databases(job._node_database_views[0], CacheMode.LOG)  # pyright: ignore[reportPrivateUsage]
    return job


def _record_pending(job: PipelineJob, order: str) -> None:
    """Record one step over each operator; the block's exit compiles them."""
    with job:
        for label in sorted(PENDING, reverse=order == "reversed"):
            upstream, column = PENDING[label]
            SelectDataColumns(column)(job.nodes[upstream], label=label)


def _compile_stopping(
    job: PipelineJob,
    order: str,
    frame_name: str,
    stop_at: Callable[[FrameType], bool],
) -> bool:
    """Record the pending steps, stopping their compile where ``stop_at`` says.

    The compile is the one the recording block runs when it exits, and it is
    stopped with ``KeyboardInterrupt``. The trace hook active before the call
    (a coverage tracer, for one) is restored afterwards, also on failure.

    Args:
        job: The loaded job.
        order: The order the pending steps are recorded in.
        frame_name: The function whose lines are traced.
        stop_at: Called at each traced line; the compile stops at the first line
            where it returns true.

    Returns:
        Whether the compile was stopped (false: it completed).
    """

    def trace(frame: FrameType, event: str, arg: Any) -> Any:
        if frame.f_code.co_name != frame_name:
            return trace if event == "call" else None
        if event == "line" and stop_at(frame):
            raise KeyboardInterrupt
        return trace

    previous = sys.gettrace()
    sys.settrace(trace)
    try:
        _record_pending(job, order)
    except KeyboardInterrupt:
        return True
    finally:
        sys.settrace(previous)
    return False


def _lines(path: Path, frame_name: str) -> int:
    """How many lines of ``frame_name`` a complete compile runs."""
    lines = 0

    def count(frame: FrameType) -> bool:
        nonlocal lines
        lines += 1
        return False

    job = _loaded_job(path, InMemoryArrowDatabase())
    assert not _compile_stopping(job, "given", frame_name, count)
    return lines


@pytest.mark.parametrize("stops", [False, True], ids=["completes", "stopped"])
def test_the_compile_helper_restores_the_previous_trace_hook(
    tmp_path: Path, stops: bool
) -> None:
    """``_compile_stopping`` gives back the trace hook it found (review of PR 751)."""
    path = _saved_job(tmp_path, InMemoryArrowDatabase())
    job = _loaded_job(path, InMemoryArrowDatabase())

    def hook(frame: FrameType, event: str, arg: Any) -> Any:
        return None

    previous = sys.gettrace()
    sys.settrace(hook)
    try:
        assert _compile_stopping(job, "given", "_compile_job", lambda _: stops) is stops
        assert sys.gettrace() is hook
    finally:
        sys.settrace(previous)


def _run(job: PipelineJob, runner: str) -> None:
    if runner == "run_async":
        asyncio.run(job.run_async())
    else:
        job.run()


def _logs_and_computes(job: PipelineJob, database: InMemoryArrowDatabase) -> None:
    """Both operators log to the job's database; every step has its rows."""
    for label in OPERATORS:
        assert job.nodes[label].cache_mode == CacheMode.LOG, label
    logged = [path for path in database.list_table_paths() if path[-1] == "odb_v3"]
    assert len(logged) == len(OPERATORS)
    for label, (_, column) in PENDING.items():
        table = job.nodes[label].as_table()
        assert sorted(table.column(column).to_pylist()) == (
            [1, 4] if column == "x" else [3, 6]
        )


@pytest.mark.parametrize("runner", ["sync", "run_async"])
@pytest.mark.parametrize("order", ["given", "reversed"])
@pytest.mark.parametrize("frame_name", FRAMES)
def test_a_loaded_operator_keeps_its_cache_mode_at_any_interrupted_line(
    tmp_path: Path, frame_name: str, order: str, runner: str
) -> None:
    """Stopped at each line it publishes, bind and compile keep ``CacheMode.LOG``.

    On 351d11a the operators came back with ``CacheMode.OFF`` from the line that
    publishes the node map to the end of the publication, and in ``_compile_job``
    from its return until the restored steps were recorded again (ITL-2207).
    """
    saved_with = InMemoryArrowDatabase()
    path = _saved_job(tmp_path, saved_with)
    total = _lines(path, frame_name)
    assert total > 20  # the sweep reaches past every publication
    for stop_line in range(1, total + 1):
        database = InMemoryArrowDatabase()
        job = _loaded_job(path, database)
        seen = 0

        def at_line(frame: FrameType, target: int = stop_line) -> bool:
            nonlocal seen
            seen += 1
            return seen == target

        assert _compile_stopping(job, order, frame_name, at_line), stop_line
        job.bind(database=database)
        job.compile()
        _run(job, runner)
        _logs_and_computes(job, database)


@pytest.mark.parametrize("runner", ["sync", "run_async"])
@pytest.mark.parametrize("order", ["given", "reversed"])
def test_a_step_recorded_after_the_interruption_keeps_the_cache_mode(
    tmp_path: Path, order: str, runner: str
) -> None:
    """A step recorded over ``job.nodes[...]`` after the interruption and the bind,
    at any line of ``_compile_job``, compiles with the operators still logging."""
    saved_with = InMemoryArrowDatabase()
    path = _saved_job(tmp_path, saved_with)
    total = _lines(path, "_compile_job")
    for stop_line in range(1, total + 1):
        database = InMemoryArrowDatabase()
        job = _loaded_job(path, database)
        seen = 0

        def at_line(frame: FrameType, target: int = stop_line) -> bool:
            nonlocal seen
            seen += 1
            return seen == target

        assert _compile_stopping(job, order, "_compile_job", at_line), stop_line
        job.bind(database=database)
        # The block's exit completes the interrupted compile with the new step.
        with job:
            SelectDataColumns("y")(job.nodes["right"], label="right_y")
        _run(job, runner)
        _logs_and_computes(job, database)
        assert job.nodes["right_y"].upstreams[0] is job.nodes["right"]
        assert sorted(job.nodes["right_y"].as_table().column("y").to_pylist()) == [
            2,
            5,
        ]


def _saved_job_scoped_by_content(tmp_path: Path) -> Path:
    """The saved job with each operator's table scoped by its content hash.

    A job compiles its operators with the default ``pipeline_hash`` scope; the
    saved file is the public way to give a loaded operator another scope.
    """
    path = _saved_job(tmp_path, InMemoryArrowDatabase())
    saved = json.loads(path.read_text())
    for descriptor in saved["pipeline"]["nodes"].values():
        if descriptor["node_type"] == "operator":
            descriptor["table_scope"] = "content_hash"
    path.write_text(json.dumps(saved))
    return path


def _table_scope(node: Any) -> str:
    # No public member reports an operator node's table scope.
    return node._table_scope  # pyright: ignore[reportPrivateUsage]


def _restoration_lines(path: Path) -> int:
    """How many lines of ``_restore_operator_recording`` a complete extension runs."""
    lines = 0

    def count(frame: FrameType) -> bool:
        nonlocal lines
        lines += 1
        return False

    job = _loaded_job(path, InMemoryArrowDatabase())
    assert not _compile_stopping(job, "given", "_restore_operator_recording", count)
    return lines


@pytest.mark.parametrize("runner", ["sync", "run_async"])
@pytest.mark.parametrize("order", ["given", "reversed"])
def test_a_loaded_operator_keeps_its_cache_mode_after_an_interrupted_restoration(
    tmp_path: Path, order: str, runner: str
) -> None:
    """Stopped at any line of the restoration, the next extension keeps the
    operators' cache mode and table scope (review of PR 751).

    The restoration published the operator lookup before the restored step
    keys; stopped between the two, the next extension found the lookup filled,
    did not restore again, and rebuilt the operators with ``CacheMode.OFF`` and
    the default table scope.
    """
    path = _saved_job_scoped_by_content(tmp_path)
    total = _restoration_lines(path)
    assert total > 10  # the sweep reaches past every publication
    for stop_line in range(1, total + 1):
        database = InMemoryArrowDatabase()
        job = _loaded_job(path, database)
        for label in OPERATORS:
            assert _table_scope(job.nodes[label]) == "content_hash"
        seen = 0

        def at_line(frame: FrameType, target: int = stop_line) -> bool:
            nonlocal seen
            seen += 1
            return seen == target

        assert _compile_stopping(job, order, "_restore_operator_recording", at_line), (
            stop_line
        )
        # The interrupted block compiled nothing: extend again; its exit compiles.
        _record_pending(job, order)
        for label in OPERATORS:
            assert _table_scope(job.nodes[label]) == "content_hash", (stop_line, label)
        _run(job, runner)
        _logs_and_computes(job, database)
