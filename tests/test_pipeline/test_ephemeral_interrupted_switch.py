"""An interrupted ``set_ephemeral_database`` leaves no job runnable on two databases.

Review of PR 745 (ITL-2184): the job's setter gave the function nodes the new
ephemeral database one by one and named it on the job last, with no mark. Stopped
part way, the job stayed runnable with some node writers on the new database and
others on the old one while ``job.ephemeral_database`` still named the old one, and
a later compile kept the switched nodes as nodes with a database of their own and
gave new nodes the old one.

The rule (developer decision INTERRUPT-B; the mark of ITL-2202, the whole rule in
ITL-2210): the setter marks the job after its read-only checks and before it changes
anything. A stopped setter leaves the job marked: every kind of run, a template
import, a save and a publish are refused. Recovery is not part of this PR
(ITL-2212). A setter refused by its checks leaves no mark.
"""

from __future__ import annotations

import asyncio
import sys
from collections.abc import Callable
from pathlib import Path
from types import FrameType
from typing import Any

import pytest

from orcapod import PipelineJob, PipelineRepository, function_pod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.databases import InMemoryArrowDatabase
from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
from orcapod.sources import DictSource

LABELS = ("total", "product", "difference")


def _add(x: int, y: int) -> int:
    """Add the inputs."""
    return x + y


def _multiply(x: int, y: int) -> int:
    """Multiply the inputs."""
    return x * y


def _subtract(x: int, y: int) -> int:
    """Subtract the inputs."""
    return x - y


add = function_pod(output_keys="total")(_add)
multiply = function_pod(output_keys="product")(_multiply)
subtract = function_pod(output_keys="difference")(_subtract)


@function_pod(output_keys="quotient")
def divide(x: int, y: int) -> float:
    """Divide the inputs."""
    return x / y


def _source() -> DictSource:
    """Two tag columns and two data columns."""
    return DictSource(
        data=[
            {"site": "a", "trial": 1, "x": 1, "y": 4},
            {"site": "b", "trial": 1, "x": 2, "y": 5},
            {"site": "a", "trial": 2, "x": 3, "y": 6},
        ],
        tag_columns=["site", "trial"],
        tag_only_columns=True,
        source_id="input",
    )


class _LineInterruption:
    """Raise ``KeyboardInterrupt`` at the ``at``-th line run inside ``codes``.

    Lines are counted across every call of any of ``codes`` that ``applies``
    accepts. ``fired`` says whether the interruption happened: a sweep stops when
    it no longer does.
    """

    def __init__(
        self,
        codes: tuple[Any, ...],
        at: int,
        applies: Callable[[FrameType], bool] = lambda _: True,
    ) -> None:
        self.codes = codes
        self.at = at
        self.applies = applies
        self.seen = 0
        self.fired = False
        self._previous: Any = None

    def _local(self, frame: FrameType, event: str, _arg: object) -> Any:
        if event == "line" and not self.fired:
            self.seen += 1
            if self.seen == self.at:
                self.fired = True
                raise KeyboardInterrupt
        return self._local

    def _global(self, frame: FrameType, event: str, _arg: object) -> Any:
        if event != "call" or frame.f_code not in self.codes or self.fired:
            return None
        if not self.applies(frame):
            return None
        return self._local

    def __enter__(self) -> _LineInterruption:
        self._previous = sys.gettrace()
        sys.settrace(self._global)
        return self

    def __exit__(self, *exc: object) -> None:
        sys.settrace(self._previous)


# The job's setter and each node's setter: every line a set_ephemeral_database call
# runs on its way through the nodes.
SWEPT = (
    PipelineJob.set_ephemeral_database.__code__,
    FunctionJobNode.set_ephemeral_database.__code__,
    FunctionJobNode._switch_ephemeral_database.__code__,  # pyright: ignore[reportPrivateUsage]  # the switch the node setter runs
)


def _compiled_job(given: bool) -> tuple[PipelineJob, Any]:
    """A compiled job with two ephemeral steps and one that is not ephemeral.

    Args:
        given: Whether the job was given its ephemeral database before recording.

    Returns:
        The job and its ephemeral database.
    """
    source = _source()
    job = PipelineJob("job", InMemoryArrowDatabase(), auto_compile=False)
    if given:
        job.set_ephemeral_database(InMemoryArrowDatabase())
    with job:
        add.pod(source, label="total", ephemeral=True)
        multiply.pod(source, label="product", ephemeral=True)
        subtract.pod(source, label="difference")
    job.compile()
    old = job.ephemeral_database
    assert old is not None
    return job, old


def _writers(job: PipelineJob) -> list[tuple[Any, Any]]:
    """Each function node's named ephemeral database and the one it writes to."""
    pairs = []
    for node in job.nodes.values():
        if isinstance(node, FunctionJobNode):
            pod = node._ephemeral_cached_pod  # pyright: ignore[reportPrivateUsage]  # the writer, checked against the name
            writer = None if pod is None else pod.result_database
            pairs.append((node.ephemeral_result_database, writer))
    return pairs


def _all_on(job: PipelineJob, database: Any) -> None:
    """The job names ``database``, and every function node names and writes to it."""
    assert job.ephemeral_database is database
    for named, writer in _writers(job):
        assert named is database
        assert writer is database


def _refuses_everything(job: PipelineJob, tmp_path: Path) -> None:
    """Every kind of run, a compile, a template import, a save and a publish are
    refused; a compile clears nothing (CodeRabbit, 55316be, ``job.py:1621``)."""
    refused = pytest.raises(RuntimeError, match="interrupted")
    with refused:
        job.compile()
    with refused:
        job.run()
    with refused:
        job.run(load_only=True)
    with refused:
        asyncio.run(job.run_async(orchestrator=AsyncPipelineOrchestrator()))
    for label in LABELS:
        with refused:
            job.nodes[label].run()
        with refused:
            job.nodes[label].run(load_only=True)
    with refused:
        job.add_from_template(tmp_path / "template.json")
    with refused:
        job.save(tmp_path / "job.json")
    with refused:
        PipelineRepository(InMemoryArrowDatabase()).publish(job)
    assert not (tmp_path / "job.json").exists()


def _run(job: PipelineJob, how: str) -> None:
    """Run the job as ``how`` says: ``sync`` or ``async``."""
    if how == "sync":
        job.run()
    else:
        asyncio.run(job.run_async(orchestrator=AsyncPipelineOrchestrator()))


def _results_only_in(job: PipelineJob, selected: Any, *others: Any) -> None:
    """The run wrote the ephemeral results to ``selected`` and to none of ``others``."""
    for name in ("_add", "_multiply"):
        assert any(name in path for path in selected.list_table_paths()), name
        for other in others:
            assert not any(name in path for path in other.list_table_paths()), name
    for label in LABELS:
        assert job.nodes[label].as_table().num_rows == 3


def _marked(job: PipelineJob, tmp_path: Path) -> bool:
    """Whether the job refuses a save as interrupted."""
    probe = tmp_path / "probe.json"
    try:
        job.save(probe)
    except RuntimeError as exc:
        assert "interrupted" in str(exc)
        return True
    probe.unlink()
    return False


@pytest.mark.parametrize("given", [False, True], ids=["default", "given"])
def test_a_setter_stopped_at_any_line_leaves_the_job_marked(
    given: bool, tmp_path: Path
) -> None:
    """Stopped before the mark, nothing changed; stopped at any later line (a node's
    setter included), the job refuses every kind of run, an import, a save and a
    publish."""
    at = 1
    marked = 0
    while True:
        job, old = _compiled_job(given)
        new = InMemoryArrowDatabase()
        with _LineInterruption(SWEPT, at) as interruption:
            try:
                job.set_ephemeral_database(new)
            except KeyboardInterrupt:
                assert interruption.fired
        if not interruption.fired:
            break
        if _marked(job, tmp_path):
            _refuses_everything(job, tmp_path)
            marked += 1
        else:
            # Stopped in its read-only checks: nothing changed.
            _all_on(job, old)
            job.run()
        at += 1
    assert marked > 2, "the sweep never reached the switch"


@pytest.mark.parametrize("how", ["sync", "async"])
@pytest.mark.parametrize("given", [False, True], ids=["default", "given"])
@pytest.mark.parametrize("selected", ["new", "previous", "third"])
def test_a_switch_puts_every_reference_and_writer_on_the_selected_database(
    selected: str, given: bool, how: str
) -> None:
    """A switch to a new database, then to the selected one (the new one again, the
    previous one or a third): every node names and writes to it, the job runs, and
    the results land there only."""
    job, old = _compiled_job(given)
    new = InMemoryArrowDatabase()
    third = InMemoryArrowDatabase()
    job.set_ephemeral_database(new)
    _all_on(job, new)
    choice = {"new": new, "previous": old, "third": third}[selected]
    job.set_ephemeral_database(choice)
    _all_on(job, choice)
    _run(job, how)
    _all_on(job, choice)
    _results_only_in(job, choice, *(db for db in (old, new, third) if db is not choice))


def test_a_refused_setter_leaves_no_mark(tmp_path: Path) -> None:
    """A setter refused by its checks changes nothing and marks nothing."""
    job, old = _compiled_job(given=False)
    with pytest.raises(ValueError, match="ephemeral"):
        job.set_ephemeral_database(None)
    _all_on(job, old)
    job.run()
    job.save(tmp_path / "job.json")
