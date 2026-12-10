"""An interrupted ``set_ephemeral_database`` leaves no job runnable on two databases.

Review of PR 745 (ITL-2184): the job's setter gave the function nodes the new
ephemeral database one by one and named it on the job last, with no mark. Stopped
part way, the job stayed runnable with some node writers on the new database and
others on the old one while ``job.ephemeral_database`` still named the old one, and
a later compile kept the switched nodes as nodes with a database of their own and
gave new nodes the old one.

The rule (that of ITL-2210, as for bind and compile): the setter marks the job
before it changes anything. While marked, every kind of run, a template import, a
save and a publish are refused; only a setter or a compile that completes clears
the mark. A setter refused by its checks leaves no mark.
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


# The job's setter, the switch it completes, and each node's setter: every line a
# set_ephemeral_database call runs on its way through the nodes.
SWEPT = (
    PipelineJob.set_ephemeral_database.__code__,
    PipelineJob._finish_ephemeral_switch.__code__,  # pyright: ignore[reportPrivateUsage]  # the switch swept line by line
    FunctionJobNode.set_ephemeral_database.__code__,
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
    """(a) Every kind of run, a template import, a save and a publish are refused."""
    refused = pytest.raises(RuntimeError, match="set_ephemeral_database")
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


def _results_in(job: PipelineJob, new: Any, old: Any) -> None:
    """The run after the switch wrote the ephemeral results to ``new`` only."""
    for name in ("_add", "_multiply"):
        assert any(name in path for path in new.list_table_paths()), name
        assert not any(name in path for path in old.list_table_paths()), name
    for label in LABELS:
        assert job.nodes[label].as_table().num_rows == 3


def _interrupted(given: bool, at: int) -> tuple[PipelineJob, Any, Any, bool]:
    """A compiled job whose ``set_ephemeral_database(new)`` was stopped at line ``at``.

    Returns:
        The job, the old and new ephemeral databases, and whether the interruption
        happened.
    """
    job, old = _compiled_job(given)
    new = InMemoryArrowDatabase()
    with _LineInterruption(SWEPT, at) as interruption:
        try:
            job.set_ephemeral_database(new)
        except KeyboardInterrupt:
            assert interruption.fired
    return job, old, new, interruption.fired


def _marked(job: PipelineJob, tmp_path: Path) -> bool:
    """Whether the job refuses a save for the interrupted switch."""
    probe = tmp_path / "probe.json"
    try:
        job.save(probe)
    except RuntimeError as exc:
        assert "set_ephemeral_database" in str(exc)
        return True
    probe.unlink()
    return False


def _sweep(given: bool, recover: Callable[[PipelineJob, Any, Any], None]) -> None:
    """Stop the setter at every line, check the job, then recover and check again."""
    at = 1
    marked = 0
    while True:
        job, old, new, fired = _interrupted(given, at)
        if not fired:
            break
        recover(job, old, new)
        marked += 1
        at += 1
    assert marked > 2, "the sweep never reached the switch"


def _stopped_state_is_consistent_or_refused(
    job: PipelineJob, old: Any, tmp_path: Path
) -> bool:
    """A stopped setter left the job either untouched or refusing everything.

    Returns:
        Whether the job is marked.
    """
    if _marked(job, tmp_path):
        _refuses_everything(job, tmp_path)
        return True
    # Stopped before the mark: its checks only, nothing changed.
    _all_on(job, old)
    return False


@pytest.mark.parametrize("how", ["sync", "async"])
@pytest.mark.parametrize("given", [False, True], ids=["default", "given"])
def test_a_setter_stopped_at_any_line_is_finished_by_repeating_it(
    given: bool, how: str, tmp_path: Path
) -> None:
    """(a) Refused while marked; (b) the setter repeated puts every node writer and
    the job on the new database, and the run's results land there."""

    def recover(job: PipelineJob, old: Any, new: Any) -> None:
        _stopped_state_is_consistent_or_refused(job, old, tmp_path)
        job.set_ephemeral_database(new)
        _all_on(job, new)
        _run(job, how)
        _all_on(job, new)
        _results_in(job, new, old)

    _sweep(given, recover)


@pytest.mark.parametrize("how", ["sync", "async"])
@pytest.mark.parametrize("given", [False, True], ids=["default", "given"])
def test_a_compile_after_a_stopped_setter_gives_every_node_the_new_database(
    given: bool, how: str, tmp_path: Path
) -> None:
    """(c) A compile that completes finishes the switch: the switched nodes are not
    kept as nodes with a database of their own, and a new node takes the new one."""

    def recover(job: PipelineJob, old: Any, new: Any) -> None:
        marked = _stopped_state_is_consistent_or_refused(job, old, tmp_path)
        with job:
            divide.pod(job.nodes["input"], label="quotient", ephemeral=True)
        job.compile()
        _all_on(job, new if marked else old)
        _run(job, how)
        _all_on(job, new if marked else old)
        if marked:
            assert any("divide" in path for path in new.list_table_paths())
            assert not any("divide" in path for path in old.list_table_paths())

    _sweep(given, recover)


@pytest.mark.parametrize("given", [False, True], ids=["default", "given"])
def test_a_compile_with_nothing_new_finishes_a_stopped_setter(
    given: bool, tmp_path: Path
) -> None:
    """A compile with no new step completes the switch as well."""

    def recover(job: PipelineJob, old: Any, new: Any) -> None:
        marked = _stopped_state_is_consistent_or_refused(job, old, tmp_path)
        job.compile()
        _all_on(job, new if marked else old)
        saved = tmp_path / "saved.json"
        job.save(saved)
        saved.unlink()

    _sweep(given, recover)


def test_a_refused_setter_leaves_no_mark(tmp_path: Path) -> None:
    """A setter refused by its checks changes nothing and marks nothing."""
    job, old = _compiled_job(given=False)
    with pytest.raises(ValueError, match="ephemeral"):
        job.set_ephemeral_database(None)
    _all_on(job, old)
    job.run()
    job.save(tmp_path / "job.json")


# Review of PR 745 at 88793ee (ITL-2184): recovery from a stopped setter must leave
# every node's reference AND writer on the database the job selects, whichever one
# the recovery selects, and a compile must neither refuse a node still holding the
# job's previous database nor fail on a detach owed when it adds an ephemeral step.


def _results_only_in(job: PipelineJob, selected: Any, *others: Any) -> None:
    """The run wrote the ephemeral results to ``selected`` and to none of ``others``."""
    for name in ("_add", "_multiply"):
        assert any(name in path for path in selected.list_table_paths()), name
        for other in others:
            assert not any(name in path for path in other.list_table_paths()), name
    for label in LABELS:
        assert job.nodes[label].as_table().num_rows == 3


@pytest.mark.parametrize("how", ["sync", "async"])
@pytest.mark.parametrize("given", [False, True], ids=["default", "given"])
@pytest.mark.parametrize("selected", ["new", "previous", "third"])
def test_a_recovery_selecting_any_database_puts_every_writer_on_it(
    selected: str, given: bool, how: str, tmp_path: Path
) -> None:
    """A setter stopped at any line (a node's writer replaced before its reference
    included), then a setter selecting the new, the previous or a third database:
    every node names and writes to the selected one, and the results land there."""

    def recover(job: PipelineJob, old: Any, new: Any) -> None:
        _stopped_state_is_consistent_or_refused(job, old, tmp_path)
        third = InMemoryArrowDatabase()
        choice = {"new": new, "previous": old, "third": third}[selected]
        job.set_ephemeral_database(choice)
        _all_on(job, choice)
        _run(job, how)
        _all_on(job, choice)
        _results_only_in(
            job, choice, *(db for db in (old, new, third) if db is not choice)
        )

    _sweep(given, recover)


@pytest.mark.parametrize("how", ["sync", "async"])
@pytest.mark.parametrize("given", [False, True], ids=["default", "given"])
def test_a_compile_rebuilding_nodes_after_a_stopped_setter_completes(
    given: bool, how: str, tmp_path: Path
) -> None:
    """Every step recorded again with another pod object after a stopped setter: a
    node the setter had not reached holds the job's previous database, which is the
    job's, not the node's own, so the compile rebuilds it and finishes the switch."""

    def recover(job: PipelineJob, old: Any, new: Any) -> None:
        marked = _stopped_state_is_consistent_or_refused(job, old, tmp_path)
        source = job.sources["input"]
        again = (
            (function_pod(output_keys="total")(_add), "total", True),
            (function_pod(output_keys="product")(_multiply), "product", True),
            (function_pod(output_keys="difference")(_subtract), "difference", False),
        )
        with job:
            for pod, label, ephemeral in again:
                pod.pod(source, label=label, ephemeral=ephemeral)
        job.compile()
        for pod, label, _ in again:
            assert job.nodes[label].producer is pod.pod
        selected = new if marked else old
        _all_on(job, selected)
        _run(job, how)
        _all_on(job, selected)
        _results_only_in(
            job, selected, *(db for db in (old, new) if db is not selected)
        )

    _sweep(given, recover)


@pytest.mark.parametrize("how", ["sync", "async"])
def test_a_compile_adding_an_ephemeral_step_completes_a_stopped_detach(
    how: str, tmp_path: Path
) -> None:
    """A detach (``set_ephemeral_database(None)``) stopped at any line on a job with
    no ephemeral step, then a compile adding one: the new step takes a new database
    of the job's own, as after a detach that completed, and every node agrees."""
    at = 1
    marked = 0
    while True:
        source = _source()
        job = PipelineJob("job", InMemoryArrowDatabase(), auto_compile=False)
        given = InMemoryArrowDatabase()
        job.set_ephemeral_database(given)
        with job:
            add.pod(source, label="total")
            multiply.pod(source, label="product")
        job.compile()
        with _LineInterruption(SWEPT, at) as interruption:
            try:
                job.set_ephemeral_database(None)
            except KeyboardInterrupt:
                assert interruption.fired
        if not interruption.fired:
            break
        stopped = _marked(job, tmp_path)
        with job:
            divide.pod(source, label="quotient", ephemeral=True)
        job.compile()
        selected = job.ephemeral_database
        assert selected is not None
        if stopped:
            assert selected is not given
            marked += 1
        else:
            assert selected is given
        _all_on(job, selected)
        _run(job, how)
        _all_on(job, selected)
        assert any("divide" in path for path in selected.list_table_paths())
        if stopped:
            assert not any("divide" in path for path in given.list_table_paths())
        at += 1
    assert marked > 2, "the sweep never reached the switch"
