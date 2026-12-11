"""An interrupted compile leaves no ephemeral node without the job's ephemeral database.

Review of PR 745 (ITL-2184): a compile stopped after its nodes were published, before
the job's ephemeral database reached them, was cleared by ``job.bind(database=...)``,
which gives the nodes the job's databases but not its ephemeral database. A new
ephemeral node then kept the private in-memory database it was built with, so its
results went there instead of to ``job.ephemeral_database``.

The rule (developer decision INTERRUPT-B; ITL-2202 for the mark, ITL-2210 for the
whole rule): an interrupted compile leaves the job marked, and every kind of run, a
template import, a save and a publish are refused. Since the merge with ITL-2210 the
bind is refused too, so nothing clears the mark. Recovery is not part of this PR
(ITL-2212).
"""

from __future__ import annotations

import asyncio
import sys
from collections.abc import Callable
from pathlib import Path
from types import FrameType
from typing import Any
from unittest import mock

import pytest

from orcapod import PipelineJob, PipelineRepository, function_pod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.databases import InMemoryArrowDatabase
from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
from orcapod.sources import DictSource


@function_pod(output_keys="total")
def add(x: int, y: int) -> int:
    """Add the inputs."""
    return x + y


@function_pod(output_keys="product")
def multiply(x: int, y: int) -> int:
    """Multiply the inputs."""
    return x * y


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


def _interrupt_views_of(label: str) -> Any:
    """Stop the job's install of the database views at node ``label``."""
    install = FunctionJobNode._attach_databases  # pyright: ignore[reportPrivateUsage]  # the install step interrupted

    def interrupted(node: FunctionJobNode, *args: Any, **kwargs: Any) -> None:
        if "pipeline_database" in kwargs and node.label == label:
            raise KeyboardInterrupt
        install(node, *args, **kwargs)

    return mock.patch.object(FunctionJobNode, "_attach_databases", interrupted)


def _interrupt_ephemeral_of(label: str) -> Any:
    """Stop the job's attachment of its ephemeral database at node ``label``.

    Only the job's attachment is stopped, not the one a node's constructor makes
    (which replaces no database).
    """
    attach = FunctionJobNode.set_ephemeral_database

    def interrupted(node: FunctionJobNode, database: Any) -> None:
        if node.label == label and node.ephemeral_result_database is not None:
            raise KeyboardInterrupt
        attach(node, database)

    return mock.patch.object(FunctionJobNode, "set_ephemeral_database", interrupted)


def _interrupt_job_attachment() -> Any:
    """Stop the job's ephemeral attachment before it starts."""

    def interrupted(self: PipelineJob, **kwargs: Any) -> None:
        raise KeyboardInterrupt

    return mock.patch.object(PipelineJob, "_attach_ephemeral_database", interrupted)


INTERRUPTIONS: dict[str, Callable[[], Any]] = {
    "database-views": lambda: _interrupt_views_of("product"),
    "before-ephemeral-attachment": _interrupt_job_attachment,
    "ephemeral-attachment": lambda: _interrupt_ephemeral_of("product"),
}


def _interrupted_job(interruption: str, given: bool) -> tuple[PipelineJob, Any]:
    """A job whose compile of an ephemeral step ``product`` was interrupted.

    Args:
        interruption: A key of ``INTERRUPTIONS``.
        given: Whether the job was given its ephemeral database.

    Returns:
        The job and its database.
    """
    source = _source()
    database = InMemoryArrowDatabase()
    job = PipelineJob("job", database, auto_compile=False)
    if given:
        job.set_ephemeral_database(InMemoryArrowDatabase())
    with job:
        add.pod(source, label="total", ephemeral=True)
    job.compile()
    with job:
        multiply.pod(source, label="product", ephemeral=True)
    with INTERRUPTIONS[interruption](), pytest.raises(KeyboardInterrupt):
        job.compile()
    return job, database


def _run(job: PipelineJob, how: str) -> None:
    """Run the job as ``how`` says: ``sync`` or ``async``."""
    if how == "sync":
        job.run()
    else:
        asyncio.run(job.run_async(orchestrator=AsyncPipelineOrchestrator()))


def _refuses_every_run(job: PipelineJob, tmp_path: Path) -> None:
    """Every kind of run, a template import, a save and a publish are refused."""
    refused = pytest.raises(RuntimeError, match="interrupted")
    with refused:
        job.run()
    with refused:
        job.run(load_only=True)
    with refused:
        asyncio.run(job.run_async(orchestrator=AsyncPipelineOrchestrator()))
    with refused:
        job.nodes["product"].run()
    with refused:
        job.nodes["product"].run(load_only=True)
    with refused:
        job.add_from_template(tmp_path / "template.json")
    with refused:
        job.save(tmp_path / "job.json")
    with refused:
        PipelineRepository(InMemoryArrowDatabase()).publish(job)
    assert not (tmp_path / "job.json").exists()


@pytest.mark.parametrize("interruption", list(INTERRUPTIONS))
@pytest.mark.parametrize("given", [False, True], ids=["default", "given"])
def test_an_interrupted_compile_leaves_the_job_marked(
    interruption: str, given: bool, tmp_path: Path
) -> None:
    """Every kind of run is refused, and so is a bind, which clears nothing."""
    job, database = _interrupted_job(interruption, given)
    _refuses_every_run(job, tmp_path)
    with pytest.raises(RuntimeError, match="interrupted while compiling"):
        job.bind(database=database)
    _refuses_every_run(job, tmp_path)


# --- Review of f5f0a21: every line of the attachment, with or without a database -----
#
# A job with no database marked nothing: the compile's checks returned before the
# mark, so after an interrupted attachment and a bind the runs were allowed and the
# new node kept the private database it was built with.


class _LineInterruption:
    """Raise ``KeyboardInterrupt`` at the ``at``-th line run inside ``code``.

    Only calls that ``applies`` accepts (by their frame) count. ``fired`` says
    whether the interruption happened: a sweep stops when it no longer does.
    """

    def __init__(
        self, code: Any, at: int, applies: Callable[[FrameType], bool] = lambda _: True
    ) -> None:
        self.code = code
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
        if event != "call" or frame.f_code is not self.code or self.fired:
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


def _setter_of_product(frame: FrameType) -> bool:
    """The job's call of the setter on ``product``, not its constructor's."""
    node = frame.f_locals["self"]
    return node.label == "product" and node.ephemeral_result_database is not None


SWEPT: dict[str, tuple[Any, Callable[[FrameType], bool]]] = {
    "node-setter": (
        FunctionJobNode.set_ephemeral_database.__code__,
        _setter_of_product,
    ),
    "job-attachment": (
        PipelineJob._attach_ephemeral_database.__code__,  # pyright: ignore[reportPrivateUsage]  # the attachment swept line by line
        lambda _: True,
    ),
}


def _job_interrupted_at(
    swept: str, at: int, given: bool, with_database: bool
) -> tuple[PipelineJob, bool]:
    """A job whose compile of ``product`` was stopped at line ``at`` of ``swept``.

    Returns:
        The job and whether the interruption happened (a line past the end does
        not stop the compile).
    """
    source = _source()
    job = PipelineJob(
        "job", InMemoryArrowDatabase() if with_database else None, auto_compile=False
    )
    if given:
        job.set_ephemeral_database(InMemoryArrowDatabase())
    with job:
        add.pod(source, label="total", ephemeral=True)
    job.compile()
    with job:
        multiply.pod(source, label="product", ephemeral=True)
    code, applies = SWEPT[swept]
    with _LineInterruption(code, at, applies) as interruption:
        try:
            job.compile()
        except KeyboardInterrupt:
            assert interruption.fired
    return job, interruption.fired


def _results_only_in_the_ephemeral_database(job: PipelineJob) -> None:
    """Both steps name, and write to, the job's ephemeral database only."""
    ephemeral = job.ephemeral_database
    assert ephemeral is not None
    for label in ("total", "product"):
        node = job.nodes[label]
        assert isinstance(node, FunctionJobNode)
        assert node.ephemeral_result_database is ephemeral, label
        pod = node._ephemeral_cached_pod  # pyright: ignore[reportPrivateUsage]  # the writer, checked against the name
        assert pod is not None
        assert pod.result_database is ephemeral, label
    assert any("multiply" in path for path in ephemeral.list_table_paths())
    assert job.nodes["product"].as_table().num_rows == 3
    database = job._database  # pyright: ignore[reportPrivateUsage]  # the regular database holds no ephemeral result
    if database is not None:
        assert not any(
            "multiply" in path and "rdb_v1" in path
            for path in database.list_table_paths()
        )


@pytest.mark.parametrize("with_database", [False, True], ids=["no-db", "db"])
@pytest.mark.parametrize("given", [False, True], ids=["default", "given"])
@pytest.mark.parametrize("swept", list(SWEPT))
def test_an_attachment_stopped_at_any_line_leaves_the_job_marked(
    swept: str, given: bool, with_database: bool, tmp_path: Path
) -> None:
    """Stopped at every line of the attachment: every kind of run is refused, and
    so is a bind (ITL-2210)."""
    at = 1
    while True:
        job, fired = _job_interrupted_at(swept, at, given, with_database)
        if not fired:
            break
        _refuses_every_run(job, tmp_path)
        with pytest.raises(RuntimeError, match="interrupted"):
            job.bind(database=InMemoryArrowDatabase())
        _refuses_every_run(job, tmp_path)
        at += 1
    assert at > 2, "the sweep never reached the swept code"


@pytest.mark.parametrize("how", ["sync", "async"])
@pytest.mark.parametrize("with_database", [False, True], ids=["no-db", "db"])
@pytest.mark.parametrize("given", [False, True], ids=["default", "given"])
def test_a_compile_adding_an_ephemeral_step_stores_its_results_in_the_ephemeral_database(
    given: bool, with_database: bool, how: str
) -> None:
    """Uninterrupted, the new step names and writes to the job's ephemeral database."""
    source = _source()
    job = PipelineJob(
        "job", InMemoryArrowDatabase() if with_database else None, auto_compile=False
    )
    if given:
        job.set_ephemeral_database(InMemoryArrowDatabase())
    with job:
        add.pod(source, label="total", ephemeral=True)
    job.compile()
    with job:
        multiply.pod(source, label="product", ephemeral=True)
    job.compile()
    if not with_database:
        # A run needs a regular database; the ephemeral results never go there.
        job.bind(database=InMemoryArrowDatabase())
    _run(job, how)
    _results_only_in_the_ephemeral_database(job)
