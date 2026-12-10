"""An interrupted compile leaves no ephemeral node without the job's ephemeral database.

Review of PR 745 (ITL-2184): a compile stopped after its nodes were published, before
the job's ephemeral database reached them, was cleared by ``job.bind(database=...)``,
which gives the nodes the job's databases but not its ephemeral database. A new
ephemeral node then kept the private in-memory database it was built with, so its
results went there instead of to ``job.ephemeral_database``.

The rule (that of ITL-2202): only a completed compile finishes an interrupted
compile's work. Until one completes, every kind of run and a template import are
refused; a bind does not lift the refusal.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest import mock

import pytest

from orcapod import PipelineJob, function_pod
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

# The interruptions after which every node already has the job's databases: only
# the ephemeral attachment is owed, so a compile alone recovers.
AFTER_THE_VIEWS = ("before-ephemeral-attachment", "ephemeral-attachment")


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


def _results_in_the_ephemeral_database(job: PipelineJob, database: Any) -> None:
    """Both ephemeral steps hold their results in the job's ephemeral database."""
    ephemeral = job.ephemeral_database
    assert ephemeral is not None
    for label in ("total", "product"):
        node = job.nodes[label]
        assert isinstance(node, FunctionJobNode)
        assert node.ephemeral_result_database is ephemeral, label
    for name in ("add", "multiply"):
        assert any(name in path for path in ephemeral.list_table_paths()), name
    assert not any(
        "multiply" in path and "rdb_v1" in path for path in database.list_table_paths()
    )
    assert job.nodes["product"].as_table().num_rows == 3


def _refuses_every_run(job: PipelineJob, tmp_path: Path) -> None:
    """Every kind of run, and a template import, is refused until a compile."""
    refused = pytest.raises(RuntimeError, match="job.compile\\(\\)")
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


@pytest.mark.parametrize("interruption", list(INTERRUPTIONS))
@pytest.mark.parametrize("given", [False, True], ids=["default", "given"])
def test_a_bind_alone_does_not_finish_an_interrupted_compile(
    interruption: str, given: bool, tmp_path: Path
) -> None:
    """(a) After a bind, every kind of run is still refused."""
    job, database = _interrupted_job(interruption, given)
    job.bind(database=database)
    _refuses_every_run(job, tmp_path)


@pytest.mark.parametrize("how", ["sync", "async"])
@pytest.mark.parametrize("interruption", list(INTERRUPTIONS))
@pytest.mark.parametrize("given", [False, True], ids=["default", "given"])
def test_a_bind_then_a_compile_gives_the_ephemeral_database(
    interruption: str, given: bool, how: str
) -> None:
    """(b) A bind, then a compile: the run holds its results in the job's database."""
    job, database = _interrupted_job(interruption, given)
    job.bind(database=database)
    job.compile()
    _run(job, how)
    _results_in_the_ephemeral_database(job, database)


@pytest.mark.parametrize("how", ["sync", "async"])
@pytest.mark.parametrize("interruption", AFTER_THE_VIEWS)
@pytest.mark.parametrize("given", [False, True], ids=["default", "given"])
def test_a_compile_alone_finishes_an_interrupted_ephemeral_attachment(
    interruption: str, given: bool, how: str, tmp_path: Path
) -> None:
    """(c) Interrupted after the views: a compile alone recovers, with no bind."""
    job, database = _interrupted_job(interruption, given)
    _refuses_every_run(job, tmp_path)
    job.compile()
    _run(job, how)
    _results_in_the_ephemeral_database(job, database)


@pytest.mark.parametrize("given", [False, True], ids=["default", "given"])
def test_a_compile_alone_is_refused_while_the_views_are_missing(given: bool) -> None:
    """Interrupted before every node had the job's databases, a bind is needed first
    (ITL-2122)."""
    job, _ = _interrupted_job("database-views", given)
    with pytest.raises(RuntimeError, match="compile was interrupted"):
        job.compile()


@pytest.mark.parametrize("how", ["sync", "async"])
@pytest.mark.parametrize("interruption", list(INTERRUPTIONS))
@pytest.mark.parametrize("given", [False, True], ids=["default", "given"])
def test_an_interrupted_bind_after_an_interrupted_compile_keeps_the_attachment_owed(
    interruption: str, given: bool, how: str, tmp_path: Path
) -> None:
    """(d) A bind stopped in turn, then one that completes: still refused until a
    compile, which then gives the ephemeral database."""
    job, database = _interrupted_job(interruption, given)
    # A bind to another database installs views on every node, so it can be
    # stopped whatever the compile left; the next bind completes.
    with _interrupt_views_of("total"), pytest.raises(KeyboardInterrupt):
        job.bind(database=InMemoryArrowDatabase())
    job.bind(database=database)
    _refuses_every_run(job, tmp_path)
    job.compile()
    _run(job, how)
    _results_in_the_ephemeral_database(job, database)
