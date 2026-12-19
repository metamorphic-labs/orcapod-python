"""A switch of the ephemeral database drops what came from the previous one.

Review items on PR 745 (ITL-2184), Codex review of 55316be:

1. A node that ran on database A and was switched to an empty database B kept its
   held run and its in-memory results: a full run held the node (B stayed empty), a
   load-only run returned A's rows, and a warmed ``stored_source()`` still returned A's
   rows after ``check_for_new_data()``. A switch now clears the node as
   ``clear_cache()`` does, so the next run computes or loads from B only, and a
   stored-result source reads again.
2. The node setter on a node a job owns changes the job: it marks the job before
   the writer and the reference change, so an interruption leaves the job marked.
5. Importing the first ephemeral step from a template into a job with two retained
   function nodes, stopped before the second is attached, left the job unmarked on
   two databases; the attachment now marks the job first.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from orcapod import PipelineJob, function_pod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.databases import InMemoryArrowDatabase
from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
from orcapod.sources import DictSource

from .test_ephemeral_interrupted_switch import _LineInterruption, _marked

EPHEMERAL = ("total", "product")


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


def _warmed_job(how: str) -> tuple[PipelineJob, Any]:
    """A job with two ephemeral steps and one that is not, run on database A."""
    source = _source()
    first = InMemoryArrowDatabase()
    job = PipelineJob("job", InMemoryArrowDatabase(), auto_compile=False)
    job.set_ephemeral_database(first)
    with job:
        add.pod(source, label="total", ephemeral=True)
        multiply.pod(source, label="product", ephemeral=True)
        subtract.pod(source, label="difference")
    job.compile()
    _run(job, how)
    for label in EPHEMERAL:
        assert job.nodes[label].as_table().num_rows == 3
    return job, first


def _run(job: PipelineJob, how: str, *, load_only: bool = False) -> None:
    """Run the job synchronously, asynchronously, or node by node."""
    if how == "sync":
        job.run(load_only=load_only)
    elif how == "async":
        asyncio.run(
            job.run_async(orchestrator=AsyncPipelineOrchestrator(), load_only=load_only)
        )
    else:
        for label in (*EPHEMERAL, "difference"):
            job.nodes[label].run(load_only=load_only)


def _switch(job: PipelineJob, database: Any, setter: str) -> None:
    """Switch every function node to ``database`` through the job or the nodes."""
    if setter == "job":
        job.set_ephemeral_database(database)
    else:
        for node in job.nodes.values():
            if isinstance(node, FunctionJobNode):
                node.set_ephemeral_database(database)


def _holds(database: Any, name: str) -> bool:
    """Whether ``database`` holds a result table of the function ``name``."""
    return any(name in path for path in database.list_table_paths())


@pytest.mark.parametrize("setter", ["job", "node"])
@pytest.mark.parametrize("how", ["sync", "async", "node"])
def test_a_full_run_after_a_switch_computes_into_the_new_database(
    how: str, setter: str
) -> None:
    """Warmed on A, switched to an empty B: the next full run computes every
    ephemeral result into B."""
    job, first = _warmed_job(how)
    second = InMemoryArrowDatabase()
    _switch(job, second, setter)
    for label in EPHEMERAL:
        # The switch dropped the run held from A and the in-memory results a
        # replanned run could reuse: nothing is held.
        node = job.nodes[label]
        assert isinstance(node, FunctionJobNode)
        assert node.as_table().num_rows == 0
        assert not node._cached_output_datas  # pyright: ignore[reportPrivateUsage]  # the in-memory results
    _run(job, how)
    for name in ("_add", "_multiply"):
        assert _holds(second, name), name
    for label in EPHEMERAL:
        assert job.nodes[label].as_table().num_rows == 3
    assert _holds(first, "_add")


@pytest.mark.parametrize("setter", ["job", "node"])
@pytest.mark.parametrize("how", ["sync", "async", "node"])
def test_a_load_only_run_after_a_switch_loads_nothing_from_the_old_database(
    how: str, setter: str
) -> None:
    """Warmed on A, switched to an empty B: a load-only run loads from B only, so
    the ephemeral steps hold no row."""
    job, _first = _warmed_job(how)
    second = InMemoryArrowDatabase()
    _switch(job, second, setter)
    _run(job, how, load_only=True)
    for label in EPHEMERAL:
        assert job.nodes[label].as_table().num_rows == 0
    assert not second.list_table_paths()


@pytest.mark.parametrize("setter", ["job", "node"])
def test_a_switch_back_reads_the_old_database_again(setter: str) -> None:
    """A switch to B and back to A: a load-only run loads A's results again."""
    job, first = _warmed_job("sync")
    _switch(job, InMemoryArrowDatabase(), setter)
    _switch(job, first, setter)
    job.run(load_only=True)
    for label in EPHEMERAL:
        assert job.nodes[label].as_table().num_rows == 3


@pytest.mark.parametrize("setter", ["job", "node"])
@pytest.mark.parametrize("how", ["sync", "async"])
def test_a_warmed_stored_result_source_reads_again_after_a_switch(
    how: str, setter: str
) -> None:
    """A stored-result source read before the switch reads the new database after
    ``check_for_new_data()``: B holds nothing, so it presents no row."""
    job, _first = _warmed_job(how)
    sources = {label: job.nodes[label].stored_source() for label in EPHEMERAL}
    for source in sources.values():
        assert source.as_table().num_rows == 3
    _switch(job, InMemoryArrowDatabase(), setter)
    for label, source in sources.items():
        source.check_for_new_data()
        assert source.as_table().num_rows == 0, label


def test_the_same_database_keeps_the_held_run() -> None:
    """Setting the database a node already has changes nothing: its run stays held."""
    job, first = _warmed_job("sync")
    job.set_ephemeral_database(first)
    for label in EPHEMERAL:
        assert job.nodes[label].as_table().num_rows == 3


def test_a_node_setter_stopped_at_any_line_leaves_its_job_marked(
    tmp_path: Path,
) -> None:
    """The node setter on a node a job owns marks the job before it changes the
    writer or the reference: stopped at any later line, the job refuses a save."""
    code = (
        FunctionJobNode.set_ephemeral_database.__code__,
        FunctionJobNode._switch_ephemeral_database.__code__,  # pyright: ignore[reportPrivateUsage]  # the switch the setter runs
    )
    at = 1
    marked = 0
    while True:
        job, first = _warmed_job("sync")
        node = job.nodes["total"]
        assert isinstance(node, FunctionJobNode)
        second = InMemoryArrowDatabase()
        with _LineInterruption(code, at) as interruption:
            try:
                node.set_ephemeral_database(second)
            except KeyboardInterrupt:
                assert interruption.fired
        if not interruption.fired:
            break
        pod = node._ephemeral_cached_pod  # pyright: ignore[reportPrivateUsage]  # the writer
        writer = None if pod is None else pod.result_database
        if _marked(job, tmp_path):
            with pytest.raises(RuntimeError, match="interrupted"):
                job.compile()
            marked += 1
        else:
            # Unmarked: the node is entirely on the previous database.
            assert node.ephemeral_result_database is first
            assert writer is first
        at += 1
    assert marked > 2, "the sweep never reached the switch"
    # A completed node setter leaves the job unmarked.
    job, _first = _warmed_job("sync")
    job.nodes["total"].set_ephemeral_database(InMemoryArrowDatabase())  # pyright: ignore[reportAttributeAccessIssue]  # a function node
    assert not _marked(job, tmp_path)


def _template(tmp_path: Path) -> Path:
    """A saved template with one ephemeral step, over a CSV file."""
    from orcapod.sources import CSVSource

    rows = tmp_path / "rows.csv"
    rows.write_text("site,trial,x,y\na,1,1,4\nb,1,2,5\n")
    source = CSVSource(
        str(rows),
        tag_columns=["site", "trial"],
        tag_only_columns=True,
        source_id="template_rows",
    )
    template = PipelineJob("template", InMemoryArrowDatabase())
    with template:
        subtract.pod(source, label="imported", ephemeral=True)
    path = tmp_path / "template.json"
    template.save(path)
    return path


def _retaining_job() -> PipelineJob:
    """A compiled job with two function nodes and no ephemeral database."""
    source = _source()
    job = PipelineJob("job", InMemoryArrowDatabase())
    with job:
        add.pod(source, label="total")
        multiply.pod(source, label="product")
    assert job.ephemeral_database is None
    return job


def test_a_template_import_stopped_at_any_line_leaves_no_unmarked_mixture(
    tmp_path: Path,
) -> None:
    """The first ephemeral step imported into a job with two retained function nodes:
    stopped at any line, the job is either marked or has every function node on its
    ephemeral database (none, before the import changed the job)."""
    path = _template(tmp_path)
    code = (
        PipelineJob._add_saved_template.__code__,  # pyright: ignore[reportPrivateUsage]  # the import's attachment
        FunctionJobNode.set_ephemeral_database.__code__,
        FunctionJobNode._switch_ephemeral_database.__code__,  # pyright: ignore[reportPrivateUsage]  # the switch the setter runs
    )
    at = 1
    marked = 0
    while True:
        job = _retaining_job()
        retained = [job.nodes["total"], job.nodes["product"]]
        with _LineInterruption(code, at) as interruption:
            try:
                job.add_from_template(path)
            except KeyboardInterrupt:
                assert interruption.fired
        if not interruption.fired:
            break
        if _marked(job, tmp_path):
            with pytest.raises(RuntimeError, match="interrupted"):
                job.compile()
            marked += 1
        else:
            for node in retained:
                assert isinstance(node, FunctionJobNode)
                assert node.ephemeral_result_database is job.ephemeral_database
            assert job.run().ok
        at += 1
    assert marked > 2, "the sweep never reached the attachment"
    # A completed import leaves the job unmarked, every node on one database.
    job = _retaining_job()
    job.add_from_template(path)
    assert not _marked(job, tmp_path)
    for node in job.nodes.values():
        if isinstance(node, FunctionJobNode):
            assert node.ephemeral_result_database is job.ephemeral_database
