"""A switch back to a database, and a first attachment of one (ITL-2184).

Review items on PR 745 (ITL-2184), Codex re-check of e82701622:

2. Warmed on A, switched to an empty B, a full run on B, then back to A: a
   load-only run holds no row although A still holds every result, because the
   newest pipeline record of each input names a result only B holds. Whether such
   a run should serve the older record whose result A holds is ITL-2217, fixed in
   its own PR; this PR does not change it. The tests pin today's outcome: the
   inputs are skipped and counted as not stored, and no wrong row is served. When
   both PRs are merged, the second flips them to A's rows. A full run back on A finds
   A's results and computes nothing.
4. A first attachment, from no ephemeral database to one, kept a held load-only
   run that had read nothing, so another load-only run still read no row. Any
   change of the node's ephemeral database, from none included, now drops what
   the node holds, as a switch does.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from orcapod import PipelineJob
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.databases import InMemoryArrowDatabase
from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator

from .test_ephemeral_switch_drops_held_runs import (
    EPHEMERAL,
    _run,
    _source,
    _switch,
    _warmed_job,
    add,
    multiply,
    subtract,
)


@pytest.mark.parametrize("setter", ["job", "node"])
@pytest.mark.parametrize("how", ["sync", "async"])
def test_a_switch_back_after_a_full_run_elsewhere_skips_load_only(
    how: str, setter: str
) -> None:
    """A full, then B full, then back to A: a load-only run skips each ephemeral
    input and counts it as not stored; it serves no row (ITL-2217 decides whether
    it should serve A's older record instead)."""
    job, first = _warmed_job(how)
    _switch(job, InMemoryArrowDatabase(), setter)
    _run(job, how)
    _switch(job, first, setter)
    if how == "sync":
        summary = job.run(load_only=True)
    else:
        summary = asyncio.run(
            job.run_async(orchestrator=AsyncPipelineOrchestrator(), load_only=True)
        )
    assert summary.ok
    for label in EPHEMERAL:
        assert job.nodes[label].as_table().num_rows == 0, label
        node = summary.nodes[label]
        assert (node.computed, node.reused, node.not_stored) == (0, 0, 3), label


@pytest.mark.parametrize("setter", ["job", "node"])
@pytest.mark.parametrize("how", ["sync", "async", "node"])
def test_a_switch_back_after_a_full_run_elsewhere_computes_nothing(
    how: str, setter: str
) -> None:
    """Back on A, a full run finds A's results: A gains no result row."""
    job, first = _warmed_job(how)
    rows_before = {
        path: first.get_all_records(path).num_rows  # pyright: ignore[reportOptionalMemberAccess]
        for path in first.list_table_paths()
    }
    _switch(job, InMemoryArrowDatabase(), setter)
    _run(job, how)
    _switch(job, first, setter)
    _run(job, how)
    for label in EPHEMERAL:
        assert job.nodes[label].as_table().num_rows == 3, label
    rows_after = {
        path: first.get_all_records(path).num_rows  # pyright: ignore[reportOptionalMemberAccess]
        for path in first.list_table_paths()
    }
    assert rows_after == rows_before


@pytest.mark.parametrize("setter", ["job", "node"])
def test_a_stored_result_source_reads_the_old_results_after_a_switch_back(
    setter: str,
) -> None:
    """Back on A after a full run on B: the stored-result source presents A's rows."""
    job, first = _warmed_job("sync")
    _switch(job, InMemoryArrowDatabase(), setter)
    job.run()
    _switch(job, first, setter)
    for label in EPHEMERAL:
        assert job.nodes[label].as_source().as_table().num_rows == 3, label


def _reader_job(pipeline_database: Any) -> PipelineJob:
    """The producer's job, with no ephemeral step, over ``pipeline_database``:
    its nodes have no ephemeral database."""
    source = _source()
    job = PipelineJob("job", pipeline_database, auto_compile=False)
    with job:
        add.pod(source, label="total")
        multiply.pod(source, label="product")
        subtract.pod(source, label="difference")
    job.compile()
    return job


@pytest.mark.parametrize("setter", ["job", "node"])
@pytest.mark.parametrize("how", ["sync", "async"])
def test_a_first_attachment_drops_a_held_load_only_run(how: str, setter: str) -> None:
    """A reader ran load-only with no results to read; given the producer's
    ephemeral database, another load-only run loads the producer's results."""
    pipeline_database = InMemoryArrowDatabase()
    produced = InMemoryArrowDatabase()
    producer = PipelineJob("job", pipeline_database, auto_compile=False)
    producer.set_ephemeral_database(produced)
    source = _source()
    with producer:
        add.pod(source, label="total", ephemeral=True)
        multiply.pod(source, label="product", ephemeral=True)
        subtract.pod(source, label="difference")
    producer.compile()
    producer.run()

    reader = _reader_job(pipeline_database)
    _run(reader, how, load_only=True)
    for label in EPHEMERAL:
        assert reader.nodes[label].as_table().num_rows == 0, label
    _switch(reader, produced, setter)
    for label in EPHEMERAL:
        node = reader.nodes[label]
        assert isinstance(node, FunctionJobNode)
        # The attachment dropped the held load-only run.
        assert node.as_table().num_rows == 0
        assert node._run_entry_counts is None  # pyright: ignore[reportPrivateUsage]  # the held run
    _run(reader, how, load_only=True)
    for label in EPHEMERAL:
        assert reader.nodes[label].as_table().num_rows == 3, label
