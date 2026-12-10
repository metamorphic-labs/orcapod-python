"""Compiling new steps keeps the job's existing nodes and what is attached to them.

ITL-2122: a compile used to rebuild every node, so a database attached to a node
(``node.attach_databases``), a node config or an ephemeral database was dropped
silently, and later runs wrote that node's results to the job's default store.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pyarrow as pa
import pytest

from orcapod import Pipeline, PipelineJob, function_pod
from orcapod.databases import InMemoryArrowDatabase
from orcapod.pipeline import AsyncPipelineOrchestrator
from orcapod.side_effects import SideEffectPod, tap_pod
from orcapod.sources import ArrowTableSource
from orcapod.types import CacheMode, NodeConfig

CALLS: list[str] = []


@function_pod(output_keys="total")
def counted_total(x: int, y: int) -> int:
    """Add the inputs, counting each call."""
    CALLS.append("total")
    return x + y


@function_pod(output_keys="product")
def counted_product(x: int, y: int) -> int:
    """Multiply the inputs, counting each call."""
    CALLS.append("product")
    return x * y


@function_pod(output_keys="doubled")
def counted_doubled(total: int) -> int:
    """Double a total, counting each call."""
    CALLS.append("doubled")
    return 2 * total


@pytest.fixture(autouse=True)
def _reset_calls() -> None:
    CALLS.clear()


def _source() -> ArrowTableSource:
    schema = pa.schema(
        [
            pa.field("site", pa.large_string(), nullable=False),
            pa.field("trial", pa.int64(), nullable=False),
            pa.field("x", pa.int64(), nullable=False),
            pa.field("y", pa.int64(), nullable=False),
        ]
    )
    table = pa.table(
        {"site": ["a", "b", "a"], "trial": [1, 1, 2], "x": [1, 2, 3], "y": [4, 5, 6]},
        schema=schema,
    )
    return ArrowTableSource(
        table, tag_columns=["trial", "site"], tag_only_columns=True, source_id="input"
    )


def _run(job: PipelineJob, runner: str) -> None:
    if runner == "run_async":
        asyncio.run(job.run_async())
    else:
        orchestrator = AsyncPipelineOrchestrator() if runner == "async" else None
        job.run(orchestrator=orchestrator)


def _paths_naming(database: InMemoryArrowDatabase, name: str) -> list[tuple[str, ...]]:
    return [path for path in database.list_table_paths() if name in path]


def _add_second_step(job: PipelineJob, source: ArrowTableSource, shape: str) -> None:
    """Record a step disjoint from ``total``, or one that reads it."""
    with job:
        if shape == "disjoint":
            counted_product.pod(source, label="product")
        else:
            counted_doubled.pod(job.nodes["total"], label="doubled")


@pytest.mark.parametrize("runner", ["sync", "async", "run_async"])
@pytest.mark.parametrize("shape", ["disjoint", "downstream"])
def test_attached_result_database_survives_a_compile(runner: str, shape: str) -> None:
    """The node keeps its store; its stored results are found, not recomputed."""
    default = InMemoryArrowDatabase()
    attached = InMemoryArrowDatabase()
    source = _source()
    job = PipelineJob("job", default, auto_compile=False)
    with job:
        counted_total.pod(source, label="total")
    job.compile()
    node = job.nodes["total"]
    node.attach_databases(
        pipeline_database=attached, result_database=attached.at("results")
    )
    _run(job, runner)
    assert CALLS.count("total") == 3

    _add_second_step(job, source, shape)
    job.compile()

    assert job.nodes["total"] is node
    # As a rebuilt node would, the kept node holds no run: the next run reads the
    # results again, from the node's own store.
    assert node.as_table().num_rows == 0
    _run(job, runner)
    assert CALLS.count("total") == 3
    assert job.nodes["total"].as_table().num_rows == 3
    assert _paths_naming(default, "counted_total") == []
    assert _paths_naming(attached, "counted_total") != []
    second = "counted_product" if shape == "disjoint" else "counted_doubled"
    assert _paths_naming(default, second) != []
    assert _paths_naming(attached, second) == []


@pytest.mark.parametrize("runner", ["sync", "async"])
def test_auto_compile_keeps_the_attachment(runner: str) -> None:
    """A recording block that compiles on exit keeps the node as well."""
    default = InMemoryArrowDatabase()
    attached = InMemoryArrowDatabase()
    source = _source()
    job = PipelineJob("job", default)
    with job:
        counted_total.pod(source, label="total")
    node = job.nodes["total"]
    node.attach_databases(pipeline_database=attached)
    with job:
        counted_product.pod(source, label="product")
    assert job.nodes["total"] is node
    _run(job, runner)
    assert _paths_naming(default, "counted_total") == []
    assert _paths_naming(attached, "counted_total") != []


def test_operator_cache_and_node_settings_survive_a_compile() -> None:
    """An operator's own log and cache mode, a node config and an ephemeral store."""
    default = InMemoryArrowDatabase()
    attached = InMemoryArrowDatabase()
    ephemeral = InMemoryArrowDatabase()
    source = _source()
    job = PipelineJob("job", default, auto_compile=False)
    with job:
        selected = source.select_data_columns(["x", "y"], label="selected")
        counted_total.pod(selected, label="total")
    job.compile()
    operator = job.nodes["selected"]
    function = job.nodes["total"]
    operator.attach_databases(pipeline_database=attached, cache_mode=CacheMode.LOG)
    config = NodeConfig(is_result_ephemeral=True)
    job.apply_node_config(config)
    job.set_ephemeral_database(ephemeral)

    _add_second_step(job, source, "disjoint")
    job.compile()

    assert job.nodes["selected"] is operator
    assert job.nodes["total"] is function
    assert operator.cache_mode == CacheMode.LOG
    assert function.node_config == config
    assert function.ephemeral_result_database is ephemeral
    job.run()
    # The operator logged to its own store; the new results went to the ephemeral one.
    assert attached.list_table_paths() != []
    assert _paths_naming(ephemeral, "counted_total") != []


def test_a_compile_that_adds_nothing_keeps_every_node() -> None:
    """Compiling twice keeps every node object, slots included."""
    job = PipelineJob("job", InMemoryArrowDatabase(), auto_compile=False)
    with job:
        counted_total.pod(_source(), label="total")
    job.compile()
    before = dict(job.nodes)
    slots = list(job.sources)
    job.compile()
    assert all(job.nodes[label] is node for label, node in before.items())
    assert list(job.sources) == slots


def test_extending_a_loaded_job_refuses_to_drop_an_attachment(tmp_path: Path) -> None:
    """A loaded job's nodes are rebuilt by its first extension: refused, not dropped."""
    database = InMemoryArrowDatabase()
    attached = InMemoryArrowDatabase()
    source = _source()
    with PipelineJob("view", database) as original:
        _ = source.map_data(x="reading", y="mass", label="left")
    path = tmp_path / "view.json"
    original.save(path)
    restored = PipelineJob.load(path, database)
    restored.bind(sources={"input": source})
    node = restored.nodes["left"]
    node.attach_databases(pipeline_database=attached, cache_mode=CacheMode.LOG)

    with pytest.raises(ValueError, match="'left'.*attach"):
        with restored:
            _ = restored.left.map_data(reading="value", label="renamed")

    assert restored.nodes["left"] is node
    assert node.cache_mode == CacheMode.LOG


def _noted(x: int, y: int) -> None:
    """A side effect that does nothing."""


@pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning")
def test_a_blueprint_with_a_side_effect_step_compiles_again() -> None:
    """A blueprint keeps its side-effect node across compiles and recording blocks.

    CodeRabbit on #742: a kept blueprint ``SideEffectNode`` has no ``clear_cache()``.
    """
    tap = tap_pod(_noted)
    assert isinstance(tap, SideEffectPod)
    source = _source()
    pipeline = Pipeline("blueprint", auto_compile=False)
    with pipeline:
        tap.process(source, label="noted")
    pipeline.compile()
    noted = pipeline.nodes["noted"]
    pipeline.compile()
    assert pipeline.nodes["noted"] is noted

    with pipeline:
        counted_total.pod(source, label="total")
    pipeline.compile()
    assert pipeline.nodes["noted"] is noted
    assert sorted(pipeline.nodes) == ["input", "noted", "total"]


def test_repeated_compiles_keep_only_the_views_a_node_holds() -> None:
    """Views no node holds any more are dropped; a kept node's are still the job's.

    CodeRabbit on #742: every compile used to add two views to the job's list.
    """
    job = PipelineJob("job", InMemoryArrowDatabase(), auto_compile=False)
    source = _source()
    with job:
        function_pod(output_keys="total")(_total_of).pod(source, label="total")
    job.compile()
    for _ in range(5):
        job.compile()
    with job:
        counted_product.pod(source, label="product")
    job.compile()
    for _ in range(5):
        job.compile()

    # The views of the first compile (held by "total") and the second ("product").
    assert len(job._attached_views) == 4  # pyright: ignore[reportPrivateUsage]  # the list under test
    # A node rebuilt under another pod object still finds its views the job's own.
    again = function_pod(output_keys="total")(_total_of)
    with job:
        again.pod(source, label="total")
    job.compile()
    assert job.nodes["total"].producer is again.pod


def _total_of(x: int, y: int) -> int:
    """Add the inputs."""
    return x + y


def test_an_ephemeral_database_shared_with_the_job_is_not_dropped() -> None:
    """An ephemeral database is the node's own, even the job's own result database.

    CodeRabbit on #742: one that is the job's separately given result database
    counted as the job's, so a rebuild dropped it silently.
    """
    results = InMemoryArrowDatabase()
    job = PipelineJob(
        "job", InMemoryArrowDatabase(), result_database=results, auto_compile=False
    )
    source = _source()
    with job:
        function_pod(output_keys="total")(_total_of).pod(source, label="total")
    job.compile()
    node = job.nodes["total"]
    job.set_ephemeral_database(results)

    again = function_pod(output_keys="total")(_total_of)
    with pytest.raises(ValueError, match="'total'.*attach"):
        with job:
            again.pod(source, label="total")
        job.compile()
    assert node.ephemeral_result_database is results
