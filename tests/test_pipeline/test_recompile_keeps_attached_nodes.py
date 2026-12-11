"""Compiling new steps keeps the job's existing nodes and what is attached to them.

ITL-2122: a compile used to rebuild every node, so a database attached to a node
(``node.attach_databases``), an operator's cache mode or an ephemeral database was dropped
silently, and later runs wrote that node's results to the job's default store.
"""

from __future__ import annotations

import asyncio
import gc
import json
import sys
import weakref
from pathlib import Path
from types import FrameType
from typing import Any
from unittest import mock

import pyarrow as pa
import pytest

from orcapod import Pipeline, PipelineJob, function_pod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.operators import SelectDataColumns
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.errors import SourceSpecMismatchError
from orcapod.pipeline import AsyncPipelineOrchestrator
from orcapod.side_effects import SideEffectPod, tap_pod
from orcapod.sources import ArrowTableSource, DerivedSource, DictSource
from orcapod.types import CacheMode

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
    """Start every test with no recorded function calls."""
    CALLS.clear()


def _source() -> ArrowTableSource:
    """A three-row source with tags ``trial`` and ``site`` and data ``x`` and ``y``.

    Returns:
        The source, with source id ``input``.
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
        {"site": ["a", "b", "a"], "trial": [1, 1, 2], "x": [1, 2, 3], "y": [4, 5, 6]},
        schema=schema,
    )
    return ArrowTableSource(
        table, tag_columns=["trial", "site"], tag_only_columns=True, source_id="input"
    )


def _run(job: PipelineJob, runner: str) -> None:
    """Run ``job`` through one entry point.

    Args:
        job: The job to run.
        runner: ``"sync"`` for ``job.run()`` on the sync orchestrator, ``"async"``
            for ``job.run()`` with an ``AsyncPipelineOrchestrator``, ``"run_async"``
            for ``job.run_async()``.
    """
    if runner == "run_async":
        asyncio.run(job.run_async())
    else:
        orchestrator = AsyncPipelineOrchestrator() if runner == "async" else None
        job.run(orchestrator=orchestrator)


def _paths_naming(database: InMemoryArrowDatabase, name: str) -> list[tuple[str, ...]]:
    """The table paths of ``database`` that have ``name`` as a component.

    Args:
        database: The database to list.
        name: A path component, such as a function's name.

    Returns:
        The matching paths.
    """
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
    """An operator's own log and cache mode, an ephemeral step and its store."""
    default = InMemoryArrowDatabase()
    attached = InMemoryArrowDatabase()
    ephemeral = InMemoryArrowDatabase()
    source = _source()
    job = PipelineJob("job", default, auto_compile=False)
    with job:
        selected = source.select_data_columns(["x", "y"], label="selected")
        counted_total.pod(selected, label="total", ephemeral=True)
    job.compile()
    operator = job.nodes["selected"]
    function = job.nodes["total"]
    assert isinstance(function, FunctionJobNode)
    operator.attach_databases(pipeline_database=attached, cache_mode=CacheMode.LOG)
    job.set_ephemeral_database(ephemeral)

    _add_second_step(job, source, "disjoint")
    job.compile()

    assert job.nodes["selected"] is operator
    assert job.nodes["total"] is function
    assert operator.cache_mode == CacheMode.LOG
    assert function.ephemeral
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
    """A node's ephemeral database is its own, even the job's own result database.

    CodeRabbit on #742: one that is the job's separately given result database
    counted as the job's, so a rebuild dropped it silently. One given to the node
    is its own; the job's ephemeral database (ITL-2184) is given to a rebuilt node
    again.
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
    assert isinstance(node, FunctionJobNode)
    node.set_ephemeral_database(results)

    again = function_pod(output_keys="total")(_total_of)
    with pytest.raises(ValueError, match="'total'.*attach"):
        with job:
            again.pod(source, label="total")
        job.compile()
    assert node.ephemeral_result_database is results


def test_the_job_ephemeral_database_is_given_to_a_rebuilt_node() -> None:
    """The job's own ephemeral database is not the node's: a rebuild keeps it."""
    results = InMemoryArrowDatabase()
    job = PipelineJob(
        "job", InMemoryArrowDatabase(), result_database=results, auto_compile=False
    )
    source = _source()
    with job:
        function_pod(output_keys="total")(_total_of).pod(source, label="total")
    job.compile()
    job.set_ephemeral_database(results)

    again = function_pod(output_keys="total")(_total_of)
    with job:
        again.pod(source, label="total")
    job.compile()
    rebuilt = job.nodes["total"]
    assert isinstance(rebuilt, FunctionJobNode)
    assert rebuilt.producer is again.pod
    assert rebuilt.ephemeral_result_database is results


def _labelled(job: PipelineJob) -> dict[str, str]:
    """Each node's label, with what the node is: a slot's name or a step's pod."""
    return {
        label: f"slot {node.name}"
        if node.producer is None
        else f"step {node.producer.uri[0]}"
        for label, node in job.nodes.items()
    }


def test_a_recompile_labels_its_nodes_as_a_fresh_compile_does() -> None:
    """A kept slot takes its label again before the suffix pass.

    Codex review of #742 (P2): a slot kept with its suffixed label ``input_1`` took
    that label away from a new step that asked for it.
    """
    source = _source()
    job = PipelineJob("job", InMemoryArrowDatabase(), auto_compile=False)
    with job:
        counted_total.pod(source, label="input")
    job.compile()
    with job:
        counted_product.pod(source, label="input_1")
    job.compile()

    fresh = PipelineJob("job", InMemoryArrowDatabase(), auto_compile=False)
    with fresh:
        counted_total.pod(source, label="input")
        counted_product.pod(source, label="input_1")
    fresh.compile()

    assert _labelled(job) == _labelled(fresh)
    assert sorted(job.nodes) == ["input", "input_1", "input_2"]


def test_the_jobs_result_database_attached_as_a_pipeline_database_is_not_dropped() -> (
    None
):
    """A database the job gives in one role is the node's own in another.

    Codex review of #742 (P2): the job's result database attached as a node's
    pipeline database counted as the job's, so a rebuild dropped it silently and the
    next run wrote the node's pipeline table to the default store.
    """
    default = InMemoryArrowDatabase()
    results = InMemoryArrowDatabase()
    job = PipelineJob("job", default, result_database=results, auto_compile=False)
    source = _source()
    with job:
        function_pod(output_keys="total")(_total_of).pod(source, label="total")
    job.compile()
    node = job.nodes["total"]
    node.attach_databases(pipeline_database=results, result_database=results)
    job.run()
    assert default.list_table_paths() == []

    again = function_pod(output_keys="total")(_total_of)
    with pytest.raises(ValueError, match="'total'.*attach"):
        with job:
            again.pod(source, label="total")
        job.compile()
    assert job.nodes["total"] is node
    job.run()
    assert default.list_table_paths() == []


@function_pod(output_keys="doubled")
def doubled_value(value: int) -> int:
    """Double a value."""
    return 2 * value


@function_pod(output_keys="tripled")
def tripled_doubled(doubled: int) -> int:
    """Triple a doubled value."""
    return 3 * doubled


def _values(name: str, first: int) -> DictSource:
    return DictSource(
        [{"id": 1, "value": first}, {"id": 2, "value": first + 1}],
        tag_columns=["id"],
        tag_only_columns=True,
        source_id=name,
    )


@pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning")
@pytest.mark.parametrize("attached", [True, False], ids=["own-store", "default"])
def test_stored_results_check_a_kept_node_on_its_own_store(
    tmp_path: Path, attached: bool
) -> None:
    """The stored-source check sees a kept node where it stores, not on the default.

    Codex review of #742 (P2): a kept step attached to its own Delta store was
    checked as if on the job's default store, which holds another job's results
    under the same name and label, so a source over those results was refused as
    reading the job's own node. On the default store the refusal stands.
    """
    with PipelineJob(
        name="j", database=DeltaTableDatabase(tmp_path / "default")
    ) as producer:
        doubled_value.pod(_values("producer", 1), label="result")
    producer.run()
    consumer = PipelineJob(
        name="j", database=DeltaTableDatabase(tmp_path / "default"), auto_compile=False
    )
    with consumer:
        doubled_value.pod(_values("consumer", 10), label="result")
    consumer.compile()
    if attached:
        own = DeltaTableDatabase(tmp_path / "own")
        consumer.nodes["result"].attach_databases(
            pipeline_database=own.at("j"), result_database=own.at("j", "_result")
        )
    consumer.run()
    restored = DerivedSource.from_config(
        producer.nodes["result"].as_source().to_config()
    )

    with consumer:
        tripled_doubled.pod(restored, label="new")
    if not attached:
        with pytest.raises(SourceSpecMismatchError, match="node 'result'"):
            consumer.compile()
        return
    consumer.compile()
    consumer.run()
    assert sorted(consumer.nodes["new"].as_table()["tripled"].to_pylist()) == [6, 12]


def _source_laid_out(layout: str) -> ArrowTableSource:
    """The input with its tags and data in one of two arrangements."""
    if layout == "given":
        return _source()
    schema = pa.schema(
        [
            pa.field("y", pa.int64(), nullable=False),
            pa.field("trial", pa.int64(), nullable=False),
            pa.field("x", pa.int64(), nullable=False),
            pa.field("site", pa.large_string(), nullable=False),
        ]
    )
    table = pa.table(
        {"y": [4, 5, 6], "trial": [1, 1, 2], "x": [1, 2, 3], "site": ["a", "b", "a"]},
        schema=schema,
    )
    return ArrowTableSource(
        table, tag_columns=["site", "trial"], tag_only_columns=True, source_id="input"
    )


def _operator_tables(database: InMemoryArrowDatabase) -> list[tuple[str, ...]]:
    return [path for path in database.list_table_paths() if path[-1] == "odb_v3"]


@pytest.mark.parametrize("runner", ["sync", "async"])
@pytest.mark.parametrize("columns", [("x", "y"), ("y", "x")], ids=["xy", "yx"])
@pytest.mark.parametrize("layout", ["given", "reversed"])
def test_an_attached_operator_logs_to_its_own_store_after_a_compile(
    runner: str, columns: tuple[str, str], layout: str
) -> None:
    """A kept operator logs to its own store, whatever the column and tag order.

    Codex review of #742 (P3): several selection orders and source layouts, on the
    sync and the async orchestrator.
    """
    default = InMemoryArrowDatabase()
    attached = InMemoryArrowDatabase()
    source = _source_laid_out(layout)
    job = PipelineJob("job", default, auto_compile=False)
    with job:
        source.select_data_columns(list(columns), label="selected")
    job.compile()
    operator = job.nodes["selected"]
    operator.attach_databases(pipeline_database=attached, cache_mode=CacheMode.LOG)
    with job:
        source.select_data_columns(["x"], label="only_x")
    job.compile()

    assert job.nodes["selected"] is operator
    assert operator.cache_mode == CacheMode.LOG
    _run(job, runner)
    assert len(_operator_tables(attached)) == 1
    # The new step does not log, and nothing of the kept operator reaches the default.
    assert default.list_table_paths() == []
    rows = operator.as_table()
    assert sorted(zip(rows["x"].to_pylist(), rows["y"].to_pylist(), strict=True)) == [
        (1, 4),
        (2, 5),
        (3, 6),
    ]


def test_a_refused_compile_goes_through_after_the_advice_it_gives() -> None:
    """The refusal says how to resolve it, and following that lets the compile pass.

    Codex review of #742 (P3): the error and the changelog said to attach the
    database again after extending, but compiling again was refused again.
    """
    own = InMemoryArrowDatabase()
    ephemeral = InMemoryArrowDatabase()
    job = PipelineJob("job", InMemoryArrowDatabase(), auto_compile=False)
    source = _source()
    with job:
        function_pod(output_keys="total")(_total_of).pod(source, label="total")
    job.compile()
    node = job.nodes["total"]
    node.attach_databases(pipeline_database=own, result_database=own)
    node.set_ephemeral_database(ephemeral)

    again = function_pod(output_keys="total")(_total_of)
    with job:
        again.pod(source, label="total")
    advice = r"set_ephemeral_database\(None\).*job\.bind\(database=\.\.\.\)"
    with pytest.raises(ValueError, match=advice):
        job.compile()
    with pytest.raises(ValueError, match=advice):
        job.compile()  # still pending, still refused

    node.set_ephemeral_database(None)
    replacement = InMemoryArrowDatabase()
    job.bind(database=replacement)
    job.compile()
    rebuilt = job.nodes["total"]
    assert rebuilt.producer is again.pod
    rebuilt.attach_databases(pipeline_database=own, result_database=own)
    job.run()
    assert replacement.list_table_paths() == []
    assert _paths_naming(own, "_total_of") != []


def _interrupt_install_at(call: int) -> Any:
    """Patch the job's install of a function node's views to stop at ``call``.

    Only the job's installs are counted (keyword ``pipeline_database``), not the
    call a node's constructor makes, so the interruption falls in the install.

    Args:
        call: Which install raises ``KeyboardInterrupt``, counted from 1.

    Returns:
        The patch, and the list of labels whose install was attempted.
    """
    install = FunctionJobNode._attach_databases  # pyright: ignore[reportPrivateUsage]  # the install step interrupted
    calls: list[str] = []

    def interrupted(node: FunctionJobNode, *args: Any, **kwargs: Any) -> None:
        if "pipeline_database" in kwargs:  # the job's install, not construction
            calls.append(node.label)
            if len(calls) == call:
                raise KeyboardInterrupt
        install(node, *args, **kwargs)

    return mock.patch.object(FunctionJobNode, "_attach_databases", interrupted), calls


def _stops_at_call(target: str, call: int) -> Any:
    """Patch ``target`` to raise ``KeyboardInterrupt`` on its ``call``-th call.

    Args:
        target: The dotted path of the callable to patch.
        call: Which call raises, counted from 1.

    Returns:
        The patch, and a one-item list holding the number of calls made.
    """
    original = mock.patch(target).get_original()[0]
    calls = [0]

    def counted(*args: Any, **kwargs: Any) -> Any:
        calls[0] += 1
        if calls[0] == call:
            raise KeyboardInterrupt
        return original(*args, **kwargs)

    return mock.patch(target, counted), calls


INTERRUPTED = "interrupted.*job.bind\\(database=\\.\\.\\.\\) again"


def _two_step_job(database: InMemoryArrowDatabase) -> PipelineJob:
    """A job over one source with two function steps and an operator step.

    Args:
        database: The job's database.

    Returns:
        The job, already compiled.
    """
    source = _source()
    job = PipelineJob("job", database, auto_compile=False)
    with job:
        counted_total.pod(source, label="total")
        counted_product.pod(source, label="product")
        _ = source.map_data(x="reading", y="mass", label="renamed")
    job.compile()
    return job


def _refuses_every_run(job: PipelineJob) -> None:
    """Compiling, every run kind and every job node's run are refused."""
    with pytest.raises(RuntimeError, match=INTERRUPTED):
        job.compile()
    for runner in ("sync", "async", "run_async"):
        with pytest.raises(RuntimeError, match=INTERRUPTED):
            _run(job, runner)
    with pytest.raises(RuntimeError, match=INTERRUPTED):
        job.run(load_only=True)
    for label in ("input", "total", "product", "renamed"):
        for load_only in (False, True):
            with pytest.raises(RuntimeError, match=INTERRUPTED):
                job.nodes[label].run(load_only=load_only)


def _writes_only_to(
    job: PipelineJob, database: InMemoryArrowDatabase, *others: Any
) -> None:
    """Check where the two function steps' tables are.

    Checks the presence of table paths naming each function, whatever their role
    (pipeline or result): present in ``database``, absent from every other.

    Args:
        job: The job whose function steps are checked.
        database: The database that must hold both steps' tables.
        *others: Databases that must hold none of them.
    """
    for name in ("counted_total", "counted_product"):
        assert _paths_naming(database, name) != [], name
        for other in others:
            assert _paths_naming(other, name) == [], name


@pytest.mark.parametrize("runner", ["sync", "async", "run_async"])
@pytest.mark.parametrize("again", ["same", "another"])
def test_an_interrupted_bind_refuses_compiles_and_runs_until_a_bind_completes(
    again: str, runner: str
) -> None:
    """A bind stopped part way leaves the job refusing until a bind completes.

    Developer decision on #742 (ITL-2122): no recovery from an interrupted
    database-changing bind. Compile, every run and every node's run name the
    interrupted bind; a completed bind, with the same database or another,
    gives every node the job's databases.
    """
    former = InMemoryArrowDatabase()
    replacement = InMemoryArrowDatabase()
    job = _two_step_job(former)
    patch, calls = _interrupt_install_at(2)
    with patch, pytest.raises(KeyboardInterrupt):
        job.bind(database=replacement)
    assert len(calls) == 2

    _refuses_every_run(job)

    final = replacement if again == "same" else InMemoryArrowDatabase()
    job.bind(database=final)
    job.compile()
    _run(job, runner)
    _writes_only_to(
        job,
        final,
        *{id(d): d for d in (former, replacement) if d is not final}.values(),
    )


def test_a_bind_interrupted_at_any_install_is_refused_until_a_bind_completes() -> None:
    """Wherever a database-changing bind stops while installing, the job refuses.

    CodeRabbit on #742 (214d182) found a bind stopped while recording a node's
    wait; under the developer decision every such stop is refused until a bind
    completes. Every install of the bind is tried in turn.
    """
    call = 0
    while True:
        call += 1
        former = InMemoryArrowDatabase()
        replacement = InMemoryArrowDatabase()
        job = _two_step_job(former)
        patch, _ = _stops_at_call(
            "orcapod.pipeline.job.PipelineJob._install_job_views", call
        )
        stopped = False
        with patch:
            try:
                job.bind(database=replacement)
            except KeyboardInterrupt:
                stopped = True
        if not stopped:
            assert call > 3
            break
        with pytest.raises(RuntimeError, match=INTERRUPTED):
            job.compile()
        with pytest.raises(RuntimeError, match=INTERRUPTED):
            job.run()
        job.bind(database=replacement)
        job.run()
        _writes_only_to(job, replacement, former)


def test_an_interrupted_compile_refuses_until_a_bind_completes() -> None:
    """A compile stopped after publishing, before its new nodes have the job's
    databases, is refused the same way until a bind completes.
    """
    database = InMemoryArrowDatabase()
    source = _source()
    job = PipelineJob("job", database, auto_compile=False)
    with job:
        counted_total.pod(source, label="total")
    job.compile()
    with job:
        counted_product.pod(source, label="product")
    with _interrupt_install_of("product"), pytest.raises(KeyboardInterrupt):
        job.compile()
    with pytest.raises(RuntimeError, match="compile was interrupted"):
        job.compile()
    with pytest.raises(RuntimeError, match="compile was interrupted"):
        job.run()

    job.bind(database=database)
    job.compile()
    job.run()
    _writes_only_to(job, database)


def _interrupt_install_of(label: str) -> Any:
    """Patch the job's install of a function node's views to stop at ``label``.

    Only the job's installs (keyword ``pipeline_database``) are interrupted, not
    the call a node's constructor makes.

    Args:
        label: The node whose install raises ``KeyboardInterrupt``.

    Returns:
        The patch.
    """
    install = FunctionJobNode._attach_databases  # pyright: ignore[reportPrivateUsage]  # the install step interrupted

    def interrupted(node: FunctionJobNode, *args: Any, **kwargs: Any) -> None:
        if "pipeline_database" in kwargs and node.label == label:
            raise KeyboardInterrupt
        install(node, *args, **kwargs)

    return mock.patch.object(FunctionJobNode, "_attach_databases", interrupted)


def test_a_compile_stopped_before_publishing_lets_its_nodes_go() -> None:
    """A node a stopped compile built but never published is not held.

    CodeRabbit on #742 (214d182): the compile listed its new nodes as waiting
    for their views before publishing them, and a compile stopped in between kept
    them listed. The step stays pending, and the next compile builds it.
    """
    source = _source()
    database = InMemoryArrowDatabase()
    job = PipelineJob("job", database, auto_compile=False)
    with job:
        counted_total.pod(source, label="total")
    job.compile()
    with job:
        counted_product.pod(source, label="product")
    built: list[Any] = []

    def stopped(self: Any, node_map: dict[str, Any], graph_keys: Any) -> None:
        built.extend(
            weakref.ref(node) for node in node_map.values() if node.label == "product"
        )
        raise KeyboardInterrupt

    try:
        with mock.patch.object(PipelineJob, "_publish_compiled_nodes", stopped):
            job.compile()
    except KeyboardInterrupt:
        pass
    assert len(built) == 1
    gc.collect()
    assert built[0]() is None

    job.compile()
    job.run()
    assert _paths_naming(database, "counted_product") != []


def test_a_loaded_job_refuses_after_an_interrupted_bind(tmp_path: Path) -> None:
    """A loaded job with nothing to rebuild refuses after an interrupted bind too.

    CodeRabbit on #742 (214d182): a loaded job's compile returned at once and left
    the bind unfinished; under the developer decision it refuses until a bind
    completes.
    """
    former = InMemoryArrowDatabase()
    replacement = InMemoryArrowDatabase()
    source = _source()
    with PipelineJob("job", former) as original:
        counted_total.pod(source, label="total")
        counted_product.pod(source, label="product")
    path = tmp_path / "job.json"
    original.save(path)
    restored = PipelineJob.load(path, former)
    restored.bind(sources={"input": source})
    patch, calls = _interrupt_install_at(2)
    with patch, pytest.raises(KeyboardInterrupt):
        restored.bind(database=replacement)
    assert len(calls) == 2

    with pytest.raises(RuntimeError, match=INTERRUPTED):
        restored.compile()
    with pytest.raises(RuntimeError, match=INTERRUPTED):
        restored.run()

    restored.bind(database=replacement)
    restored.run()
    _writes_only_to(restored, replacement, former)


def test_a_compile_stopped_at_publishing_keeps_the_labels_shown() -> None:
    """A kept node shows its label until the compile that relabels it publishes.

    CodeRabbit on #742 (3e00902): a compile stopped at the start of publishing
    left the kept node relabelled while the previous graph still showed it under
    its former label.
    """
    source = _source()
    job = PipelineJob("job", InMemoryArrowDatabase(), auto_compile=False)
    with job:
        counted_total.pod(source, label="z")
    job.compile()
    node = job.nodes["z"]
    with job:
        counted_total.pod(source, label="a")
    with (
        mock.patch.object(
            PipelineJob, "_publish_compiled_nodes", side_effect=KeyboardInterrupt
        ),
        pytest.raises(KeyboardInterrupt),
    ):
        job.compile()
    assert job.nodes["z"] is node
    assert node.label == "z"

    job.compile()

    assert job.nodes["a"] is node
    assert node.label == "a"


def test_a_new_node_knows_its_job_before_it_is_published() -> None:
    """A node published by a compile that then stops refuses its own run.

    CodeRabbit on #742 (3e00902): a new side-effect node was visible before it
    knew its job, so its run() skipped the refusal and delivered.
    """
    delivered: list[Any] = []

    def noted(x: int, y: int) -> None:
        delivered.append((x, y))

    source = _source()
    job = PipelineJob("job", InMemoryArrowDatabase(), auto_compile=False)
    with job:
        counted_total.pod(source, label="total")
    job.compile()
    tap = tap_pod(noted)
    assert isinstance(tap, SideEffectPod)
    with job:
        tap.process(source, label="noted")
    with (
        mock.patch.object(
            FunctionJobNode, "clear_cache", side_effect=KeyboardInterrupt
        ),
        pytest.raises(KeyboardInterrupt),
    ):
        job.compile()
    assert "noted" in job.nodes

    with pytest.raises(RuntimeError, match="compile was interrupted"):
        job.nodes["noted"].run()
    assert delivered == []


def test_a_node_outside_the_job_does_not_run_its_nodes_after_an_interruption() -> None:
    """A node built over a job's node refuses to run it while that job refuses.

    CodeRabbit on #742 (3e00902): a standalone operator node over a job node had
    no job of its own to check, and ran the job's node as its dependency.
    """
    former = InMemoryArrowDatabase()
    job = _two_step_job(former)
    outside = OperatorJobNode(SelectDataColumns("total"), [job.nodes["total"]])
    patch, _ = _interrupt_install_at(2)
    with patch, pytest.raises(KeyboardInterrupt):
        job.bind(database=InMemoryArrowDatabase())

    with pytest.raises(RuntimeError, match=INTERRUPTED):
        outside.run()
    assert former.list_table_paths() == []


@pytest.mark.parametrize("runner", ["sync", "async"])
def test_a_bind_that_leaves_functions_without_a_result_database_still_refuses(
    tmp_path: Path, runner: str
) -> None:
    """A completed bind clears the mark, and functions with no result database refuse.

    CodeRabbit on #742 (3e00902): a loaded job whose separate result database
    could not be restored gets none on its function nodes from a bind with only a
    database. The run then refuses those nodes by name until a result database is
    given, so nothing runs on a partly installed job.
    """
    results = DeltaTableDatabase(tmp_path / "results")
    source = _source()
    with PipelineJob(
        "job", DeltaTableDatabase(tmp_path / "db"), result_database=results
    ) as original:
        counted_total.pod(source, label="total")
        counted_product.pod(source, label="product")
    path = tmp_path / "job.json"
    original.save(path)
    saved = json.loads(path.read_text())
    saved["bindings"]["result_database"] = {"type": "no_such_database"}
    path.write_text(json.dumps(saved))
    loaded = PipelineJob.load(path)
    loaded.bind(sources={"input": source})
    replacement = InMemoryArrowDatabase()
    patch, _ = _stops_at_call("orcapod.pipeline.job.PipelineJob._install_job_views", 1)
    with patch, pytest.raises(KeyboardInterrupt):
        loaded.bind(database=replacement)
    with pytest.raises(RuntimeError, match=INTERRUPTED):
        _run(loaded, runner)

    loaded.bind(database=replacement)

    with pytest.raises(RuntimeError, match=r"unavailable: \['product', 'total'\]"):
        _run(loaded, runner)
    assert replacement.list_table_paths() == []
    loaded.bind(result_database=results)
    _run(loaded, runner)
    assert _paths_naming(replacement, "counted_total") != []


@pytest.mark.parametrize("runner", ["sync", "async"])
def test_a_relabelled_node_keeps_the_slot_name_of_its_derived_source(
    runner: str,
) -> None:
    """A derived source keeps the slot name it was made under when its node is relabelled.

    CodeRabbit on #742 (406d8d9): job A's recompile relabelled the kept node the
    derived source held, so job B's next compile derived another slot name and
    refused it against the slot it had pinned. A new ``as_source()`` takes the
    current label.
    """
    source = _source()
    job_a = PipelineJob("a", InMemoryArrowDatabase(), auto_compile=False)
    with job_a:
        counted_total.pod(source, label="z")
    job_a.compile()
    _run(job_a, runner)
    derived = job_a.nodes["z"].as_source()
    job_b = PipelineJob("b", InMemoryArrowDatabase(), auto_compile=False)
    with job_b:
        _ = derived.map_data(total="first", label="first")
    job_b.compile()
    with job_a:
        counted_total.pod(source, label="a")
    job_a.compile()
    assert job_a.nodes["a"].as_source().default_slot_name == "a"

    with job_b:
        _ = derived.map_data(total="second", label="second")
    job_b.compile()

    assert "z" in job_b.sources
    _run(job_b, runner)
    assert job_b.nodes["first"].as_table().num_rows == 3
    assert job_b.nodes["second"].as_table().num_rows == 3


# ITL-2202: a compile interrupted while publishing its graph is finished only by a
# compile. A bind gives every node the job's databases but leaves the graph as the
# interrupted compile left it: its node map published, its edges not (or not
# re-keyed), so every step had no inputs and job.run() crashed.

# Where publishing stops (ITL-2202): the compile builds everything first, then
# publishes the key translation, the node map (by graph key), the label map, the
# node graph, the step and slot lookups and the edges, in that order. Each stop
# names the job attribute and the local value it is published from: publishing
# stops at the first line after that attribute holds that value. A stop is found
# by name, never by line number.
PUBLISHED = "_publish_compiled_nodes"
PUBLISH_STOPS = {
    "after-labels": ("_nodes", None),
    "after-node-graph": ("_node_graph", "node_dag"),
    "after-upstreams": ("_upstreams", "upstreams"),
    "after-edges": ("_graph_edges", "keyed_edges"),
}
COMPILE_NEEDED = "compile was interrupted.*Call job\\.compile\\(\\)"


def _job_with_pending_steps(database: InMemoryArrowDatabase | None) -> PipelineJob:
    """A compiled job over two slots, with steps recorded but not compiled.

    The slot ``input`` is bound and feeds ``total``; the pending steps are
    ``doubled`` over ``total`` and ``product`` over the new, unbound slot ``other``.

    Args:
        database: The job's database, or ``None`` for a job without one.

    Returns:
        The job, with its pending steps recorded.
    """
    from orcapod.core.nodes import SourceNode

    source = _source()
    job = PipelineJob("job", database, auto_compile=False)
    with job:
        total = counted_total.pod(source, label="total")
    job.compile()
    other = SourceNode(
        "other",
        tag_schema=pa.schema(
            [
                pa.field("site", pa.large_string(), nullable=False),
                pa.field("trial", pa.int64(), nullable=False),
            ]
        ),
        data_schema=pa.schema(
            [
                pa.field("x", pa.int64(), nullable=False),
                pa.field("y", pa.int64(), nullable=False),
            ]
        ),
    )
    with job:
        counted_doubled.pod(total, label="doubled")
        counted_product.pod(other, label="product")
    return job


def _published(frame: FrameType, stop: str) -> bool:
    """Whether the publishing frame has published what ``stop`` names."""
    attribute, local = PUBLISH_STOPS[stop]
    job = frame.f_locals["self"]
    if local is None:  # the label map, published as a new dict of the new nodes
        node_map = frame.f_locals["node_map"]
        held = getattr(job, attribute)
        return set(map(id, held.values())) == set(map(id, node_map.values()))
    return local in frame.f_locals and getattr(job, attribute) is frame.f_locals[local]


def _compile_stopping(job: PipelineJob, stop_at: Any) -> bool:
    """Compile ``job``, raising ``KeyboardInterrupt`` where ``stop_at`` says.

    Args:
        job: The job to compile.
        stop_at: Called with the publishing frame at each of its lines; the
            compile stops at the first line where it returns true.

    Returns:
        Whether the compile was stopped (false: it completed).
    """

    def trace(frame: FrameType, event: str, arg: Any) -> Any:
        if frame.f_code.co_name != PUBLISHED:
            return trace if event == "call" else None
        if event == "line" and stop_at(frame):
            raise KeyboardInterrupt
        return trace

    sys.settrace(trace)
    try:
        job.compile()
    except KeyboardInterrupt:
        return True
    finally:
        sys.settrace(None)
    return False


def _interrupt_publishing(job: PipelineJob, stop: str) -> None:
    """Compile ``job``, stopping with ``KeyboardInterrupt`` while it publishes.

    Args:
        job: The job with pending steps.
        stop: A key of ``PUBLISH_STOPS``.
    """
    assert _compile_stopping(job, lambda frame: _published(frame, stop))
    assert "doubled" in job.nodes  # the node map was published


def _refuses_every_run_until_compiled(job: PipelineJob) -> None:
    """Every run kind and every job node's run name the compile to finish."""
    for runner in ("sync", "async", "run_async"):
        with pytest.raises(RuntimeError, match=COMPILE_NEEDED):
            _run(job, runner)
    with pytest.raises(RuntimeError, match=COMPILE_NEEDED):
        job.run(load_only=True)
    for label in ("input", "other", "total", "doubled", "product"):
        for load_only in (False, True):
            with pytest.raises(RuntimeError, match=COMPILE_NEEDED):
                job.nodes[label].run(load_only=load_only)


def _runs_the_whole_graph(job: PipelineJob, runner: str) -> None:
    """The run computes ``total`` and ``doubled`` and leaves out ``product``."""
    _run(job, runner)
    assert sorted(CALLS) == ["doubled"] * 3 + ["total"] * 3
    doubled = (
        job.nodes["doubled"]
        .as_table()
        .sort_by([("site", "ascending"), ("trial", "ascending")])
    )
    assert doubled.column("doubled").to_pylist() == [10, 18, 14]
    assert job.nodes["product"].as_table().num_rows == 0


@pytest.mark.parametrize("runner", ["sync", "async", "run_async"])
@pytest.mark.parametrize("stop", sorted(PUBLISH_STOPS))
def test_a_bind_does_not_finish_an_interrupted_compile(stop: str, runner: str) -> None:
    """After a compile stopped while publishing, a bind leaves runs refused.

    CodeRabbit on #742 (ITL-2202): the completed bind cleared the interruption,
    and every run then raised ``ValueError`` (a step with no inputs), the steps
    already compiled included. Only a compile that completes finishes the graph.
    """
    database = InMemoryArrowDatabase()
    job = _job_with_pending_steps(database)
    _interrupt_publishing(job, stop)

    job.bind(database=database)
    _refuses_every_run_until_compiled(job)
    with pytest.raises(RuntimeError, match=COMPILE_NEEDED):
        job.add_from_template(Path("unused.json"))
    assert CALLS == []

    job.compile()
    _runs_the_whole_graph(job, runner)


@pytest.mark.parametrize("stop", sorted(PUBLISH_STOPS))
def test_an_interrupted_compile_needs_a_bind_then_a_compile(stop: str) -> None:
    """Before the bind, compile is refused and the message names both steps."""
    database = InMemoryArrowDatabase()
    job = _job_with_pending_steps(database)
    _interrupt_publishing(job, stop)

    both = "job\\.bind\\(database=\\.\\.\\.\\) again.*Then call job\\.compile\\(\\)"
    with pytest.raises(RuntimeError, match=both):
        job.compile()
    with pytest.raises(RuntimeError, match=both):
        job.run()

    job.bind(database=database)
    job.compile()
    _runs_the_whole_graph(job, "sync")
    _writes_only_to_job_database(database)


def _writes_only_to_job_database(database: InMemoryArrowDatabase) -> None:
    """Both function steps that ran store their tables in the job's database."""
    for name in ("counted_total", "counted_doubled"):
        assert _paths_naming(database, name) != [], name


def test_a_compile_that_publishes_nothing_keeps_the_interrupted_compile() -> None:
    """A compile stopped before publishing does not finish an interrupted one."""
    database = InMemoryArrowDatabase()
    job = _job_with_pending_steps(database)
    _interrupt_publishing(job, "after-labels")
    job.bind(database=database)
    with (
        mock.patch.object(
            PipelineJob, "_publish_compiled_nodes", side_effect=KeyboardInterrupt
        ),
        pytest.raises(KeyboardInterrupt),
    ):
        job.compile()

    with pytest.raises(RuntimeError, match=COMPILE_NEEDED):
        job.run()

    job.compile()
    _runs_the_whole_graph(job, "sync")


# ITL-2202, Codex review of #749: the compile published its node map keyed by
# capture key and re-keyed it to graph keys afterwards, while a slot's binding was
# looked up by graph key. A compile interrupted in between, then bind and compile,
# rebuilt a rebound slot from its first source and computed from it, silently. The
# compile now publishes every map by graph key, after the key translation.


def _one_row(source_id: str, site: str, trial: int, x: int, y: int) -> ArrowTableSource:
    """A one-row source shaped like ``_source()``, under ``source_id``."""
    schema = pa.schema(
        [
            pa.field("site", pa.large_string(), nullable=False),
            pa.field("trial", pa.int64(), nullable=False),
            pa.field("x", pa.int64(), nullable=False),
            pa.field("y", pa.int64(), nullable=False),
        ]
    )
    table = pa.table(
        {"site": [site], "trial": [trial], "x": [x], "y": [y]}, schema=schema
    )
    return ArrowTableSource(
        table, tag_columns=["trial", "site"], tag_only_columns=True, source_id=source_id
    )


def _job_over_two_slots(database: InMemoryArrowDatabase | None) -> PipelineJob:
    """A compiled job over the bound slots ``input`` and ``extra``, a step pending.

    ``total`` reads ``input`` and ``product`` reads ``extra``; ``doubled`` over
    ``total`` is recorded but not compiled.
    """
    job = PipelineJob("job", database, auto_compile=False)
    with job:
        total = counted_total.pod(_source(), label="total")
        counted_product.pod(_one_row("extra", "z", 9, 5, 5), label="product")
    job.compile()
    with job:
        counted_doubled.pod(total, label="doubled")
    return job


def _rebind_both(job: PipelineJob, order: str) -> dict[str, ArrowTableSource]:
    """Bind both slots to new sources, one bind each, in ``order``."""
    new = {
        "input": _one_row("input", "c", 1, 100, 2),
        "extra": _one_row("extra", "d", 2, 7, 3),
    }
    names = ["input", "extra"] if order == "input-first" else ["extra", "input"]
    for name in names:
        job.bind(sources={name: new[name]})
    return new


def _computes_from(job: PipelineJob, new: dict[str, ArrowTableSource]) -> None:
    """Every step computed from the slots' new sources only."""
    for name, source in new.items():
        assert job.nodes[name].bound_source is source
    assert job.nodes["doubled"].as_table().column("doubled").to_pylist() == [204]
    assert job.nodes["product"].as_table().column("product").to_pylist() == [21]


@pytest.mark.parametrize("runner", ["sync", "async", "run_async"])
@pytest.mark.parametrize("order", ["input-first", "extra-first"])
@pytest.mark.parametrize("rebound", ["before", "after"])
@pytest.mark.parametrize("stop", sorted(PUBLISH_STOPS))
def test_recovery_from_an_interrupted_compile_uses_the_current_bindings(
    stop: str, rebound: str, order: str, runner: str
) -> None:
    """Bind and compile after an interrupted compile read each slot's new source.

    Codex review of #749 (high): with ``input`` rebound before the interruption,
    the recovery computed ``doubled`` as [10, 14, 18] from the first source instead
    of [204]; with it rebound after, the same. Both slots, in both orders.
    """
    database = InMemoryArrowDatabase()
    job = _job_over_two_slots(database)
    new = _rebind_both(job, order) if rebound == "before" else {}
    _interrupt_publishing(job, stop)
    if rebound == "after":
        new = _rebind_both(job, order)

    job.bind(database=database)
    job.compile()
    _run(job, runner)
    _computes_from(job, new)


def _publishing_lines() -> int:
    """How many lines a complete publication of ``_job_over_two_slots`` runs."""
    lines = 0

    def count(frame: FrameType) -> bool:
        nonlocal lines
        lines += 1
        return False

    assert not _compile_stopping(_job_over_two_slots(InMemoryArrowDatabase()), count)
    return lines


@pytest.mark.parametrize("rebound", ["before", "after"])
def test_a_compile_interrupted_at_any_line_of_its_publication_recovers(
    rebound: str,
) -> None:
    """Stopped at each line it publishes, bind and compile give the new values."""
    total = _publishing_lines()
    assert total > 20  # the sweep reaches past every publication
    for stop_line in range(1, total + 1):
        CALLS.clear()
        database = InMemoryArrowDatabase()
        job = _job_over_two_slots(database)
        new = _rebind_both(job, "input-first") if rebound == "before" else {}
        seen = 0

        def at_line(frame: FrameType, target: int = stop_line) -> bool:
            nonlocal seen
            seen += 1
            return seen == target

        assert _compile_stopping(job, at_line), stop_line
        if rebound == "after":
            new = _rebind_both(job, "input-first")
        job.bind(database=database)
        job.compile()
        job.run()
        _computes_from(job, new)


@pytest.mark.parametrize("runner", ["sync", "run_async"])
@pytest.mark.parametrize("rebound", ["before", "after"])
@pytest.mark.parametrize(
    "stopped_in",
    [
        "orcapod.pipeline.base.CompiledDAG._from_checked",
        "orcapod.pipeline.base.rekeyed_edges",
    ],
)
def test_the_reviewed_interruptions_keep_a_rebound_slot(
    stopped_in: str, rebound: str, runner: str
) -> None:
    """The two points the Codex review of #749 traced: building the node graph and
    re-keying the edges. On 9fd6872 the first had published a capture-keyed node
    map, and the recovery computed [10, 14, 18]; now both stop before publishing.
    """
    database = InMemoryArrowDatabase()
    job = _job_over_two_slots(database)
    new = _rebind_both(job, "extra-first") if rebound == "before" else {}
    with (
        mock.patch(stopped_in, side_effect=KeyboardInterrupt),
        pytest.raises(KeyboardInterrupt),
    ):
        job.compile()
    if rebound == "after":
        new = _rebind_both(job, "extra-first")

    job.bind(database=database)
    job.compile()
    _run(job, runner)
    _computes_from(job, new)


# ITL-2202, second review of #749 (high): a compile interrupted while it published
# set no mark when the job had no database (the database checks returned before
# the marks were set and the new nodes given their job). The job then ran its
# half-published graph: once a first database was bound, every job run raised
# ``ValueError`` (a step with no inputs), and a node run and a template import
# went ahead. Now the compile mark is set with or without a database, and a job
# without one recovers with a compile alone: no node lacks a database it does not
# have. (A job run and a template import need a database in any case.)


def _doubled_values(job: PipelineJob) -> list[int]:
    """The values of ``doubled``, by site then trial."""
    doubled = (
        job.nodes["doubled"]
        .as_table()
        .sort_by([("site", "ascending"), ("trial", "ascending")])
    )
    return doubled.column("doubled").to_pylist()


@pytest.mark.parametrize("runner", ["sync", "async", "run_async"])
@pytest.mark.parametrize("stop", sorted(PUBLISH_STOPS))
def test_a_job_without_a_database_recovers_with_a_compile(
    stop: str, runner: str
) -> None:
    """Interrupted without a database, every run is refused until a compile, which
    is all the recovery needs: a node runs, and a job run needs only a database."""
    job = _job_with_pending_steps(None)
    _interrupt_publishing(job, stop)

    _refuses_every_run_until_compiled(job)
    with pytest.raises(RuntimeError, match=COMPILE_NEEDED):
        job.add_from_template(Path("unused.json"))
    with pytest.raises(RuntimeError) as refused:
        job.run()
    assert "bind(" not in str(refused.value)  # no database is needed
    assert CALLS == []

    job.compile()
    job.nodes["doubled"].run()
    assert _doubled_values(job) == [10, 18, 14]
    assert sorted(CALLS) == ["doubled"] * 3 + ["total"] * 3
    with pytest.raises(ValueError, match="requires a database"):
        job.run()  # the job's own refusal without a database, not the mark's

    job.bind(database=InMemoryArrowDatabase())
    _run(job, runner)
    assert _doubled_values(job) == [10, 18, 14]
    assert job.nodes["product"].as_table().num_rows == 0


@pytest.mark.parametrize("runner", ["sync", "async", "run_async"])
@pytest.mark.parametrize("stop", sorted(PUBLISH_STOPS))
def test_a_first_database_bound_after_the_interruption_needs_a_compile(
    stop: str, runner: str
) -> None:
    """Interrupted without a database, then given its first: runs wait for a
    compile, and the steps then store in that database only."""
    job = _job_with_pending_steps(None)
    _interrupt_publishing(job, stop)
    database = InMemoryArrowDatabase()

    job.bind(database=database)
    _refuses_every_run_until_compiled(job)
    with pytest.raises(RuntimeError, match=COMPILE_NEEDED):
        job.add_from_template(Path("unused.json"))
    assert CALLS == []

    job.compile()
    _runs_the_whole_graph(job, runner)
    _writes_only_to_job_database(database)


def test_a_valid_template_waits_for_the_compile_without_a_database(
    tmp_path: Path,
) -> None:
    """A template that would import is refused too, then imports after a compile."""
    template = tmp_path / "template.json"
    empty = PipelineJob("empty", InMemoryArrowDatabase())
    empty.compile()
    empty.save(template)
    job = _job_with_pending_steps(None)
    _interrupt_publishing(job, "after-labels")

    with pytest.raises(RuntimeError, match=COMPILE_NEEDED):
        job.add_from_template(template)

    job.compile()
    job.bind(database=InMemoryArrowDatabase())  # a template needs a database
    job.add_from_template(template)
    _runs_the_whole_graph(job, "sync")


@pytest.mark.parametrize("recovery", ["compile", "first-database"])
@pytest.mark.parametrize("rebound", ["before", "after"])
def test_a_job_without_a_database_recovers_from_any_line_of_its_publication(
    rebound: str, recovery: str
) -> None:
    """Stopped at each line it publishes, a job without a database refuses to run
    its published graph, and recovers by a compile, or by its first database and a
    compile, with the new values."""
    lines = 0

    def count(frame: FrameType) -> bool:
        nonlocal lines
        lines += 1
        return False

    assert not _compile_stopping(_job_over_two_slots(None), count)
    assert lines > 20  # the sweep reaches past every publication
    for stop_line in range(1, lines + 1):
        CALLS.clear()
        job = _job_over_two_slots(None)
        new = _rebind_both(job, "input-first") if rebound == "before" else {}
        seen = 0

        def at_line(frame: FrameType, target: int = stop_line) -> bool:
            nonlocal seen
            seen += 1
            return seen == target

        assert _compile_stopping(job, at_line), stop_line
        if "doubled" in job.nodes:  # the node map was published
            for load_only in (False, True):
                with pytest.raises(RuntimeError, match=COMPILE_NEEDED):
                    job.run(load_only=load_only)
                with pytest.raises(RuntimeError, match=COMPILE_NEEDED):
                    job.nodes["doubled"].run(load_only=load_only)
        if rebound == "after":
            new = _rebind_both(job, "input-first")
        if recovery == "compile":
            job.compile()
            for label in ("doubled", "product"):
                job.nodes[label].run()
            _computes_from(job, new)
        else:
            database = InMemoryArrowDatabase()
            job.bind(database=database)
            job.compile()
            job.run()
            _computes_from(job, new)
            assert _paths_naming(database, "counted_doubled") != [], stop_line
