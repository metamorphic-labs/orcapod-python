"""Compiling new steps keeps the job's existing nodes and what is attached to them.

ITL-2122: a compile used to rebuild every node, so a database attached to a node
(``node.attach_databases``), a node config or an ephemeral database was dropped
silently, and later runs wrote that node's results to the job's default store.
"""

from __future__ import annotations

import asyncio
import gc
import itertools
import weakref
from pathlib import Path
from typing import Any
from unittest import mock

import pyarrow as pa
import pytest

from orcapod import Pipeline, PipelineJob, function_pod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.errors import SourceSpecMismatchError
from orcapod.pipeline import AsyncPipelineOrchestrator
from orcapod.side_effects import SideEffectPod, tap_pod
from orcapod.sources import ArrowTableSource, DerivedSource, DictSource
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


@pytest.mark.parametrize("when", ["first", "extension"])
def test_a_compile_interrupted_before_attaching_gives_the_views_on_retry(
    when: str,
) -> None:
    """A node published without its views gets them from the next compile.

    CodeRabbit on #742 (architecture): a compile stopped after publishing the graph
    but before attaching the job's views left a node that the retry kept, and so
    never attached. The interruption is simulated at the attach step.
    """
    default = InMemoryArrowDatabase()
    source = _source()
    job = PipelineJob("job", default, auto_compile=False)
    if when == "extension":
        with job:
            counted_product.pod(source, label="product")
        job.compile()
    with job:
        counted_total.pod(source, label="total")
    with mock.patch.object(
        PipelineJob, "_attach_database_views", side_effect=KeyboardInterrupt
    ):
        with pytest.raises(KeyboardInterrupt):
            job.compile()
    published = job.nodes["total"]

    job.compile()

    assert job.nodes["total"] is published
    job.run()
    assert _paths_naming(default, "counted_total") != []
    assert sorted(job.nodes["total"].as_table()["total"].to_pylist()) == [5, 7, 9]


def test_a_compile_interrupted_at_the_second_node_attaches_every_node_on_retry() -> (
    None
):
    """Stopped after the first new node got its views, the retry finishes the rest.

    CodeRabbit on #742 (architecture): the installation is interrupted on the second
    node, so one node holds the job's views and the other none.
    """
    default = InMemoryArrowDatabase()
    source = _source()
    job = PipelineJob("job", default, auto_compile=False)
    with job:
        counted_total.pod(source, label="total")
        counted_product.pod(source, label="product")
    install = FunctionJobNode._attach_databases  # pyright: ignore[reportPrivateUsage]  # the install step interrupted
    calls: list[str] = []

    def interrupted(node: FunctionJobNode, *args: Any, **kwargs: Any) -> None:
        if "pipeline_database" in kwargs:  # the job's install, not construction
            calls.append(node.label)
            if len(calls) == 2:
                raise KeyboardInterrupt
        install(node, *args, **kwargs)

    with mock.patch.object(FunctionJobNode, "_attach_databases", interrupted):
        with pytest.raises(KeyboardInterrupt):
            job.compile()
    assert len(calls) == 2  # one node holds the job's views, the other none
    published = dict(job.nodes)

    job.compile()

    assert all(job.nodes[label] is node for label, node in published.items())
    job.run()
    assert _paths_naming(default, "counted_total") != []
    assert _paths_naming(default, "counted_product") != []


def _interrupt_install_at(call: int) -> Any:
    """Patch the job's install of a function node's views to stop at ``call``."""
    install = FunctionJobNode._attach_databases  # pyright: ignore[reportPrivateUsage]  # the install step interrupted
    calls: list[str] = []

    def interrupted(node: FunctionJobNode, *args: Any, **kwargs: Any) -> None:
        if "pipeline_database" in kwargs:  # the job's install, not construction
            calls.append(node.label)
            if len(calls) == call:
                raise KeyboardInterrupt
        install(node, *args, **kwargs)

    return mock.patch.object(FunctionJobNode, "_attach_databases", interrupted), calls


def test_a_retry_keeps_a_database_attached_to_a_waiting_node() -> None:
    """A database attached to a node left waiting for the job's views is kept.

    CodeRabbit on #742 (145eb0b): the retry gave the node the job's views over a
    database the caller had attached to it in between.
    """
    default = InMemoryArrowDatabase()
    own = InMemoryArrowDatabase()
    source = _source()
    job = PipelineJob("job", default, auto_compile=False)
    with job:
        counted_total.pod(source, label="total")
    patch, _ = _interrupt_install_at(1)
    with patch, pytest.raises(KeyboardInterrupt):
        job.compile()
    node = job.nodes["total"]
    node.attach_databases(pipeline_database=own, result_database=own)

    job.compile()

    assert job.nodes["total"] is node
    job.run()
    assert _paths_naming(own, "counted_total") != []
    assert _paths_naming(default, "counted_total") == []


def _product_of(x: int, y: int) -> int:
    """Multiply the inputs."""
    return x * y


def test_a_node_installed_before_an_interruption_can_be_rebuilt() -> None:
    """A node that got the job's views before the interruption holds the job's.

    CodeRabbit on #742 (145eb0b): its views were recorded only after every node was
    installed, so rebuilding it was refused as if it held a database of its own.
    """
    default = InMemoryArrowDatabase()
    source = _source()
    functions = {"total": _total_of, "product": _product_of}
    job = PipelineJob("job", default, auto_compile=False)
    with job:
        for label, function in functions.items():
            function_pod(output_keys=label)(function).pod(source, label=label)
    patch, calls = _interrupt_install_at(2)
    with patch, pytest.raises(KeyboardInterrupt):
        job.compile()
    assert len(calls) == 2
    installed = calls[0]
    again = function_pod(output_keys=installed)(functions[installed])
    with job:
        again.pod(source, label=installed)

    job.compile()

    assert job.nodes[installed].producer is again.pod
    job.run()
    assert _paths_naming(default, "_total_of") != []
    assert _paths_naming(default, "_product_of") != []


def test_a_bind_interrupted_part_way_is_finished_by_the_next_compile() -> None:
    """Nodes a database-changing bind did not reach take the new views on compile.

    CodeRabbit on #742 (145eb0b, architecture): the compile kept them on the former
    database's views, so a run wrote there.
    """
    former = InMemoryArrowDatabase()
    replacement = InMemoryArrowDatabase()
    source = _source()
    job = PipelineJob("job", former, auto_compile=False)
    with job:
        counted_total.pod(source, label="total")
        counted_product.pod(source, label="product")
    job.compile()
    patch, calls = _interrupt_install_at(2)
    with patch, pytest.raises(KeyboardInterrupt):
        job.bind(database=replacement)
    assert len(calls) == 2

    job.compile()

    job.run()
    assert former.list_table_paths() == []
    assert _paths_naming(replacement, "counted_total") != []
    assert _paths_naming(replacement, "counted_product") != []


def _interrupt_install_of(label: str) -> Any:
    """Patch the job's install of a function node's views to stop at ``label``."""
    install = FunctionJobNode._attach_databases  # pyright: ignore[reportPrivateUsage]  # the install step interrupted

    def interrupted(node: FunctionJobNode, *args: Any, **kwargs: Any) -> None:
        if "pipeline_database" in kwargs and node.label == label:
            raise KeyboardInterrupt
        install(node, *args, **kwargs)

    return mock.patch.object(FunctionJobNode, "_attach_databases", interrupted)


@pytest.mark.parametrize("target", ["total", "product"])
def test_an_interrupted_bind_replaces_an_attachment_it_had_not_reached(
    target: str,
) -> None:
    """A bind interrupted before a node with its own database still replaces it.

    CodeRabbit on #742 (8aef9b6): the next compile took the attachment the node
    had before the bind for one the caller made after the interruption, kept it,
    and so never finished the bind. Without the interruption the bind replaces it.
    """
    former = InMemoryArrowDatabase()
    own = InMemoryArrowDatabase()
    replacement = InMemoryArrowDatabase()
    source = _source()
    job = PipelineJob("job", former, auto_compile=False)
    with job:
        counted_total.pod(source, label="total")
        counted_product.pod(source, label="product")
    job.compile()
    job.nodes[target].attach_databases(pipeline_database=own, result_database=own)
    with _interrupt_install_of(target), pytest.raises(KeyboardInterrupt):
        job.bind(database=replacement)

    job.compile()

    job.run()
    assert own.list_table_paths() == []
    assert former.list_table_paths() == []
    assert _paths_naming(replacement, "counted_total") != []
    assert _paths_naming(replacement, "counted_product") != []


def test_a_replaced_waiting_node_is_not_kept_alive() -> None:
    """A node waiting for its views and then replaced is let go.

    CodeRabbit on #742 (8aef9b6, architecture): the waiting list kept a replaced
    node, and its former databases, alive after a successful compile.
    """
    source = _source()
    job = PipelineJob("job", InMemoryArrowDatabase(), auto_compile=False)
    with job:
        function_pod(output_keys="total")(_total_of).pod(source, label="total")
    job.compile()
    with _interrupt_install_of("total"), pytest.raises(KeyboardInterrupt):
        job.bind(database=InMemoryArrowDatabase())
    replaced = weakref.ref(job.nodes["total"])
    again = function_pod(output_keys="total")(_total_of)
    with job:
        again.pod(source, label="total")

    job.compile()

    assert job.nodes["total"].producer is again.pod
    gc.collect()
    assert replaced() is None


def test_a_wait_superseded_by_a_caller_attachment_lets_the_former_database_go() -> None:
    """After the compile keeps a caller's database, the node no longer waits.

    CodeRabbit on #742 (12f9917): the wait of a node the caller attached a new
    database to stayed listed, with the database the node stored in before, which
    was then kept alive.
    """
    source = _source()
    job = PipelineJob("job", InMemoryArrowDatabase(), auto_compile=False)
    with job:
        counted_total.pod(source, label="total")
    job.compile()
    node = job.nodes["total"]
    before = InMemoryArrowDatabase()
    node.attach_databases(pipeline_database=before, result_database=before)
    former = weakref.ref(before)
    with _interrupt_install_of("total"), pytest.raises(KeyboardInterrupt):
        job.bind(database=InMemoryArrowDatabase())
    own = InMemoryArrowDatabase()
    node.attach_databases(pipeline_database=own, result_database=own)
    del before

    job.compile()

    assert job.nodes["total"] is node
    gc.collect()
    assert former() is None
    job.run()
    assert _paths_naming(own, "counted_total") != []


def test_a_later_bind_replaces_an_attachment_made_after_an_earlier_one() -> None:
    """A second database-changing bind replaces what the caller attached before it.

    CodeRabbit on #742 (12f9917, architecture): a second bind interrupted before a
    node kept the first bind's record, so the next compile took the attachment the
    second bind was to replace for one made after it, and kept it.
    """
    source = _source()
    job = PipelineJob("job", InMemoryArrowDatabase(), auto_compile=False)
    with job:
        counted_total.pod(source, label="total")
    job.compile()
    with _interrupt_install_of("total"), pytest.raises(KeyboardInterrupt):
        job.bind(database=InMemoryArrowDatabase())
    caller = InMemoryArrowDatabase()
    job.nodes["total"].attach_databases(
        pipeline_database=caller, result_database=caller
    )
    latest = InMemoryArrowDatabase()
    with _interrupt_install_of("total"), pytest.raises(KeyboardInterrupt):
        job.bind(database=latest)

    job.compile()

    job.run()
    assert caller.list_table_paths() == []
    assert _paths_naming(latest, "counted_total") != []


# Every sequence of up to three steps over two nodes, then a compile and a run,
# checked against the stated rule: the latest database-changing bind decides
# which nodes wait and what each stored in when it began to wait; a compile
# gives the job's views to its new nodes and to every waiting node that does not
# now store elsewhere (a database the caller attached since), and leaves no node
# waiting when it completes; a compile that would rebuild a node holding a
# database of the caller's is refused, and changes nothing.
_NODES: tuple[str, ...] = ("total", "product")
_STEPS = (
    ("bind", None),
    *(("bind", label) for label in _NODES),
    *(("compile", label) for label in _NODES),
    *(("attach", label) for label in _NODES),
    *(("record", label) for label in _NODES),
)


def _sequence_id(sequence: tuple[tuple[str, str | None], ...]) -> str:
    return "-".join(
        f"{kind}{'' if label is None else '@' + label}" for kind, label in sequence
    )


_SEQUENCES = [
    pytest.param(sequence, runner, id=f"{runner}-{_sequence_id(sequence)}")
    for length in (1, 2, 3)
    for sequence in itertools.product(_STEPS, repeat=length)
    for runner in ("sync", "async")
]


@pytest.fixture(scope="module")
def equal_pods() -> dict[str, list[Any]]:
    """Per node, four distinct pod objects of one identity: one per recording.

    Built once: making a function pod reads its git information, which is most of
    a sequence's time.
    """
    functions = {"total": _total_of, "product": _product_of}
    return {
        label: [function_pod(output_keys=label)(functions[label]) for _ in range(4)]
        for label in _NODES
    }


@pytest.mark.parametrize(("sequence", "runner"), _SEQUENCES)
def test_interrupted_binds_and_attachments_follow_one_rule(
    sequence: tuple[tuple[str, str | None], ...],
    runner: str,
    equal_pods: dict[str, list[Any]],
) -> None:
    """Interruptions, rebinds, attachments and re-recorded steps end where the rule says.

    The coordinator's check of #742 after CodeRabbit's reviews of 8aef9b6 and
    12f9917, with the cases of the earlier rounds: a compile interrupted after
    publishing, and a step recorded again with an equal pod.
    """
    functions = {"total": _total_of, "product": _product_of}
    source = _source()
    job_database = InMemoryArrowDatabase()
    job = PipelineJob("job", job_database, auto_compile=False)

    unused = {label: iter(pods) for label, pods in equal_pods.items()}

    def record(label: str) -> None:
        with job:
            next(unused[label]).pod(source, label=label)

    for label in _NODES:
        record(label)
    job.compile()
    databases = [job_database]
    job_views = {id(job_database)}
    # The model: where each node stores, the nodes waiting, the steps recorded
    # again and not compiled yet, and the job's current database.
    stores = dict.fromkeys(_NODES, job_database)
    waiting: set[str] = set()
    recorded: set[str] = set()
    target = job_database
    install = FunctionJobNode._attach_databases  # pyright: ignore[reportPrivateUsage]  # the install step interrupted

    def compile_job(stop: str | None) -> bool:
        """Compile, stopping at ``stop``; whether the compile was refused."""
        nonlocal waiting, recorded
        refused = any(id(stores[label]) not in job_views for label in recorded)
        receivers = recorded | waiting
        installed: list[str] = []

        def interrupted(node: FunctionJobNode, *args: Any, **kwargs: Any) -> None:
            if "pipeline_database" in kwargs and node.label == stop:
                raise KeyboardInterrupt
            install(node, *args, **kwargs)
            if "pipeline_database" in kwargs:
                installed.append(node.label)

        stopped = False
        with mock.patch.object(FunctionJobNode, "_attach_databases", interrupted):
            if refused:
                with pytest.raises(ValueError, match="ITL-2122"):
                    job.compile()
                return True
            try:
                job.compile()
            except KeyboardInterrupt:
                stopped = True
        assert stopped == (stop in receivers)
        # Completed, it installs exactly the nodes the rule names; stopped, the
        # ones before the stop, in the job's order.
        if stopped:
            assert set(installed) < receivers
        else:
            assert set(installed) == receivers
        for label in installed:
            stores[label] = target
        waiting = receivers - set(installed) if stopped else set()
        recorded = set()
        return False

    for kind, label in sequence:
        if kind == "record":
            assert label is not None
            record(label)
            recorded.add(label)
        elif kind == "compile":
            _ = compile_job(label)
        elif kind == "attach":
            assert label is not None
            database = InMemoryArrowDatabase()
            databases.append(database)
            job.nodes[label].attach_databases(
                pipeline_database=database, result_database=database
            )
            stores[label] = database
            waiting.discard(label)
        else:
            database = InMemoryArrowDatabase()
            databases.append(database)
            job_views.add(id(database))
            installed: list[str] = []

            def interrupted(
                node: FunctionJobNode,
                *args: Any,
                stop: str | None = label,
                done: list[str] = installed,
                **kwargs: Any,
            ) -> None:
                if "pipeline_database" in kwargs and node.label == stop:
                    raise KeyboardInterrupt
                install(node, *args, **kwargs)
                if "pipeline_database" in kwargs:
                    done.append(node.label)

            with mock.patch.object(FunctionJobNode, "_attach_databases", interrupted):
                if label is None:
                    job.bind(database=database)
                else:
                    with pytest.raises(KeyboardInterrupt):
                        job.bind(database=database)
            if label is None:
                assert set(installed) == set(_NODES)
            else:
                assert label not in installed
            target = database
            waiting = set(_NODES) - set(installed)
            for name in installed:
                stores[name] = database

    if compile_job(None):
        return  # refused, as the rule says: the recording stays pending

    _run(job, runner)
    for name, function in functions.items():
        holding = [
            index
            for index, database in enumerate(databases)
            if _paths_naming(database, function.__name__)
        ]
        assert holding == [databases.index(stores[name])], name
