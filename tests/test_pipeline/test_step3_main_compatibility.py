"""Compare step 3 execution and public containers with the reviewed main."""

from __future__ import annotations

import asyncio
import inspect
import io
import json
import os
import subprocess
import sys
from collections.abc import Set
from contextvars import ContextVar
from dataclasses import asdict
from datetime import datetime, timezone, tzinfo
from itertools import count
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import UUID
from zipfile import ZipFile

import pytest
from deltalake import DeltaTable
from typing_extensions import override

from orcapod import Pipeline, PipelineJob, SourceNode, function_pod
from orcapod.core.operators import MergeJoin, SelectDataColumns
from orcapod.core.streams.arrow_table_stream import ArrowTableStream
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.pipeline import StatusObserver
from orcapod.pipeline.dag import GraphProtocol, OrcaDAG
from orcapod.pipeline.observer import NoOpObserver
from orcapod.sources import DictSource
from orcapod.types import SchemaLike

ROOT = Path(__file__).resolve().parents[2]
MAIN = "4faef270ede72083f5ff37b541af038d98fd3693"
CALLS: list[int] = []


@function_pod(output_keys="out")
def double(x: int) -> int:
    CALLS.append(x)
    return x * 2


def source(name: str, value: int) -> DictSource:
    return DictSource(
        [{"id": 1, "x": value}, {"id": 2, "x": value + 1}],
        source_id=name,
        tag_columns=["id"],
        tag_only_columns=True,
    )


class FrozenClock(datetime):
    @classmethod
    @override
    def now(cls, tz: tzinfo | None = None) -> datetime:
        return cls(2026, 1, 1, tzinfo=timezone.utc).astimezone(tz)


def stored_run(path: Path, mode: str) -> dict[str, Any]:
    """Freeze generated fields so every stored column can be compared."""
    CALLS.clear()
    database = DeltaTableDatabase(path / "data")
    observer = StatusObserver(status_database=DeltaTableDatabase(path / "status"))
    with PipelineJob("compat", database=database) as job:
        double.pod(source("a", 3), label="result_a")
        double.pod(source("b", 8), label="result_b")
    shared = source("shared", 3)
    job.bind(sources={"a": shared, "b": shared})
    results = count(1)
    statuses = count(50)
    correlations = count(100)
    with (
        patch(
            "orcapod.core.data_function.uuid7",
            side_effect=lambda: UUID(int=next(results)),
        ),
        patch("orcapod.core.result_cache.datetime", FrozenClock),
        patch("orcapod.core.nodes.function_node.datetime", FrozenClock),
        patch("orcapod.pipeline.status_observer.datetime", FrozenClock),
        patch(
            "orcapod.pipeline.status_observer.uuid7",
            side_effect=lambda: UUID(int=next(statuses)),
        ),
        patch("uuid.uuid4", side_effect=lambda: UUID(int=next(correlations) << 64)),
    ):
        summary = (
            asyncio.run(job.run_async(observer=observer))
            if mode == "async"
            else job.run(observer=observer)
        )
    tables = {}
    for log in path.rglob("_delta_log"):
        table = DeltaTable(str(log.parent)).to_pyarrow_table()
        tables[str(log.parent.relative_to(path))] = {
            "schema": str(table.schema),
            "rows": sorted(table.to_pylist(), key=repr),
        }
    summary_nodes = {
        label: {key: value for key, value in asdict(node).items() if key != "node_key"}
        for label, node in getattr(summary, "nodes_by_label", summary.nodes).items()
    }
    return {
        "calls": sorted(CALLS),
        "summary": {
            "nodes": summary_nodes,
            "job_name": summary.job_name,
            "load_only": summary.load_only,
            "target": summary.target,
            "unchecked_sources": summary.unchecked_sources,
            "ran_nothing": summary.ran_nothing,
            "lost_observer_events": summary.lost_observer_events,
            "conditions": summary.conditions,
            "limits": summary.limits,
            "restricted_source_ids": summary.restricted_source_ids,
        },
        "tables": tables,
    }


def api() -> dict[str, Any]:
    """Walk public signatures and sample every graph/job container family."""

    def signatures(cls):
        members = {}
        for name, value in inspect.getmembers(cls):
            if name.startswith("_") and name not in {
                "__init__",
                "__enter__",
                "__exit__",
                "__contains__",
                "__iter__",
                "__len__",
            }:
                continue
            if name == "nodes_by_label":  # Step 3 adds the explicit label index.
                continue
            if isinstance(value, property) and value.fget is not None:
                members[name] = str(inspect.signature(value.fget))
            elif inspect.isfunction(value) or inspect.ismethod(value):
                members[name] = str(inspect.signature(value))
        return members

    def kinds(**values):
        return {name: type(value).__name__ for name, value in values.items()}

    def graph_kinds(pipeline):
        graph = pipeline.graph
        return kinds(
            nodes=graph.nodes,
            edges=graph.edges,
            predecessors=graph.predecessors(next(iter(graph))),
            successors=graph.successors(next(iter(graph))),
        )

    def dag_kinds(dag, first, last):
        return kinds(
            nodes=dag.nodes(),
            edges=dag.edges(),
            iterator=iter(dag),
            node_attrs=dag.node_attrs(first),
            successors=dag.successors(first),
            predecessors=dag.predecessors(last),
            ancestors=dag.ancestors(last),
            topological_sort=dag.topological_sort(),
        )

    dags = OrcaDAG()
    dags.add_edge("a", "b")
    dataset = source("a", 3)
    with Pipeline("public") as blueprint:
        double.pod(SourceNode.from_stream(dataset, name="a"), label="result")
    with PipelineJob("public", database=InMemoryArrowDatabase()) as job:
        double.pod(dataset, label="result")
    detached = job.result.as_node()
    detached_lookup = list(n.label for n in job.dag.predecessors(detached))
    exchange = job.to_invocations()
    converted = job.as_pipeline()
    return {
        "signatures": {
            cls.__name__: signatures(cls)
            for cls in (GraphProtocol, OrcaDAG, Pipeline, PipelineJob)
        },
        "dag": dag_kinds(dags, "a", "b"),
        "deterministic_sort": type(dags.topological_sort_deterministic()).__name__,
        "blueprint_dag": dag_kinds(blueprint.dag, blueprint.a, blueprint.result),
        "job_dag": dag_kinds(job.dag, job.a, job.result),
        "blueprint_graph": graph_kinds(blueprint),
        "job_graph": graph_kinds(job),
        "detached_lookup": detached_lookup,
        "pipeline": kinds(
            name=blueprint.name,
            nodes=blueprint.nodes,
            source_pods=blueprint.source_pods,
            operator_pods=blueprint.operator_pods,
            function_pods=blueprint.function_pods,
            graph=blueprint.graph,
            dag=blueprint.dag,
            diagram=blueprint.diagram(),
        ),
        "job": kinds(
            name=job.name,
            nodes=job.nodes,
            source_pods=job.source_pods,
            operator_pods=job.operator_pods,
            function_pods=job.function_pods,
            graph=job.graph,
            dag=job.dag,
            diagram=job.diagram(),
            sources=job.sources,
            unbound_sources=job.unbound_sources,
            exchange_sources=exchange.source_streams,
            exchange_invocations=exchange.invocations,
            pipeline=job.pipeline,
            compiled_pipeline=job.compiled_pipeline,
            as_pipeline=converted,
            run=job.run(),
        ),
    }


@pytest.fixture(scope="module")
def baseline(tmp_path_factory: pytest.TempPathFactory) -> Path | None:
    archive = subprocess.run(
        ["git", "archive", "--format=zip", MAIN, "src"],
        cwd=ROOT,
        capture_output=True,
        check=False,
    )
    if archive.returncode:
        return None
    path = tmp_path_factory.mktemp("step3-main")
    with ZipFile(io.BytesIO(archive.stdout)) as contents:
        contents.extractall(path)
    return path / "src"


def probe(package: Path, *args: str) -> dict[str, Any]:
    output = subprocess.check_output(
        [sys.executable, str(Path(__file__).resolve()), *args],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(map(str, (package, ROOT)))},
        text=True,
    )
    return json.loads(output)


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_shared_binding_matches_main(
    tmp_path: Path, baseline: Path | None, mode: str
) -> None:
    actual = probe(ROOT / "src", "store", str(tmp_path / "branch"), mode)
    assert actual["calls"] == [3, 4]
    assert set(actual["summary"]["nodes"]) == {"result_a"}
    assert actual["summary"]["nodes"]["result_a"]["computed"] == 2
    assert sorted(len(table["rows"]) for table in actual["tables"].values()) == [
        2,
        2,
        4,
    ]
    if baseline is not None:
        assert actual == probe(baseline, "store", str(tmp_path / "main"), mode)


def test_graph_and_job_public_collection_contract(baseline: Path | None) -> None:
    actual = probe(ROOT / "src", "api")
    assert actual["job_dag"] == actual["blueprint_dag"]
    for name in ("job_dag", "blueprint_dag"):
        for operation in ("nodes", "predecessors", "successors", "ancestors"):
            assert actual[name][operation] == "NodeSet"
            actual[name][operation] = actual["dag"][operation]
        assert actual[name]["edges"] == "EdgeView"
        actual[name]["edges"] = actual["dag"]["edges"]
        assert actual[name]["iterator"] == "dict_valueiterator"
        actual[name]["iterator"] = actual["dag"]["iterator"]
    if baseline is not None:
        main = probe(baseline, "api")
        for cls in ("GraphProtocol", "OrcaDAG"):
            for operation in ("predecessors", "successors", "ancestors"):
                assert actual["signatures"][cls][operation].endswith("'Set[NodeT]'")
                actual["signatures"][cls][operation] = main["signatures"][cls][
                    operation
                ]
        assert actual == main


def public_job_views() -> dict[str, Any]:
    """Walk each public job topology view through binding and rebinding."""

    def describe(job, original=None):
        def public_members(obj):
            return {
                name: type(getattr(obj, name)).__name__
                for name in dir(type(obj))
                if not name.startswith("_") and name != "nodes_by_label"
            }

        def node_labels(nodes):
            return sorted(node.label for node in nodes)

        def listing(nodes):
            kind = type(nodes).__name__
            if kind in {"NodeSet", "dict_keys", "frozenset"}:
                kind = "node set"
            return [kind, node_labels(nodes)]

        def mapping(nodes):
            return [
                type(nodes).__name__,
                type(nodes.keys()).__name__,
                type(nodes.items()).__name__,
                listing(nodes.values()),
            ]

        dag = job.dag
        graph = job.graph
        vertices = list(dag)
        labels = {key: attrs["label"] for key, attrs in graph.nodes(data=True)}
        node_index = {key: node.label for key, node in job.nodes.items()}
        is_head = hasattr(job, "nodes_by_label")
        if is_head:
            assert node_index == labels
            assert all(key.startswith(("node_hash_v1:", "legacy:")) for key in labels)
        else:
            assert set(node_index) == set(node_index.values())
            assert all(key.startswith("semantic_v1:") for key in labels)

        def lookup(view, node, method):
            try:
                value = method(node)
            except KeyError:
                # Main inserted the node under its old Python hash. Its
                # unbound view records the entry still present under that key.
                assert not is_head and original is not None
                return original["members"][view][node.label]
            return value

        def adjacency(method):
            return {
                node.label: lookup(method.__name__, node, lambda n: listing(method(n)))
                for node in vertices
            }

        def hash_adj(items):
            return {
                labels[key]: sorted(labels[neighbour] for neighbour in neighbours)
                for key, neighbours in items
            }

        return {
            "types": {
                "dag": public_members(dag),
                "graph": public_members(graph),
                "job": public_members(job),
                "nodes": public_members(job.nodes),
            },
            "members": {
                "nodes": listing(dag.nodes()),
                "iteration": listing(dag),
                "sorted": listing(dag.topological_sort()),
                "job_nodes": mapping(job.nodes),
                "labels": mapping(getattr(job, "nodes_by_label", job.nodes)),
                "source_pods": mapping(job.source_pods),
                "function_pods": mapping(job.function_pods),
                "operator_pods": mapping(job.operator_pods),
                "blueprint_nodes": mapping(job.compiled_pipeline.nodes),
                "invocation_sources": mapping(job.to_invocations().source_streams),
                "invocations": listing(job.to_invocations().invocations),
                "graph_nodes": sorted(labels.values()),
                "edges": sorted((up.label, down.label) for up, down in dag.edges()),
                "graph_edges": sorted(
                    (labels[up], labels[down]) for up, down in graph.edges
                ),
                "successors": adjacency(dag.successors),
                "predecessors": adjacency(dag.predecessors),
                "ancestors": adjacency(dag.ancestors),
                "graph_successors": hash_adj(graph.succ.items()),
                "graph_predecessors": hash_adj(graph.pred.items()),
                "degrees": {
                    node.label: lookup("degrees", node, dag.in_degree)
                    for node in vertices
                },
                "attrs": {
                    node.label: lookup("attrs", node, dag.node_attrs)
                    for node in vertices
                },
                "size": len(dag),
                "runnable": {
                    label: job.is_runnable(label) for label in labels.values()
                },
                "unbound": sorted(job.unbound_sources),
                "complete": job.is_complete(),
                "sources": sorted(job.sources),
            },
        }

    first, second = source("first", 3), source("second", 8)
    with Pipeline("public") as blueprint:
        double.pod(SourceNode.from_stream(first, name="a"), label="result_a")
        double.pod(SourceNode.from_stream(second, name="b"), label="result_b")
    job = PipelineJob.from_pipeline(blueprint, database=InMemoryArrowDatabase())
    states = {"unbound": describe(job)}
    job.bind(sources={"a": first, "b": second})
    states["distinct"] = describe(job, states["unbound"])
    job.bind(sources={"a": first, "b": first})
    states["shared"] = describe(job, states["unbound"])
    job.bind(sources={"b": source("replacement", 13)})
    states["rebound"] = describe(job, states["unbound"])
    with Pipeline("legacy") as legacy:
        CustomSelect(["x"])(SourceNode.from_stream(first, name="a"), label="legacy")
    states["legacy"] = describe(PipelineJob.from_pipeline(legacy))
    return states


def test_public_job_topology_keeps_every_slot(baseline: Path | None) -> None:
    actual = probe(ROOT / "src", "views")
    expected = actual["unbound"]["members"]
    for name in ("distinct", "shared", "rebound"):
        members = actual[name]["members"]
        for view, value in expected.items():
            if view not in {"runnable", "unbound", "complete", "sources"}:
                assert members[view] == value, (name, view)
    if baseline is not None:
        main = probe(baseline, "views")
        # Main rehashes nodes in its topological sorter and loses a shared
        # slot there. Its ordinary iteration still reports the full graph.
        shared = main["shared"]["members"]
        assert set(shared["sorted"][1]) < set(shared["iteration"][1])
        shared["sorted"] = main["unbound"]["members"]["sorted"]
        assert actual == main


def test_keyed_dag_views_keep_content_equal_neighbours() -> None:
    first, second = source("first", 3), source("second", 8)
    with PipelineJob("public") as job:
        double.pod(first, label="result_a")
        double.pod(second, label="result_b")

    dag = job.dag
    view = dag.nodes()
    job.bind(sources={"first": first, "second": first})
    assert job.first.content_hash() == job.second.content_hash()
    dag.add_edge(job.second, job.result_a)
    assert {node.label for node in view} == {"first", "second", "result_a", "result_b"}
    for members in (dag.predecessors(job.result_a), dag.ancestors(job.result_a)):
        assert isinstance(members, Set)
        assert {node.label for node in members} == {"first", "second"}
        assert job.first in members and job.second in members


def save_captured_blueprint(path: Path) -> None:
    """Save a separate blueprint that captured a live slot before its rebind."""
    with PipelineJob("upstream", database=InMemoryArrowDatabase()) as job:
        double.pod(source("first", 3), label="upstream_result")
    with Pipeline("blueprint") as blueprint:
        selected = CustomSelect(["x"])(job.first, label="selected")
        double.pod(selected, label="down")
    blueprint.save(path / "before.json")
    job.bind(sources={"first": source("second", 4)})
    blueprint.save(path / "after.json")


def test_blueprint_wire_keys_survive_upstream_rebind(
    tmp_path: Path, baseline: Path | None
) -> None:
    branch = tmp_path / "branch"
    probe(ROOT / "src", "wire", str(branch))
    before = (branch / "before.json").read_bytes()
    after = (branch / "after.json").read_bytes()
    assert before == after
    if baseline is not None:
        main = tmp_path / "main"
        probe(baseline, "wire", str(main))
        assert before == (main / "before.json").read_bytes()
        assert after == (main / "after.json").read_bytes()


class CustomSelect(SelectDataColumns):
    """A plain custom operator without step 1 identity support."""


class NodeStarts(NoOpObserver):
    def __init__(self) -> None:
        self.addresses: dict[str, str] = {}

    @override
    def on_node_start(
        self, node_label: str, node_hash: str, tag_schema: SchemaLike | None = None
    ) -> None:
        self.addresses[node_label] = node_hash


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_legacy_keys_and_observer_addresses_survive_binding(mode: str) -> None:
    dataset = source("a", 3)
    with Pipeline("fallback") as blueprint:
        slot = SourceNode.from_stream(dataset, name="a")
        double.pod(CustomSelect(["x"])(slot, label="step"), label="result")
    job = PipelineJob.from_pipeline(blueprint, database=InMemoryArrowDatabase())
    keys = {node.label: key for key, node in job.nodes.items()}
    assert keys["step"].startswith("legacy:")
    assert keys["result"].startswith("legacy:")
    for dataset in (dataset, source("replacement", 13)):
        job.bind(sources={"a": dataset})
        observer = NodeStarts()
        summary = (
            asyncio.run(job.run_async(observer=observer))
            if mode == "async"
            else job.run(observer=observer)
        )
        assert observer.addresses == keys
        assert set(summary.nodes) == {keys["result"]}
        job.compile()
        assert {node.label: key for key, node in job.nodes.items()} == keys
        assert set(job.graph.nodes) == set(keys.values())


@pytest.mark.parametrize("equal", [False, True])
def test_raw_arrow_inputs_get_slot_names_before_capture_deduplication(
    equal: bool,
) -> None:
    table = source("events", 3).as_table(columns={"system_tags": True})
    first = ArrowTableStream(table.slice(0, 1), tag_columns=["id"])
    second = ArrowTableStream(table.slice(0 if equal else 1, 1), tag_columns=["id"])
    with PipelineJob("raw-live", database=InMemoryArrowDatabase()) as job:
        double.pod(first, label="result_a")
        double.pod(second, label="result_b")
    assert len(job.dag) == (2 if equal else 4)
    assert job.run().ok
    assert job.result_b.as_table()["out"].to_pylist() == ([6] if equal else [8])
    if not equal:
        assert job.result_a.as_table()["out"].to_pylist() == [6]


def test_direct_blueprint_save_keeps_first_wire_representative(tmp_path: Path) -> None:
    first, second = source("a", 3), source("b", 8)
    with PipelineJob("upstream", database=InMemoryArrowDatabase()) as upstream:
        double.pod(first, label="up_a")
        double.pod(second, label="up_b")
    upstream.bind(sources={"a": first, "b": first})
    save_shared_blueprints(upstream, tmp_path)
    for name, result in (
        ("separate", "result_a"),
        ("join", "join"),
        ("labels", "alpha"),
    ):
        file = tmp_path / f"shared-{name}.json"
        saved = json.loads(file.read_text())
        labels = [node["label"] for node in saved["nodes"].values()]
        assert labels == [f"a:{first.content_hash().to_hex()}", result]
        assert len(saved["edges"]) == 1
        loaded = Pipeline.load(file)
        assert [node.label for node in loaded.dag] == labels


def test_foreign_compiled_node_uses_its_graph_key_for_adjacency() -> None:
    first, second = source("first", 3), source("second", 8)
    with Pipeline("foreign") as blueprint:
        double.pod(SourceNode.from_stream(first, name="a"), label="result")
    original = PipelineJob.from_pipeline(blueprint, sources={"a": first})
    foreign = PipelineJob.from_pipeline(blueprint, sources={"a": second})
    assert foreign.result in original.dag.nodes()
    assert foreign.result in original.dag
    assert foreign.a in original.dag.predecessors(foreign.result)
    assert foreign.result in original.dag.successors(foreign.a)
    assert foreign.a in original.dag.ancestors(foreign.result)
    assert (foreign.a, foreign.result) in original.dag.edges()
    assert [(a.label, b.label) for a, b in original.dag.edges()] == [("a", "result")]


def save_shared_blueprints(upstream: PipelineJob, path: Path) -> None:
    with Pipeline("shared-separate") as separate:
        double.pod(upstream.a, label="result_a")
        double.pod(upstream.b, label="result_b")
    separate.save(path / "shared-separate.json")
    with Pipeline("shared-join") as joined:
        MergeJoin()(upstream.a, upstream.b, label="join")
    joined.save(path / "shared-join.json")
    with Pipeline("shared-labels") as labels:
        double.pod(upstream.a, label="zulu")
        double.pod(upstream.b, label="alpha")
    labels.save(path / "shared-labels.json")


def extended_walk(path: Path, mode: str) -> dict[str, Any]:
    """Walk topology in each job state, and save each state's original bytes."""
    database = InMemoryArrowDatabase()
    first, second = source("a", 3), source("b", 8)
    with Pipeline("identity-walk") as blueprint:
        double.pod(SourceNode.from_stream(first, name="a"), label="result_a")
        double.pod(SourceNode.from_stream(second, name="b"), label="result_b")
    job = PipelineJob.from_pipeline(blueprint, database=database)
    views: dict[str, Any] = {}
    is_head = hasattr(job, "nodes_by_label")

    def visit(state: str, current: PipelineJob) -> None:
        dag = current.dag
        nodes = tuple(dag)

        def predecessor_labels(node):
            try:
                return sorted(up.label for up in dag.predecessors(node))
            except KeyError:
                assert not is_head
                return sorted(
                    node_labels[up]
                    for up in current.graph.predecessors(keys[node.label])
                )

        node_labels = {
            key: attrs["label"] for key, attrs in current.graph.nodes(data=True)
        }
        keys = {label: key for key, label in node_labels.items()}
        views[state] = {
            "vertices": [node.label for node in nodes],
            "edges": sorted((up.label, down.label) for up, down in dag.edges()),
            "predecessors": {node.label: predecessor_labels(node) for node in nodes},
        }
        current.save(path / f"{state}.json")

    def run(current: PipelineJob) -> Any:
        ids = count(100)
        with patch("uuid.uuid4", side_effect=lambda: UUID(int=next(ids) << 64)):
            return (
                asyncio.run(current.run_async()) if mode == "async" else current.run()
            )

    visit("template", job)
    job.bind(sources={"a": first, "b": second})
    visit("bound", job)
    assert run(job).ok
    visit("run", job)
    loaded = PipelineJob.load(path / "run.json", database=database)
    visit("loaded", loaded)
    job.result_a.clear_cache()
    visit("cleared", job)
    from orcapod.sources import SpiralDBTableSource
    from tests.test_core.sources.test_spiraldb_table_source_where import (
        _KEYS,
        _PROJECT,
        _rows,
    )
    from tests.test_databases import fake_spiral_sdk

    with fake_spiral_sdk.install(path / "spiral"):
        project = fake_spiral_sdk.ExternalProject(_PROJECT)
        with patch("uuid.uuid4", return_value=UUID(int=101 << 64)):
            project.create_table("default.event", key_schema=_KEYS).write(
                _rows(["m1", "m2"], [1, 2])
            )
        restricted_source = SpiralDBTableSource(
            _PROJECT, "event", source_id="events", tag_only_columns=True
        ).where(subject_id="m1")
        with PipelineJob("restricted", database=database) as restricted:
            SelectDataColumns(["amplitude"])(restricted_source, label="selected")
        assert run(restricted).ok
        visit("restricted", restricted)
    foreign = PipelineJob.from_pipeline(blueprint, sources={"a": second, "b": first})
    views["foreign"] = [
        foreign.result_a in job.dag.nodes(),
        foreign.result_a in job.dag,
    ]
    if is_head:
        assert foreign.a in job.dag.predecessors(foreign.result_a)
        assert foreign.result_a in job.dag.successors(foreign.a)
        assert foreign.a in job.dag.ancestors(foreign.result_a)
        assert (foreign.a, foreign.result_a) in job.dag.edges()
    table = first.as_table(columns={"system_tags": True})
    for name, position in (("raw-distinct", 1), ("raw-equal", 0)):
        raw_a = ArrowTableStream(table.slice(0, 1), tag_columns=["id"])
        raw_b = ArrowTableStream(table.slice(position, 1), tag_columns=["id"])
        with PipelineJob(name, database=database) as raw:
            # A single explicit label for the repeated invocation avoids the
            # separately approved change to repeated explicit-label selection.
            double.pod(raw_a, label="result_a")
            double.pod(raw_b, label="result_b" if position else None)
        assert run(raw).ok
        visit(name, raw)
    job.bind(sources={"a": first, "b": first})
    save_shared_blueprints(job, path)
    return views


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_extended_public_walk_and_saved_bytes(
    tmp_path: Path, baseline: Path | None, mode: str
) -> None:
    current = tmp_path / "head"
    actual = probe(ROOT / "src", "extended", str(current), mode)
    assert actual["foreign"] == [True, True]
    assert len(actual["raw-distinct"]["vertices"]) == 4
    assert len(actual["raw-equal"]["vertices"]) == 2
    if baseline is not None:
        previous = tmp_path / "main"
        expected = probe(baseline, "extended", str(previous), mode)
        assert expected.pop("foreign") == [False, False]
        del actual["foreign"]
        assert actual == expected
        for path in sorted(current.glob("*.json")):
            assert path.read_bytes() == (previous / path.name).read_bytes(), path.name


def test_graph_walk_never_uses_node_python_identity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from orcapod.core.base import ContentIdentifiableBase
    from orcapod.core.streams.base import StreamBase
    from orcapod.pipeline import dag, graph
    from orcapod.pipeline.pod_invocation import PodInvocation

    project = dag.project_legacy_graph
    original_hash = ContentIdentifiableBase.__hash__
    original_eq = ContentIdentifiableBase.__eq__
    projecting = ContextVar("projecting", default=False)

    def only_at_boundary(original):
        def checked(node, *args):
            if isinstance(node, (StreamBase, PodInvocation)) and not projecting.get():
                pytest.fail(f"{original.__name__} called on {type(node).__name__}")
            return original(node, *args)

        return checked

    def project_with_legacy_identity(*args, **kwargs):
        marker = projecting.set(True)
        try:
            return project(*args, **kwargs)
        finally:
            projecting.reset(marker)

    monkeypatch.setattr(
        ContentIdentifiableBase, "__hash__", only_at_boundary(original_hash)
    )
    monkeypatch.setattr(
        ContentIdentifiableBase, "__eq__", only_at_boundary(original_eq)
    )
    monkeypatch.setattr(dag, "project_legacy_graph", project_with_legacy_identity)
    monkeypatch.setattr(graph, "project_legacy_graph", project_with_legacy_identity)
    extended_walk(tmp_path, "sync")


if __name__ == "__main__":
    if sys.argv[1] == "api":
        print(json.dumps(api()))
    elif sys.argv[1] == "views":
        print(json.dumps(public_job_views()))
    elif sys.argv[1] == "wire":
        save_captured_blueprint(Path(sys.argv[2]))
        print("{}")
    elif sys.argv[1] == "extended":
        print(json.dumps(extended_walk(Path(sys.argv[2]), sys.argv[3])))
    else:
        print(json.dumps(stored_run(Path(sys.argv[2]), sys.argv[3]), default=str))
