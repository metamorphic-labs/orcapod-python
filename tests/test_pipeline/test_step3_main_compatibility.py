"""Compare step 3 execution and public containers with the reviewed main."""

from __future__ import annotations

import asyncio
import inspect
import io
import json
import os
import subprocess
import sys
from dataclasses import asdict
from datetime import datetime, timezone, tzinfo
from itertools import count
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import UUID
from zipfile import ZipFile

import pytest
from typing_extensions import override
from deltalake import DeltaTable

from orcapod import Pipeline, PipelineJob, SourceNode, function_pod
from orcapod.core.operators import SelectDataColumns
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.pipeline import StatusObserver
from orcapod.pipeline.dag import GraphProtocol, OrcaDAG
from orcapod.pipeline.observer import NoOpObserver
from orcapod.sources import DictSource
from orcapod.types import SchemaLike

ROOT = Path(__file__).resolve().parents[2]
MAIN = "1fb2a7f7fab5e79a1de1f6f6a30d6a309c8b8306"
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
        env={**os.environ, "PYTHONPATH": str(package)},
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
    assert actual["job_dag"] == actual["blueprint_dag"] == actual["dag"]
    assert actual["job_dag"]["nodes"] == "dict_keys"
    assert actual["job_dag"]["predecessors"] == "frozenset"
    if baseline is not None:
        assert actual == probe(baseline, "api")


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


if __name__ == "__main__":
    if sys.argv[1] == "api":
        print(json.dumps(api()))
    else:
        print(json.dumps(stored_run(Path(sys.argv[2]), sys.argv[3]), default=str))
