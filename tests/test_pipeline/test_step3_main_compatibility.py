"""Compare step 3 execution and public containers with the reviewed main."""

from __future__ import annotations

import asyncio
import io
import json
import os
import subprocess
import sys
from collections.abc import Collection
from dataclasses import asdict
from datetime import datetime, timezone, tzinfo
from itertools import count, product
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch
from uuid import UUID
from zipfile import ZipFile

import pytest
from deltalake import DeltaTable
from typing_extensions import override

from orcapod import Pipeline, PipelineJob, SourceNode, function_pod
from orcapod.core.operators import Join, SelectDataColumns
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.errors import UnboundSourceError
from orcapod.pipeline import StatusObserver
from orcapod.pipeline.observer import NoOpObserver
from orcapod.pipeline.serialization import OPERATOR_REGISTRY, register_operator
from orcapod.protocols.core_protocols import ArgumentGroup, StreamProtocol
from orcapod.sources import CSVSource, DictSource
from orcapod.types import SchemaLike

ROOT = Path(__file__).resolve().parents[2]
MAIN = "2a3ddf7fdb6eb0ec7f81b8300c39bc426c42c9a5"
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
    # A single branch gives generated event IDs the same assignment order in
    # both processes even when the async scheduler is under load.
    job.bind(sources={"a": source("left", 3)})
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
    return {
        "calls": sorted(CALLS),
        "summary": {
            "nodes": {label: asdict(node) for label, node in summary.nodes.items()},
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
        timeout=60,
    )
    return json.loads(output)


class CustomSelect(SelectDataColumns):
    """A plain custom operator without step 1 identity support."""


class CustomJoin(Join):
    """Inherit the library's commutative symmetry."""


class ExplicitCommutativeJoin(CustomJoin):
    @override
    def argument_symmetry(self, streams: Collection[StreamProtocol]) -> ArgumentGroup:
        return frozenset(streams)

    @override
    def identity_structure(self) -> Any:
        return ("custom_join", 1)


class OrderedJoin(CustomJoin):
    @override
    def argument_symmetry(self, streams: Collection[StreamProtocol]) -> ArgumentGroup:
        return tuple(streams)


class IdentifiedOrderedJoin(OrderedJoin):
    @override
    def identity_structure(self) -> Any:
        return ("ordered_join", 1)


class IdentifiedSelect(CustomSelect):
    @override
    def argument_symmetry(self, streams: Collection[StreamProtocol]) -> ArgumentGroup:
        return tuple(streams)[0]

    @override
    def identity_structure(self) -> Any:
        return ("custom_select_x", 1)


CUSTOM_OPERATORS = (
    CustomJoin,
    ExplicitCommutativeJoin,
    OrderedJoin,
    IdentifiedOrderedJoin,
    CustomSelect,
    IdentifiedSelect,
)


@function_pod(output_keys="out")
def adjust(x: int, y: int) -> int:
    return x * 100 + y + 1


def custom_operator_case(
    directory: Path,
    operator: str,
    mode: str,
    receiver: str,
    order: str,
    sources: str,
) -> dict[str, Any]:
    """Observe downstream rows, saved bytes and a fresh load of the same job."""
    directory.mkdir(parents=True, exist_ok=True)

    def csv_source(name: str, column: str, value: int) -> CSVSource:
        path = directory / f"{name}.csv"
        _ = path.write_text(f"id,{column}\n1,{value}\n2,{value + 1}\n")
        return CSVSource(
            str(path), source_id=name, tag_columns=["id"], tag_only_columns=True
        )

    operator_class = next(cls for cls in CUSTOM_OPERATORS if cls.__name__ == operator)
    database = InMemoryArrowDatabase()
    graph = (
        Pipeline("custom_operator")
        if receiver == "pipeline"
        else PipelineJob("custom_operator", database=database)
    )
    unary = issubclass(operator_class, CustomSelect)
    original = (csv_source("a", "x", 2), csv_source("b", "x" if unary else "y", 5))
    repeated = (
        original
        if sources == "shared"
        else (csv_source("c", "x", 12), csv_source("d", "x" if unary else "y", 15))
    )
    second_inputs = repeated[::-1] if order == "reverse" else repeated
    first_args = original[:1] if unary else original
    second_args = second_inputs[:1] if unary else second_inputs
    with graph:
        if issubclass(operator_class, CustomSelect):
            first_pod, second_pod = operator_class(["x"]), operator_class(["x"])
        else:
            first_pod, second_pod = operator_class(), operator_class()
        _ = first_pod(*first_args, label="first")
        second = second_pod(*second_args, label="second")
        _ = (double if unary else adjust).pod(second, label="adjusted")
    job = (
        graph
        if isinstance(graph, PipelineJob)
        else PipelineJob.from_pipeline(
            graph,
            sources={
                stream.source_name: stream for stream in (*first_args, *second_args)
            },
            database=database,
        )
    )

    def observe(target: PipelineJob, *, load_only: bool = False) -> dict[str, Any]:
        summary = (
            asyncio.run(target.run_async(load_only=load_only))
            if mode == "async"
            else target.run(load_only=load_only)
        )
        node = target.function_pods["adjusted"]
        return {
            "ok": summary.ok,
            "computed": summary.nodes["adjusted"].computed,
            "rows": sorted(node.as_table()["out"].to_pylist()),
        }

    path = directory / "job.json"
    with (
        patch("orcapod.pipeline.job.uuid", SimpleNamespace(uuid4=lambda: UUID(int=1))),
        patch("orcapod.__version__", "0.4.0"),
        patch.dict(OPERATOR_REGISTRY),
    ):
        register_operator(operator, operator_class)
        live = observe(job)
        job.save(path)
        saved = path.read_bytes().decode()
        restored = PipelineJob.load(path, database=database)
        loaded = observe(restored, load_only=True)
        restored.save(path)
    return {
        "live": live,
        "loaded": loaded,
        "saved": saved,
        "resaved": path.read_bytes().decode(),
    }


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_r82_reversed_custom_join_keeps_downstream_rows(
    tmp_path: Path, mode: str
) -> None:
    actual = custom_operator_case(
        tmp_path, "CustomJoin", mode, "job", "reverse", "shared"
    )
    assert actual["live"] == {
        "ok": True,
        "computed": 2,
        "rows": [206, 307],
    }
    assert actual["loaded"] == {**actual["live"], "computed": 0}


def custom_operator_matrix(path: Path, operator: str) -> dict[str, Any]:
    result = {}
    for case in product(
        ("sync", "async"),
        ("job", "pipeline"),
        ("forward", "reverse"),
        ("shared", "distinct"),
    ):
        key = "-".join(case)
        result[key] = custom_operator_case(path / key, operator, *case)
    return result


@pytest.mark.parametrize("operator", [cls.__name__ for cls in CUSTOM_OPERATORS])
def test_custom_operator_execution_matrix(
    tmp_path: Path, baseline: Path | None, operator: str
) -> None:
    if baseline is None:
        pytest.skip("The frozen main revision is unavailable.")
    args = ("operators", str(tmp_path), operator)
    main = probe(baseline, *args)
    branch = probe(ROOT / "src", *args)
    assert branch.keys() == main.keys()
    for key, outcome in branch.items():
        assert outcome == main[key], key
        for phase in ("live", "loaded"):
            assert outcome[phase]["ok"], (key, phase)
            assert len(outcome[phase]["rows"]) == 2, (key, phase)


class NodeStarts(NoOpObserver):
    def __init__(self) -> None:
        self.addresses: dict[str, str] = {}
        self.ends: dict[str, str] = {}
        self.uri = ""

    @override
    def on_run_start(self, run_id: str, pipeline_uri: str = "") -> None:
        self.uri = pipeline_uri

    @override
    def on_node_end(self, node_label: str, node_hash: str) -> None:
        self.ends[node_label] = node_hash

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
    keys = {attrs["label"]: key for key, attrs in job._hash_graph.nodes.items()}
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
        assert observer.addresses == {
            label: job.nodes[label].content_hash().to_string() for label in keys
        }
        assert set(summary.nodes) == {"result"}
        job.compile()
        assert {
            attrs["label"]: key for key, attrs in job._hash_graph.nodes.items()
        } == keys
        assert set(job._hash_graph.nodes) == set(keys.values())


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_run_rows_and_uri_match_main(
    tmp_path: Path, baseline: Path | None, mode: str
) -> None:
    actual = probe(ROOT / "src", str(tmp_path / "branch"), mode)
    assert actual["calls"] == [3, 4]
    assert set(actual["summary"]["nodes"]) == {"result_a"}
    assert actual["summary"]["nodes"]["result_a"]["computed"] == 2
    if baseline is not None:
        assert actual == probe(baseline, str(tmp_path / "main"), mode)


def public_listings(graph: Pipeline | PipelineJob) -> dict[str, Any]:
    """Record public labels and adjacency with the node each label refers to."""
    dag = graph.dag
    listed = list(dag.nodes())
    assert sorted(map(id, listed)) == sorted(map(id, graph.nodes.values()))
    for label, node in graph.nodes.items():
        assert getattr(graph, label) is node

    def adjacency(node: Any) -> list[Any]:
        values = []
        for related in (
            dag.predecessors(node),
            dag.successors(node),
            dag.ancestors(node),
        ):
            assert isinstance(related, frozenset)
            assert hash(related) == hash(frozenset(iter(related)))
            values.append(sorted(other.label for other in related))
        return [*values, dag.in_degree(node)]

    def identity(node: Any) -> str:
        try:
            return node.content_hash().to_string()
        except UnboundSourceError:
            return node.node_hash().to_string()

    return {
        "nodes": {label: identity(node) for label, node in graph.nodes.items()},
        "source_pods": sorted(graph.source_pods),
        "function_pods": sorted(graph.function_pods),
        "operator_pods": sorted(graph.operator_pods),
        "dag_nodes": sorted(node.label for node in listed),
        "dag_iter": sorted(node.label for node in dag),
        "topological_sort": sorted(node.label for node in dag.topological_sort()),
        "edges": sorted((up.label, down.label) for up, down in dag.edges()),
        "adjacency": {node.label: adjacency(node) for node in listed},
        "runnable": {label: graph.is_runnable(label) for label in graph.nodes}
        if isinstance(graph, PipelineJob)
        else {},
    }


def public_lifecycle(path: Path, mode: str) -> dict[str, Any]:
    """Compare label assignment and observer addresses across the graph lifecycle."""
    database = InMemoryArrowDatabase()
    job = PipelineJob("compat", database=database)

    def csv_source(name: str, first: int) -> CSVSource:
        file = path.with_name(f"{name}.csv")
        file.write_text(f"id,x\n1,{first}\n2,{first + 1}\n")
        return CSVSource(
            str(file), source_id=name, tag_columns=["id"], tag_only_columns=True
        )

    with job:
        double.pod(csv_source("a", 3), label="d")
        select = SelectDataColumns(["x"])(csv_source("b", 8), label="select")
        double.pod(select, label="d")
    public = {
        "captured": public_listings(job),
        "blueprint": public_listings(job.pipeline),
    }
    job.compile()
    public["recompiled"] = public_listings(job)

    def observe(job: PipelineJob, *, load_only: bool = False) -> dict[str, Any]:
        observer = NodeStarts()
        if mode == "async":
            asyncio.run(job.run_async(observer=observer, load_only=load_only))
        else:
            job.run(observer=observer, load_only=load_only)
        return {
            "starts": observer.addresses,
            "ends": observer.ends,
            "uri": observer.uri,
        }

    fixed_run_id = UUID("01234567-89ab-4def-8abc-0123456789ab")
    with (
        patch("orcapod.pipeline.job.uuid", SimpleNamespace(uuid4=lambda: fixed_run_id)),
        patch("orcapod.__version__", "0.4.0"),
    ):
        addresses = {"first": observe(job)}
        job.save(path)
    public["run"] = public_listings(job)
    job.bind(sources={"a": csv_source("replacement", 13)})
    addresses["rebound"] = observe(job)
    loaded = PipelineJob.load(path, database=database)
    public["loaded"] = public_listings(loaded)
    for node in (*loaded.function_pods.values(), *loaded.operator_pods.values()):
        node.clear_cache()
    public["cleared"] = public_listings(loaded)
    addresses["loaded"] = observe(loaded, load_only=True)
    rows = {
        label: sorted(node.as_table()["out"].to_pylist())
        for label, node in loaded.function_pods.items()
    }
    return {
        "listings": public,
        "addresses": addresses,
        "rows": rows,
        "saved": path.read_text(),
    }


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_r65_duplicate_explicit_labels_and_public_lifecycle_match_main(
    tmp_path: Path, baseline: Path | None, mode: str
) -> None:
    actual = probe(ROOT / "src", "public", str(tmp_path / "branch.json"), mode)
    assert set(actual["rows"]) == {"d_1", "d_2"}
    assert sorted(actual["rows"].values()) == [[6, 8], [16, 18]]
    for state in ("first", "rebound", "loaded"):
        addresses = actual["addresses"][state]
        assert addresses["starts"] == addresses["ends"]
        assert addresses["starts"]
        assert all(
            digest.startswith(("content_hash_v1:", "semantic_v1:"))
            for digest in addresses["starts"].values()
        )
    if baseline is not None:
        assert actual == probe(baseline, "public", str(tmp_path / "main.json"), mode)


if __name__ == "__main__":
    args = sys.argv[1:]
    if args[0] == "public":
        print(json.dumps(public_lifecycle(Path(args[1]), args[2]), default=str))
    elif args[0] == "operators":
        print(json.dumps(custom_operator_matrix(Path(args[1]), args[2])))
    else:
        print(json.dumps(stored_run(Path(args[0]), args[1]), default=str))
