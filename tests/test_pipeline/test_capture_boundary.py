"""The capture decisions in the ITL-1559 step 3 specification."""

from __future__ import annotations

import asyncio
import json
import operator
import re
from collections.abc import Callable, Iterable
from contextlib import nullcontext
from copy import deepcopy
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import networkx as nx
import pyarrow as pa
import pytest

import orcapod

from orcapod import Pipeline, PipelineJob, SourceNode, function_pod
from orcapod.core.nodes.operator_node import OperatorJobNode, OperatorNode
from orcapod.core.operators import MergeJoin, SelectDataColumns
from orcapod.core.nodes.source_node import SourceJobNode, slot_name_for
from orcapod.core.sources.source_proxy import SourceProxy
from orcapod.core.streams.arrow_table_stream import ArrowTableStream
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import (
    InconsistentSourceError,
    SourceSlotNameCollisionError,
    SourceSpecMismatchError,
    UnboundSourceError,
    UndefinedGraphMembershipError,
)
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.pipeline.dag import OrcaDAG
from orcapod.pipeline.base import ExecutionRoles, InvocationGraph
from orcapod.pipeline.networkx_backend import NetworkxBackend
from orcapod.pipeline.observer import NoOpObserver
from orcapod.pipeline.pod_invocation import OperatorInvocation, PodInvocation
from orcapod.side_effects import SideEffectPod
from orcapod.sources import ArrowTableSource, CachedSource, DictSource
from orcapod.types import Schema, SchemaLike
from orcapod.utils.schema_utils import ReservedColumnNameError

if TYPE_CHECKING:
    from orcapod.protocols.core_protocols import StreamProtocol
    from orcapod.protocols.observability_protocols import ExecutionObserverProtocol


@function_pod(output_keys="doubled")
def double(x: int) -> int:
    return 2 * x


@function_pod(output_keys="tripled")
def triple(x: int) -> int:
    return 3 * x


@function_pod(output_keys="x")
def echo(x: int) -> int:
    return x


@function_pod(output_keys="plus")
def plus(doubled: int) -> int:
    return doubled + 1


def src(name: str = "a", base: int = 3, **kwargs) -> DictSource:
    return DictSource(
        [{"id": 1, "x": base}, {"id": 2, "x": base + 1}],
        source_id=name,
        tag_columns=["id"],
        tag_only_columns=True,
        **kwargs,
    )


def blueprint() -> Pipeline:
    with Pipeline("p") as graph:
        double.pod(src("slot", 0), label="output")
    return graph


def instance(source: DictSource | None = None) -> PipelineJob:
    return PipelineJob.from_pipeline(
        blueprint(),
        database=InMemoryArrowDatabase(),
        sources={"slot": source} if source is not None else None,
    )


def new_job() -> PipelineJob:
    return PipelineJob("j", database=InMemoryArrowDatabase())


def snapshot(graph: Pipeline | PipelineJob) -> tuple[object, ...]:
    return (
        tuple(
            (
                tuple((key, dict(attrs)) for key, attrs in topology.nodes(data=True)),
                tuple(
                    (up, down, dict(attrs))
                    for up, down, attrs in topology.edges(data=True)
                ),
                dict(topology.graph),
            )
            for topology in (vars(graph)["_capture_graph"], vars(graph)["_hash_graph"])
        ),
        tuple(
            (name, tuple((key, id(value)) for key, value in vars(graph)[name].items()))
            for name in (
                "_invocation_lut",
                "_invocation_input_keys",
                "_source_streams",
                "_capture_leaves",
                "_capture_nodes",
                "_captured_calls",
            )
            + (("_captured_wire_keys",) if isinstance(graph, Pipeline) else ())
        ),
        tuple((label, id(node)) for label, node in graph.nodes.items()),
        tuple((name, id(source)) for name, source in graph.sources.items())
        if isinstance(graph, PipelineJob)
        else (),
    )


def refused(
    graph: Pipeline | PipelineJob,
    capture: Callable[[], object],
    message: str,
    error: type[Exception] = InconsistentSourceError,
) -> None:
    before = snapshot(graph)
    with pytest.raises(error) as caught:
        _ = capture()
    assert str(caught.value) == message
    assert snapshot(graph) == before


def foreign(slot: str = "slot", graph: str = "pipeline") -> str:
    return (
        f"Capturing source slot {slot!r} from outside this {graph} is not supported "
        "yet (ITL-1559). Pass the source itself, or use node.as_source() to read "
        "another job's stored results."
    )


def shared(first: str, second: str) -> str:
    return (
        f"Source 'dict_v1:a' would be read by slots {first!r} and {second!r}. "
        "One source object on two slots is not supported yet (ITL-1559, step 6). "
        "Read it through one slot and branch from that slot."
    )


def taken(name: str, first: str, second: str) -> str:
    return (
        f"Slot {name!r} already holds {first}; {second} is another object under "
        "the same name. A slot holds exactly one source object until source "
        "equivalence is defined (ITL-1553). Pass the same object again, or declare "
        "the second one under its own slot name with "
        "SourceNode.from_stream(stream, name=...)."
    )


def raw(source: DictSource, *, tagged: bool = True) -> ArrowTableStream:
    table = source.as_table(columns={"system_tags": tagged})
    if not tagged:
        return ArrowTableStream(table, tag_columns=["id"])
    return ArrowTableStream._from_derived_table(  # pyright: ignore[reportPrivateUsage]  # the source generated the system tags
        table, tag_columns=["id"]
    )


def test_r06_one_object_two_slots_bind_refused() -> None:
    source = src()
    with new_job() as job:
        double.pod(SourceNode.from_stream(source, name="a"), label="ra")
        double.pod(SourceNode.from_stream(src("b"), name="b"), label="rb")
    refused(job, lambda: job.bind(sources={"a": source, "b": source}), shared("a", "b"))


def test_r07_one_object_two_slots_capture_refused() -> None:
    source = src()
    with new_job() as job:
        double.pod(SourceNode.from_stream(source, name="x"))
        refused(
            job,
            lambda: double.pod(SourceNode.from_stream(source, name="y")),
            shared("x", "y"),
        )


def test_r12_prebuilt_equal_builds_refused() -> None:
    source = src()
    first, second = double.pod(source), double.pod(source)
    name = slot_name_for(first)
    with new_job() as job:
        plus.pod(first, label="p1")
        leaf = f"prebuilt stream {name!r}"
        refused(job, lambda: plus.pod(second, label="p2"), taken(name, leaf, leaf))


def test_r19_raw_two_equal_refused() -> None:
    source = src()
    first, second = raw(source), raw(source)
    name = slot_name_for(first)
    with new_job() as job:
        double.pod(first)
        leaf = f"raw stream {name!r}"
        refused(job, lambda: triple.pod(second), taken(name, leaf, leaf))


def test_r21_other_job_bound_node_refused() -> None:
    job = instance(src())
    with Pipeline("p") as graph:
        refused(graph, lambda: plus.pod(job.output), foreign())


def test_r22_other_job_unbound_node_refused() -> None:
    job = instance()
    with Pipeline("p") as graph:
        refused(graph, lambda: plus.pod(job.output), foreign())


def test_r23_instances_same_binding_refused() -> None:
    template = blueprint()
    source = src()
    jobs = [
        PipelineJob.from_pipeline(template, sources={"slot": source}) for _ in range(2)
    ]
    with Pipeline("p") as graph:
        for job in jobs:
            refused(graph, lambda: plus.pod(job.output), foreign())


def test_r24_instances_other_binding_refused() -> None:
    template = blueprint()
    jobs = [
        PipelineJob.from_pipeline(template, sources={"slot": source})
        for source in (src(), src("b", 8))
    ]
    with Pipeline("p") as graph:
        for job in jobs:
            refused(graph, lambda: plus.pod(job.output), foreign())


def test_r25_other_job_bound_slot_refused() -> None:
    job = instance(src())
    with Pipeline("p") as graph:
        refused(graph, lambda: triple.pod(job.slot), foreign())


def test_r26_other_job_unbound_slot_refused() -> None:
    job = instance()
    with Pipeline("p") as graph:
        refused(graph, lambda: triple.pod(job.slot), foreign())


def test_r27_instance_slots_other_binding_refused() -> None:
    template = blueprint()
    jobs = [
        PipelineJob.from_pipeline(template, sources={"slot": source})
        for source in (src(), src("b", 8))
    ]
    with Pipeline("p") as graph:
        for job in jobs:
            refused(graph, lambda: double.pod(job.slot), foreign())


def test_r28_loaded_job_node_refused(tmp_path: Path, receiver) -> None:
    job = instance(src())
    job.run()
    path = tmp_path / "job.json"
    job.save(path)
    loaded = PipelineJob.load(path, database=job.database)
    graph, kind = receiver
    prebuilt = SelectDataColumns(["doubled"])(loaded.output)
    with graph:
        refused(graph, lambda: plus.pod(loaded.output), foreign(graph=kind))
        refused(graph, lambda: double.pod(loaded.slot), foreign(graph=kind))
        refused(graph, lambda: plus.pod(prebuilt), foreign(graph=kind))


def test_r35_slot_name_other_leaf_refused() -> None:
    first, second = (
        SourceNode.from_stream(source, name="x") for source in (src(), src("b", 8))
    )
    with Pipeline("p") as graph:
        double.pod(first)
        refused(
            graph,
            lambda: triple.pod(second),
            taken("x", "declared slot 'x'", "declared slot 'x'"),
        )


def test_r37_slot_and_root_name_blueprint_refused() -> None:
    with Pipeline("p") as graph:
        double.pod(SourceNode.from_stream(src("b", 8), name="x"))
        refused(
            graph,
            lambda: triple.pod(src("x")),
            taken("x", "declared slot 'x'", "source 'dict_v1:x'"),
        )


def test_r38_slot_and_root_name_job_refused() -> None:
    with new_job() as job:
        double.pod(SourceNode.from_stream(src("b", 8), name="x"))
        refused(
            job,
            lambda: triple.pod(src("x")),
            taken("x", "declared slot 'x'", "source 'dict_v1:x'"),
        )


def test_r52_standalone_job_slot_into_blueprint_refused() -> None:
    slot = SourceJobNode.from_stream(src(), name="slot")
    with Pipeline("p") as graph:
        refused(graph, lambda: double.pod(slot), foreign())


def test_r08_equal_content_objects_refused() -> None:
    for base in (3, 10):
        with new_job() as job:
            double.pod(src(), label="d")
            refused(
                job,
                lambda: triple.pod(src(base=base), label="t"),
                "Source 'dict_v1:a' has distinct source objects with one content hash "
                "in step 'd' and step 't'. Build the source once and reuse the object. "
                "If the source ID contributes to the hash, give each source its own source_id.",
            )


@pytest.mark.parametrize("graph_type", [Pipeline, PipelineJob])
def test_r09_one_name_other_keys_refused(graph_type) -> None:
    with graph_type("p") as graph:
        double.pod(src(), label="d")
        refused(
            graph,
            lambda: triple.pod(src(record_id_columns=["id"]), label="t"),
            "Source 'dict_v1:a' has different key columns (record_id_columns) in "
            "step 'd' and step 't'. Give the sources different source_id values. "
            "ITL-1506 tracks distinct readings in distinct named slots.",
        )


def test_r15_prebuilt_over_own_slot_refused() -> None:
    with new_job() as job:
        double.pod(src(), label="d")
    prebuilt = triple.pod(job.a)
    with job:
        refused(
            job,
            lambda: identity.pod(prebuilt),
            "Capturing a prebuilt stream over source slot 'a' is not supported yet "
            "(ITL-1559). Build the step inside the job from its slot, or pass the "
            "source itself.",
        )


def test_r16_raw_without_system_tags_refused() -> None:
    upstream = raw(src(), tagged=False)
    with new_job() as job:
        refused(
            job,
            lambda: double.pod(upstream),
            missing_system_tags(slot_name_for(upstream)),
            SourceSpecMismatchError,
        )


@pytest.mark.parametrize("bound", [False, True])
def test_r20_other_job_into_job_refused(bound: bool) -> None:
    inner = instance(src() if bound else None)
    with new_job() as job:
        refused(job, lambda: plus.pod(inner.output), foreign(graph="job"))
        refused(job, lambda: triple.pod(inner.slot), foreign(graph="job"))


def test_r30_two_derived_objects_refused() -> None:
    inner = instance(src())
    inner.run()
    first, second = inner.output.as_source(), inner.output.as_source()
    with new_job() as job:
        plus.pod(first, label="p1")
        refused(
            job,
            lambda: plus.pod(second, label="p2"),
            f"Source {first.source_id!r} has distinct source objects with one content "
            "hash in step 'p1' and step 'p2'. Build the source once and reuse the object. "
            "If the source ID contributes to the hash, give each source its own source_id.",
        )


def test_r31_loaded_derived_source_refused(tmp_path: Path) -> None:
    inner = instance(src())
    inner.run()
    path = tmp_path / "inner.json"
    inner.save(path)
    loaded = PipelineJob.load(path, database=inner.database)
    upstream = loaded.output.as_source()
    with new_job() as job:
        refused(
            job,
            lambda: plus.pod(upstream),
            missing_system_tags(upstream.source_name),
            SourceSpecMismatchError,
        )


def test_r33_cached_and_wrapped_refused() -> None:
    source = src()
    cache = CachedSource(source, cache_database=InMemoryArrowDatabase())
    with new_job() as job:
        double.pod(cache, label="d")
        refused(
            job,
            lambda: triple.pod(source, label="t"),
            "Source 'dict_v1:a' has distinct source objects with one content hash "
            "in step 'd' and step 't'. Build the source once and reuse the object. "
            "If the source ID contributes to the hash, give each source its own source_id.",
        )


def test_r36_slot_name_other_schema_refused() -> None:
    with Pipeline("p") as graph:
        double.pod(SourceNode.from_stream(src(), name="x"), label="d")
        other = SourceNode(
            name="x", tag_schema=Schema({}), data_schema=Schema({"x": int})
        )
        refused(
            graph,
            lambda: triple.pod(other, label="t"),
            "Pipeline 'p' has 2 source nodes all named 'x' but with different schemas. "
            "Assign distinct source_id values to the conflicting sources so each slot "
            "has a unique, stable identity.",
        )


@function_pod(output_keys="value")
def identity(tripled: int) -> int:
    return tripled


def missing_system_tags(name: str) -> str:
    return (
        f"SourceNode '{name}' is not compatible with the provided source. "
        "a source must carry exactly one source-id and one record-id system-tag "
        "column and no other, not []: a stream without system-tag columns "
        "(a raw ArrowTableStream) cannot be bound or used as a pipeline's input; "
        "wrap its table as a source, e.g. ArrowTableSource(stream.as_table(), "
        "tag_columns=[...]) (binding such a stream is planned, ITL-1127)"
    )


def listings(graph: Pipeline | PipelineJob) -> dict[str, Any]:
    dag = cast("OrcaDAG[Any]", graph.dag)
    return {
        "labels": sorted(graph.nodes),
        "dag_nodes": sorted(node.label for node in dag.nodes()),
        "edges": sorted([up.label, down.label] for up, down in dag.edges()),
        "adjacency": {
            node.label: [
                sorted(up.label for up in dag.predecessors(node)),
                sorted(down.label for down in dag.successors(node)),
            ]
            for node in dag.nodes()
        },
        "source_pods": sorted(graph.source_pods),
    }


@pytest.fixture(autouse=True)
def saved_writer_version(monkeypatch: pytest.MonkeyPatch) -> None:
    # The main fixtures use one version string so this metadata can be compared
    # byte for byte when installed from a different Git revision.
    monkeypatch.setattr(orcapod, "__version__", "0.4.0")


@pytest.fixture(params=["sync", "async"])
def mode(request: pytest.FixtureRequest) -> str:
    return request.param


class Addresses(NoOpObserver):
    def __init__(self) -> None:
        self.starts: dict[str, str] = {}
        self.ends: dict[str, str] = {}

    def on_node_start(
        self, node_label: str, node_hash: str, tag_schema: SchemaLike | None = None
    ) -> None:
        self.starts[node_label] = node_hash

    def on_node_end(self, node_label: str, node_hash: str) -> None:
        self.ends[node_label] = node_hash


def run(
    job: PipelineJob, mode: str, *, observer: ExecutionObserverProtocol | None = None
) -> None:
    if mode == "async":
        asyncio.run(job.run_async(observer=observer))
    else:
        job.run(observer=observer)


def accepted(
    row: str,
    graph: Pipeline | PipelineJob,
    tmp_path: Path,
    *,
    slots: set[str],
    labels: set[str],
    mode: str = "sync",
    rows: dict[str, tuple[str, list[int]]] | None = None,
) -> None:
    path = tmp_path / f"{row}.json"
    graph.save(path)
    baseline = Path(__file__).with_name("fixtures") / "itl_1559_capture"
    saved_main = (baseline / path.name).read_bytes()
    assert path.read_bytes() == saved_main
    assert listings(graph) == json.loads(
        (baseline / f"{row}.listings.json").read_text()
    )
    assert set(graph.nodes) == labels
    assert {node.name for node in graph.source_pods.values()} == slots
    assert set(graph._hash_graph.nodes) == {
        node.node_hash().to_string() for node in graph.nodes.values()
    }
    assert len(graph.dag) == len(labels)
    if rows is not None:
        assert isinstance(graph, PipelineJob)
        observer = Addresses()
        run(graph, mode, observer=observer)
        assert observer.starts == observer.ends
        expected = json.loads(saved_main)["run"]["node_job_content_hashes"]
        assert {
            label: digest
            for label, digest in observer.starts.items()
            if label in expected
        } == expected
        for label, (column, values) in rows.items():
            assert (
                graph.nodes[label]
                .as_table(columns={"sort_by_tags": True})[column]
                .to_pylist()
                == values
            )


def test_r01_step_inside_graph(tmp_path: Path, mode: str) -> None:
    with new_job() as job:
        step = double.pod(src(), label="d")
        plus.pod(step, label="p")
    accepted(
        "01",
        job,
        tmp_path,
        slots={"a"},
        labels={"a", "d", "p"},
        mode=mode,
        rows={"d": ("doubled", [6, 8]), "p": ("plus", [7, 9])},
    )


def test_r02_own_node_later_capture(tmp_path: Path, mode: str) -> None:
    with new_job() as job:
        double.pod(src(), label="d")
    with job:
        plus.pod(job.d, label="p")
    accepted(
        "02",
        job,
        tmp_path,
        slots={"a"},
        labels={"a", "d", "p"},
        mode=mode,
        rows={"p": ("plus", [7, 9])},
    )


def test_r03_root_once(tmp_path: Path, mode: str) -> None:
    with new_job() as job:
        double.pod(src(), label="d")
    accepted(
        "03",
        job,
        tmp_path,
        slots={"a"},
        labels={"a", "d"},
        mode=mode,
        rows={"d": ("doubled", [6, 8])},
    )


def test_r04_same_object_same_pod(tmp_path: Path, mode: str) -> None:
    source = src()
    with new_job() as job:
        double.pod(source, label="d1")
        double.pod(source, label="d2")
    accepted(
        "04",
        job,
        tmp_path,
        slots={"a"},
        labels={"a", "d1"},
        mode=mode,
        rows={"d1": ("doubled", [6, 8])},
    )


def test_r05_same_object_two_pods(tmp_path: Path, mode: str) -> None:
    source = src()
    with new_job() as job:
        double.pod(source, label="d")
        triple.pod(source, label="t")
    accepted(
        "05",
        job,
        tmp_path,
        slots={"a"},
        labels={"a", "d", "t"},
        mode=mode,
        rows={"d": ("doubled", [6, 8]), "t": ("tripled", [9, 12])},
    )


def test_r10_prebuilt_once(tmp_path: Path, mode: str) -> None:
    leaf = double.pod(src())
    with new_job() as job:
        plus.pod(leaf, label="p")
    name = slot_name_for(leaf)
    accepted(
        "10",
        job,
        tmp_path,
        slots={name},
        labels={name, "p"},
        mode=mode,
        rows={"p": ("plus", [7, 9])},
    )


def test_r11_prebuilt_same_object_twice(tmp_path: Path, mode: str) -> None:
    leaf = double.pod(src())
    with new_job() as job:
        plus.pod(leaf, label="p1")
        plus.pod(leaf, label="p2")
    name = slot_name_for(leaf)
    accepted(
        "11",
        job,
        tmp_path,
        slots={name},
        labels={name, "p1"},
        mode=mode,
        rows={"p1": ("plus", [7, 9])},
    )


def test_r13_prebuilt_other_content(tmp_path: Path, mode: str) -> None:
    first, second = double.pod(src()), double.pod(src("b", 8))
    with new_job() as job:
        plus.pod(first, label="p1")
        plus.pod(second, label="p2")
    slots = {slot_name_for(first), slot_name_for(second)}
    accepted(
        "13",
        job,
        tmp_path,
        slots=slots,
        labels=slots | {"p1", "p2"},
        mode=mode,
        rows={"p1": ("plus", [7, 9]), "p2": ("plus", [17, 19])},
    )


def test_r14_prebuilt_and_its_root(tmp_path: Path, mode: str) -> None:
    source = src()
    leaf = double.pod(source)
    with new_job() as job:
        triple.pod(source, label="t")
        plus.pod(leaf, label="p")
    slots = {"a", slot_name_for(leaf)}
    accepted(
        "14",
        job,
        tmp_path,
        slots=slots,
        labels=slots | {"p", "t"},
        mode=mode,
        rows={"p": ("plus", [7, 9]), "t": ("tripled", [9, 12])},
    )


def test_r17_raw_once(tmp_path: Path, mode: str) -> None:
    upstream = raw(src())
    with new_job() as job:
        double.pod(upstream, label="d")
    name = slot_name_for(upstream)
    accepted(
        "17",
        job,
        tmp_path,
        slots={name},
        labels={name, "d"},
        mode=mode,
        rows={"d": ("doubled", [6, 8])},
    )


@pytest.mark.parametrize("job_graph", [False, True])
def test_r18_raw_two_distinct(tmp_path: Path, mode: str, job_graph: bool) -> None:
    graph = new_job() if job_graph else Pipeline("p")
    table = src().as_table(columns={"system_tags": job_graph})
    wrap = (
        ArrowTableStream._from_derived_table  # pyright: ignore[reportPrivateUsage]  # the source generated the system tags
        if job_graph
        else ArrowTableStream
    )
    first, second = (wrap(table.slice(i, 1), tag_columns=["id"]) for i in range(2))
    with graph:
        double.pod(first, label="d1")
        double.pod(second, label="d2")
    slots = {slot_name_for(first), slot_name_for(second)}
    accepted(
        "18-job" if job_graph else "18-blueprint",
        graph,
        tmp_path,
        slots=slots,
        labels=slots | {"d1", "d2"},
        mode=mode,
        rows={"d1": ("doubled", [6]), "d2": ("doubled", [8])} if job_graph else None,
    )


def test_r29_derived_source(tmp_path: Path, mode: str) -> None:
    inner = instance(src())
    run(inner, mode)
    upstream = inner.output.as_source()
    with new_job() as job:
        plus.pod(upstream, label="p")
    name = upstream.source_name
    accepted(
        "29",
        job,
        tmp_path,
        slots={name},
        labels={name, "p"},
        mode=mode,
        rows={"p": ("plus", [7, 9])},
    )


def test_r32_cached_source(tmp_path: Path, mode: str) -> None:
    upstream = CachedSource(src(), cache_database=InMemoryArrowDatabase())
    with new_job() as job:
        double.pod(upstream, label="d")
    accepted(
        "32",
        job,
        tmp_path,
        slots={"a"},
        labels={"a", "d"},
        mode=mode,
        rows={"d": ("doubled", [6, 8])},
    )


def test_r34_slot_name_same_leaf(tmp_path: Path, mode: str) -> None:
    source = src()
    with Pipeline("p") as graph:
        double.pod(SourceNode.from_stream(source, name="x"), label="d")
        triple.pod(SourceNode.from_stream(source, name="x"), label="t")
    accepted("34", graph, tmp_path, slots={"x"}, labels={"x", "d", "t"})
    job = PipelineJob.from_pipeline(
        graph, database=InMemoryArrowDatabase(), sources={"x": source}
    )
    run(job, mode)
    assert job.d.as_table()["doubled"].to_pylist() == [6, 8]
    assert job.t.as_table()["tripled"].to_pylist() == [9, 12]


def test_r39_slot_name_equals_step_label(tmp_path: Path, mode: str) -> None:
    with Pipeline("p") as graph:
        double.pod(src(), label="a")
    accepted("39", graph, tmp_path, slots={"a"}, labels={"a", "a_1"})
    job = PipelineJob.from_pipeline(
        graph, database=InMemoryArrowDatabase(), sources={"a": src()}
    )
    run(job, mode)
    assert job.a.as_table()["doubled"].to_pylist() == [6, 8]


def test_r40_merge_join_repeated_input(tmp_path: Path, mode: str) -> None:
    source = src()
    with new_job() as job:
        MergeJoin()(source, source, label="joined")
    accepted("40", job, tmp_path, slots={"a"}, labels={"a", "joined"})
    assert job._hash_graph[job.a.node_hash().to_string()][
        job.joined.node_hash().to_string()
    ]["positions"] == (0, 1)

    run(job, mode)
    assert job.joined.as_table().num_rows == 2


def test_r41_label_kept_as_main(tmp_path: Path, mode: str) -> None:
    source = src()
    with new_job() as job:
        double.pod(source, label="r1")
        double.pod(source, label="r2")
        double.pod(source)
    accepted(
        "41",
        job,
        tmp_path,
        slots={"a"},
        labels={"a", "r1"},
        mode=mode,
        rows={"r1": ("doubled", [6, 8])},
    )


def check_foreign(first: PipelineJob, second: PipelineJob) -> None:
    for node in (second.output, second.slot):
        with pytest.raises(UndefinedGraphMembershipError):
            _ = node in first.dag
    with pytest.raises(KeyError):
        _ = first.dag.predecessors(second.output)
    with pytest.raises(KeyError):
        _ = first.dag.successors(second.slot)
    with pytest.raises(KeyError):
        _ = first.dag.ancestors(second.output)


def check_own(
    graph: Pipeline | PipelineJob, label: str = "output", slot: str = "slot"
) -> None:
    output = graph.nodes[label]
    source = graph.nodes[slot]
    assert output is getattr(graph, label)
    assert source is getattr(graph, slot)
    for node in (output, source):
        assert node in graph.dag
        assert node in graph.dag.nodes()
    assert any(node is source for node in graph.dag.predecessors(output))
    assert any(node is output for node in graph.dag.successors(source))
    assert any(node is source for node in graph.dag.ancestors(output))


def test_r42_foreign_object_lookup() -> None:
    check_foreign(instance(src("first")), instance(src("second", 7)))


def test_r43_instances_different_sources() -> None:
    first, second = instance(src("first")), instance(src("second", 7))
    assert first.output != second.output
    assert hash(first.output) != hash(second.output)
    assert first.nodes["output"] is first.output
    check_foreign(first, second)


def test_r44_instances_same_source_object() -> None:
    source = src()
    first, second = instance(source), instance(source)
    assert first.output == second.output
    assert hash(first.output) == hash(second.output)
    check_own(first)
    check_foreign(first, second)


def test_r45_instances_equal_source_objects() -> None:
    first, second = instance(src()), instance(src())
    assert first.output == second.output
    assert hash(first.output) == hash(second.output)
    check_own(first)
    check_foreign(first, second)


def test_r46_unbound_instances() -> None:
    first, second = instance(), instance()
    assert first.output == second.output
    assert hash(first.output) == hash(second.output)
    check_own(first)
    check_foreign(first, second)


def test_r47_bound_and_unbound_instance() -> None:
    first, second = instance(src()), instance()
    assert first.output != second.output
    assert hash(first.output) != hash(second.output)
    check_foreign(first, second)


def test_r48_own_node_after_from_pipeline_bind() -> None:
    check_own(instance(src()))


def test_r49_own_node_captured_job() -> None:
    with new_job() as job:
        double.pod(src(), label="d")
    check_own(job, "d", "a")


def test_r50_own_node_unbound_then_bind() -> None:
    job = instance()
    output = job.output
    check_own(job)
    job.bind(sources={"slot": src()})
    check_own(job)
    assert job.output is output


def test_r51_blueprint_membership() -> None:
    graph = blueprint()
    job = PipelineJob.from_pipeline(graph)
    check_own(graph)
    for node in (job.output, job.slot):
        with pytest.raises(UndefinedGraphMembershipError):
            _ = node in graph.dag
    with pytest.raises(KeyError):
        _ = graph.dag.predecessors(job.output)


@pytest.mark.parametrize("kind", [Pipeline, PipelineJob])
@pytest.mark.parametrize("compile_between", [False, True])
@pytest.mark.parametrize("explicit_first", [True, False], ids=["r53", "r54"])
def test_r53_r54_mixed_capture_refused(
    kind, compile_between: bool, explicit_first: bool
) -> None:
    graph = kind("mixed", auto_compile=False)
    source = src()
    declaration = SourceNode.from_stream(source, name="a")
    declared = partial(double.pod, declaration, label="declared")
    direct = partial(triple.pod, source, label="direct")
    first, second = (declared, direct) if explicit_first else (direct, declared)
    with graph:
        first()
    if compile_between:
        graph.compile()
    with graph:
        refused(
            graph,
            second,
            "The same source object is already declared under slot 'a'. Use the "
            "slot declaration or capture the source directly (ITL-1559).",
        )
    graph.compile()
    assert set(graph.nodes) == {"a", "declared" if explicit_first else "direct"}


@pytest.fixture(params=["pipeline", "job"])
def receiver(request: pytest.FixtureRequest) -> tuple[Pipeline | PipelineJob, str]:
    kind = str(request.param)
    return (Pipeline("outer") if kind == "pipeline" else new_job()), kind


@pytest.mark.parametrize("entry", ["pod", "record", "operator"])
def test_r55_foreign_blueprint_node_refused(receiver, entry: str) -> None:
    outer, kind = receiver
    upstream = blueprint()
    captures = {
        "pod": lambda: plus.pod(upstream.output),
        "record": lambda: outer.record_function_pod_invocation(
            plus.pod, upstream.output
        ),
        "operator": lambda: SelectDataColumns(["doubled"])(upstream.output),
    }
    with outer:
        refused(outer, captures[entry], foreign(graph=kind))


def test_r56_foreign_blueprint_slot_refused(receiver) -> None:
    outer, kind = receiver
    upstream = blueprint()
    with outer:
        refused(outer, lambda: double.pod(upstream.slot), foreign(graph=kind))


def test_r57_foreign_blueprint_invocation_stream_refused(receiver) -> None:
    outer, kind = receiver
    with Pipeline("inner", auto_compile=False):
        step = double.pod(src("slot"), label="output")
    with outer:
        refused(outer, lambda: plus.pod(step), foreign(graph=kind))


def test_r58_prebuilt_over_foreign_blueprint_refused(receiver) -> None:
    outer, kind = receiver
    upstream = blueprint()
    step = SelectDataColumns(["doubled"])(upstream.output)
    with outer:
        refused(outer, lambda: plus.pod(step), foreign(graph=kind))


@pytest.mark.parametrize("form", ["output", "slot", "prebuilt"])
def test_r59_loaded_blueprint_object_refused(
    tmp_path: Path, receiver, form: str
) -> None:
    outer, kind = receiver
    path = tmp_path / "blueprint.json"
    blueprint().save(path)
    loaded = Pipeline.load(path)
    stream = (
        loaded.nodes[form]
        if form != "prebuilt"
        else SelectDataColumns(["doubled"])(loaded.output)
    )
    pod = double.pod if form == "slot" else plus.pod
    with outer:
        refused(outer, lambda: pod(stream), foreign(graph=kind))


def test_r60_unknown_capture_input_refused(receiver) -> None:
    outer, _ = receiver
    refused(
        outer,
        lambda: outer.record_function_pod_invocation(double.pod, cast(Any, object())),
        "Capturing an input of type 'object' is not supported yet (ITL-1559). "
        "Pass a source or a supported stream.",
    )


def test_r61_capture_into_loaded_blueprint_refused(tmp_path: Path) -> None:
    with Pipeline("inner") as original:
        SelectDataColumns(["x"])(src("slot"), label="output")
    path = tmp_path / "blueprint.json"
    original.save(path)
    loaded = Pipeline.load(path)
    with loaded:
        refused(
            loaded,
            lambda: double.pod(loaded.output),
            "Capturing into a loaded pipeline is not supported yet (ITL-1559). "
            "Rebuild the pipeline from its original code before adding steps.",
        )


def test_r62_capture_into_loaded_job_refused(tmp_path: Path) -> None:
    original = instance(src())
    original.run()
    path = tmp_path / "job.json"
    original.save(path)
    loaded = PipelineJob.load(path, database=original.database)
    before = snapshot(loaded)
    with loaded:
        refused(
            loaded,
            lambda: plus.pod(loaded.output),
            "Capturing into a loaded job is not supported yet (ITL-1559). "
            "Rebuild the job from its original code before adding steps.",
        )
    assert snapshot(loaded) == before


def test_r63_side_effect_over_root(mode: str) -> None:
    delivered = []

    def deliver(x: int, ctx) -> None:
        delivered.append(x)

    with new_job() as job:
        SideEffectPod(deliver)(src(), label="delivery")
    run(job, mode)
    assert sorted(delivered) == [3, 4]


def test_r64_stored_source_with_promoted_tags(mode: str) -> None:
    upstream = instance(src())
    run(upstream, mode)
    source = upstream.output.as_source(
        source_id="derived", tags_as_data={"id": "tag_copy"}
    )

    @function_pod(output_keys="out")
    def increment(tag_copy: int) -> int:
        return tag_copy + 1

    with new_job() as job:
        increment.pod(source, label="increment")
    run(job, mode)
    assert sorted(job.increment.as_table()["out"].to_pylist()) == [2, 3]


@pytest.mark.parametrize("explicit_first", [True, False])
def test_r66_same_leaf_different_mixed_slot_names_refused(
    receiver, explicit_first: bool
) -> None:
    graph, _ = receiver
    source = src()
    declaration = SourceNode.from_stream(source, name="alias")
    name_order = ("alias", "a") if explicit_first else ("a", "alias")
    first, second = (declaration, source) if explicit_first else (source, declaration)
    with graph:
        double.pod(first, label="first")
        refused(graph, lambda: triple.pod(second), shared(*name_order))


@pytest.mark.parametrize(
    "case",
    [
        test_r01_step_inside_graph,
        test_r02_own_node_later_capture,
        test_r03_root_once,
        test_r04_same_object_same_pod,
        test_r05_same_object_two_pods,
        test_r10_prebuilt_once,
        test_r11_prebuilt_same_object_twice,
        test_r13_prebuilt_other_content,
        test_r14_prebuilt_and_its_root,
        test_r17_raw_once,
        pytest.param(partial(test_r18_raw_two_distinct, job_graph=True), id="r18_job"),
        pytest.param(
            partial(test_r18_raw_two_distinct, job_graph=False), id="r18_blueprint"
        ),
        test_r29_derived_source,
        test_r32_cached_source,
        test_r34_slot_name_same_leaf,
        test_r39_slot_name_equals_step_label,
        test_r40_merge_join_repeated_input,
        test_r41_label_kept_as_main,
    ],
    ids=lambda test: test.__name__,
)
def test_graph_layer_uses_no_node_equality(
    case: Callable[[Path, str], None],
    tmp_path: Path,
    mode: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from contextvars import ContextVar

    from orcapod.core.nodes.source_node import SourceNodeBase
    from orcapod.core.streams.base import StreamBase
    from orcapod.pipeline import dag, graph
    from orcapod.pipeline.pod_invocation import PodInvocation

    projecting = ContextVar("projecting", default=False)

    def allow_projection(project):
        def projected(*args, **kwargs):
            token = projecting.set(True)
            try:
                return project(*args, **kwargs)
            finally:
                projecting.reset(token)

        return projected

    def guard(method):
        def checked(node, *args):
            assert projecting.get(), f"{type(node).__name__}.{method.__name__}"
            return method(node, *args)

        return checked

    project_legacy = allow_projection(dag.project_legacy_graph)
    monkeypatch.setattr(dag, "project_legacy_graph", project_legacy)
    monkeypatch.setattr(graph, "project_legacy_graph", project_legacy)
    # Public frozensets use public node equality. The separate listing property
    # checks these snapshots against main without intercepting their equality.
    monkeypatch.setitem(globals(), "listings", allow_projection(listings))
    for cls in (StreamBase, SourceNodeBase, PodInvocation):
        monkeypatch.setattr(cls, "__hash__", guard(cls.__hash__))
        monkeypatch.setattr(cls, "__eq__", guard(cls.__eq__))
    case(tmp_path, mode)
    loaded: Pipeline | PipelineJob
    for path in tmp_path.glob("*.json"):
        descriptor = json.loads(path.read_text())
        if "orcapod_pipeline_job_version" in descriptor:
            loaded = PipelineJob.load(path, database=InMemoryArrowDatabase())
            _ = loaded.run(load_only=True)
            for node in loaded.dag:
                if not isinstance(node, SourceJobNode):
                    node.clear_cache()
        else:
            loaded = Pipeline.load(path)
        assert sorted(node.label for node in loaded.dag) == sorted(loaded.nodes)


def test_keys_fixed_at_capture(tmp_path: Path) -> None:
    with Pipeline("fixed", auto_compile=False) as graph:
        double.pod(src(), label="d")
    keys = set(graph._hash_graph.nodes)
    graph.compile()
    assert set(graph._hash_graph.nodes) == keys
    job = PipelineJob.from_pipeline(graph, database=InMemoryArrowDatabase())
    path = tmp_path / "keys.json"
    job.save(path)
    wire_keys = set(json.loads(path.read_text())["pipeline"]["nodes"])
    for source in (src(), src("rebound", 8)):
        job.bind(sources={"a": source})
        job.compile()
        assert set(job._hash_graph.nodes) == keys
        job.save(path)
        assert set(json.loads(path.read_text())["pipeline"]["nodes"]) == wire_keys


@pytest.mark.parametrize("outside_first", [False, True])
def test_r67_slot_and_step_legacy_alias_refused(receiver, outside_first: bool) -> None:
    graph, _ = receiver
    source = src()
    outside = double.pod(source)
    with graph:
        inside = partial(double.pod, source, label="inside")
        use_outside = partial(plus.pod, outside, label="after_outside")
        if outside_first:
            use_outside()
        else:
            plus.pod(inside(), label="after_inside")
        refused(
            graph,
            inside if outside_first else use_outside,
            f"Slot {slot_name_for(outside)!r} and an in-graph step share a legacy execution "
            "identity. Capture the step inside the graph and reuse its output (ITL-1559).",
        )


def test_r74_equal_prebuilt_streams_with_different_inferred_names(
    receiver: tuple[Pipeline | PipelineJob, str], mode: str
) -> None:
    graph, _ = receiver
    source = src()
    first = double.pod(source, label="first")
    second = double.pod(source, label="second")
    first_name, second_name = slot_name_for(first), slot_name_for(second)
    assert first_name != second_name
    assert first.content_hash() == second.content_hash()

    @function_pod(output_keys="final")
    def finish(plus: int) -> int:
        return 10 * plus

    with graph:
        _ = plus.pod(first, label="p")

        def capture_second() -> None:
            _ = finish.pod(plus.pod(second, label="t"), label="out")

        refused(
            graph,
            capture_second,
            f"Slots {first_name!r} and {second_name!r} share a legacy execution identity. "
            "Bind distinct sources to the slots, or read through one slot "
            "and branch from it (ITL-1559).",
        )
    job = (
        graph
        if isinstance(graph, PipelineJob)
        else PipelineJob.from_pipeline(
            graph, sources={first_name: first}, database=InMemoryArrowDatabase()
        )
    )
    run(job, mode)
    assert job.p.as_table(columns={"sort_by_tags": True})["plus"].to_pylist() == [7, 9]


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("incoming_role", ["step", "slot"])
def test_rewired_job_input_cannot_alias_later_capture(
    mode: str, incoming_role: str
) -> None:
    left, right = src("left"), src("right", 9)
    project = SelectDataColumns(["x"])
    name = "outside"
    outside = OperatorJobNode(project, (right,), label=name)
    slot_name = slot_name_for(outside)
    with new_job() as job:
        double.pod(outside, label="outside_result")
    outside.upstreams = (left,)

    incoming = project(left, label="incoming") if incoming_role == "slot" else None
    message = (
        f"Slots {slot_name!r} and {slot_name_for(incoming)!r} share a legacy execution "
        "identity. Bind distinct sources to the slots, or read through one slot "
        "and branch from it (ITL-1559)."
        if incoming is not None
        else f"Slot {slot_name!r} and an in-graph step share a legacy execution identity. "
        "Capture the step inside the graph and reuse its output (ITL-1559)."
    )

    def capture() -> None:
        with job:
            step = project(left, label="incoming") if incoming is None else incoming
            double.pod(step, label="inside_result")

    refused(job, capture, message)
    with job:
        double.pod(project(right, label="distinct"), label="distinct_result")
    run(job, mode)
    assert job.distinct_result.as_table(columns={"sort_by_tags": True})[
        "doubled"
    ].to_pylist() == [18, 20]


@pytest.mark.parametrize("incoming_role", ["step", "slot"])
def test_rewire_refuses_an_existing_execution_alias(incoming_role: str) -> None:
    left, right = src("left"), src("right", 9)
    project = SelectDataColumns(["x"])
    outside = OperatorJobNode(project, (right,), label="outside")
    incoming = project(left, label="incoming") if incoming_role == "slot" else None
    with new_job() as job:
        double.pod(outside, label="first")
        second = project(left, label="incoming") if incoming is None else incoming
        triple.pod(second, label="second")

    before = snapshot(job)
    identity = outside.content_hash()
    with pytest.raises(
        InconsistentSourceError, match="share a legacy execution identity"
    ):
        outside.upstreams = (left,)
    assert snapshot(job) == before
    assert outside.upstreams[0] is right
    assert outside.content_hash() == identity


@pytest.mark.parametrize("incoming_role", ["step", "slot"])
def test_stored_result_rebind_cannot_alias_later_capture(incoming_role: str) -> None:
    with new_job() as upstream:
        echo.pod(src("origin"), label="result")
    assert upstream.run().ok
    stored = upstream.result.as_source(source_id="stored")
    project = SelectDataColumns(["x"])
    outside = project(stored, label="outside")
    slot_name = slot_name_for(outside)
    with new_job() as job:
        double.pod(outside, label="held")

    upstream.bind(sources={"origin": src("replacement", 9)})
    incoming = project(stored, label="incoming") if incoming_role == "slot" else None
    before = snapshot(job)
    with pytest.raises(
        InconsistentSourceError, match="share a legacy execution identity"
    ) as caught:
        if incoming is None:
            job.record_operator_pod_invocation(project, (stored,), label="incoming")
        else:
            job.record_operator_pod_invocation(project, (incoming,), label="consumer")
    assert slot_name in str(caught.value)
    assert snapshot(job) == before


def test_r74_invocation_import_validates_its_slots(
    receiver: tuple[Pipeline | PipelineJob, str],
) -> None:
    graph, _ = receiver
    source = src()
    first = double.pod(source, label="first")
    second = double.pod(source, label="second")
    records = InvocationGraph((), {"first": first, "second": second})
    with pytest.raises(
        InconsistentSourceError, match="share a legacy execution identity"
    ):
        _ = type(graph).from_invocations(records)


def test_r74_prepared_invocation_validates_current_records(
    receiver: tuple[Pipeline | PipelineJob, str],
) -> None:
    graph, _ = receiver
    source = src()
    first = double.pod(source, label="first")
    second = double.pod(source, label="second")
    select = SelectDataColumns(["doubled"])
    publish = graph.prepare_invocation(OperatorInvocation(select, (second,), "t"))
    graph.record_operator_pod_invocation(select, (first,), label="p")
    refused(
        graph,
        publish,
        f"Slots {slot_name_for(first)!r} and {slot_name_for(second)!r} share a legacy "
        "execution identity. Bind distinct sources to the slots, or read through "
        "one slot and branch from it (ITL-1559).",
    )


def test_r68_implicit_name_matches_one_of_two_explicit_slots() -> None:
    source = src()
    with Pipeline("outer") as graph:
        double.pod(SourceNode.from_stream(source, name="a"), label="first")
        double.pod(SourceNode.from_stream(source, name="alias"), label="second")
        refused(graph, lambda: triple.pod(source), shared("alias", "a"))


@pytest.mark.parametrize("owner", ["pipeline", "job"])
@pytest.mark.parametrize("form", ["recorded", "prebuilt", "compiled"])
@pytest.mark.parametrize("entry", ["from_pipeline", "bind", "setter"])
def test_r69_foreign_live_binding_refused(owner: str, form: str, entry: str) -> None:
    project = SelectDataColumns(["x"])
    # Each case has a different receiver and a live producer over an independent root.
    with Pipeline("inner") if owner == "pipeline" else new_job() as inner:
        recorded = project(src("foreign_root"), label="step")
    upstream = {
        "recorded": recorded,
        "prebuilt": project(recorded),
        "compiled": inner.step,
    }[form]
    outer = blueprint()
    job = PipelineJob.from_pipeline(outer)
    captures = {
        "from_pipeline": lambda: PipelineJob.from_pipeline(
            outer, sources={"slot": upstream}
        ),
        "bind": lambda: job.bind(sources={"slot": upstream}),
        "setter": lambda: setattr(job.slot, "bound_source", upstream),
    }
    if owner == "job" and form == "compiled":
        refused(
            job,
            captures[entry],
            "Binding source slot 'slot' to a source that depends on source slot "
            "'foreign_root' is not supported yet (ITL-1559). Pass the underlying "
            "source, or use a non-slot node's as_source() to read stored results.",
            SourceSpecMismatchError,
        )
    else:
        refused(job, captures[entry], foreign("foreign_root", "job"))


@pytest.mark.parametrize("own_slot", [False, True])
def test_r70_capture_into_job_derived_blueprint_refused(own_slot: bool) -> None:
    with new_job() as job:
        SelectDataColumns(["x"])(src(), label="first")
    graph = job.pipeline
    before = snapshot(graph)
    with graph:
        refused(
            graph,
            lambda: double.pod(graph.a if own_slot else src("b")),
            "Capturing into a job-derived pipeline is not supported yet "
            "(ITL-1559). Rebuild the pipeline from its original code before adding steps.",
        )
    graph.compile()
    assert snapshot(graph) == before


@pytest.mark.parametrize("compile_first", [False, True])
def test_r71_foreign_declaration_refused_at_capture(
    receiver, compile_first: bool
) -> None:
    outer, kind = receiver
    slot = SourceNode.from_stream(src(), name="slot")
    with Pipeline("inner", auto_compile=compile_first) as inner:
        double.pod(slot)
    refused(
        outer,
        lambda: outer.record_function_pod_invocation(double.pod, slot),
        foreign(graph=kind),
    )
    if not compile_first:
        inner.compile()
    assert any(node is inner.nodes["slot"] for node in inner.dag.nodes())


@pytest.mark.parametrize("prebuilt_first", [False, True])
def test_r72_slot_and_step_name_collision_refused(
    receiver, prebuilt_first: bool
) -> None:
    graph, _ = receiver
    outside = SelectDataColumns(["x"])(src())
    name = slot_name_for(outside)
    slot = partial(double.pod, outside, label="output")
    step = partial(double.pod, src("b", 8), label=name)
    with graph:
        first, second = (slot, step) if prebuilt_first else (step, slot)
        first()
        before = snapshot(graph)
        with pytest.raises(
            InconsistentSourceError, match="another object under the same name"
        ):
            second()
        assert snapshot(graph) == before


def test_r72_generated_step_name_is_reserved(receiver) -> None:
    graph, _ = receiver
    with graph:
        double.pod(src("left"), label="shared")
        double.pod(src("right", 8), label="shared")
    with graph:
        before = snapshot(graph)
        with pytest.raises(
            InconsistentSourceError, match="Name 'shared_1' already holds step"
        ):
            triple.pod(src("shared_1"))
        assert snapshot(graph) == before
    assert {"shared_1", "shared_2"} <= set(graph.nodes)


def test_r72_step_cannot_take_previously_captured_input_name(receiver) -> None:
    graph, _ = receiver
    source = src("taken")
    with graph:
        double.pod(source, label="output")
        refused(
            graph,
            lambda: triple.pod(source, label="taken"),
            "Name 'taken' already holds source 'dict_v1:taken'; step 'taken' is "
            "another object under the same name. Use the original object or "
            "choose a distinct name (ITL-1559).",
        )


CAPTURE_NAME = echo.pod.label
CAPTURE_KINDS = (
    "root",
    "prebuilt",
    "arrow",
    "node",
    "automatic_node",
    "explicit_slot",
    "implicit_slot",
    "foreign_job_node",
    "foreign_job_slot",
    "foreign_blueprint_node",
    "foreign_blueprint_slot",
    "derived",
    "cached",
    "loaded_node",
)
FOREIGN_CAPTURE_KINDS = {
    kind for kind in CAPTURE_KINDS if kind.startswith("foreign")
} | {"loaded_node"}
STEP_CAPTURE_KINDS = {"node", "automatic_node"}


def claim_named_capture(
    job: PipelineJob, kind: str, ordinal: int, mode: str, tmp_path: Path
) -> tuple[StreamProtocol, DictSource | None]:
    """Offer a stream with the matrix's shared name and return any binding needed for execution."""
    value = 3 + 5 * ordinal
    project = SelectDataColumns(["x"])
    if kind == "root":
        return src(CAPTURE_NAME, value), None
    source = src(f"matrix_upstream_{ordinal}", value)
    if kind == "prebuilt":
        return project(source), None
    if kind == "arrow":
        return raw(source), None
    if kind == "node":
        with job:
            return project(source, label=CAPTURE_NAME), None
    if kind == "automatic_node":
        with job:
            return echo.pod(source), None
    if kind == "explicit_slot":
        return SourceNode.from_stream(source, name=CAPTURE_NAME), source
    if kind == "implicit_slot":
        stream = raw(source)
        with job:
            project(stream, label="claim_implicit_slot")
        return next(
            node for node in job.source_pods.values() if node.bound_source is stream
        ), None
    if kind == "cached":
        return CachedSource(
            src(CAPTURE_NAME, value), cache_database=InMemoryArrowDatabase()
        ), None
    foreign_graph = Pipeline("foreign") if "blueprint" in kind else new_job()
    with foreign_graph:
        if kind == "derived":
            echo.pod(source, label=CAPTURE_NAME)
        elif kind.endswith("_slot"):
            project(src(CAPTURE_NAME, value), label="upstream")
        else:
            project(source, label=CAPTURE_NAME)
    if kind == "derived":
        run(cast(PipelineJob, foreign_graph), mode)
        return foreign_graph.nodes[CAPTURE_NAME].as_source(source_id=CAPTURE_NAME), None
    if kind == "loaded_node":
        path = tmp_path / f"foreign-{ordinal}.json"
        foreign_graph.save(path)
        foreign_graph = PipelineJob.load(path)
    return foreign_graph.nodes[CAPTURE_NAME], None


CAPTURE_PAIRS = [
    pytest.param(
        holder,
        incoming,
        False,
        id=(
            f"accepted-{holder}-then-{incoming}"
            if {holder, incoming} <= STEP_CAPTURE_KINDS
            else f"{holder}-then-{incoming}"
        ),
    )
    for holder in CAPTURE_KINDS
    for incoming in CAPTURE_KINDS
] + [
    pytest.param(
        kind,
        kind,
        True,
        id=f"same-{kind}" if kind in FOREIGN_CAPTURE_KINDS else f"accepted-same-{kind}",
    )
    for kind in CAPTURE_KINDS
]


@pytest.mark.parametrize(("holder", "incoming", "same"), CAPTURE_PAIRS)
def test_capture_namespace_cross_product(
    holder: str,
    incoming: str,
    same: bool,
    mode: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from orcapod.pipeline import base

    both_steps = {holder, incoming} <= STEP_CAPTURE_KINDS
    if not same and not both_steps:
        # Distinct non-root kinds normally derive different hash suffixes.
        # Give them the same candidate name without equating their contents.
        monkeypatch.setattr(
            base,
            "slot_name_for",
            lambda stream: (
                slot_name_for(stream)
                if isinstance(stream, base.RootSource)
                else CAPTURE_NAME
            ),
        )
    job = new_job()
    held, binding = claim_named_capture(job, holder, 0, mode, tmp_path)
    if holder in FOREIGN_CAPTURE_KINDS:
        before = snapshot(job)
        with pytest.raises(InconsistentSourceError, match="from outside this job"):
            with job:
                double.pod(held, label="first_branch")
        assert snapshot(job) == before
        return

    with job:
        double.pod(held, label="first_branch")
        if same:
            triple.pod(held, label="second_branch")
    if not same:
        assert CAPTURE_NAME in job.nodes
    if not same:
        if both_steps:
            candidate, _ = claim_named_capture(job, incoming, 1, mode, tmp_path)
            with job:
                triple.pod(candidate, label="second_branch")
        else:
            before = snapshot(job)
            message = (
                "from outside this job"
                if incoming in FOREIGN_CAPTURE_KINDS
                else "already holds|different sources would take|distinct source objects"
            )
            with pytest.raises(
                (InconsistentSourceError, SourceSlotNameCollisionError), match=message
            ):
                candidate, _ = claim_named_capture(job, incoming, 1, mode, tmp_path)
                with job:
                    triple.pod(candidate, label="second_branch")
            assert snapshot(job) == before

    if binding is not None:
        job.bind(sources={CAPTURE_NAME: binding})
    run(job, mode)
    # Main returns these values for the accepted same-object cases and for
    # independently named computations with duplicate step display labels.
    assert job.first_branch.as_table(columns={"sort_by_tags": True})[
        "doubled"
    ].to_pylist() == [6, 8]
    if same or both_steps:
        expected = [9, 12] if same else [24, 27]
        assert (
            job.second_branch.as_table(columns={"sort_by_tags": True})[
                "tripled"
            ].to_pylist()
            == expected
        )
    else:
        assert "second_branch" not in job.nodes


@pytest.mark.parametrize(
    "row",
    [
        "01",
        "02",
        "03",
        "04",
        "05",
        "10",
        "11",
        "13",
        "14",
        "17",
        "18-blueprint",
        "18-job",
        "29",
        "32",
        "34",
        "39",
        "40",
        "41",
    ],
)
def test_public_listings_equal_main(row: str) -> None:
    baseline = Path(__file__).with_name("fixtures") / "itl_1559_capture"
    path = baseline / f"{row}.json"
    expected = json.loads((baseline / f"{row}.listings.json").read_text())
    if "orcapod_pipeline_job_version" in json.loads(path.read_text()):
        graph = PipelineJob.load(path, database=InMemoryArrowDatabase())
    else:
        graph = Pipeline.load(path)
    assert listings(graph) == expected
    assert sorted(node.label for node in graph.dag) == expected["dag_nodes"]
    assert (
        sorted(node.label for node in graph.dag.topological_sort())
        == expected["dag_nodes"]
    )
    for label, node in graph.nodes.items():
        assert getattr(graph, label) is node
        assert any(listed is node for listed in graph.dag.nodes())
        assert node in graph.dag
        assert node in graph.dag.nodes()


@pytest.mark.parametrize(
    "kind",
    ["different", "same_object", "equal_objects", "unbound", "mixed"],
)
def test_public_equality_equals_main(kind: str) -> None:
    source = src()
    first = None if kind == "unbound" else source
    second = {
        "different": src("other", 7),
        "same_object": source,
        "equal_objects": src(),
        "unbound": None,
        "mixed": None,
    }[kind]
    left, right = instance(first).output, instance(second).output
    same_content = kind in {"same_object", "equal_objects", "unbound"}
    assert (left == right) == same_content
    assert (hash(left) == hash(right)) == same_content
    for node, binding in ((left, first), (right, second)):
        if binding is None:
            with pytest.raises(UnboundSourceError):
                node.content_hash()
            digest = node.node_hash()
        else:
            digest = node.content_hash()
        assert hash(node) == hash(digest.to_int())


def test_refusals_record_nothing() -> None:
    source = src()
    with new_job() as job:
        double.pod(source, label="before")
        refused(
            job,
            lambda: triple.pod(src(), label="refused"),
            "Source 'dict_v1:a' has distinct source objects with one content hash "
            "in step 'before' and step 'refused'. Build the source once and reuse the object. "
            "If the source ID contributes to the hash, give each source its own source_id.",
        )
        triple.pod(source, label="after")
    assert set(job.nodes) == {"a", "before", "after"}
    assert job.sources["a"] is source


@pytest.mark.parametrize("kind", [Pipeline, PipelineJob])
def test_r39_automatic_step_shares_its_new_slot_name(
    kind: type[Pipeline] | type[PipelineJob], mode: str
) -> None:
    source = src(double.pod.label)
    with Pipeline("automatic") if kind is Pipeline else new_job() as graph:
        double.pod(source)
    name = double.pod.label
    step, slot = (
        (f"{name}_1", f"{name}_2") if kind is Pipeline else (f"{name}_2", f"{name}_1")
    )
    assert isinstance(graph.nodes[slot], (SourceNode, SourceJobNode))
    assert graph.nodes[step].upstreams[0] is graph.nodes[slot]
    job = (
        PipelineJob.from_pipeline(
            graph, database=InMemoryArrowDatabase(), sources={name: source}
        )
        if isinstance(graph, Pipeline)
        else graph
    )
    run(job, mode)
    assert job.nodes[step].as_table(columns={"sort_by_tags": True})[
        "doubled"
    ].to_pylist() == [6, 8]


@pytest.mark.parametrize("outer_kind", [Pipeline, PipelineJob])
@pytest.mark.parametrize("inner_kind", [Pipeline, PipelineJob])
def test_r71_stacked_capture_refuses_without_recording(outer_kind, inner_kind) -> None:
    outer = outer_kind("outer", auto_compile=False)
    inner = inner_kind("inner", auto_compile=False)
    slot = SourceNode.from_stream(src(), name="slot")
    before_outer = snapshot(outer)
    with outer, inner:
        refused(
            inner,
            lambda: double.pod(slot, label="refused"),
            foreign(graph="job" if inner_kind is PipelineJob else "pipeline"),
        )
    assert snapshot(outer) == before_outer
    with inner:
        double.pod(slot, label="accepted")
    inner.compile()
    assert set(inner.nodes) == {"slot", "accepted"}


@pytest.mark.parametrize("entry", ["from_pipeline", "bind", "setter"])
@pytest.mark.parametrize(
    "collision",
    [
        "slot_step",
        "same_object",
        "equal_prebuilt",
        "equal_raw",
        "distinct_prebuilt",
        "distinct_raw",
    ],
)
def test_bind_namespace_cross_product(entry: str, collision: str, mode: str) -> None:
    source = src("replacement")
    original = src("a", 8)
    distinct = collision.startswith("distinct")
    other = src("other", 11) if distinct else source
    if collision == "slot_step":
        replacement, bound_b = source, double.pod(source)
    elif collision.endswith("prebuilt"):
        replacement, bound_b = (
            SelectDataColumns(["x"])(source),
            SelectDataColumns(["x"])(other),
        )
    elif collision.endswith("raw"):
        replacement, bound_b = raw(source), raw(other)
    else:
        replacement = bound_b = source

    db = InMemoryArrowDatabase()
    with Pipeline("late_collision") as graph:
        a = SourceNode.from_stream(original, name="a")
        b = SourceNode.from_stream(bound_b, name="b")
        inside = double.pod(a, label="inside")
        plus.pod(inside, label="after_inside")
        (plus if collision == "slot_step" else triple).pod(b, label="after_outside")

    def message(a_name: str, b_name: str) -> str:
        if collision == "slot_step":
            return (
                f"Slot {b_name!r} and an in-graph step share a legacy execution identity. "
                "Capture the step inside the graph and reuse its output (ITL-1559)."
            )
        first, second = sorted((a_name, b_name))
        if collision == "same_object":
            return (
                f"Source 'dict_v1:replacement' would be read by slots {first!r} and {second!r}. "
                "One source object on two slots is not supported yet (ITL-1559, "
                "step 6). Read it through one slot and branch from that slot."
            )
        return (
            f"Slots {first!r} and {second!r} share a legacy execution identity. Bind distinct "
            "sources to the slots, or read through one slot and branch from it (ITL-1559)."
        )

    if entry == "from_pipeline":

        def instantiate() -> PipelineJob:
            return PipelineJob.from_pipeline(
                graph, sources={"a": replacement, "b": bound_b}, database=db
            )

        if not distinct:
            refused(graph, instantiate, message("a", "b"))
            return
        job = instantiate()
    else:
        with new_job() as job:
            inside = double.pod(original, label="inside")
            plus.pod(inside, label="after_inside")
            (plus if collision == "slot_step" else triple).pod(
                bound_b, label="after_outside"
            )
        slot_a = job.a
        slot_b = next(
            slot for slot in job.source_pods.values() if slot.bound_source is bound_b
        )
        before_times = (slot_a.last_modified, slot_b.last_modified)

        def bind() -> None:
            if entry == "bind":
                job.bind(sources={"a": replacement}, database=db)
            else:
                slot_a.bound_source = replacement

        if distinct:
            bind()
        else:
            refused(job, bind, message("a", slot_b.name))
            assert slot_a.bound_source is original and slot_b.bound_source is bound_b
            assert (slot_a.last_modified, slot_b.last_modified) == before_times
            assert job.database is not db

    run(job, mode)
    assert job.after_inside.as_table(columns={"sort_by_tags": True})[
        "plus"
    ].to_pylist() == ([7, 9] if distinct else [17, 19])
    if collision == "slot_step":
        assert job.after_outside.as_table(columns={"sort_by_tags": True})[
            "plus"
        ].to_pylist() == [7, 9]
    else:
        assert job.after_outside.as_table(columns={"sort_by_tags": True})[
            "tripled"
        ].to_pylist() == ([33, 36] if distinct else [9, 12])


@pytest.mark.parametrize("entry", ["bind", "setter"])
def test_r67_rebind_checks_current_step_identity(entry: str, mode: str) -> None:
    original = src("a", 8)
    replacement = src("replacement")
    outside = double.pod(src("independent", 11))
    with new_job() as job:
        inside = double.pod(original, label="inside")
        plus.pod(inside, label="after_inside")
        plus.pod(outside, label="after_outside")
    _ = job.inside.content_hash()  # Warm the identity before replacing its input.
    job.bind(sources={"a": replacement})
    slot = next(
        slot for slot in job.source_pods.values() if slot.bound_source is outside
    )
    alias = double.pod(replacement)

    def bind() -> None:
        if entry == "bind":
            job.bind(sources={slot.name: alias})
        else:
            slot.bound_source = alias

    refused(
        job,
        bind,
        f"Slot {slot.name!r} and an in-graph step share a legacy execution identity. "
        "Capture the step inside the graph and reuse its output (ITL-1559).",
    )
    run(job, mode)
    assert job.after_inside.as_table(columns={"sort_by_tags": True})[
        "plus"
    ].to_pylist() == [7, 9]
    assert job.after_outside.as_table(columns={"sort_by_tags": True})[
        "plus"
    ].to_pylist() == [23, 25]


@pytest.mark.parametrize("recording", [False, True], ids=["outside", "inside"])
@pytest.mark.parametrize(
    ("entry", "compiled"),
    [
        pytest.param("bind", False, id="uncompiled-bind"),
        ("bind", True),
        ("setter", True),
    ],
)
def test_r67_binding_checks_pending_capture(
    entry: str, recording: bool, compiled: bool
) -> None:
    left, right = src("left", 3), src("right", 8)
    outside = double.pod(left)
    job = PipelineJob("pending", database=InMemoryArrowDatabase(), auto_compile=False)
    with job:
        _ = plus.pod(double.pod(SourceNode.from_stream(right, name="root")))
    if compiled:
        job.compile()
    slot = job.source_pods.get("root")
    database = job.database
    modified = slot.last_modified if slot is not None else None
    with job:
        _ = plus.pod(outside, label="after_outside")

    def change() -> None:
        if entry == "bind":
            job.bind(sources={"root": left}, database=InMemoryArrowDatabase())
        else:
            assert slot is not None
            slot.bound_source = left

    with job if recording else nullcontext():
        roles = deepcopy(vars(vars(job)["_execution_roles"]))
        refused(
            job,
            change,
            f"Slot {slot_name_for(outside)!r} and an in-graph step share a legacy execution identity. "
            "Capture the step inside the graph and reuse its output (ITL-1559).",
        )
        if slot is not None:
            assert slot.bound_source is None
            assert slot.last_modified == modified
        assert job.database is database
        assert vars(vars(job)["_execution_roles"]) == roles
        assert vars(job)["_pending_source_slots"] == {}
        assert vars(job)["_rebound_source_keys"] == set()
    job.bind(sources={"root": right})
    job.compile()
    assert job.source_pods["root"].bound_source is right


@pytest.mark.parametrize("recording", [False, True], ids=["outside", "inside"])
def test_r67_instantiation_checks_bound_execution_roles(recording: bool) -> None:
    left, right = src("left", 3), src("right", 8)
    example = double.pod(right)
    with Pipeline("instantiate") as blueprint:
        root = SourceNode.from_stream(right, name="root")
        outside = SourceNode.from_stream(example, name="outside")
        _ = plus.pod(double.pod(root))
        _ = plus.pod(outside, label="after_outside")
    alias = double.pod(left)
    with new_job() if recording else nullcontext() as receiver:
        before = snapshot(receiver) if receiver is not None else None
        refused(
            blueprint,
            lambda: PipelineJob.from_pipeline(
                blueprint, sources={"root": left, "outside": alias}
            ),
            "Slot 'outside' and an in-graph step share a legacy execution identity. "
            "Capture the step inside the graph and reuse its output (ITL-1559).",
        )
        if receiver is not None:
            assert snapshot(receiver) == before


@pytest.mark.parametrize("recording", [False, True], ids=["outside", "inside"])
def test_r67_load_checks_restored_execution_roles(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, recording: bool
) -> None:
    from orcapod.pipeline import serialization

    source = src()
    with new_job() as job:
        _ = double.pod(source, label="result")
    path = tmp_path / "job.json"
    job.save(path)
    saved = json.loads(path.read_text())
    saved["run"]["node_job_content_hashes"]["result"] = (
        source.content_hash().to_string()
    )
    _ = path.write_text(json.dumps(saved))
    monkeypatch.setattr(serialization, "resolve_source_from_config", lambda _: source)
    with job if recording else nullcontext():
        refused(
            job,
            lambda: PipelineJob.load(path),
            "Slot 'a' and an in-graph step share a legacy execution identity. "
            "Capture the step inside the graph and reuse its output (ITL-1559).",
        )


@pytest.mark.parametrize(
    ("receiver_kind", "entry"),
    [
        ("pipeline", "capture"),
        ("job", "capture"),
        ("pipeline", "construct"),
        ("pipeline", "bind"),
        ("job", "bind"),
        ("pipeline", "setter"),
        ("job", "setter"),
    ],
)
@pytest.mark.parametrize("form", ["source", "prebuilt", "declaration"])
@pytest.mark.parametrize("names", ["inferred", "explicit", "mixed"])
@pytest.mark.parametrize("equal", [False, True], ids=["distinct", "equal"])
@pytest.mark.parametrize("reverse", [False, True], ids=["forward", "reverse"])
def test_execution_identity_matrix(
    receiver_kind: str,
    entry: str,
    form: str,
    names: str,
    equal: bool,
    reverse: bool,
    mode: str,
) -> None:
    """Each accepted branch must yield main's rows, including downstream."""
    roots = (
        src("left", 3),
        src("left", 3) if equal and form == "source" else src("right", 8),
    )
    streams: tuple[StreamProtocol, StreamProtocol]
    if form == "source":
        streams = roots
    else:
        projection = SelectDataColumns(["x"])
        streams = (
            projection(roots[0], label="left_prebuilt"),
            projection(roots[0] if equal else roots[1], label="right_prebuilt"),
        )
    assert (streams[0].content_hash() == streams[1].content_hash()) == equal
    graph: Pipeline | PipelineJob = (
        Pipeline("identity_matrix") if receiver_kind == "pipeline" else new_job()
    )
    database = InMemoryArrowDatabase()
    order = (1, 0) if reverse else (0, 1)
    requested_names = (
        "left_explicit" if names in ("explicit", "mixed") else None,
        "right_explicit" if names == "explicit" else None,
    )
    # A bind replaces values under existing names. Use independent template
    # bindings so even two equal roots can be offered to distinct inferred slots.
    templates = (
        (src("template_left"), src("template_right"))
        if form == "source"
        else (streams[0], SelectDataColumns(["x"])(roots[1], label="template_right"))
    )
    source_slots: dict[str, StreamProtocol] = {}
    case = "legacy execution identity|with one content hash|same source|already holds"

    def record(index: int) -> None:
        stream = streams[index] if entry == "capture" else templates[index]
        explicit = requested_names[index]
        if entry != "capture" or form == "declaration" or explicit is not None:
            stream = SourceNode.from_stream(stream, name=explicit)
        name = stream.name if isinstance(stream, SourceNode) else slot_name_for(stream)
        double_value = double.pod(stream, label=f"double_{index}")
        _ = plus.pod(double_value, label=f"result_{index}")
        source_slots[name] = streams[index]

    with graph:
        record(order[0])
        before_capture = snapshot(graph)
        try:
            record(order[1])
        except InconsistentSourceError as exc:
            assert equal and entry == "capture"
            assert re.search(case, str(exc))
            assert snapshot(graph) == before_capture
            return

    if entry == "construct" or entry == "capture" and isinstance(graph, Pipeline):
        assert isinstance(graph, Pipeline)
        before = snapshot(graph)
        if equal:
            with pytest.raises(InconsistentSourceError, match=case):
                _ = PipelineJob.from_pipeline(
                    graph, sources=source_slots, database=database
                )
            assert snapshot(graph) == before
            return
        job = PipelineJob.from_pipeline(graph, sources=source_slots, database=database)
    else:
        job = (
            graph
            if isinstance(graph, PipelineJob)
            else PipelineJob.from_pipeline(graph, database=database)
        )
        pending = {
            name: source
            for name, source in source_slots.items()
            if name not in job.sources
        }
        if entry == "setter":
            name = next(iter(pending))
            job.source_pods[name].bound_source = pending.pop(name)
        before = snapshot(job)
        before_bindings = [
            (slot.bound_source, slot.last_modified) for slot in job.source_pods.values()
        ]

        def bind() -> None:
            if entry == "setter":
                name, source = next(iter(pending.items()))
                job.source_pods[name].bound_source = source
            else:
                job.bind(sources=pending)

        if equal:
            with pytest.raises(InconsistentSourceError, match=case):
                bind()
            assert snapshot(job) == before
            for slot, (source, modified) in zip(
                job.source_pods.values(), before_bindings, strict=True
            ):
                assert slot.bound_source is source and slot.last_modified == modified
            return
        bind()

    run(job, mode)
    for index, expected in enumerate(([7, 9], [17, 19])):
        assert (
            job.nodes[f"result_{index}"]
            .as_table(columns={"sort_by_tags": True})["plus"]
            .to_pylist()
            == expected
        )


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("declaration_first", [False, True])
@pytest.mark.parametrize("example_kind", ["matching_example", "schemas_only"])
@pytest.mark.parametrize("bind_together", [False, True])
def test_r75_schema_only_slot_binds_independently(
    mode: str, declaration_first: bool, example_kind: str, bind_together: bool
) -> None:
    left, right = src("left"), src("right", 8)
    example = SourceNode.from_stream(double.pod(left), name="declared")
    declaration = (
        example
        if example_kind == "matching_example"
        else SourceNode(
            name="declared",
            tag_schema=example.tag_schema,
            data_schema=example.data_schema,
        )
    )

    def capture_inside() -> None:
        plus.pod(double.pod(left, label="inside"), label="after_inside")

    def capture_declared() -> None:
        plus.pod(declaration, label="after_declared")

    with Pipeline("declared_example") as graph:
        captures = (capture_inside, capture_declared)
        for capture in reversed(captures) if declaration_first else captures:
            capture()

    bindings = {"left": left, "declared": double.pod(right)}
    job = PipelineJob.from_pipeline(
        graph,
        database=InMemoryArrowDatabase(),
        sources=bindings if bind_together else None,
    )
    if not bind_together:
        assert not job.sources
        job.bind(sources={"left": bindings["left"]})
        job.bind(sources={"declared": bindings["declared"]})
    assert (asyncio.run(job.run_async()) if mode == "async" else job.run()).ok
    assert job.after_inside.as_table(columns={"sort_by_tags": True})[
        "plus"
    ].to_pylist() == [7, 9]
    assert job.after_declared.as_table(columns={"sort_by_tags": True})[
        "plus"
    ].to_pylist() == [17, 19]


@pytest.mark.parametrize("branches", [32, 64])
def test_r77_capture_reads_each_invocation_a_constant_number_of_times(
    monkeypatch: pytest.MonkeyPatch, branches: int
) -> None:
    slot_visits = step_visits = 0
    prepare = ExecutionRoles.prepare

    def count(
        index: ExecutionRoles,
        slots: Iterable[tuple[str, str | None]],
        step_key: str | None = None,
        step_role: str | None = None,
    ) -> Callable[[], None]:
        nonlocal slot_visits, step_visits
        proposed = tuple(slots)
        slot_visits += len(proposed)
        step_visits += step_key is not None
        return prepare(index, proposed, step_key, step_role)

    monkeypatch.setattr(ExecutionRoles, "prepare", count)
    with PipelineJob("visits", auto_compile=False) as graph:
        for i in range(branches):
            double.pod(src(f"source_{i}"), label=f"step_{i}")
    assert len(vars(graph)["_capture_graph"]) == 2 * branches
    assert (slot_visits, step_visits) == (branches, branches)


@pytest.mark.parametrize(
    "database_argument", ["database", "result_database", "result_database_only"]
)
@pytest.mark.parametrize("compiled_prefix", [False, True])
@pytest.mark.parametrize("recording", [False, True], ids=["outside", "inside"])
def test_r79_pending_bind_storage_refusal_is_atomic(
    tmp_path: Path, database_argument: str, compiled_prefix: bool, recording: bool
) -> None:
    from orcapod.databases import ConnectorArrowDatabase, SQLiteConnector
    from orcapod.errors import UnstorableColumnError
    from orcapod.pipeline.execution_context import ExecutionContext

    original = (
        None if database_argument == "result_database_only" else InMemoryArrowDatabase()
    )
    incompatible = ConnectorArrowDatabase(
        SQLiteConnector(str(tmp_path / "bind.sqlite"))
    )
    job = PipelineJob("atomic", database=original, auto_compile=False)
    if compiled_prefix:
        with job:
            _ = SelectDataColumns(["x"])(src("prefix"), label="prefix_step")
        job.compile()

    left, right = src("left"), src("right", 8)
    first, second = src("first", 4), src("second", 12)
    with job:
        _ = SelectDataColumns(["x"])(
            SourceNode.from_stream(first, name="other"), label="other_step"
        )
        _ = double.pod(SourceNode.from_stream(left, name="root"), label="answer")

    def state() -> tuple[object, ...]:
        private = vars(job)
        return (
            snapshot(job),
            job.database,
            job.result_database,
            job.execution_context,
            private["_compiled"],
            job.last_run,
            tuple(
                (
                    name,
                    id(slot),
                    slot.last_modified,
                    slot.bound_source,
                    slot.binding_generation,
                )
                for name, slot in job.source_pods.items()
            ),
            deepcopy(vars(private["_execution_roles"])),
            dict(private["_pending_source_slots"]),
            dict(private["_sources_as_captured"]),
            set(private["_rebound_source_keys"]),
            dict(private["_unresolved_sources"]),
            private["_unresolved_database"],
            private["_unresolved_result_database"],
            private["_node_database_views"],
        )

    replacement: dict[str, StreamProtocol] = {"other": second, "root": right}
    if compiled_prefix:
        replacement["prefix"] = src("replacement_prefix", 16)
    context = ExecutionContext()
    with job if recording else nullcontext():
        before = state()
        with pytest.raises(UnstorableColumnError, match="answer"):
            if database_argument == "database":
                job.bind(replacement, database=incompatible, execution_context=context)
            else:
                job.bind(
                    replacement, result_database=incompatible, execution_context=context
                )
        assert state() == before
    job.bind(replacement, database=InMemoryArrowDatabase())
    job.compile()
    assert job.source_pods["root"].bound_source is right
    assert job.source_pods["other"].bound_source is second
    assert job.run().ok


@pytest.mark.parametrize(
    "graph",
    [blueprint, lambda: instance(src("bound"))],
    ids=["blueprint", "bound-job"],
)
def test_object_membership_requires_label_access(
    graph: Callable[[], Pipeline | PipelineJob],
) -> None:
    pipeline = graph()
    for operand in (
        src("unrelated"),
        blueprint().output,
        pipeline.to_invocations().invocations[0],
    ):
        for collection in (pipeline.dag, pipeline.dag.nodes(), pipeline.nodes):
            with pytest.raises(
                UndefinedGraphMembershipError,
                match=r"membership is not defined yet.*nodes\[label\]",
            ):
                _ = operand in collection  # pyright: ignore[reportOperatorIssue]  # intentionally pass objects to the membership API

    with pytest.raises(UndefinedGraphMembershipError):
        _ = pipeline.output in pipeline.nodes
    assert "output" in pipeline.nodes
    assert "unknown" not in pipeline.nodes


@pytest.mark.parametrize("receiver", [Pipeline, PipelineJob])
def test_public_graph_attribute_is_removed(receiver) -> None:
    graph = receiver("graph-api")
    with pytest.raises(AttributeError):
        _ = getattr(graph, "graph")
    with graph:
        _ = double.pod(src(), label="output")
    with pytest.raises(AttributeError):
        _ = getattr(graph, "graph")
    assert graph.nodes["output"] is graph.output
    assert len(graph.dag.predecessors(graph.output)) == 1


@pytest.mark.parametrize("receiver", [Pipeline, PipelineJob])
def test_r80_public_dag_vertex_operations_match_main(receiver) -> None:
    graph = receiver("vertex-api")
    with graph:
        double.pod(src(), label="output")
    dag = graph.dag
    vertices = cast("Any", dag.nodes())
    output = graph.output
    # Main's OrcaDAG returns the keys of its node-attribute dictionary.
    expected = {node: dag.node_attrs(node) for node in dag}.keys()
    other_view = cast("Any", dag.nodes())
    assert len(dag) == len(vertices) == len(expected)
    assert list(dag) == list(vertices) == list(expected)
    assert list(reversed(vertices)) == list(reversed(expected))
    assert vertices.mapping == expected.mapping
    assert repr(vertices) == repr(expected)
    assert output in dag
    assert output in vertices
    assert nx.is_simple_path(dag, [output])

    for operand in ({output}, list(expected), expected, other_view):
        oracle = expected if operand is other_view else operand
        for operation in (operator.and_, operator.or_, operator.sub, operator.xor):
            assert operation(vertices, operand) == operation(expected, oracle)
            if isinstance(operand, list):
                continue
            result = operation(operand, vertices)
            assert type(result) is set
            assert result == operation(oracle, expected)
        assert vertices.isdisjoint(operand) == expected.isdisjoint(oracle)
        if isinstance(operand, list):
            continue
        for operation in (
            operator.eq,
            operator.ne,
            operator.le,
            operator.lt,
            operator.ge,
            operator.gt,
        ):
            assert operation(vertices, operand) == operation(expected, oracle)
            assert operation(operand, vertices) == operation(oracle, expected)
    assert vertices.isdisjoint([])
    assert (vertices & iter([output])) == {output}


@pytest.mark.parametrize("receiver", [Pipeline, PipelineJob])
@pytest.mark.parametrize("form", ["invocation", "node"])
@pytest.mark.parametrize("edit", ["node", "incoming", "outgoing"])
def test_r81_public_dag_rejects_foreign_insertions(receiver, form, edit) -> None:
    graph = receiver("receiver")
    with graph:
        double.pod(src(), label="output")
    with Pipeline("other") as other:
        invocation = double.pod(src("slot"), label="external")
    outside = invocation if form == "invocation" else other.external
    before = snapshot(graph)
    dag = graph.dag
    with pytest.raises(TypeError, match="read-only.*pipeline API"):
        if edit == "node":
            dag.add_node(outside)
        elif edit == "incoming":
            dag.add_edge(outside, graph.output)
        else:
            dag.add_edge(graph.output, outside)
    assert snapshot(graph) == before
    with graph:
        refused(
            graph,
            lambda: plus.pod(outside),
            foreign(graph="job" if receiver is PipelineJob else "pipeline"),
        )


@pytest.mark.parametrize("adapter", [OrcaDAG, NetworkxBackend])
def test_standalone_dag_distinguishes_bound_job_nodes(adapter) -> None:
    template = blueprint()
    left = PipelineJob.from_pipeline(template, sources={"slot": src("left")})
    right = PipelineJob.from_pipeline(template, sources={"slot": src("right", 9)})
    first, second = left.output, right.output
    assert first != second

    dag = adapter()
    dag.add_node(first, branch="left")
    dag.add_node(second, branch="right")
    assert len(dag) == 2
    assert first in dag and second in dag
    assert dag.node_attrs(first) == {"branch": "left"}
    assert dag.node_attrs(second) == {"branch": "right"}
    dag.add_edge(first, second)
    [(upstream, downstream)] = list(dag.edges())
    assert upstream is first and downstream is second
    assert dag.node_attrs(first) == {"branch": "left"}
    assert dag.node_attrs(second) == {"branch": "right"}

    edged = adapter()
    edged.add_edge(first, second)
    assert len(edged) == 2
    assert list(edged.successors(first)) == [second]


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("kind", ["function", "operator"])
@pytest.mark.parametrize("receiver", ["pipeline", "job"])
@pytest.mark.parametrize("replacement", ["foreign", "fresh", "held"])
def test_compiled_upstream_setter_preserves_captured_edges(
    mode: str, kind: str, receiver: str, replacement: str
) -> None:
    source = src("left")
    alternate = src("right", 10)
    with new_job() as foreign_job:
        echo.pod(alternate, label="foreign")
    graph = Pipeline("blueprint") if receiver == "pipeline" else new_job()
    with graph:
        if kind == "function":
            double.pod(source, label="result")
            column, expected = "doubled", [6, 8]
        else:
            SelectDataColumns(["x"])(source, label="result")
            column, expected = "x", [3, 4]
        echo.pod(alternate, label="alternate")
    before = snapshot(graph)
    held = graph.result.upstreams
    graph.result.upstreams = held
    incoming = {
        "foreign": foreign_job.foreign,
        "fresh": src("fresh", 20),
        "held": graph.right,
    }[replacement]
    message = "from outside this" if replacement == "foreign" else "Cannot rewire"
    with pytest.raises(InconsistentSourceError, match=message):
        graph.result.upstreams = (incoming,)
    assert graph.result.upstreams[0] is held[0]
    assert snapshot(graph) == before
    job = (
        graph
        if isinstance(graph, PipelineJob)
        else PipelineJob.from_pipeline(
            graph,
            sources={"left": source, "right": alternate},
            database=InMemoryArrowDatabase(),
        )
    )
    run(job, mode)
    assert (
        job.result.as_table(columns={"sort_by_tags": True})[column].to_pylist()
        == expected
    )


@pytest.mark.parametrize("receiver", ["loaded-blueprint", "loaded-job", "derived"])
@pytest.mark.parametrize("kind", ["function", "operator"])
def test_restored_and_derived_setters_refuse_foreign_edges(
    receiver: str, kind: str, tmp_path: Path
) -> None:
    with Pipeline("blueprint") as graph:
        if kind == "function":
            double.pod(src("left"), label="result")
        else:
            SelectDataColumns(["x"])(src("left"), label="result")
    with new_job() as foreign_job:
        echo.pod(src("foreign"), label="other")

    path = tmp_path / "graph.json"
    restored: Pipeline | PipelineJob
    if receiver == "loaded-blueprint":
        graph.save(path)
        restored = Pipeline.load(path)
    else:
        job = PipelineJob.from_pipeline(graph)
        if receiver == "loaded-job":
            job.save(path)
            restored = PipelineJob.load(path, database=InMemoryArrowDatabase())
        else:
            restored = job.as_pipeline()
    held = restored.result.upstreams
    before = snapshot(restored)
    with pytest.raises(InconsistentSourceError, match="from outside this"):
        restored.result.upstreams = (foreign_job.other,)
    assert restored.result.upstreams[0] is held[0]
    assert snapshot(restored) == before


def test_blueprint_refuses_reserved_names_in_bound_proxy_schema() -> None:
    source = ArrowTableSource(
        pa.table({"x": [3, 4]}), source_id="proxy", infer_nullable=True
    )
    proxy = SourceProxy(
        source.source_id,
        source.content_hash().to_string(),
        source.pipeline_hash().to_string(),
        *source.output_schema(columns={"system_tags": True}),
    )
    proxy.bind(source)
    graph = Pipeline("blueprint")
    before = snapshot(graph)
    with graph, pytest.raises(ReservedColumnNameError):
        double.pod(proxy, label="result")
    assert snapshot(graph) == before


@pytest.mark.parametrize("receiver", [Pipeline, PipelineJob])
def test_refused_import_preserves_the_callers_declaration_and_descriptor(
    receiver,
) -> None:
    with Pipeline("foreign") as foreign:
        double.pod(src("foreign_slot"), label="foreign_output")
    with new_job() as foreign_job:
        echo.pod(src("foreign_job_slot"), label="foreign_output")

    original = src("original")
    descriptor = OperatorNode if receiver is Pipeline else OperatorJobNode
    select = SelectDataColumns(["x"])
    outside = descriptor(select, (original,))
    declaration = SourceNode.from_stream(src("declared"), name="decl")
    graph = InvocationGraph(
        (
            OperatorInvocation(select, (outside,), label="external"),
            OperatorInvocation(select, (declaration,), label="first"),
            OperatorInvocation(select, (foreign.foreign_output,), label="second"),
        ),
        {},
    )
    # Keep the failed receiver alive through the traceback when checking for leaks.
    with pytest.raises(InconsistentSourceError, match="from outside this") as error:
        receiver.from_invocations(graph)
    assert error.traceback
    outside.upstreams = (foreign_job.foreign_output,)
    outside.upstreams = (original,)

    with Pipeline("retry") as retry:
        double.pod(declaration, label="first")
    assert "first" in retry.nodes


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("kind", ["function", "operator"])
def test_compiled_upstream_setter_refuses_foreign_job_node(mode, kind) -> None:
    source = src()
    with new_job() as job:
        step = double.pod(source, label="first")
        if kind == "function":
            plus.pod(step, label="result")
            column, expected = "plus", [7, 9]
        else:
            SelectDataColumns(["doubled"])(step, label="result")
            column, expected = "doubled", [6, 8]

    with new_job() as foreign:
        double.pod(source, label="other")

    before = snapshot(job)
    with pytest.raises(InconsistentSourceError, match="from outside this job"):
        job.result.upstreams = (foreign.other,)
    assert snapshot(job) == before
    assert job.result.upstreams[0] is job.first
    run(job, mode)
    assert (
        job.result.as_table(columns={"sort_by_tags": True})[column].to_pylist()
        == expected
    )


class CustomSourceNode(SourceNode):
    pass


class CustomSourceJobNode(SourceJobNode):
    pass


class CustomPipeline(Pipeline):
    source_node_class = CustomSourceNode


class CustomPipelineJob(PipelineJob):
    source_node_class = CustomSourceJobNode


def test_custom_blueprint_factory_refuses_held_compiled_step() -> None:
    with CustomPipeline("custom") as graph:
        first = double.pod(src("root"), label="first")
    assert isinstance(graph.root, CustomSourceNode)
    with graph:
        refused(
            graph,
            lambda: plus.pod(graph.first, label="second"),
            "Capturing compiled blueprint step 'first' is not supported yet "
            "(ITL-1559). Pass the original invocation stream to add a downstream step.",
        )
        plus.pod(first, label="second")
    assert graph.dag.predecessors(graph.second) == {graph.first}


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_custom_blueprint_factory_allows_separate_declarations(mode: str) -> None:
    example = src("example")
    with CustomPipeline("custom") as graph:
        double.pod(SourceNode.from_stream(example, name="left"), label="first")
        double.pod(SourceNode.from_stream(example, name="right"), label="second")
    job = CustomPipelineJob.from_pipeline(
        graph,
        sources={"left": src("left"), "right": src("right", 9)},
        database=InMemoryArrowDatabase(),
    )
    assert isinstance(job.left, CustomSourceJobNode)
    assert isinstance(job.right, CustomSourceJobNode)
    run(job, mode)
    assert job.first.as_table(columns={"sort_by_tags": True})[
        "doubled"
    ].to_pylist() == [6, 8]
    assert job.second.as_table(columns={"sort_by_tags": True})[
        "doubled"
    ].to_pylist() == [18, 20]


def test_custom_job_factory_keeps_foreign_job_diagnostic() -> None:
    owner = instance(src("root"))
    with CustomPipelineJob("custom") as graph:
        refused(graph, lambda: plus.pod(owner.output), foreign(graph="job"))


@pytest.mark.parametrize("kind", ["function", "operator", "side_effect"])
def test_stacked_capture_runs_public_preflight(kind: str) -> None:
    class ValidatingPipeline(Pipeline):
        def prepare_invocation(self, invocation: PodInvocation) -> Callable[[], None]:
            if invocation.label == "blocked":
                raise ValueError("Blocked by the capture policy")
            return super().prepare_invocation(invocation)

    first, second = Pipeline("first"), ValidatingPipeline("second")
    before = snapshot(first), snapshot(second)
    source = src("example")
    with (
        first,
        second,
        pytest.raises(ValueError, match="Blocked by the capture policy"),
    ):
        if kind == "function":
            double.pod(source, label="blocked")
        elif kind == "operator":
            SelectDataColumns(["x"])(source, label="blocked")
        else:

            def deliver(x: int, ctx) -> None:
                pass

            SideEffectPod(deliver)(source, label="blocked")
    assert (snapshot(first), snapshot(second)) == before


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_job_binding_refuses_descriptor_rewire_to_live_slot(mode: str) -> None:
    with Pipeline("template") as graph:
        double.pod(SourceNode.from_stream(src("example"), name="left"), label="first")
        double.pod(SourceNode.from_stream(src("other"), name="right"), label="second")
    external = src("external")
    descriptor = OperatorJobNode(SelectDataColumns(["x"]), (external,))
    descriptor.run()
    job = PipelineJob.from_pipeline(
        graph,
        sources={"left": descriptor, "right": src("right", 9)},
        database=InMemoryArrowDatabase(),
    )
    run(job, mode)
    assert job.first.as_table(columns={"sort_by_tags": True})[
        "doubled"
    ].to_pylist() == [6, 8]
    before = snapshot(job)
    with pytest.raises(
        SourceSpecMismatchError,
        match="Binding source slot 'left' to a source that depends on source slot 'right'",
    ):
        descriptor.upstreams = (job.right,)
    assert descriptor.upstreams[0] is external
    assert snapshot(job) == before
    run(job, mode)
    assert job.first.as_table(columns={"sort_by_tags": True})[
        "doubled"
    ].to_pylist() == [6, 8]


def test_job_binding_refuses_descriptor_rewire_to_owned_invocation() -> None:
    select = SelectDataColumns(["x"])
    external = src("external")
    descriptor = OperatorJobNode(select, (external,))
    with new_job() as job:
        double.pod(descriptor, label="first")
        invocation = select(src("live", 12), label="project")

    before = snapshot(job)
    with pytest.raises(
        InconsistentSourceError, match=re.escape(foreign("live", "job"))
    ):
        descriptor.upstreams = (invocation,)
    assert descriptor.upstreams[0] is external
    assert snapshot(job) == before


@pytest.mark.parametrize("receiver", [Pipeline, PipelineJob])
@pytest.mark.parametrize("kind", ["function", "operator"])
def test_as_node_wrapper_reports_foreign_slot(receiver, kind: str) -> None:
    with new_job() as owner:
        echo.pod(src("function_input"), label="function")
        SelectDataColumns(["x"])(src("operator_input"), label="operator")
    wrapper = owner.nodes[kind].as_node()
    with receiver("receiver") as graph:
        refused(
            graph,
            lambda: double.pod(wrapper),
            foreign(f"{kind}_input", "job" if receiver is PipelineJob else "pipeline"),
        )


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("adapter", [OrcaDAG, NetworkxBackend])
def test_standalone_dag_run_keeps_independent_bindings(mode: str, adapter) -> None:
    template = blueprint()
    left = PipelineJob.from_pipeline(
        template, sources={"slot": src("left")}, database=InMemoryArrowDatabase()
    )
    right = PipelineJob.from_pipeline(
        template, sources={"slot": src("right", 8)}, database=InMemoryArrowDatabase()
    )
    graph = adapter()
    for job in (left, right):
        graph.add_edge(job.slot, job.output)
    result = (
        SyncPipelineOrchestrator().run(graph)
        if mode == "sync"
        else asyncio.run(AsyncPipelineOrchestrator().run_async(graph))
    )
    assert len(result.node_outputs) == 4
    for job, expected in ((left, [6, 8]), (right, [16, 18])):
        table = result.node_outputs[job.output].as_table(columns={"sort_by_tags": True})
        assert table["doubled"].to_pylist() == expected


@pytest.fixture(params=["table", "rows"])
def executed_slot_output(request: pytest.FixtureRequest) -> StreamProtocol:
    source = src("root")
    stream = source if request.param == "table" else raw(source)
    with new_job() as owner:
        double.pod(SourceNode.from_stream(stream, name="root"), label="before")
    owner.bind(sources={"root": stream})
    output = owner.root.execute()
    assert isinstance(output, ArrowTableStream) == (request.param == "table")
    return output


@pytest.mark.parametrize("receiver", [Pipeline, PipelineJob])
def test_executed_foreign_slot_refused_at_capture(
    receiver, executed_slot_output: StreamProtocol
) -> None:
    with receiver("receiver") as graph:
        refused(
            graph,
            lambda: double.pod(executed_slot_output, label="after"),
            foreign("root", "job" if receiver is PipelineJob else "pipeline"),
        )


@pytest.mark.parametrize("entry", ["from_pipeline", "bind", "setter"])
def test_executed_foreign_slot_refused_at_binding(
    entry: str, executed_slot_output: StreamProtocol
) -> None:
    template = blueprint()
    initial = src("initial", 10)
    job = PipelineJob.from_pipeline(template, sources={"slot": initial})
    bind = {
        "from_pipeline": lambda: PipelineJob.from_pipeline(
            template, sources={"slot": executed_slot_output}
        ),
        "bind": lambda: job.bind(sources={"slot": executed_slot_output}),
        "setter": lambda: setattr(job.slot, "bound_source", executed_slot_output),
    }[entry]
    refused(
        job,
        bind,
        "Binding source slot 'slot' to a source that depends on source slot "
        "'root' is not supported yet (ITL-1559). Pass the underlying source, "
        "or use a non-slot node's as_source() to read stored results.",
        SourceSpecMismatchError,
    )
    assert job.slot.bound_source is initial


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_detached_binding_descriptor_can_be_rewired(mode: str) -> None:
    with Pipeline("template") as graph:
        double.pod(SourceNode.from_stream(src("example"), name="left"), label="first")
        double.pod(SourceNode.from_stream(src("other"), name="right"), label="second")
    descriptor = OperatorJobNode(SelectDataColumns(["x"]), (src("external"),))
    descriptor.run()
    job = PipelineJob.from_pipeline(
        graph,
        sources={"left": descriptor, "right": src("right", 8)},
        database=InMemoryArrowDatabase(),
    )
    run(job, mode)
    replacement = src("replacement", 15)
    job.bind(sources={"left": replacement})
    run(job, mode)
    assert job.left.bound_source is replacement

    descriptor.upstreams = (job.right,)
    assert descriptor.upstreams[0] is job.right
    descriptor.run()
    assert descriptor.as_table(columns={"sort_by_tags": True})["x"].to_pylist() == [
        8,
        9,
    ]
    run(job, mode)
    assert job.first.as_table(columns={"sort_by_tags": True})[
        "doubled"
    ].to_pylist() == [30, 32]


@pytest.mark.parametrize("receiver", [Pipeline, PipelineJob])
def test_public_dag_refuses_internal_key_strings(receiver) -> None:
    with receiver("receiver") as graph:
        double.pod(src("root"), label="after")
    dag = graph.dag
    key = graph.after.node_hash().to_string()
    assert key not in dag
    assert key not in dag.nodes()
    assert key not in graph.nodes
    assert (graph.root, key) not in dag.edges()
    for query in (
        dag.node_attrs,
        dag.predecessors,
        dag.successors,
        dag.ancestors,
        dag.in_degree,
    ):
        with pytest.raises(KeyError, match="Pass a DAG vertex object"):
            _ = query(key)
    assert graph.root in dag.predecessors(graph.after)
