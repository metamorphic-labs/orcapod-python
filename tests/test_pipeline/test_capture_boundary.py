"""The capture decisions in the ITL-1559 step 3 specification."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from orcapod import Pipeline, PipelineJob, SourceNode, function_pod
from orcapod.core.nodes.source_node import SourceJobNode, slot_name_for
from orcapod.core.streams.arrow_table_stream import ArrowTableStream
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import InconsistentSourceError
from orcapod.sources import DictSource


@function_pod(output_keys="doubled")
def double(x: int) -> int:
    return 2 * x


@function_pod(output_keys="tripled")
def triple(x: int) -> int:
    return 3 * x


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


def snapshot(graph: Pipeline | PipelineJob) -> tuple:
    return (
        tuple(graph.graph.nodes),
        tuple(graph.graph.edges),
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
    return ArrowTableStream(table, tag_columns=["id"])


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


def test_r28_loaded_job_node_refused(tmp_path: Path) -> None:
    job = instance(src())
    job.run()
    path = tmp_path / "job.json"
    job.save(path)
    loaded = PipelineJob.load(path, database=job.database)
    with Pipeline("p") as graph:
        refused(graph, lambda: plus.pod(loaded.output), foreign())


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
