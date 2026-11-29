"""Operators receive every declared operand from a shared execution vertex."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pytest

from orcapod import Pipeline, PipelineJob, SourceNode, function_pod
from orcapod.contexts import get_default_context
from orcapod.core.row_ids import entry_id
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import InconsistentSourceError
from orcapod.operators import Join, MergeJoin, SemiJoin
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.sources import ArrowTableSource


@function_pod(output_keys="result")
def double_join_value(value: int) -> int:
    """Double the shared tag."""
    return 2 * value


@function_pod(output_keys="other")
def other_join_value(value: int) -> int:
    """Produce a disjoint data column for a downstream join."""
    return 3 * value


def source(name: str) -> ArrowTableSource:
    """Build a source that can occupy more than one Join position."""
    return ArrowTableSource(
        pa.table({"value": [1, 2], "key": ["a", "b"]}),
        tag_columns=["value", "key"],
        tag_only_columns=["key"],
        source_id=name,
        infer_nullable=True,
    )


@pytest.fixture(params=["sync", "async"])
def runner(
    request: pytest.FixtureRequest,
) -> SyncPipelineOrchestrator | AsyncPipelineOrchestrator:
    """Exercise both execution paths with a small async fan-out buffer."""
    if request.param == "async":
        return AsyncPipelineOrchestrator(buffer_size=1)
    return SyncPipelineOrchestrator()


@pytest.mark.parametrize(
    ("operator", "arity", "tag_count"),
    [(Join, 2, 4), (Join, 3, 6), (MergeJoin, 2, 4), (SemiJoin, 2, 2)],
)
def test_repeating_one_slot_matches_repeated_source(
    runner: SyncPipelineOrchestrator | AsyncPipelineOrchestrator,
    operator: type[Join | MergeJoin | SemiJoin],
    arity: int,
    tag_count: int,
) -> None:
    """Compare rows and entry IDs against a job recorded with one source object."""
    a = source("a")
    names = [f"slot_{i}" for i in range(arity)]
    with Pipeline("shared") as pipeline:
        slots = tuple(SourceNode.from_stream(a, name=name) for name in names)
        _ = double_join_value.pod(operator()(*slots, label="joined"), label="out")
    with pytest.raises(InconsistentSourceError, match="One source object on two slots"):
        _ = PipelineJob.from_pipeline(
            pipeline,
            database=InMemoryArrowDatabase(),
            sources=dict.fromkeys(names, a),
        )
    with Pipeline("shared") as one_slot:
        slot = SourceNode.from_stream(a, name="a")
        _ = double_join_value.pod(
            operator()(*[slot] * arity, label="joined"), label="out"
        )
    shared = PipelineJob.from_pipeline(
        one_slot, database=InMemoryArrowDatabase(), sources={"a": a}
    )
    repeated = PipelineJob("shared", database=InMemoryArrowDatabase())
    with repeated:
        _ = double_join_value.pod(operator()(*[a] * arity, label="joined"), label="out")

    _ = shared.run(orchestrator=runner)
    _ = repeated.run(orchestrator=runner)

    columns = {"system_tags": True}
    shared_node = shared.nodes["joined"]
    repeated_node = repeated.nodes["joined"]
    shared_rows = shared_node.as_table(columns=columns).sort_by("value")
    repeated_rows = repeated_node.as_table(columns=columns).sort_by("value")
    assert shared_rows.equals(repeated_rows)
    assert (
        sum(name.startswith("_tag_") for name in shared_rows.column_names) == tag_count
    )
    assert (
        shared.nodes["out"].node_identity_path
        == repeated.nodes["out"].node_identity_path
    )
    hasher = get_default_context().arrow_hasher
    entry_ids = [
        sorted(entry_id(hasher, tag, data).to_hex() for tag, data in node.iter_data())
        for node in (shared_node, repeated_node)
    ]
    assert entry_ids[0] == entry_ids[1]
    assert shared_node.node_identity_path == repeated_node.node_identity_path


@pytest.mark.parametrize("jobs", ["one", "shared_first", "distinct_first"])
def test_repeat_and_distinct_sources_share_storage(
    runner: SyncPipelineOrchestrator | AsyncPipelineOrchestrator, jobs: str
) -> None:
    """Write both variants to the same function table in either execution order."""
    a, b = source("a"), source("b")
    db = InMemoryArrowDatabase()

    def make_job(variants: tuple[bool, ...]) -> PipelineJob:
        sources: dict[str, StreamProtocol] = {"a": a}
        with Pipeline("shared") as pipeline:
            left = SourceNode.from_stream(a, name="a")
            for shared in variants:
                if shared:
                    name, right = "a2", left
                else:
                    name, right = "b", SourceNode.from_stream(b, name="b")
                    sources[name] = b
                _ = double_join_value.pod(Join()(left, right), label=name + "_out")
        return PipelineJob.from_pipeline(pipeline, database=db, sources=sources)

    variants = {
        "one": ((True, False),),
        "shared_first": ((True,), (False,)),
        "distinct_first": ((False,), (True,)),
    }
    paths = set()
    for variant in variants[jobs]:
        job = make_job(variant)
        _ = job.run(orchestrator=runner)
        for shared in variant:
            node = job.nodes["a2_out" if shared else "b_out"]
            paths.add(node.node_identity_path)
            assert sorted(node.as_source().as_table()["result"].to_pylist()) == [2, 4]
    assert len(paths) == 1


def test_two_slot_join_save_and_load_only(
    runner: SyncPipelineOrchestrator | AsyncPipelineOrchestrator, tmp_path: Path
) -> None:
    """Keep both saved inputs when rebuilding the blueprint and the job."""
    a, b = source("a"), source("b")
    sources: dict[str, StreamProtocol] = {"a": a, "a2": b}
    with Pipeline("shared") as pipeline:
        left = SourceNode.from_stream(a, name="a")
        right = SourceNode.from_stream(b, name="a2")
        _ = double_join_value.pod(Join()(left, right, label="joined"), label="out")
    db = InMemoryArrowDatabase()
    job = PipelineJob.from_pipeline(pipeline, database=db, sources=sources)
    _ = job.run(orchestrator=runner)
    path = tmp_path / "job.json"
    job.save(path)

    loaded = PipelineJob.load(path, database=db)
    with pytest.raises(InconsistentSourceError, match="One source object on two slots"):
        loaded.bind(sources={"a": a, "a2": a})
    loaded.bind(sources=sources)
    summary = loaded.run(orchestrator=runner, load_only=True)
    assert summary.nodes["out"].reused == 2
    for label in ("joined", "out"):
        assert loaded.nodes[label].pipeline_hash() == job.nodes[label].pipeline_hash()
        columns = {"system_tags": True}
        assert (
            loaded.nodes[label]
            .as_table(columns=columns)
            .sort_by("value")
            .equals(job.nodes[label].as_table(columns=columns).sort_by("value"))
        )


def test_join_downstream_of_function_pods_on_distinct_slots(
    runner: SyncPipelineOrchestrator | AsyncPipelineOrchestrator,
) -> None:
    """Distinct bindings feed both branches through functions."""
    a, b = source("a"), source("b")
    with Pipeline("shared") as pipeline:
        left = SourceNode.from_stream(a, name="a")
        right = SourceNode.from_stream(b, name="a2")
        _ = Join()(
            double_join_value.pod(left), other_join_value.pod(right), label="joined"
        )
    job = PipelineJob.from_pipeline(
        pipeline, database=InMemoryArrowDatabase(), sources={"a": a, "a2": b}
    )
    _ = job.run(orchestrator=runner)
    rows = job.nodes["joined"].as_table(columns={"system_tags": True}).sort_by("value")
    assert sum(name.startswith("_tag_") for name in rows.column_names) == 4
    assert rows["result"].to_pylist() == [2, 4]
    assert rows["other"].to_pylist() == [3, 6]
