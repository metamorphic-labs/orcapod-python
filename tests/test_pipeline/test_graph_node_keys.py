"""Graph addresses follow declared slot names throughout a job's lifetime."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from orcapod import Pipeline, PipelineJob, SourceNode, function_pod
from orcapod.core.operators import Join, MergeJoin, SelectDataColumns
from orcapod.databases import InMemoryArrowDatabase
from orcapod.sources import DictSource


@function_pod(output_keys="doubled")
def double(x: int) -> int:
    return x * 2


def source(name: str, data_key: str, value: int) -> DictSource:
    return DictSource(
        [
            {"id": 1, "session": 2, data_key: value, f"{data_key}_other": 10},
            {"id": 2, "session": 2, data_key: value + 1, f"{data_key}_other": 11},
        ],
        source_id=name,
        tag_columns=["id", "session"],
        tag_only_columns=True,
    )


def address(node) -> str:
    return node.node_hash().to_string()


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_unbound_graph_keys_survive_bind_rebind_and_reload(
    mode: str, tmp_path: Path
) -> None:
    left = source("left_data", "x", 3)
    right = source("right_data", "y", 8)
    blueprint = Pipeline("addresses")
    with blueprint:
        slot_left = SourceNode.from_stream(left, name="left")
        slot_right = SourceNode.from_stream(right, name="right")
        joined = Join()(slot_left, slot_right, label="joined")
        double.pod(joined, label="result")

    db = InMemoryArrowDatabase()
    job = PipelineJob.from_pipeline(blueprint, database=db)
    keys = set(job._hash_graph.nodes)
    assert (
        keys
        == set(job._hash_graph.nodes)
        == {address(node) for node in job.nodes.values()}
    )
    assert {job.left.label, job.right.label} == set(job.unbound_sources)
    assert not job.is_runnable("result")
    assert job._hash_graph[address(job.left)][address(job.joined)]["positions"] == (0,)
    assert job._hash_graph[address(job.right)][address(job.joined)]["positions"] == (1,)
    result_input = address(job.result.upstreams[0])
    assert job._hash_graph[result_input][address(job.result)]["positions"] == (0,)

    job.bind(sources={"right": right, "left": left})
    assert set(job._hash_graph.nodes) == keys
    assert job.is_runnable("result")
    left = source("replacement", "x", 5)
    job.bind(sources={"left": left, "right": right})
    job.compile()
    assert set(job._hash_graph.nodes) == keys
    summary = job.run() if mode == "sync" else asyncio.run(job.run_async())
    assert summary.nodes["result"].rows == 2

    path = tmp_path / "run.json"
    job.save(path)
    saved = json.loads(path.read_text())["pipeline"]
    # Main writes the declaration hashes for the unbound blueprint.
    assert set(saved["nodes"]) == {
        address(node) for node in job.pipeline.nodes.values()
    }
    loaded = PipelineJob.load(path, database=db)
    assert set(loaded._hash_graph.nodes) == keys
    loaded.bind(sources={"left": left, "right": right})
    loaded.run(load_only=True)
    assert loaded.result.as_table().equals(job.result.as_table())


def test_diamond_and_repeated_input_positions() -> None:
    left = source("left", "x", 3)
    blueprint = Pipeline("edges")
    with blueprint:
        slot = SourceNode.from_stream(left, name="left")
        first = SelectDataColumns(["x"])(slot, label="first")
        second = SelectDataColumns(["x_other"])(slot, label="second")
        Join()(first, second, label="diamond")
        MergeJoin()(first, first, label="repeat")
    job = PipelineJob.from_pipeline(blueprint)
    assert set(job._hash_graph.successors(address(job.left))) == {
        address(job.first),
        address(job.second),
    }
    assert set(job._hash_graph.predecessors(address(job.diamond))) == {
        address(job.first),
        address(job.second),
    }
    assert job._hash_graph[address(job.first)][address(job.repeat)]["positions"] == (
        0,
        1,
    )
    assert not job.is_runnable("repeat")


def automatic_job(order: int) -> PipelineJob:
    sources = [source("a", "x", 3), source("b", "x", 8)]
    with PipelineJob("automatic", database=InMemoryArrowDatabase()) as job:
        for stream in sources[::order]:
            double.pod(stream)
    return job


def automatic_labels(job: PipelineJob) -> dict[str, str]:
    return {address(node): node.label for node in job.function_pods.values()}


def test_automatic_names_follow_node_hash_across_orders_processes_and_bindings() -> (
    None
):
    job = automatic_job(1)
    expected = automatic_labels(job)
    assert [expected[key] for key in sorted(expected)] == ["double_1", "double_2"]
    assert automatic_labels(automatic_job(-1)) == expected
    job.bind(sources={"a": source("b_new", "x", 20), "b": source("a_new", "x", 30)})
    assert automatic_labels(job) == expected

    script = """
import json
import sys
from test_graph_node_keys import automatic_job, automatic_labels

print(json.dumps(automatic_labels(automatic_job(int(sys.argv[1])))))
"""
    for order, seed in ((1, "3"), (-1, "91")):
        result = subprocess.check_output(
            [sys.executable, "-c", script, str(order)],
            cwd=Path(__file__).parent,
            env={**os.environ, "PYTHONHASHSEED": seed},
            text=True,
        )
        assert json.loads(result) == expected


@pytest.mark.parametrize("legacy_labels", [False, True], ids=["branch", "main"])
def test_load_preserves_saved_automatic_labels(
    tmp_path: Path, legacy_labels: bool
) -> None:
    job = automatic_job(1)
    job.run()
    path = tmp_path / "automatic.json"
    job.save(path)
    saved = json.loads(path.read_text())
    expected = automatic_labels(job)
    run_hashes = {
        node.label: node.content_hash().to_string()
        for node in job.function_pods.values()
    }
    assert {
        label: saved["run"]["node_job_content_hashes"][label] for label in run_hashes
    } == run_hashes

    if legacy_labels:
        # The same job on main (08c048a7) gave each pair the opposite labels.
        swaps = {
            first: second
            for base in ("double", "SelectDataColumns")
            for first, second in (
                (f"{base}_1", f"{base}_2"),
                (f"{base}_2", f"{base}_1"),
            )
        }
        for descriptor in saved["pipeline"]["nodes"].values():
            label = descriptor["label"]
            descriptor["label"] = swaps.get(label, label)
        for field in ("node_job_content_hashes", "expected_rows"):
            saved["run"][field] = {
                swaps.get(label, label): value
                for label, value in saved["run"][field].items()
            }
        path.write_text(json.dumps(saved))
        expected = {key: swaps[label] for key, label in expected.items()}

    loaded = PipelineJob.load(path, database=job.database)
    assert automatic_labels(loaded) == expected
    loaded.bind(sources=job.sources)
    assert loaded.run(load_only=True).ok
    assert automatic_labels(loaded) == expected
    for key, label in expected.items():
        assert (
            loaded.nodes[label]
            .as_table()
            .equals(job.nodes[automatic_labels(job)[key]].as_table())
        )


def test_automatic_suffixes_skip_explicit_labels() -> None:
    with PipelineJob() as job:
        double.pod(source("a", "x", 3))
        double.pod(source("b", "x", 8))
        double.pod(source("c", "x", 13), label="double_1")
    assert set(job.function_pods) == {"double_1", "double_2", "double_3"}
    assert job.double_1.upstreams[0].upstreams[0] is job.c


def test_smallest_explicit_label_keeps_its_node_key() -> None:
    left = source("left", "x", 3)
    job = PipelineJob(database=InMemoryArrowDatabase())
    with job:
        double.pod(left, label="r1")
    key = address(job.r1)
    with job:
        double.pod(left, label="r2")
        double.pod(left)
    assert job.nodes["r1"] is job.r1
    assert job._hash_graph.nodes[key]["label"] == "r1"
    assert set(job.function_pods) == {"r1"}


def test_legacy_graph_key_uses_a_disjoint_namespace() -> None:
    class CustomMerge(MergeJoin):
        pass

    left = source("left", "x", 3)
    job = PipelineJob(database=InMemoryArrowDatabase())
    with job:
        CustomMerge()(left, left, label="custom")
    (legacy,) = (
        key
        for key, attrs in job._hash_graph.nodes.items()
        if attrs["label"] == "custom"
    )
    assert legacy != f"legacy:{job.custom.content_hash().to_string()}"
    assert legacy.startswith("legacy:")
    assert address(job.left).startswith("node_hash_v1:")
    assert set(job._hash_graph.nodes) == {legacy, address(job.left)}
