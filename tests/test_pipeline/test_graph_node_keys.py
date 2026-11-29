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
    keys = set(job.nodes)
    assert (
        keys == set(job.graph.nodes) == {address(node) for node in job.nodes.values()}
    )
    assert {job.left.label, job.right.label} == set(job.unbound_sources)
    assert not job.is_runnable(address(job.result))
    assert job.graph[address(job.left)][address(job.joined)]["positions"] == (0,)
    assert job.graph[address(job.right)][address(job.joined)]["positions"] == (1,)
    result_input = address(job.result.upstreams[0])
    assert job.graph[result_input][address(job.result)]["positions"] == (0,)

    job.bind(sources={"right": right, "left": left})
    assert set(job.nodes) == keys
    assert job.is_runnable(address(job.result))
    left = source("replacement", "x", 5)
    job.bind(sources={"left": left, "right": right})
    job.compile()
    assert set(job.nodes) == keys
    summary = job.run() if mode == "sync" else asyncio.run(job.run_async())
    assert summary.nodes[address(job.result)].rows == 2

    path = tmp_path / "run.json"
    job.save(path)
    saved = json.loads(path.read_text())["pipeline"]
    assert keys.isdisjoint(saved["nodes"])
    loaded = PipelineJob.load(path, database=db)
    assert set(loaded.nodes) == keys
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
    assert set(job.graph.successors(address(job.left))) == {
        address(job.first),
        address(job.second),
    }
    assert set(job.graph.predecessors(address(job.diamond))) == {
        address(job.first),
        address(job.second),
    }
    assert job.graph[address(job.first)][address(job.repeat)]["positions"] == (0, 1)
    assert not job.is_runnable(address(job.repeat))


def test_automatic_names_follow_node_hash_in_two_processes() -> None:
    script = """
import json
import sys

from test_graph_node_keys import address, double, source
from orcapod import PipelineJob
from orcapod.databases import InMemoryArrowDatabase

sources = [source("a", "x", 3), source("b", "x", 8)]
job = PipelineJob(database=InMemoryArrowDatabase())
with job:
    for stream in sources[::int(sys.argv[1])]:
        double.pod(stream)
before = sorted((address(node), node.label) for node in job.function_pods.values())
assert before[0][1].endswith("_1")
assert before[1][1].endswith("_2")
job.bind(sources={"a": source("b_new", "x", 20), "b": source("a_new", "x", 30)})
assert sorted((address(node), node.label) for node in job.function_pods.values()) == before
print(json.dumps(before))
"""
    first, second = (
        subprocess.check_output(
            [sys.executable, "-c", script, str(order)],
            cwd=Path(__file__).parent,
            env={**os.environ, "PYTHONHASHSEED": seed},
            text=True,
        )
        for order, seed in ((1, "3"), (-1, "91"))
    )
    assert first == second


def test_latest_explicit_label_keeps_its_node_key() -> None:
    left = source("left", "x", 3)
    job = PipelineJob(database=InMemoryArrowDatabase())
    with job:
        double.pod(left, label="r1")
    key = address(job.r1)
    with job:
        double.pod(left, label="r2")
        double.pod(left)
    assert job.nodes[key] is job.r2
    assert job.graph.nodes[key]["label"] == "r2"
    assert set(job.function_pods) == {"r2"}


def test_legacy_graph_key_uses_a_disjoint_namespace() -> None:
    class CustomMerge(MergeJoin):
        pass

    left = source("left", "x", 3)
    job = PipelineJob(database=InMemoryArrowDatabase())
    with job:
        CustomMerge()(left, left, label="custom")
    (legacy,) = (key for key, node in job.nodes.items() if node is job.custom)
    assert legacy == f"legacy:{job.custom.content_hash().to_string()}"
    assert legacy.startswith("legacy:")
    assert address(job.left).startswith("node_hash_v1:")
    assert set(job.graph.nodes) == {legacy, address(job.left)}
