"""Capture a deep DAG with the normal interpreter recursion limit."""

from __future__ import annotations

from typing import cast

import pyarrow as pa
import pytest

from orcapod import Pipeline, PipelineJob
from orcapod.core.operators import Join
from orcapod.core.streams import ArrowTableStream
from orcapod.databases import InMemoryArrowDatabase
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.sources import ArrowTableSource


@pytest.mark.parametrize("kind", ["pipeline", "job", "job_with_database"])
@pytest.mark.parametrize("warm", [False, True])
def test_capture_and_hash_2000_node_unary_chain(kind: str, warm: bool) -> None:
    graph: Pipeline | PipelineJob
    if kind == "pipeline":
        graph = Pipeline("depth")
    else:
        database = InMemoryArrowDatabase() if kind == "job_with_database" else None
        graph = PipelineJob("depth", database=database)
    stream: StreamProtocol = ArrowTableSource(
        pa.table({"k": [1, 2], "l": [3, 4]}),
        tag_columns=["k", "l"],
        source_id="depth_source",
    )
    peer = ArrowTableSource(
        pa.table({"k": [1, 2], "l": [3, 4]}),
        tag_columns=["k", "l"],
        source_id="depth_peer",
    )
    join = Join()
    with graph:
        for i in range(2000):
            stream = stream.select_tag_columns(["k", "l"], label=f"s{i}")
            if warm:
                _ = stream.pipeline_hash()
        assert {id(s) for s in join.order_input_streams(stream, peer)} == {
            id(stream),
            id(peer),
        }
        joined = join(stream, peer, label="joined")

    assert len(graph.nodes) == 2003
    previous = cast(StreamProtocol, graph.nodes["s1998"])
    assert previous.pipeline_hash().to_hex() == (
        "467403fa55f2abc2bb2ca628b0b698cd031574628f4709fd1fa6fe9a0489aed8"
    )
    last = cast(StreamProtocol, graph.nodes["s1999"])
    assert last.pipeline_hash() == stream.pipeline_hash()
    compiled_join = cast(StreamProtocol, graph.nodes["joined"])
    assert compiled_join.pipeline_hash() == joined.pipeline_hash()
    assert [
        s.pipeline_hash() for s in join.order_input_streams(*compiled_join.upstreams)
    ] == sorted((last.pipeline_hash(), peer.pipeline_hash()), key=lambda h: h.to_hex())
    if kind == "job":
        assert last.content_hash() == stream.content_hash()
    elif kind == "pipeline":
        assert previous.content_hash().to_hex() == (
            "ccabed19cd60c87e205224340c17630a8f1ee4e522de0604b262a0b175068b07"
        )


def test_capture_and_hash_deep_diamond_ladder() -> None:
    graph = Pipeline("depth")
    stream: StreamProtocol = ArrowTableStream(
        pa.table({"k": [1, 2], "l": [3, 4]}),
        tag_columns=["k", "l"],
        data_tags=["k", "l"],
    )
    with graph:
        for i in range(400):
            left = stream.select_tag_columns(["k", "l"], label=f"left{i}")
            right = stream.drop_data_columns([], label=f"right{i}")
            stream = Join()(left, right, label=f"join{i}")

    assert len(graph.nodes) == 1201
    last = cast(StreamProtocol, graph.nodes["join399"])
    # Both digests match a capture of the same non-tied graph on main.
    assert last.pipeline_hash().to_hex() == (
        "8cb18fa56dbef6a92ca31c782b51b9b796fc4f0c5216db17c010aa612874816a"
    )
    assert last.content_hash().to_hex() == (
        "d0572338944aaa9497a27cf7657523567a576615da7d06f921e4ad14c227dd8b"
    )
