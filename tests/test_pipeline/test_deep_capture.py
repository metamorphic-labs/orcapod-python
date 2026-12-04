"""Capture a deep DAG with the normal interpreter recursion limit."""

from __future__ import annotations

from typing import cast

import pyarrow as pa
import pytest

from orcapod import Pipeline, PipelineJob
from orcapod.core.operators import Join
from orcapod.core.streams import ArrowTableStream
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import UnboundSourceError
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.sources import ArrowTableSource


@pytest.mark.parametrize("kind", ["pipeline", "job", "job_with_database"])
@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.full_only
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
        with pytest.raises(UnboundSourceError, match="depth_source"):
            _ = previous.content_hash()


@pytest.mark.full_only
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
    # The structure matches a capture of the same non-tied graph on main.
    assert last.pipeline_hash().to_hex() == (
        "8cb18fa56dbef6a92ca31c782b51b9b796fc4f0c5216db17c010aa612874816a"
    )
    with pytest.raises(UnboundSourceError, match="ArrowTableStream"):
        _ = last.content_hash()


def test_short_chain_preserves_identity_and_runs() -> None:
    """A compact graph runs through its captured entry point with the same identity."""
    source = ArrowTableSource(
        pa.table({"k": [1, 2], "v": [3, 4]}),
        tag_columns=["k"],
        source_id="short_chain_source",
    )
    job = PipelineJob("short_chain", database=InMemoryArrowDatabase())
    with job:
        stream: StreamProtocol = source
        for index in range(12):
            stream = stream.select_tag_columns(["k"], label=f"s{index}")

    last = job.nodes["s11"]
    assert last.pipeline_hash() == stream.pipeline_hash()
    job.run()
    assert last.as_table().select(["k", "v"]).to_pylist() == [
        {"k": 1, "v": 3},
        {"k": 2, "v": 4},
    ]
