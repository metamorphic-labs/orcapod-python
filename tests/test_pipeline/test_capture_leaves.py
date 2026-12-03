"""A pipeline keeps the origins of its declared slots while they live (ITL-1848).

Declarations of one slot name and schema from several streams share a capture key, and
each declared origin is kept so the refusal of one object captured both through a slot
and directly does not depend on declaration order. An origin that dies is dropped: the
records stay bounded by the live origins.
"""

from __future__ import annotations

import gc

import pytest

from orcapod import Pipeline, PipelineJob, SourceNode, function_pod
from orcapod.core.identity_chains import graph_hash
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import InconsistentSourceError
from orcapod.sources import DictSource


@function_pod(output_keys="doubled")
def double(x: int) -> int:
    return 2 * x


def _source(name: str, base: int) -> DictSource:
    return DictSource(
        [
            {"id": 1, "part": "p", "x": base, "x_note": "n"},
            {"id": 2, "part": "q", "x": base + 1, "x_note": "m"},
        ],
        source_id=name,
        tag_columns=["id", "part"],
        tag_only_columns=True,
    )


def _graph(receiver: str) -> Pipeline | PipelineJob:
    if receiver == "job":
        return PipelineJob(
            "leaves", database=InMemoryArrowDatabase(), auto_compile=False
        )
    return Pipeline("leaves", auto_compile=False)


@pytest.mark.parametrize("receiver", ["pipeline", "job"])
def test_dead_declared_origins_are_dropped(receiver: str) -> None:
    """Delta review 4 on PR 695: 128 temporary declarations left 128 dead records.

    The origins stay alive through recording, so every one is recorded; they die
    afterwards, with no further capture, so the weak-reference callback alone drops
    their records (CodeRabbit on PR 695).
    """
    graph = _graph(receiver)
    key = graph_hash(SourceNode.from_stream(_source("probe", 0), name="alias"))
    origins = [_source(f"origin_{number}", number) for number in range(128)]
    with graph:
        for origin in origins:
            slot = SourceNode.from_stream(origin, name="alias")
            assert graph_hash(slot) == key
            double.pod(slot, label="same")
    records = graph._capture_leaves  # pyright: ignore[reportPrivateUsage]  # the records under test
    # Every live origin is recorded under the one capture key.
    assert len(records[key.to_string()]) == len(origins)
    origins.clear()
    gc.collect()
    # No origin is alive: one record of the slot is kept, for the structural checks.
    assert len(records[key.to_string()]) == 1


@pytest.mark.parametrize("receiver", ["pipeline", "job"])
def test_a_live_origin_is_still_refused_after_dead_ones_are_dropped(
    receiver: str,
) -> None:
    graph = _graph(receiver)
    kept = _source("a", 3)
    with graph:
        for number in range(8):
            double.pod(
                SourceNode.from_stream(
                    _source(f"origin_{number}", number), name="alias"
                ),
                label="same",
            )
        double.pod(SourceNode.from_stream(kept, name="alias"), label="same")
    gc.collect()
    key = graph_hash(SourceNode.from_stream(kept, name="alias")).to_string()
    leaves = graph._capture_leaves[key]  # pyright: ignore[reportPrivateUsage]  # the records under test
    # Records of live origins only: the kept source's among them, no dead one.
    origins = [leaf.leaf() if leaf.leaf is not None else None for leaf in leaves]
    assert None not in origins
    assert any(origin is kept for origin in origins)
    assert len(leaves) == 1
    with pytest.raises(InconsistentSourceError, match="would be read by slots"):
        with graph:
            double.pod(kept, label="direct")
