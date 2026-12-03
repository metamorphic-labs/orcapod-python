"""A ``Join`` declares its argument symmetry once, in ``argument_symmetry`` (ITL-1854).

Every identity (pipeline hash, content hash, the capture key of a job, the stored path
of a node) reads that one declaration. A ``Join`` subclass that declares its inputs
ordered (a ``tuple``) therefore gives ``op(a, b)`` and ``op(b, a)`` two identities and
two nodes; before ITL-1854, ``Join`` answered a second, class-fixed declaration and the
capture kept only the first of the two branches. The built-in operators keep their
symmetry and their hashes, pinned below.
"""

from __future__ import annotations

import asyncio
from collections.abc import Collection
from typing import Any

import pytest
from typing_extensions import override

from orcapod import PipelineJob
from orcapod.databases import InMemoryArrowDatabase
from orcapod.operators import Join, MergeJoin, Rejoin, SemiJoin
from orcapod.protocols.core_protocols import ArgumentGroup, StreamProtocol
from orcapod.sources import DictSource
from orcapod.types import ColumnConfig, Schema
from orcapod.types.argument_groups import SymmetricGroup


def _source(name: str, first: str, second: str, shift: int) -> DictSource:
    """Two tag columns and two data columns."""
    rows = [
        {"region": "north", "item": 1, first: 5 + shift, second: 7},
        {"region": "south", "item": 2, first: 11 + shift, second: 13},
    ]
    return DictSource(
        rows, tag_columns=["region", "item"], tag_only_columns=True, source_id=name
    )


class FirstInputJoin(Join):
    """A ``Join`` subclass whose inputs have roles: it keeps the first input's rows."""

    @override
    def argument_symmetry(self, streams: Collection[StreamProtocol]) -> ArgumentGroup:
        return tuple(streams)

    @override
    def validate_inputs(self, *streams: StreamProtocol) -> None:
        SemiJoin().validate_inputs(*streams)

    @override
    def output_schema(
        self,
        *streams: StreamProtocol,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        return SemiJoin().output_schema(*streams, columns=columns, all_info=all_info)

    @override
    def static_process(self, *streams: StreamProtocol) -> StreamProtocol:
        return SemiJoin().static_process(*streams)


def test_an_ordered_join_subclass_has_one_identity_per_order() -> None:
    a, b = _source("a", "x", "y", 0), _source("b", "u", "v", 100)
    ab, ba = FirstInputJoin()(a, b), FirstInputJoin()(b, a)
    assert ab.keys()[1] == ("x", "y")
    assert ba.keys()[1] == ("u", "v")
    assert ab.pipeline_hash() != ba.pipeline_hash()
    assert ab.content_hash() != ba.content_hash()


@pytest.mark.parametrize("run_async", [False, True], ids=["sync", "async"])
def test_an_ordered_join_subclass_keeps_both_branches_in_a_job(
    run_async: bool,
) -> None:
    a, b = _source("a", "x", "y", 0), _source("b", "u", "v", 100)
    operator = FirstInputJoin()
    job = PipelineJob(name="ordered_join", database=InMemoryArrowDatabase())
    with job:
        _ = operator(a, b, label="ab")
        _ = operator(b, a, label="ba")
    if run_async:
        _ = asyncio.run(job.run_async())
    else:
        _ = job.run()

    assert sorted(job.nodes) == ["a", "ab", "b", "ba"]
    ab, ba = job.nodes["ab"], job.nodes["ba"]
    assert ab.pipeline_hash() != ba.pipeline_hash()
    assert ab.content_hash() != ba.content_hash()
    assert ab.node_identity_path != ba.node_identity_path
    first = ab.as_table().sort_by("item")
    second = ba.as_table().sort_by("item")
    assert first.select(["region", "item", "x", "y"]).to_pylist() == [
        {"region": "north", "item": 1, "x": 5, "y": 7},
        {"region": "south", "item": 2, "x": 11, "y": 13},
    ]
    assert second.select(["region", "item", "u", "v"]).to_pylist() == [
        {"region": "north", "item": 1, "u": 105, "v": 7},
        {"region": "south", "item": 2, "u": 111, "v": 13},
    ]


def test_join_declares_every_occurrence_without_hashing_the_inputs() -> None:
    """A repeated input is kept, and the declaration reads no stream hash."""
    hashed: list[str] = []

    class Watched(DictSource):
        @override
        def __hash__(self) -> int:
            hashed.append(self.source_id)
            return id(self)

    a = Watched(
        [{"k": 1, "x": 1}], tag_columns=["k"], tag_only_columns=True, source_id="a"
    )
    b = Watched(
        [{"k": 1, "y": 1}], tag_columns=["k"], tag_only_columns=True, source_id="b"
    )
    symmetry = Join().argument_symmetry((a, b, a))
    assert isinstance(symmetry, SymmetricGroup)
    assert [id(member) for member in symmetry.members] == [id(a), id(b), id(a)]
    assert hashed == []


# The values main computed before ITL-1854: the fix moves no built-in hash.
_PINNED = {
    "Join": (
        "semantic_v1:a39fca094af0ab19137a63bc97731ce2e6e6cf43fe7b724cefbbb37dcd2e7fba",
        "content_hash_v1:d82655f5cbd2fc9a1e9ab7291e10d5e6d9ba666f368c38d8fe24e8f8fb3c24a3",
    ),
    "Rejoin": (
        "semantic_v1:8394a3f839b83cc529efd8899e5680dd4e7179afcdcc373bf7fe1af7b02e92cb",
        "content_hash_v1:55cee396f41df3e76167668b39b703ac34b779dd035c1e5b7ae93bf7a4522a85",
    ),
    "SemiJoin": (
        "semantic_v1:04d1c4d95a268eca06217226e6096c83366b96a81a52d9f41dd6b00fd3102915",
        "content_hash_v1:0f1366acb65aef837f21913da4e469fff18bb79ff6900e5b16c33aaefaacd090",
    ),
    "SemiJoin reversed": (
        "semantic_v1:32baf9ce7adae65ea6b2210cdabbd925527bcd61370a21c46dcb6ab8b6c983eb",
        "content_hash_v1:bf30a29c4af48d1a0cb2dc47daa7e9c3e476ebf74c2dc9d978bbb76ce177defc",
    ),
    "MergeJoin": (
        "semantic_v1:8e7677a4b61ea2c86dbbcdb84fb901e4d6f788c788bcbe7cb55afdf235d0cc0c",
        "content_hash_v1:d525bcc5971b277d602e90c0104c08e42d300270c830ccd85403570f29d0bd88",
    ),
    "MergeJoin reversed": (
        "semantic_v1:0890716f3bfa7d9f7a3c4cdf27faa68b9503474df7f5c2e79a601ac2f930ea13",
        "content_hash_v1:08906fc856f001a0512e16bede50855932814f5c89bfbea86ad0967440b9efe3",
    ),
}


def _hashes(stream: StreamProtocol) -> tuple[str, str]:
    return stream.pipeline_hash().to_string(), stream.content_hash().to_string()


@pytest.mark.parametrize("operator", [Join, Rejoin], ids=["Join", "Rejoin"])
def test_commutative_built_ins_keep_their_symmetry_and_hash(operator: type) -> None:
    if operator is Join:
        first, second = _source("a", "x", "y", 0), _source("b", "u", "v", 100)
    else:
        base = _source("a", "x", "y", 0)
        first = base.select_data_columns(["x"])
        second = base.select_data_columns(["y"])
    symmetry = operator().argument_symmetry((first, second))
    assert isinstance(symmetry, SymmetricGroup)
    pinned = _PINNED[operator.__name__]
    assert _hashes(operator()(first, second)) == pinned
    assert _hashes(operator()(second, first)) == pinned


@pytest.mark.parametrize(
    ("operator", "second_columns"),
    [(SemiJoin, ("u", "v")), (MergeJoin, ("x", "v"))],
    ids=["SemiJoin", "MergeJoin"],
)
def test_ordered_built_ins_keep_their_symmetry_and_hash(
    operator: type, second_columns: tuple[str, str]
) -> None:
    name = "b" if operator is SemiJoin else "m"
    first = _source("a", "x", "y", 0)
    second = _source(name, *second_columns, 100)
    symmetry = operator().argument_symmetry((first, second))
    assert isinstance(symmetry, tuple)
    assert [id(member) for member in symmetry] == [id(first), id(second)]
    assert _hashes(operator()(first, second)) == _PINNED[operator.__name__]
    assert (
        _hashes(operator()(second, first)) == _PINNED[f"{operator.__name__} reversed"]
    )
