"""Structure, source and name chains across streams and jobs."""

from __future__ import annotations

import asyncio
from collections import Counter
from itertools import permutations
from pathlib import Path
from random import Random
from typing import TYPE_CHECKING, cast

import pytest
from typing_extensions import override

from orcapod import FunctionPod, Pipeline, PipelineJob, SourceNode, function_pod
from orcapod.core.identity_chains import (
    CONTENT_HASH_LABEL,
    NAME_CHAIN_HASH_LABEL,
    NODE_HASH_LABEL,
    SOURCE_CHAIN_HASH_LABEL,
)
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import SourceSpecMismatchError, UnboundSourceError
from orcapod.hashing.semantic_hashing.semantic_hasher import SemanticAwarePythonHasher
from orcapod.operators import Index, Join, MergeJoin, Rejoin
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.sources import DictSource, SourceProxy
from orcapod.types import ContentHash
from orcapod.types.argument_groups import SymmetricGroup

if TYPE_CHECKING:
    from collections.abc import Callable

    from orcapod.protocols.core_protocols import ArgumentGroup
    from orcapod.protocols.hashing_protocols import (
        IdentityChainProtocol,
        IdentityChains,
        IdentityWalkProtocol,
    )


@function_pod(output_keys="total")
def add(x: int, y: int) -> int:
    """Add two data columns."""
    return x + y


@function_pod(output_keys="doubled")
def double(total: int) -> int:
    """Double the previous step's output."""
    return 2 * total


def _source(
    name: str, reverse: bool, *, shift: int = 0, right: bool = False
) -> DictSource:
    """Build a two-tag, two-data source in either column order."""
    x, y = ("u", "v") if right else ("x", "y")
    rows = [
        {"region": "north", "item": 1, x: 5 + shift, y: 7},
        {"region": "south", "item": 2, x: 11 + shift, y: 13},
    ]
    tags = ["region", "item"]
    if reverse:
        rows = [dict(reversed(tuple(row.items()))) for row in rows]
        tags.reverse()
    return DictSource(rows, tag_columns=tags, tag_only_columns=True, source_id=name)


def _chain(label: str, entry: object, *children: ContentHash) -> ContentHash:
    """Compute the specified node preimage independently of the identity walk."""
    return SemanticAwarePythonHasher(hasher_id=label).hash_object(
        (entry, list(children))
    )


def _source_leaf(identity: ContentHash) -> ContentHash:
    """Compute a leaf's source chain from its legacy source identity."""
    return _chain(SOURCE_CHAIN_HASH_LABEL, ("source", identity))


def _hashes(element: IdentityChainProtocol) -> tuple[object, object]:
    """Read content and graph identity for an element."""
    return element.content_hash(), element.node_hash()


def _run(job: PipelineJob, run_async: bool) -> None:
    """Execute the job on the requested path."""
    if run_async:
        asyncio.run(job.run_async())
    else:
        job.run()


@pytest.mark.parametrize("run_async", [False, True])
def test_rebinding_refreshes_content_hashes_downstream(run_async: bool) -> None:
    """The slot and both downstream steps track A, then B, then A again."""
    a = _source("a", False)
    b = _source("b", False, shift=100)
    slot = SourceNode.from_stream(a, name="input")
    pipeline = Pipeline(name="rebind_content")
    with pipeline:
        double.pod(add.pod(slot, label="sum"), label="doubled")
    job = PipelineJob.from_pipeline(pipeline, database=InMemoryArrowDatabase())
    steps = tuple(job.nodes[label] for label in ("input", "sum", "doubled"))
    fixed = [(step.pipeline_hash(), step.node_hash()) for step in steps]
    with pytest.raises(UnboundSourceError, match="unbound.*input"):
        steps[-1].content_hash()

    def bind_and_hash(source: DictSource) -> list[ContentHash]:
        job.bind(sources={"input": source})
        _run(job, run_async)
        hasher = SemanticAwarePythonHasher(hasher_id=CONTENT_HASH_LABEL)
        live = [step.content_hash() for step in steps]
        assert live == [
            hasher.hash_object((step.pipeline_hash(), step.source_chain()))
            for step in steps
        ]
        assert [(step.pipeline_hash(), step.node_hash()) for step in steps] == fixed
        return live

    first = bind_and_hash(a)
    second = bind_and_hash(b)
    assert all(old != new for old, new in zip(first, second, strict=True))
    assert bind_and_hash(a) == first


def _equal_content_jobs(
    database: InMemoryArrowDatabase,
) -> tuple[PipelineJob, PipelineJob]:
    """Two jobs over one source under two slot names: one content hash, two node hashes."""
    source = _source("reading", False)

    def build(slot_name: str) -> PipelineJob:
        pipeline = Pipeline(name="shared_content")
        with pipeline:
            add.pod(SourceNode.from_stream(source, name=slot_name), label="sum")
        return PipelineJob.from_pipeline(
            pipeline, database=database, sources={slot_name: source}
        )

    return build("left"), build("right")


@pytest.mark.parametrize("run_async", [False, True])
def test_equal_content_nodes_share_a_table_but_not_their_rows(run_async: bool) -> None:
    """Distinct graphs with equal bound hashes share one table, not each other's rows.

    Each row stores the node hash of the node that wrote it (ITL-2237), and a
    stored view keeps the rows of its own node hash: before it runs, the second
    job sees none of the first job's rows.
    """
    database = InMemoryArrowDatabase()
    first, second = _equal_content_jobs(database)
    writer, reader = first.nodes["sum"], second.nodes["sum"]
    assert writer.node_hash() != reader.node_hash()
    assert writer.pipeline_hash() == reader.pipeline_hash()
    assert writer.content_hash() == reader.content_hash()
    _run(first, run_async)
    (path,) = [p for p in database.list_table_paths() if p[-1] == "pdb_v3"]
    before = database.get_all_records(path, record_id_column="key")
    assert before is not None and before.num_rows == 2
    assert writer.get_all_records() is not None
    assert reader.get_all_records() is None


@pytest.mark.xfail(
    strict=True,
    reason=(
        "ITL-2237: the record id does not cover the node hash, so the second job's "
        "rows are skipped as duplicates; awaiting the developer's decision"
    ),
)
@pytest.mark.parametrize("run_async", [False, True])
def test_equal_content_nodes_each_store_their_rows(run_async: bool) -> None:
    """After both runs each job reads its own rows of the shared table."""
    database = InMemoryArrowDatabase()
    first, second = _equal_content_jobs(database)
    writer, reader = first.nodes["sum"], second.nodes["sum"]
    _run(first, run_async)
    _run(second, run_async)
    (path,) = [p for p in database.list_table_paths() if p[-1] == "pdb_v3"]
    stored = database.get_all_records(path, record_id_column="key")
    assert stored is not None and stored.num_rows == 4
    assert reader.get_all_records() == writer.get_all_records()


def test_partially_bound_job_records_absent_content_hash(tmp_path: Path) -> None:
    """A saved run records a hash only where a source was bound."""
    import json

    source = _source("reading", False)
    pipeline = Pipeline(name="partial_content")
    with pipeline:
        add.pod(SourceNode.from_stream(source, name="present"), label="computed")
        add.pod(SourceNode.from_stream(source, name="absent"), label="skipped")
    database = InMemoryArrowDatabase()
    job = PipelineJob.from_pipeline(
        pipeline, database=database, sources={"present": source}
    )
    job.run()
    path = tmp_path / "job.json"
    job.save(path)
    hashes = json.loads(path.read_text())["run"]["node_job_content_hashes"]
    assert hashes == {
        "computed": job.nodes["computed"].content_hash().to_string(),
        "skipped": None,
    }
    loaded = PipelineJob.load(path, database=database)
    assert (
        loaded.nodes["computed"].get_all_records()
        == job.nodes["computed"].get_all_records()
    )


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("run_async", [False, True])
def test_chain_agrees_across_plain_recorded_and_job_forms(
    reverse: bool, run_async: bool
) -> None:
    """Plain streams, original recordings and bound jobs share their identities."""
    source = _source("reading", reverse)
    first = add.pod(source)
    plain = double.pod(first)
    blueprint = Pipeline(name="chain")
    with blueprint:
        double.pod(add.pod(source, label="first"), label="last")
    job = PipelineJob.from_pipeline(
        blueprint,
        database=InMemoryArrowDatabase(),
        sources={"reading": source},
    )
    _run(job, run_async)
    # to_invocations() returns the compiled blueprint with *unbound* slots.
    # Inspect the actual recording, whose upstreams are the original streams.
    recorded = next(
        inv for inv in blueprint._invocation_lut.values() if inv.label == "last"
    )
    node = job.nodes["last"]
    assert plain.pipeline_hash() == recorded.pipeline_hash() == node.pipeline_hash()
    assert _hashes(plain) == _hashes(recorded) == _hashes(node)
    assert source.source_chain() == _source_leaf(source.content_hash())
    assert source.name_chain() == _chain(NAME_CHAIN_HASH_LABEL, ("slot", "reading"))
    for label, leaf, intermediate, last in (
        (
            SOURCE_CHAIN_HASH_LABEL,
            source.source_chain(),
            first.source_chain(),
            plain.source_chain(),
        ),
        (
            NAME_CHAIN_HASH_LABEL,
            source.name_chain(),
            first.name_chain(),
            plain.name_chain(),
        ),
    ):
        assert intermediate == _chain(label, None, leaf)
        assert last == _chain(label, None, intermediate)
        assert len({leaf, intermediate, last}) == 3
    assert plain.node_hash() != first.node_hash()
    assert plain.content_hash() != first.content_hash()
    assert _hashes(double.pod(first, label="another label")) == _hashes(plain)


@pytest.mark.parametrize("reverse", [False, True])
def test_name_entry_belongs_to_the_node_that_contributes_it(
    reverse: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Moving or adding a name at one step distinguishes all downstream nodes."""
    from orcapod.operators import SelectDataColumns

    source = _source("a", reverse)
    columns = ["y", "x"] if reverse else ["x", "y"]
    b = SelectDataColumns(columns)(source)
    named_b = SelectDataColumns(columns)(source)
    c = add.pod(b)
    named_c = add.pod(b)
    c_after_name = add.pod(named_b)

    # Test-only contribution points. Production steps have labels and no names.
    for named_node in (named_b, named_c):
        monkeypatch.setattr(
            named_node, "_identity_entries", lambda: (None, ("name", "x"))
        )
    for unnamed, named in ((b, named_b), (c, named_c)):
        assert unnamed.name_chain() != named.name_chain()
        assert unnamed.content_hash() == named.content_hash()
    assert named_c.name_chain() == _chain(
        NAME_CHAIN_HASH_LABEL, ("name", "x"), b.name_chain()
    )

    # The collision moved x from B to C. The third case leaves C unnamed on B.
    for branches in (
        (c_after_name, named_c, c),
        tuple(double.pod(step) for step in (c_after_name, named_c, c)),
    ):
        assert len({step.pipeline_hash() for step in branches}) == 1
        assert len({step.content_hash() for step in branches}) == 1
        assert len({step.name_chain() for step in branches}) == 3
        assert len({step.node_hash() for step in branches}) == 3


def test_empty_slot_name_can_run_and_save(tmp_path: Path) -> None:
    """An explicit empty slot name remains bindable and has a tagged entry."""
    source = _source("a", False)
    slot = SourceNode.from_stream(source, name="")
    assert slot.name == ""
    slot_chain = slot.name_chain()
    assert slot_chain == _chain(NAME_CHAIN_HASH_LABEL, ("slot", ""))
    assert slot_chain != _chain(NAME_CHAIN_HASH_LABEL, None)

    pipeline = Pipeline(name="empty_slot")
    with pipeline:
        add.pod(slot, label="add")
    job = PipelineJob.from_pipeline(
        pipeline, database=InMemoryArrowDatabase(), sources={"": source}
    )
    job.run()
    node = job.nodes["add"]
    assert sorted(node.as_table()["total"].to_pylist()) == [12, 24]
    assert node.name_chain() == _chain(NAME_CHAIN_HASH_LABEL, None, slot_chain)
    assert node.name_chain() != slot_chain
    path = tmp_path / "empty_slot.json"
    job.save(path)
    assert path.is_file()


def test_empty_inner_name_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    """An inner node's explicit name contribution must be nonempty."""
    source = _source("a", False)
    node = add.pod(source)
    monkeypatch.setattr(node, "_identity_entries", lambda: (None, ("name", "")))
    with pytest.raises(ValueError, match="node name cannot be empty"):
        _ = node.name_chain()


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("run_async", [False, True])
def test_diamond_pools_both_occurrences(
    reverse: bool, run_async: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A shared intermediate is hashed once, with one chain value on both paths."""
    from orcapod.core import identity_chains

    source = DictSource(
        [
            dict(reversed(tuple(row.items()))) if reverse else row
            for row in (
                {"region": "north", "item": 1, "x": 5, "y": 7, "u": 11, "v": 13},
                {"region": "south", "item": 2, "x": 17, "y": 19, "u": 23, "v": 29},
            )
        ],
        tag_columns=["item", "region"] if reverse else ["region", "item"],
        tag_only_columns=True,
        source_id="diamond",
    )
    all_data = ["x", "y", "u", "v"]
    left, right = ["x", "y"], ["u", "v"]
    if reverse:
        all_data.reverse()
        left.reverse()
        right.reverse()
    shared = source.select_data_columns(all_data)
    x = shared.select_data_columns(left)
    y = shared.select_data_columns(right)
    diamond = Rejoin()(x, y)

    original_hash = identity_chains._hash  # pyright: ignore[reportPrivateUsage]  # Count chain digests.
    counts: Counter[str] = Counter()

    def count_hash(label: str, preimage: tuple[object, ...]) -> ContentHash:
        counts[label] += 1
        return original_hash(label, preimage)

    with monkeypatch.context() as guard:
        guard.setattr(identity_chains, "_hash", count_hash)
        hashes = _hashes(diamond)
        assert counts == {
            SOURCE_CHAIN_HASH_LABEL: 5,
            NAME_CHAIN_HASH_LABEL: 5,
            identity_chains.CONTENT_HASH_LABEL: 1,
            NODE_HASH_LABEL: 1,
        }
        counts.clear()
        assert _hashes(diamond) == hashes
        assert not counts

    assert diamond.source_chain() != source.source_chain()
    assert diamond.name_chain() != source.name_chain()
    assert hashes == _hashes(Rejoin()(y, x))

    job = PipelineJob(name="diamond", database=InMemoryArrowDatabase())
    with job:
        base = source.select_data_columns(all_data, label="shared")
        x_node = base.select_data_columns(left, label="left")
        y_node = base.select_data_columns(right, label="right")
        Rejoin()(x_node, y_node, label="diamond_result")
    _run(job, run_async)
    assert _hashes(job.nodes["diamond_result"]) == hashes


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("run_async", [False, True])
def test_slots_keep_their_names_across_bindings(reverse: bool, run_async: bool) -> None:
    """Compiled invocations start unbound and slot names survive job rebinding."""
    source = _source("reading-one", reverse)
    other = _source("reading-two", reverse, shift=100)
    x = SourceNode.from_stream(source, name="x_slot")
    y = SourceNode.from_stream(source, name="y_slot")
    blueprint = Pipeline(name="two_slots")
    with blueprint:
        double.pod(add.pod(x, label="x_first"), label="x_last")
        double.pod(add.pod(y, label="y_first"), label="y_last")

    invocations = blueprint.to_invocations().invocations
    assert {inv.label for inv in invocations} == {
        "x_first",
        "y_first",
        "x_last",
        "y_last",
    }
    for invocation in invocations:
        assert invocation.label is not None
        with pytest.raises(UnboundSourceError, match="Source chain is undefined"):
            _ = invocation.source_chain()
        assert invocation.node_hash() == blueprint.nodes[invocation.label].node_hash()

    job = PipelineJob.from_pipeline(
        blueprint,
        database=InMemoryArrowDatabase(),
        sources={"x_slot": source, "y_slot": other},
    )
    _run(job, run_async)
    x_node, y_node = job.nodes["x_last"], job.nodes["y_last"]
    structure = x_node.pipeline_hash()
    x_content, x_name = _hashes(x_node)
    y_content, y_name = _hashes(y_node)
    assert structure == y_node.pipeline_hash()
    assert x_content != y_content
    assert x_name != y_name
    assert x_name == blueprint.nodes["x_last"].node_hash()
    assert y_name == blueprint.nodes["y_last"].node_hash()

    # Step 1 still uses legacy keys. Compare the two chains on the extant
    # nodes after the bind, without relying on execution of content-equal nodes.
    job.bind(sources={"y_slot": source})
    assert x_node.pipeline_hash() == y_node.pipeline_hash() == structure
    assert _hashes(x_node) == (x_content, x_name)
    assert _hashes(y_node) == (x_content, y_name)
    assert job.nodes["x_first"].content_hash() == job.nodes["y_first"].content_hash()


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("run_async", [False, True])
def test_ordered_and_commutative_operators(reverse: bool, run_async: bool) -> None:
    """Only the ordered operator changes its chains when the inputs are swapped."""
    left = _source("left", reverse)
    right = _source("right", reverse, right=True)
    assert left.pipeline_hash() != right.pipeline_hash()
    ordered = MergeJoin()(left, right)
    swapped = MergeJoin()(right, left)
    assert ordered.source_chain() != swapped.source_chain()
    assert ordered.name_chain() != swapped.name_chain()
    assert ordered.content_hash() != swapped.content_hash()
    assert ordered.node_hash() != swapped.node_hash()

    commutative = Join()(left, right)
    assert _hashes(commutative) == _hashes(Join()(right, left))
    assert commutative.source_chain() == Join()(right, left).source_chain()
    assert commutative.name_chain() == Join()(right, left).name_chain()

    job = PipelineJob(name="join_order", database=InMemoryArrowDatabase())
    with job:
        MergeJoin()(left, right, label="ordered")
        MergeJoin()(right, left, label="swapped")
        Join()(right, left, label="commutative")
    _run(job, run_async)
    assert _hashes(job.nodes["ordered"]) == _hashes(ordered)
    assert _hashes(job.nodes["swapped"]) == _hashes(swapped)
    assert _hashes(job.nodes["commutative"]) == _hashes(commutative)


def test_unbound_blueprint_names_all_upstream_slots() -> None:
    """A compiled invocation names every missing slot without a source chain."""
    source = _source("reading", False)
    left = SourceNode.from_stream(source, name="left_slot")
    right = SourceNode.from_stream(source, name="right_slot")
    pipeline = Pipeline(name="unbound")
    with pipeline:
        MergeJoin()(left, right, label="result")
    invocation = pipeline.to_invocations().invocations[0]
    result = pipeline.nodes["result"]
    assert result.pipeline_hash() == invocation.pipeline_hash()
    assert result.node_hash() == invocation.node_hash()
    for element in (invocation, result):
        with pytest.raises(
            UnboundSourceError, match="undefined.*left_slot.*right_slot"
        ):
            _ = element.source_chain()
        with pytest.raises(UnboundSourceError, match="unbound.*left_slot.*right_slot"):
            element.content_hash()


@pytest.mark.filterwarnings("ignore:Index is provisional")
def test_loaded_blueprint_chains_use_saved_unary_structure(tmp_path: Path) -> None:
    """Restored unary nodes combine saved structure with the unbound slot name."""
    source = _source("reading", False)
    lists = DictSource(
        [{"item": 1, "region": "north", "values": [1, 2], "y": 3}],
        tag_columns=["item", "region"],
        tag_only_columns=True,
        source_id="lists",
    )
    pipeline = Pipeline(name="saved")
    with pipeline:
        add.pod(source, label="first")
        Index(column="values", i=0)(lists, label="picked")
    expected = pipeline.nodes["first"].node_hash()
    path = tmp_path / "blueprint.json"
    pipeline.save(path)
    loaded = Pipeline.load(path)
    function = loaded.nodes["first"]
    assert isinstance(function.producer, FunctionPod)
    assert function.node_hash() == expected

    operator = loaded.nodes["picked"]
    assert operator.producer is None
    assert operator.pipeline_hash() == pipeline.nodes["picked"].pipeline_hash()
    assert operator.name_chain() == pipeline.nodes["picked"].name_chain()
    assert operator.node_hash() == pipeline.nodes["picked"].node_hash()
    with pytest.raises(UnboundSourceError, match="Source chain is undefined"):
        _ = operator.source_chain()


@pytest.mark.filterwarnings("ignore:Index is provisional")
def test_loaded_index_job_chains_survive_rebinding(tmp_path: Path) -> None:
    """A saved Index hashes its input chains while remaining read-only."""
    from orcapod.core.nodes.operator_node import OperatorJobNode

    source = DictSource(
        [{"item": 1, "values": [1, 2]}],
        tag_columns="item",
        tag_only_columns=True,
        source_id="lists",
    )
    job = PipelineJob(name="saved_index", database=InMemoryArrowDatabase())
    with job:
        _ = Index(column="values", i=0)(source, label="picked")
    _ = job.run()
    path = tmp_path / "job.json"
    job.save(path)
    loaded = PipelineJob.load(path, database=job.database)
    original, restored = job.nodes["picked"], loaded.nodes["picked"]
    assert isinstance(original, OperatorJobNode)
    assert isinstance(restored, OperatorJobNode)
    assert restored.producer is None
    assert restored.pipeline_hash() == original.pipeline_hash()
    assert restored.content_hash() == original.content_hash()
    assert restored.name_chain() == original.name_chain()
    assert restored.node_hash() == original.node_hash()
    with pytest.raises(UnboundSourceError, match="Source chain is undefined"):
        _ = restored.source_chain()

    loaded.bind(sources={"lists": source})
    assert restored.source_chain() == original.source_chain()
    assert _hashes(restored) == _hashes(original)

    replacement = DictSource(
        [{"item": 9, "values": [3, 4]}],
        tag_columns="item",
        tag_only_columns=True,
        source_id="replacement",
    )
    loaded.bind(sources={"lists": replacement})
    assert restored.source_chain() == _chain(
        SOURCE_CHAIN_HASH_LABEL, None, replacement.source_chain()
    )
    assert restored.content_hash() == original.content_hash()
    assert restored.node_hash() == original.node_hash()


@pytest.mark.filterwarnings("ignore:Pick is provisional")
def test_loaded_pick_job_chains_survive_rebinding(tmp_path: Path) -> None:
    """The saved structure and single input suffice for a read-only Pick."""
    source = DictSource(
        [{"item": 1, "payload": {"count": 4}}],
        tag_columns="item",
        tag_only_columns=True,
        source_id="input",
    )
    job = PipelineJob(name="saved_pick", database=InMemoryArrowDatabase())
    with job:
        _ = source.pick("payload", "count", label="answer")
    _ = job.run()
    path = tmp_path / "job.json"
    job.save(path)
    loaded = PipelineJob.load(path, database=job.database)
    original, restored = job.nodes["answer"], loaded.nodes["answer"]
    assert restored.producer is None
    assert restored.pipeline_hash() == original.pipeline_hash()
    assert restored.content_hash() == original.content_hash()
    with pytest.raises(UnboundSourceError, match="Source chain is undefined"):
        _ = restored.source_chain()
    loaded.bind(sources={"input": source})
    assert restored.source_chain() == original.source_chain()
    assert restored.name_chain() == original.name_chain()
    assert _hashes(restored) == _hashes(original)


def _data_tags(name: str, reverse: bool = False) -> DictSource:
    """A source on which two inputs with identical structure can be joined."""
    tags = ["region", "item", "x", "y"]
    rows = [
        {"region": "north", "item": 1, "x": 3, "y": 5},
        {"region": "south", "item": 2, "x": 7, "y": 11},
    ]
    if reverse:
        tags.reverse()
        rows = [dict(reversed(tuple(row.items()))) for row in rows]
    return DictSource(
        rows,
        tag_columns=tags,
        tag_only_columns=["region", "item"],
        source_id=name,
    )


@pytest.mark.parametrize("reverse", [False, True])
def test_nested_joins_keep_source_pairings(reverse: bool) -> None:
    """Swapping sources across the inner joins changes the outer content identity."""
    from orcapod.operators import DropNulls, SelectDataColumns

    a, b, c, d = (_data_tags(name, reverse) for name in "abcd")
    columns = ["y", "x"] if reverse else ["x", "y"]
    f, g = SelectDataColumns(columns), DropNulls(columns)

    def join(left: StreamProtocol, right: StreamProtocol) -> StreamProtocol:
        return Join()(*(right, left) if reverse else (left, right))

    fa, fc, gb, gd = f(a), f(c), g(b), g(d)
    assert fa.pipeline_hash() == fc.pipeline_hash()
    assert gb.pipeline_hash() == gd.pipeline_hash()
    assert fa.pipeline_hash() != gb.pipeline_hash()
    original = join(join(fa, gb), join(fc, gd))
    crossed = join(join(fa, gd), join(fc, gb))
    assert original.pipeline_hash() == crossed.pipeline_hash()
    assert original.source_chain() != crossed.source_chain()
    assert original.content_hash() != crossed.content_hash()


@pytest.mark.parametrize("reverse", [False, True])
def test_swapping_source_bindings_at_one_tied_join(reverse: bool) -> None:
    """Equal structural inputs exchange sources without changing either identity."""
    from orcapod.core.nodes.source_node import SourceJobNode

    a, b = _data_tags("a", reverse), _data_tags("b", reverse)

    def joined(left: DictSource, right: DictSource) -> StreamProtocol:
        x = SourceJobNode.from_stream(left, name="x")
        y = SourceJobNode.from_stream(right, name="y")
        assert x.pipeline_hash() == y.pipeline_hash()
        return Join()(*(y, x) if reverse else (x, y))

    original, swapped = joined(a, b), joined(b, a)
    assert original.source_chain() == swapped.source_chain()
    assert original.name_chain() == swapped.name_chain()
    assert _hashes(original) == _hashes(swapped)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("run_async", [False, True])
def test_commutative_equal_structure_sorts_the_chains_independently(
    reverse: bool, run_async: bool
) -> None:
    """Each chain orders its own terms at ties and includes repeated inputs."""
    left, right = _data_tags("a", reverse), _data_tags("b", reverse)
    assert left.pipeline_hash() == right.pipeline_hash()
    result = Join()(left, right)
    swapped = Join()(right, left)
    sources = sorted(
        (left.source_chain(), right.source_chain()), key=ContentHash.to_string
    )
    names = sorted((left.name_chain(), right.name_chain()), key=ContentHash.to_string)
    assert (
        result.source_chain()
        == swapped.source_chain()
        == _chain(SOURCE_CHAIN_HASH_LABEL, None, *sources)
    )
    assert (
        result.name_chain()
        == swapped.name_chain()
        == _chain(NAME_CHAIN_HASH_LABEL, None, *names)
    )
    assert _hashes(result) == _hashes(swapped)
    repeat = Join()(left, left)
    expected_sources = _chain(
        SOURCE_CHAIN_HASH_LABEL, None, left.source_chain(), left.source_chain()
    )
    expected_names = _chain(
        NAME_CHAIN_HASH_LABEL, None, left.name_chain(), left.name_chain()
    )
    assert repeat.source_chain() == expected_sources
    assert repeat.name_chain() == expected_names

    job = PipelineJob(name="tie", database=InMemoryArrowDatabase())
    with job:
        Join()(right, left, label="joined")
    _run(job, run_async)
    assert _hashes(job.nodes["joined"]) == _hashes(result)


def test_equal_structure_join_pipeline_hash_depends_only_on_structure(
    tmp_path: Path,
) -> None:
    """A tie has the same structure for identical, equal and distinct operands."""
    left, right = _data_tags("a"), _data_tags("b")
    assert left.pipeline_hash() == right.pipeline_hash()
    equal_left = _data_tags("a")
    assert left == equal_left and left is not equal_left
    expected = Join()(left, right).pipeline_hash()
    assert Join()(left, left).pipeline_hash() == expected
    assert Join()(left, equal_left).pipeline_hash() == expected
    assert Join()(left).pipeline_hash() != expected
    assert Join()(left, left, right).pipeline_hash() != expected

    job = PipelineJob(name="repeated_inputs", database=InMemoryArrowDatabase())
    with job:
        _ = Join()(left, left, label="repeated")
    invocation = next(
        inv for inv in job._invocation_lut.values() if inv.label == "repeated"
    )
    assert invocation.input_streams == (left, left)
    assert invocation.pipeline_hash() == expected
    assert job.nodes["repeated"].pipeline_hash() == expected
    assert len(job.nodes["repeated"].upstreams) == 2
    path = tmp_path / "repeated.json"
    job.save(path)
    loaded = PipelineJob.load(path, database=InMemoryArrowDatabase())
    assert loaded.nodes["repeated"].pipeline_hash() == expected
    upstreams = loaded.nodes["repeated"].upstreams
    assert len(upstreams) == 2 and upstreams[0] is upstreams[1]


@pytest.mark.parametrize("missing_builtin", [False, True])
def test_loaded_commutative_stub_requires_unsaved_symmetry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, missing_builtin: bool
) -> None:
    """The saved legacy hashes are available when the new chains are undefined."""
    from orcapod.pipeline.serialization import OPERATOR_REGISTRY
    from orcapod.sources import CSVSource

    class UnregisteredJoin(Join):
        """An operator whose config has no registered loader."""

    inputs = []
    for name, value in (("a", "x"), ("b", "y")):
        path = tmp_path / f"{name}.csv"
        path.write_text(f"k,{value}\n1,3\n")
        inputs.append(CSVSource(str(path), tag_columns=["k"], source_id=name))
    inputs.sort(key=lambda source: source.pipeline_hash().to_hex(), reverse=True)
    assert inputs[0].pipeline_hash() != inputs[1].pipeline_hash()
    job = PipelineJob(name="saved_symmetry", database=InMemoryArrowDatabase())
    with job:
        (Join() if missing_builtin else UnregisteredJoin())(*inputs, label="joined")
    job.run()
    original = job.nodes["joined"]
    path = tmp_path / "job.json"
    job.save(path)
    if missing_builtin:
        monkeypatch.delitem(OPERATOR_REGISTRY, "Join")
    for _ in range(2):
        loaded = PipelineJob.load(path, database=job.database)
        node = loaded.nodes["joined"]
        assert node.producer is None
        assert node.pipeline_hash() == original.pipeline_hash()
        assert node.content_hash() == original.content_hash()
        for accessor in (
            node.source_chain,
            node.name_chain,
            node.node_hash,
        ):
            with pytest.raises(
                ValueError, match="saved form does not carry input symmetry"
            ):
                accessor()
        loaded.save(path)


def test_saved_job_changes_only_hash_fields(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The saved metadata matches main apart from hash fields and source provenance."""
    monkeypatch.setattr("orcapod.__version__", "test-version")
    left = _source("left", False)
    right = _source("right", False, right=True)
    job = PipelineJob(name="saved_job_compat", database=InMemoryArrowDatabase())
    with job:
        _ = Join()(left, right, label="join")
        _ = MergeJoin()(left, right, label="merge")
        x = left.select_data_columns(["x"], label="select_x")
        y = left.select_data_columns(["y"], label="select_y")
        _ = Rejoin()(x, y, label="rejoin")
    _ = job.run()
    monkeypatch.setattr(job, "_run_id", "fixed-run-id")
    path = tmp_path / "job.json"
    job.save(path)
    # Captured with this same job on main at 37f784318931.
    expected = Path(__file__).with_name("data") / "three_chain_step_1_saved_job.json"
    import json

    def without_hashes(file: Path, *, has_source_recording: bool = False) -> object:
        payload = json.loads(file.read_text())
        if has_source_recording:
            assert payload.pop("recording") == {
                "direct_source_slots": ["left", "right"]
            }
        pipeline = payload["pipeline"]
        labels = {key: node["label"] for key, node in pipeline["nodes"].items()}
        pipeline["nodes"] = {
            labels[key]: {
                field: [labels[parent] for parent in value]
                if field == "inputs"
                else value
                for field, value in node.items()
                if field != "content_hash"
            }
            for key, node in pipeline["nodes"].items()
        }
        pipeline["edges"] = sorted(
            (labels[src], labels[dst]) for src, dst in pipeline["edges"]
        )
        del payload["run"]["node_job_content_hashes"]
        payload["run"].pop("node_hashes", None)
        return payload

    assert without_hashes(path, has_source_recording=True) == without_hashes(expected)


@pytest.fixture
def allow_synthetic_symmetry(monkeypatch: pytest.MonkeyPatch) -> Callable[[type], None]:
    """Exercise nested pooling with a grouping no built-in operator produces."""
    from orcapod.core import operators

    def allow(operator: type) -> None:
        monkeypatch.setattr(
            operators,
            "BUILTIN_OPERATOR_TYPES",
            operators.BUILTIN_OPERATOR_TYPES | {operator},
        )

    return allow


def test_nested_symmetry_keeps_repeated_ordered_pairs(
    allow_synthetic_symmetry: Callable[[type], None],
) -> None:
    """Each ordered pair contributes to the enclosing symmetric pool."""

    class PairJoin(Join):
        @override
        def structural_argument_symmetry(
            self, streams: tuple[StreamProtocol, ...]
        ) -> ArgumentGroup:
            a, b, c, d = streams
            return SymmetricGroup(((a, b), (c, d)))

    allow_synthetic_symmetry(PairJoin)
    left, right = _data_tags("a"), _data_tags("b")
    result = PairJoin()(left, right, left, right)
    pair = MergeJoin()(left, right)
    for label, group_chain, result_chain in (
        (SOURCE_CHAIN_HASH_LABEL, pair.source_chain(), result.source_chain()),
        (NAME_CHAIN_HASH_LABEL, pair.name_chain(), result.name_chain()),
    ):
        assert result_chain == _chain(label, None, group_chain, group_chain)


def test_mixed_nested_symmetry_uses_pipeline_order(
    allow_synthetic_symmetry: Callable[[type], None],
) -> None:
    """Canonical pipeline order puts a hash leaf before an ordered subgroup."""

    class MixedJoin(Join):
        @override
        def structural_argument_symmetry(
            self, streams: tuple[StreamProtocol, ...]
        ) -> ArgumentGroup:
            a, b, c = streams
            return SymmetricGroup((a, (b, c)))

    allow_synthetic_symmetry(MixedJoin)
    a, b, c = (_data_tags(name) for name in "abc")
    result, pair = MixedJoin()(a, b, c), MergeJoin()(b, c)
    for label, leaf_chain, pair_chain, result_chain in (
        (
            SOURCE_CHAIN_HASH_LABEL,
            a.source_chain(),
            pair.source_chain(),
            result.source_chain(),
        ),
        (NAME_CHAIN_HASH_LABEL, a.name_chain(), pair.name_chain(), result.name_chain()),
    ):
        assert result_chain == _chain(label, None, leaf_chain, pair_chain)
    assert all(_hashes(result))


@pytest.fixture
def repeated_nested_pair(
    allow_synthetic_symmetry: Callable[[type], None],
) -> tuple[StreamProtocol, StreamProtocol]:
    """Build the review's two orderings of content-equal, differently named slots."""
    from orcapod.operators import SelectDataColumns

    class ReversedPairJoin(Join):
        @override
        def structural_argument_symmetry(
            self, streams: tuple[StreamProtocol, ...]
        ) -> ArgumentGroup:
            a, b, c, d = streams
            return SymmetricGroup(((a, b), (d, c)))

    allow_synthetic_symmetry(ReversedPairJoin)
    source = _data_tags("reading")
    job = PipelineJob(name="nested_pairs", database=InMemoryArrowDatabase())
    with job:
        for name in "abcd":
            _ = SelectDataColumns(["x", "y"])(
                SourceNode.from_stream(source, name=name), label=f"out_{name}"
            )
    job.bind(dict.fromkeys("abcd", source))
    a, b, c, d = (cast("StreamProtocol", job.nodes[name]) for name in "abcd")
    assert a == b == c == d
    symmetry = ReversedPairJoin().structural_argument_symmetry((a, b, c, d))
    assert isinstance(symmetry, SymmetricGroup) and len(symmetry.members) == 2
    return ReversedPairJoin()(a, b, c, d), ReversedPairJoin()(d, c, b, a)


def test_nested_symmetry_preserves_order_in_equal_pairs(
    repeated_nested_pair: tuple[StreamProtocol, StreamProtocol],
) -> None:
    """Swapping the commutative groups preserves their ordered name chains."""
    original, swapped = repeated_nested_pair
    assert original.pipeline_hash() == swapped.pipeline_hash()
    assert original.source_chain() == swapped.source_chain()
    assert original.name_chain() == swapped.name_chain()


def test_combined_hashes_keep_repeated_commutative_arguments(
    repeated_nested_pair: tuple[StreamProtocol, StreamProtocol],
) -> None:
    """Repeated occurrences are retained through downstream identities."""
    from orcapod.operators import SelectDataColumns

    source = _data_tags("reading")
    repeated = Join()(source, source)
    for result in (repeated, *repeated_nested_pair):
        assert result.pipeline_hash()
        unary = SelectDataColumns(["x", "y"])(result)
        ordered = MergeJoin()(result, source)
        for stream in (result, unary, ordered):
            assert stream.node_hash()
            assert stream.content_hash()


@pytest.mark.parametrize("seed", range(8))
def test_permutations_in_nested_operator_trees(seed: int) -> None:
    """Every commutative permutation keeps identity; an ordered swap changes it."""
    from orcapod.core.nodes.source_node import SourceJobNode

    rng = Random(seed)
    leaves: list[SourceJobNode] = []
    for index in range(6):
        tag = f"tag_{index}"
        name = f"slot_{index}"
        source = DictSource(
            [{"key": 1, tag: index}], tag_columns=["key", tag], source_id=name
        )
        leaves.append(SourceJobNode.from_stream(source, name=name))

    def build_tree(streams: list[SourceJobNode]) -> StreamProtocol:
        if len(streams) == 1:
            return streams[0]
        commutative = rng.choice([True, False])
        splits = sorted(
            rng.sample(
                range(1, len(streams)),
                rng.randint(1, min(2, len(streams) - 1)) if commutative else 1,
            )
        )
        edges = [0, *splits, len(streams)]
        children = [
            build_tree(streams[start:stop]) for start, stop in zip(edges, edges[1:])
        ]
        operator = Join() if commutative else MergeJoin()
        original = operator(*children)
        hashes = (original.pipeline_hash(), *_hashes(original))
        if commutative:
            for order in permutations(children):
                result = operator(*order)
                assert (result.pipeline_hash(), *_hashes(result)) == hashes
        else:
            result = operator(children[1], children[0], *children[2:])
            assert result.pipeline_hash() != hashes[0]
            assert result.content_hash() != hashes[1]
            assert result.node_hash() != hashes[2]
        return original

    _ = build_tree(leaves)


@pytest.mark.parametrize("proxy_state", ["anonymous", "unbound", "bound"])
def test_source_proxy_uses_saved_identity_and_slot_name(
    proxy_state: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A proxy reads all identities from its saved metadata even with a live delegate."""
    source = _source("reading", False)
    content_hash, pipeline_hash = source.content_hash(), source.pipeline_hash()
    anonymous = proxy_state == "anonymous"
    proxy = SourceProxy(
        "unknown" if anonymous else source.source_id,
        content_hash.to_string(),
        pipeline_hash.to_string(),
        *source.output_schema(),
    )
    if proxy_state == "bound":
        proxy.bind(source)

    def unexpected_delegate_access(*args: object, **kwargs: object) -> None:
        pytest.fail("A proxy identity consulted its live delegate")

    for method in ("content_hash", "pipeline_hash", "head", "iter_data"):
        monkeypatch.setattr(source, method, unexpected_delegate_access)

    name = _chain(
        NAME_CHAIN_HASH_LABEL, ("slot", "unknown" if anonymous else source.source_name)
    )
    assert proxy.content_hash() == content_hash
    assert proxy.source_chain() == _source_leaf(content_hash)
    assert proxy.pipeline_hash() == pipeline_hash
    assert proxy.name_chain() == name
    assert proxy.node_hash() == SemanticAwarePythonHasher(
        hasher_id=NODE_HASH_LABEL
    ).hash_object((pipeline_hash, name))


@pytest.mark.parametrize("downstream", [False, True])
def test_raw_stream_label_never_enters_chains(downstream: bool) -> None:
    """Raw inputs and their projections ignore labels."""
    import pyarrow as pa

    from orcapod.core.streams.arrow_table_stream import ArrowTableStream

    table = pa.table({"k": [1], "x": [3]})
    before = ArrowTableStream(table, tag_columns=["k"], label="before")
    after = ArrowTableStream(table, tag_columns=["k"], label="after")
    left = before.select_data_columns(["x"]) if downstream else before
    right = after.select_data_columns(["x"]) if downstream else after
    assert left.name_chain() == right.name_chain()
    assert left.node_hash() == right.node_hash()


def test_wrapped_batch_identity_does_not_build_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Batch identities resolve the lazy upstream without building its rows."""
    from orcapod.core.operators.static_output_pod import (
        StaticOutputOperatorPod,
        rows_on_read,
    )
    from orcapod.operators import Batch

    source = _source("wrapped", False)
    wrapped = rows_on_read(source, source)

    def unexpected_build(*args: object, **kwargs: object) -> None:
        pytest.fail("identity must not rebuild rows")

    with monkeypatch.context() as guard:
        guard.setattr(StaticOutputOperatorPod, "_rows_to_table", unexpected_build)
        # On Python 3.11, a runtime StreamProtocol check evaluates properties
        # such as arrow_types_declared and can materialize the lazy upstream.
        result = Batch(2)(wrapped)
        assert wrapped.node_hash() == source.node_hash()
        assert result.node_hash()
        assert result.content_hash()
    assert result.pipeline_hash()


def test_raw_arrow_identities_do_not_hash_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A raw stream can describe its node without hashing the table's rows."""
    import pyarrow as pa

    from orcapod.core.streams.arrow_table_stream import ArrowTableStream

    left = ArrowTableStream(pa.table({"k": [1], "x": [2]}), tag_columns=["k"])
    right = ArrowTableStream(pa.table({"k": [1], "y": [3]}), tag_columns=["k"])
    joined = Join()(left, right)
    assert isinstance(joined, StreamProtocol)

    def unexpected_row_hash(*args: object) -> None:
        pytest.fail("identity must not hash Arrow rows")

    with monkeypatch.context() as guard:
        guard.setattr(ArrowTableStream, "_identity_table", unexpected_row_hash)
        assert left.node_hash()
        assert joined.node_hash()
        for accessor in (left.source_chain,):
            with pytest.raises(ValueError, match="undefined.*hashing Arrow rows"):
                _ = accessor()
    assert joined.pipeline_hash()


def test_raw_arrow_chains_reuse_warm_legacy_content_hash(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A warmed raw leaf can contribute its digest without revisiting rows."""
    import pyarrow as pa

    from orcapod.core.streams.arrow_table_stream import ArrowTableStream

    raw = ArrowTableStream(pa.table({"k": [1], "x": [2]}), tag_columns=["k"])
    expected = raw.content_hash()

    def unexpected_row_hash(*args: object) -> None:
        pytest.fail("identity must reuse the warm Arrow digest")

    monkeypatch.setattr(ArrowTableStream, "_identity_table", unexpected_row_hash)
    assert raw.source_chain()
    assert raw.content_hash() == expected
    assert raw.name_chain() == _chain(NAME_CHAIN_HASH_LABEL, ("slot", None))
    assert raw.content_hash()


@pytest.mark.parametrize("explicit_hasher", [False, True])
def test_raw_arrow_content_hash_uses_the_same_hasher_for_the_leaf(
    explicit_hasher: bool,
) -> None:
    """An explicit hasher supplies the leaf digest without changing default hashes."""
    import pyarrow as pa

    from orcapod.core.streams.arrow_table_stream import ArrowTableStream

    raw = ArrowTableStream(pa.table({"x": [1, 2]}))
    hasher = (
        SemanticAwarePythonHasher(hasher_id="raw_stream_test_v1")
        if explicit_hasher
        else raw.data_context.semantic_hasher
    )
    source_chain = _source_leaf(hasher.hash_object(raw.identity_structure()))
    expected = SemanticAwarePythonHasher(hasher_id=CONTENT_HASH_LABEL).hash_object(
        (raw.pipeline_hash(hasher), source_chain)
    )
    assert raw.content_hash(hasher if explicit_hasher else None) == expected


@pytest.mark.parametrize("cached", [False, True])
def test_plain_derived_binding_has_no_content_when_origin_is_unbound(
    cached: bool,
) -> None:
    """A warmed root binding follows the origin through unbind and rebind."""
    from orcapod.core.nodes.operator_node import OperatorJobNode
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.sources import CachedSource, DerivedSource

    database = InMemoryArrowDatabase()
    source = _source("inner_input", False)
    inner = PipelineJob(name="inner", database=database)
    with inner:
        _ = source.select_data_columns(["x"], label="projection")
    origin = inner.nodes["projection"]
    slot = inner.nodes["inner_input"]
    assert isinstance(origin, OperatorJobNode)
    assert isinstance(slot, SourceJobNode)
    derived = DerivedSource(origin, source_id="derived")
    binding = CachedSource(derived, database) if cached else derived
    outer = PipelineJob(name="outer", database=database)
    with outer:
        _ = binding.select_data_columns(["x"], label="result")
    result = outer.nodes["result"]
    assert isinstance(result, OperatorJobNode)
    before = result.source_chain(), *_hashes(result)

    slot.bound_source = None
    for stream in (origin, binding, result):
        with pytest.raises(UnboundSourceError, match="Source chain is undefined"):
            _ = stream.source_chain()
    with pytest.raises(UnboundSourceError, match="Content identity is undefined"):
        _ = result.content_hash()
    assert result.node_hash() == before[2]

    inner.bind(sources={"inner_input": source})
    assert (result.source_chain(), *_hashes(result)) == before


def test_chain_hashes_are_memoized_through_a_long_chain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reads reuse pooled hashes and rebind invalidates only source hashes."""
    from orcapod.core import identity_chains

    source = _source("reading", False)
    job = PipelineJob(name="long_chain", database=InMemoryArrowDatabase())
    with job:
        plain = source
        for index in range(50):
            plain = plain.select_data_columns(["x"], label=f"project_{index}")
    result = job.nodes["project_49"]
    hashes: list[str] = []
    visits: list[IdentityChainProtocol] = []
    original_hash = identity_chains._hash  # pyright: ignore[reportPrivateUsage]  # Count hash computations.
    original_visit = identity_chains.IdentityWalk.visit

    def count_hash(label: str, preimage: tuple[object, ...]) -> ContentHash:
        hashes.append(label)
        return original_hash(label, preimage)

    def count_visit(
        walk: identity_chains.IdentityWalk, element: IdentityChainProtocol
    ) -> identity_chains.IdentityChains:
        visits.append(element)
        return original_visit(walk, element)

    monkeypatch.setattr(identity_chains, "_hash", count_hash)
    monkeypatch.setattr(identity_chains.IdentityWalk, "visit", count_visit)
    before = _hashes(result)
    assert set(hashes) <= {identity_chains.CONTENT_HASH_LABEL, NODE_HASH_LABEL}
    hashes.clear()
    visits.clear()
    assert _hashes(result) == before
    assert hashes == []
    assert visits == [result, result]
    visits.clear()
    job.bind(sources={"reading": _source("rebound", False)})
    after = _hashes(result)
    assert after[0] != before[0]
    assert after[1] == before[1]
    assert Counter(hashes) == {
        SOURCE_CHAIN_HASH_LABEL: 51,
        identity_chains.CONTENT_HASH_LABEL: 1,
    }
    assert len({id(element) for element in visits}) == 51
    hashes.clear()
    assert _hashes(result) == after
    assert hashes == []


@pytest.mark.parametrize("inner_job", [False, True])
def test_unbound_slot_binding_has_no_source_chain(inner_job: bool) -> None:
    """A binding cannot turn an unbound slot into a concrete source identity."""
    source = _source("reading", False)
    outer = PipelineJob(name="outer", database=InMemoryArrowDatabase())
    with outer:
        add.pod(source, label="result")
    if inner_job:
        inner = PipelineJob(name="inner", database=InMemoryArrowDatabase())
        with inner:
            add.pod(source, label="unused")
        from orcapod.core.nodes.source_node import SourceJobNode

        slot = inner.nodes["reading"]
        assert isinstance(slot, SourceJobNode)
        slot.bound_source = None
        with pytest.raises(SourceSpecMismatchError, match="depends on source slot"):
            outer.bind(sources={"reading": slot})
        assert outer.nodes["result"].source_chain() == add.pod(source).source_chain()
        return
    outer.bind(sources={"reading": SourceNode.from_stream(source, name="inner_slot")})
    result = outer.nodes["result"]
    with pytest.raises(UnboundSourceError, match="Source chain is undefined"):
        _ = result.source_chain()
    with pytest.raises(UnboundSourceError, match="unbound.*reading"):
        result.content_hash()


@pytest.mark.parametrize("threaded", [False, True])
@pytest.mark.parametrize("wrapped", [False, True])
@pytest.mark.parametrize("named", [False, True], ids=["default", "explicit"])
def test_rebind_under_nested_composite_bindings(
    threaded: bool, wrapped: bool, named: bool
) -> None:
    """A warmed chain follows default derived IDs across jobs after a rebind."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from orcapod.core.nodes.operator_node import OperatorJobNode
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.operators import SelectDataColumns
    from orcapod.sources import CachedSource

    source = _source("reading", False)
    replacement = _source("rebound", False)
    database = InMemoryArrowDatabase()
    select = SelectDataColumns(["x"])
    inner_id = "inner_result" if named else None
    middle_id = "middle_result" if named else None

    def bindable() -> tuple[PipelineJob, StreamProtocol]:
        job = PipelineJob(name="inner", database=database)
        with job:
            _ = source.select_data_columns(["x"], label="projection")
        slot = job.nodes["reading"]
        projection = job.nodes["projection"]
        assert isinstance(slot, SourceJobNode)
        assert isinstance(projection, OperatorJobNode)
        stored = projection.as_source(source_id=inner_id)
        upstream = CachedSource(stored, database) if wrapped else stored
        stream = select(upstream)
        assert isinstance(stream, StreamProtocol)
        return job, stream

    inner, bound = bindable()

    middle = PipelineJob(name="middle", database=database)
    with middle:
        _ = select(
            SourceNode.from_stream(bound, name="middle_input"), label="projection"
        )
    middle.bind(sources={"middle_input": bound})
    middle_slot = middle.nodes["middle_input"]
    assert isinstance(middle_slot, SourceJobNode)
    outer = PipelineJob(name="outer", database=database)
    with outer:
        _ = select(SourceNode.from_stream(bound, name="outer_input"), label="result")
    live = select(middle_slot)
    assert isinstance(live, StreamProtocol)
    with pytest.raises(SourceSpecMismatchError, match="depends on source slot"):
        outer.bind(sources={"outer_input": live})
    middle_projection = middle.nodes["projection"]
    assert isinstance(middle_projection, OperatorJobNode)
    outer_bound = middle_projection.as_source(source_id=middle_id)
    outer.bind(sources={"outer_input": outer_bound})
    result = outer.nodes["result"]
    assert isinstance(result, OperatorJobNode)
    before = result.source_chain(), *_hashes(result)

    def read() -> tuple[ContentHash | None, object, object]:
        return result.source_chain(), *_hashes(result)

    if threaded:
        ready, rebound = Event(), Event()

        def read_through_rebind() -> tuple[ContentHash | None, object, object]:
            assert read() == before
            ready.set()
            assert rebound.wait(5)
            return read()

        with ThreadPoolExecutor(1) as executor:
            reader = executor.submit(read_through_rebind)
            try:
                assert ready.wait(5)
                inner.bind(sources={"reading": replacement})
            finally:
                rebound.set()
            after = reader.result(timeout=5)
    else:
        inner.bind(sources={"reading": replacement})
        after = read()

    assert (after[0] == before[0]) is named
    assert (after[1] == before[1]) is named
    assert after[2] == before[2]
    fresh_job, fresh = bindable()
    fresh_job.bind(sources={"reading": replacement})
    middle.bind(sources={"middle_input": fresh})
    outer.bind(
        sources={"outer_input": middle_projection.as_source(source_id=middle_id)}
    )
    assert read() == after


@pytest.mark.parametrize("has_rows", [False, True])
def test_row_materialization_keeps_both_chains(has_rows: bool) -> None:
    """Both empty and nonempty row builds represent the original source."""
    from orcapod.core.operators.static_output_pod import RowsOnRead

    source = _source("reading", False)
    wrapped = RowsOnRead(list(source) if has_rows else [], source)
    assert _hashes(wrapped.built()) == _hashes(wrapped) == _hashes(source)
    wrapped.release_built()
    assert _hashes(wrapped.built()) == _hashes(source)


def test_async_batch_input_keeps_both_chains() -> None:
    """A barrier operator's row-built input reports the original job slot hashes."""
    from orcapod.operators import Batch

    seen: list[tuple[object, object]] = []

    class InspectBatch(Batch):
        """Read the rebuilt input identities when processing the rows."""

        def unary_static_process(self, stream: StreamProtocol) -> StreamProtocol:
            seen.append(_hashes(stream))
            return super().unary_static_process(stream)

    source = _source("reading", False)
    job = PipelineJob(name="batch_input_identity", database=InMemoryArrowDatabase())
    with job:
        InspectBatch(2)(source)
    _run(job, run_async=True)
    assert seen == [_hashes(job.nodes["reading"])]


def test_copying_a_slot_under_a_new_name_recomputes_the_name_chain() -> None:
    """The renamed slot and its descendants use the new declaration's name."""
    from orcapod.core.nodes.source_node import SourceJobNode

    reading = SourceJobNode.from_stream(_source("reading", False))
    original = add.pod(reading)
    before = _hashes(original)
    renamed = SourceJobNode.from_stream(reading, name="renamed")
    result = add.pod(renamed)
    after = _hashes(result)
    assert after[0] == before[0]
    assert after[1] != before[1]
    assert _hashes(original) == before


def test_custom_operator_symmetry_receives_streams(tmp_path: Path) -> None:
    """Legacy hashing and save pass concrete streams to a custom callback."""
    from orcapod.core.nodes.source_node import SourceNodeBase

    class StreamCheckingJoin(Join):
        calls: int = 0

        @override
        def structural_argument_symmetry(
            self, streams: tuple[StreamProtocol, ...]
        ) -> ArgumentGroup:
            assert all(
                isinstance(stream, (DictSource, SourceNodeBase)) for stream in streams
            )
            self.calls += 1
            return super().argument_symmetry(streams)

    left = _source("left", False)
    right = _source("right", False, right=True)
    operator = StreamCheckingJoin()
    plain = operator(left, right)
    job = PipelineJob(name="custom_symmetry", database=InMemoryArrowDatabase())
    with job:
        _ = operator(left, right, label="joined")
    invocation = next(
        inv for inv in job._invocation_lut.values() if inv.label == "joined"
    )
    _ = job.run()
    path = tmp_path / "job.json"
    job.save(path)
    assert path.is_file()
    _ = left.content_hash(), right.content_hash()
    for element in (plain, invocation, job.nodes["joined"]):
        legacy = element.pipeline_hash()
        before = operator.calls
        assert element.pipeline_hash() == legacy
        for accessor in (
            element.node_hash,
            element.name_chain,
            element.source_chain,
        ):
            with pytest.raises(ValueError, match="undefined.*custom operator"):
                _ = accessor()
        assert operator.calls == before


def test_overlapping_identity_read_cannot_publish_stale_chain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cold reader cannot repopulate its memo with the old binding."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event, get_ident

    source = _source("reading", False)
    rebound = _source("rebound", False)
    job = PipelineJob(name="overlapping_read", database=InMemoryArrowDatabase())
    with job:
        source.select_data_columns(["x"], label="projection")
    result = job.nodes["projection"]
    computed, resume, binding = Event(), Event(), Event()
    main_thread = get_ident()
    original = result._compute_identity_chains  # pyright: ignore[reportPrivateUsage]  # Pause immediately before memo publication.

    def pause(walk: IdentityWalkProtocol) -> IdentityChains:
        chains = original(walk)
        if get_ident() != main_thread:
            computed.set()
            assert resume.wait(10)
        return chains

    def bind() -> None:
        binding.set()
        job.bind(sources={"reading": rebound})

    job.bind(sources={"reading": _source("reading_again", False)})
    monkeypatch.setattr(result, "_compute_identity_chains", pause)
    with ThreadPoolExecutor(2) as executor:
        first = executor.submit(result.source_chain)
        try:
            assert computed.wait(5)
            rebinding = executor.submit(bind)
            assert binding.wait(5)
            # A synchronized bind is allowed to wait for the in-flight reader.
            try:
                rebinding.result(timeout=1)
            except TimeoutError:
                pass
            else:
                assert (
                    result.source_chain()
                    == rebound.select_data_columns(["x"]).source_chain()
                )
        finally:
            resume.set()
        first.result(timeout=5)
        rebinding.result(timeout=5)
    assert result.source_chain() == rebound.select_data_columns(["x"]).source_chain()


def test_identity_memo_is_invalidated_before_binding_is_visible(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The new binding becomes visible after invalidation of dependent chains."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from orcapod.core.nodes.source_node import SourceJobNode

    source = _source("reading", False)
    rebound = _source("rebound", False)
    job = PipelineJob(name="binding_visibility", database=InMemoryArrowDatabase())
    with job:
        source.select_data_columns(["x"], label="projection")
    result = job.nodes["projection"]
    slot = job.nodes["reading"]
    assert isinstance(slot, SourceJobNode)
    assert result.source_chain() == source.select_data_columns(["x"]).source_chain()
    original = slot._invalidate_identity_chains  # pyright: ignore[reportPrivateUsage]  # Inspect the binding at the invalidation boundary.
    invalidating, resume = Event(), Event()

    def pause() -> None:
        invalidating.set()
        assert resume.wait(5)
        original()

    monkeypatch.setattr(slot, "_invalidate_identity_chains", pause)
    with ThreadPoolExecutor(1) as executor:
        bind = executor.submit(job.bind, sources={"reading": rebound})
        try:
            assert invalidating.wait(5)
            assert slot.bound_source is source
        finally:
            resume.set()
        bind.result(timeout=5)
    assert slot.bound_source is rebound
    assert result.source_chain() == rebound.select_data_columns(["x"]).source_chain()


def test_identity_entries_accept_canonical_semantic_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tagged extension payloads can include dictionaries and lists."""
    source = _source("reading", False)
    result = source.select_data_columns(["x"])
    source_entry, name_entry = ("mode", {"mode": "x"}), ("variant", ["variant"])
    monkeypatch.setattr(result, "_identity_entries", lambda: (source_entry, name_entry))
    for label, upstream, entry, chain in (
        (
            SOURCE_CHAIN_HASH_LABEL,
            source.source_chain(),
            source_entry,
            result.source_chain,
        ),
        (NAME_CHAIN_HASH_LABEL, source.name_chain(), name_entry, result.name_chain),
    ):
        expected = _chain(label, entry, upstream)
        assert chain() == expected
        assert chain() == expected


def test_name_entry_memo_respects_semantic_types_after_rebind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Python-equal tagged payloads can encode distinct semantic values."""
    source = _source("reading", False)
    job = PipelineJob(name="name_entrys", database=InMemoryArrowDatabase())
    with job:
        _ = source.select_data_columns(["x"], label="result")
    result = job.nodes["result"]
    term: bool | int = True
    monkeypatch.setattr(result, "_identity_entries", lambda: (None, ("test", term)))
    first = result.name_chain()
    term = 1
    job.bind({"reading": _source("rebound", False)})
    expected = _chain(
        NAME_CHAIN_HASH_LABEL, ("test", term), job.nodes["reading"].name_chain()
    )
    assert first != expected
    assert result.name_chain() == expected


def _join_source() -> DictSource:
    """Make a source with both tag-only and data-tag columns."""
    return DictSource(
        [{"k": 1, "x": 3, "y": 4}, {"k": 2, "x": 5, "y": 6}],
        tag_columns=["k", "x", "y"],
        tag_only_columns=["k"],
        source_id="a",
    )


def test_bound_slot_and_root_share_a_python_key() -> None:
    """A bound slot compares and hashes like its source, including inside Join."""
    from orcapod.operators import SelectDataColumns

    source = _join_source()
    pipeline = Pipeline(name="root_slot")
    with pipeline:
        SelectDataColumns(["x"])(SourceNode.from_stream(source, name="r"), label="keep")
    job = PipelineJob.from_pipeline(
        pipeline, database=InMemoryArrowDatabase(), sources={"r": source}
    )
    slot = job.nodes["r"]
    assert source == slot
    assert hash(source) == hash(slot)
    assert {source: 1}[slot] == 1
    assert Join()(source, slot).pipeline_hash() == Join()(slot, source).pipeline_hash()
    assert Join()(source, slot).pipeline_hash() != Join()(source).pipeline_hash()


def test_repeated_join_input_has_content_identity_and_captures() -> None:
    """The three identity chains retain both positions of a self-join."""
    source = _join_source()
    pod = Join()
    result = pod(source, source)
    structural_hasher = source.data_context.semantic_hasher
    assert result.pipeline_hash() == structural_hasher.hash_object(
        (pod, SymmetricGroup((source, source))),
        resolver=lambda obj: obj.pipeline_hash(structural_hasher),
    )
    assert result.source_chain() == _chain(
        SOURCE_CHAIN_HASH_LABEL, None, source.source_chain(), source.source_chain()
    )
    assert result.name_chain() == _chain(
        NAME_CHAIN_HASH_LABEL, None, source.name_chain(), source.name_chain()
    )
    assert result.content_hash() == SemanticAwarePythonHasher(
        hasher_id=CONTENT_HASH_LABEL
    ).hash_object((result.pipeline_hash(), result.source_chain()))
    job = PipelineJob(name="repeat", database=InMemoryArrowDatabase())
    with job:
        Join()(source, source, label="result")
    assert set(job.nodes) == {"a", "result"}


def test_loaded_partial_job_refreshes_unrecorded_function_content(
    tmp_path: Path,
) -> None:
    """A branch without a saved run hash needs live bindings for its content hash."""
    a = _source("a", False)
    b = _source("b", False, shift=100)
    pipeline = Pipeline(name="partial")
    with pipeline:
        add.pod(SourceNode.from_stream(a, name="present"), label="one")
        add.pod(SourceNode.from_stream(b, name="absent"), label="two")
    database = InMemoryArrowDatabase()
    job = PipelineJob.from_pipeline(pipeline, database=database, sources={"present": a})
    job.run()
    path = tmp_path / "partial.json"
    job.save(path)

    loaded = PipelineJob.load(path, database=database)
    restored = loaded.nodes["two"]
    assert loaded.nodes["one"].content_hash() == job.nodes["one"].content_hash()
    with pytest.raises(UnboundSourceError, match="unbound.*absent"):
        restored.content_hash()
    loaded.bind(sources={"absent": b})
    assert restored.content_hash() == SemanticAwarePythonHasher(
        hasher_id=CONTENT_HASH_LABEL
    ).hash_object((restored.pipeline_hash(), restored.source_chain()))
    job.bind(sources={"absent": b})
    assert restored.content_hash() == job.nodes["two"].content_hash()


@pytest.mark.parametrize("pipeline_kind", ["job", "pipeline"])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("case", ["nested", "flat"])
def test_capture_distinguishes_joins_by_multiplicity(
    case: str, reverse: bool, pipeline_kind: str
) -> None:
    """Capture retains Joins whose only difference is a repeat count."""
    a, b = _data_tags("a"), _data_tags("b")
    if case == "nested":
        captures = [("two", (a, a)), ("three", (a, a, a))]
    else:
        captures = [("two", (a, b)), ("more_b", (a, b, b))]
    if reverse:
        captures.reverse()
    graph = (
        PipelineJob(name="multiplicities", database=InMemoryArrowDatabase())
        if pipeline_kind == "job"
        else Pipeline(name="multiplicities")
    )
    with graph:
        first_label, first_inputs = captures[0]
        _ = Join()(*first_inputs, label=first_label)
        second_label, second_inputs = captures[1]
        _ = Join()(*second_inputs, label=second_label)
        # The same multiset again, in another order, is the recorded node.
        _ = Join()(*reversed(first_inputs), label="z_again")

    sources = {"a"} if case == "nested" else {"a", "b"}
    assert set(graph.nodes) == {first_label, second_label, *sources}
    assert len(graph.nodes[first_label].upstreams) == len(first_inputs)
    assert len(graph.nodes[second_label].upstreams) == len(second_inputs)
    assert (
        graph.nodes[first_label].pipeline_hash()
        != graph.nodes[second_label].pipeline_hash()
    )


def test_capture_keys_follow_a_rewired_join() -> None:
    """A key memo must pick up a changed repeat count through a held stream.

    Since ITL-1848 a captured input cannot be rewired (REWIRE-87; following it is
    ITL-1847): the rewire is refused and the graph keeps what it captured. A join
    rewired before any capture is captured with its new repeat count.
    """
    from orcapod.core.nodes.operator_node import OperatorNode
    from orcapod.errors import InconsistentSourceError

    a, b = _data_tags("a"), _data_tags("b")
    stream = OperatorNode(Join(), (a, b), label="external")
    graph = Pipeline("rewired")
    with graph:
        _ = stream.select_tag_columns(["region", "item"], label="original")
        with pytest.raises(InconsistentSourceError, match="ITL-1847"):
            stream.upstreams = (a, b, b)
    assert len(stream.upstreams) == 2
    assert "original" in graph.nodes

    fresh = OperatorNode(Join(), (a, b), label="fresh")
    fresh.upstreams = (a, b, b)
    other = Pipeline("rewired before capture")
    with other:
        _ = fresh.select_tag_columns(["region", "item"], label="rewired")
    assert len(other.nodes["rewired"].upstreams) == 1
    assert len(fresh.upstreams) == 3


@pytest.mark.parametrize("reverse", [False, True])
def test_nested_repeated_join_records_its_operands(reverse: bool) -> None:
    """A repeated Join inside another Join keeps its operand positions."""
    a, b = _data_tags("a"), _data_tags("b")
    job = PipelineJob(name="nested_repeat", database=InMemoryArrowDatabase())
    with job:
        two = Join()(a, a, label="two")
        operands = (b, two) if reverse else (two, b)
        joined = Join()(*operands, label="joined")

    node = job.nodes["joined"]
    invocation = next(
        inv for inv in job._invocation_lut.values() if inv.label == "joined"
    )
    assert invocation.pipeline_hash() == joined.pipeline_hash() == node.pipeline_hash()
    assert len(job.nodes["two"].upstreams) == 2
