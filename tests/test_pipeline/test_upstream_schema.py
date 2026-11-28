"""The upstream setters preserve the schemas of a wired node (ITL-1125)."""

from pathlib import Path
from typing import cast
from unittest.mock import MagicMock, call, patch

import pyarrow as pa
import pytest

from orcapod import Pipeline, PipelineJob, function_pod
from orcapod.core.function_pod import FunctionPod
from orcapod.core.nodes import (
    FunctionJobNode,
    FunctionNode,
    OperatorJobNode,
    OperatorNode,
    SourceNode,
)
from orcapod.core.operators import Index, Join, MapData, MergeJoin, SemiJoin
from orcapod.core.sources import DictSource, PollingSource
from orcapod.core.streams.arrow_table_stream import ArrowTableStream
from orcapod.databases import InMemoryArrowDatabase
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.system_constants import OPERATOR_DB_SCHEMA_VERSION
from orcapod.types import CacheMode, ColumnConfig, Cursor, Schema

_SYSTEM_TAGS = {"system_tags": True}


@function_pod(output_keys="total")
def _total(x: int | None, y: int | None) -> int:
    """Add the two data values."""
    return (x or 0) + (y or 0)


def _raw(
    x: int,
    reverse: bool,
    *,
    note: int | str | None = None,
    system_type: pa.DataType | None = None,
) -> ArrowTableStream:
    """Make a raw stream with two tags and two data columns."""
    items = [("id", 1), ("group", "a"), ("x", x), ("y", 5)]
    row = dict(reversed(items) if reverse else items)
    if note is not None:
        row["__note"] = note
    table = pa.Table.from_pylist([row])
    if system_type is not None:
        table = table.append_column("custom_id", pa.array([100], type=system_type))
    return ArrowTableStream(
        table,
        tag_columns=["group", "id"] if reverse else ["id", "group"],
        system_tag_columns=["custom_id"] if system_type is not None else [],
    )


class _PollingFeed:
    """A feed whose initial fetch may be empty and whose schema is optional."""

    def __init__(self, value: int | str | None, schema: Schema | None = None) -> None:
        self.value = value
        self._schema = schema
        self.polls = 0
        self.fetches = 0

    def identity(self) -> str:
        return "rewire-feed"

    def to_config(self) -> None:
        return None

    @classmethod
    def from_config(cls, config: dict[str, object]) -> "_PollingFeed":
        return cls(None)

    def schema(self) -> Schema | None:
        return self._schema

    async def poll(self, cursor: Cursor[int] | None = None) -> bool:
        self.polls += 1
        return self.value is not None and (cursor is None or cursor.value == 0)

    async def fetch(
        self, cursor: Cursor[int] | None = None
    ) -> tuple[Cursor[int], list[dict[str, int | str]]]:
        self.fetches += 1
        if self.value is None:
            return Cursor(value=0), []
        return Cursor(value=1), [{"id": 1, "group": "a", "x": self.value, "y": 5}]

    async def close(self) -> None:
        pass


@pytest.mark.parametrize("initial_value", [None, 4, "four"])
@pytest.mark.parametrize("kind", ["operator", "function"])
def test_rewiring_to_unpolled_source_does_not_fetch(
    kind: str, initial_value: int | str | None
) -> None:
    """A first batch cannot determine whether assignment is accepted."""
    before = DictSource(
        [{"id": 1, "group": "a", "x": 2, "y": 5}],
        tag_columns=["id", "group"],
        tag_only_columns=True,
    )
    feed = _PollingFeed(initial_value)
    after = PollingSource(feed, ["id", "group"], record_id_columns="id")
    if kind == "operator":
        node = OperatorJobNode(MapData({"x": "xx"}), (before,), label="step")
    else:
        pod = _total.pod
        assert isinstance(pod, FunctionPod)
        node = FunctionNode(pod, before, label="step")

    node.upstreams = (after,)

    assert node.upstreams == (after,)
    assert (feed.polls, feed.fetches) == (0, 0)
    if isinstance(node, OperatorJobNode) and initial_value is None:
        feed.value = 4
        node.run()
        assert node.as_table().column("xx").to_pylist() == [4]


def test_rewiring_refuses_different_declared_polling_schema_without_fetch() -> None:
    """A prior schema read makes a declared mismatch detectable without fetching."""
    before = DictSource(
        [{"id": 1, "group": "a", "x": 2, "y": 5}],
        tag_columns=["id", "group"],
        tag_only_columns=True,
    )
    feed = _PollingFeed("four", Schema({"id": int, "group": str, "x": str, "y": int}))
    after = PollingSource(feed, ["id", "group"], record_id_columns="id")
    _ = before.output_schema(columns=_SYSTEM_TAGS)
    _ = after.output_schema(columns=_SYSTEM_TAGS)
    node = OperatorNode(MapData({"x": "xx"}), (before,), label="step")

    with pytest.raises(ValueError, match=r"'step'.*different schema"):
        node.upstreams = (after,)

    assert node.upstreams == (before,)
    assert (feed.polls, feed.fetches) == (0, 0)


@pytest.mark.parametrize("source_kind", ["polling", "slot"])
@pytest.mark.parametrize("assignment", ["compatible", "incompatible", "wrong_arity"])
def test_rewiring_leaves_cold_source_schema_memos_untouched(
    source_kind: str, assignment: str
) -> None:
    """Assignments leave source schema memos as they were before the call."""
    tags = Schema(id=int, group=str)
    old_data = Schema(x=int, y=int)
    new_data = Schema(x=int if assignment == "compatible" else str, y=int)
    if source_kind == "polling":
        old_feed = _PollingFeed(4, Schema({**tags, **old_data}))
        new_feed = _PollingFeed(None, Schema({**tags, **new_data}))
        original = PollingSource(old_feed, ["id", "group"], record_id_columns="id")
        replacement = PollingSource(new_feed, ["id", "group"], record_id_columns="id")
        hash_memo = "_declared_schema_hash"
    else:
        original = SourceNode("original", tags, old_data)
        replacement = SourceNode("replacement", tags, new_data)
        hash_memo = "_schema_hash_str"

    if assignment == "wrong_arity":
        pod = _total.pod
        assert isinstance(pod, FunctionPod)
        node = FunctionNode(pod, original, label="step")
    else:
        node = OperatorNode(MapData({"x": "xx"}), (original,), label="step")
    memos = (hash_memo, "_output_schema_memo")
    for stream in (original, replacement):
        assert all(name not in vars(stream) for name in memos)

    if assignment == "wrong_arity":
        with pytest.raises(ValueError):
            node.upstreams = (replacement, original)
        assert node.upstreams[0] is original
    else:
        node.upstreams = (replacement,)
        assert node.upstreams[0] is replacement

    for stream in (original, replacement):
        assert all(name not in vars(stream) for name in memos)
    _ = replacement.output_schema(columns=_SYSTEM_TAGS)
    assert hash_memo in vars(replacement)


@pytest.mark.parametrize("known_schema", [False, True])
def test_function_rewiring_arity_error_includes_node_and_schemas(
    known_schema: bool,
) -> None:
    """Report the current and proposed inputs without fetching an unknown schema."""
    before = _raw(2, False)
    feed = _PollingFeed(None)
    after = (
        ArrowTableStream(pa.table({"id": [1], "new_value": [5]}), tag_columns=["id"])
        if known_schema
        else PollingSource(feed, ["id", "group"], record_id_columns="id")
    )
    _ = before.output_schema(columns=_SYSTEM_TAGS)
    if known_schema:
        _ = after.output_schema(columns=_SYSTEM_TAGS)
    pod = _total.pod
    assert isinstance(pod, FunctionPod)
    node = FunctionNode(pod, before, label="named")

    with pytest.raises(
        ValueError,
        match=r"'named'.*different upstream count.*current schemas.*'x'.*replacement schemas",
    ) as error:
        node.upstreams = (before, after)

    replacement_schema = str(error.value).split("replacement schemas", 1)[1]
    assert ("new_value" if known_schema else "unavailable") in replacement_schema
    assert node.upstreams == (before,)
    assert (feed.polls, feed.fetches) == (0, 0)


@pytest.mark.parametrize("wrong_arity", [False, True])
def test_rewiring_loaded_function_blueprint(tmp_path: Path, wrong_arity: bool) -> None:
    """A loaded function accepts one upstream on every assignment, as on main."""
    source = DictSource(
        [{"id": 1, "group": "a", "x": 2, "y": 5}],
        tag_columns=["id", "group"],
        tag_only_columns=True,
    )
    pipeline = Pipeline(name="rewire")
    with pipeline:
        _ = _total.pod(source, label="total")
    path = tmp_path / "pipeline.json"
    pipeline.save(path)
    loaded = Pipeline.load(path)
    node = loaded.nodes["total"]
    assert isinstance(node, FunctionNode)
    original = node.upstreams
    (predecessor,) = loaded.dag.predecessors(node)
    assert predecessor.output_schema(columns=_SYSTEM_TAGS) == source.output_schema(
        columns=_SYSTEM_TAGS
    )

    if wrong_arity:
        with pytest.raises(ValueError, match="FunctionPod can only have one upstream"):
            node.upstreams = ()
        assert node.upstreams == original
    else:
        node.upstreams = (source,)
        assert node.upstreams[0] is source
        different = DictSource(
            [{"id": 1, "group": "a", "x": "two", "y": 5}],
            tag_columns=["id", "group"],
            tag_only_columns=True,
        )
        node.upstreams = (different,)
        assert node.upstreams[0] is different


def test_rewiring_loaded_operator_blueprint(tmp_path: Path) -> None:
    """A loaded Index accepts both initial and subsequent assignments as on main."""
    source = DictSource(
        [{"id": 1, "group": "a", "x": [2], "y": 5}],
        tag_columns=["id", "group"],
        tag_only_columns=True,
    )
    pipeline = Pipeline(name="rewire")
    with pipeline:
        _ = Index("x", 0)(source, label="index")
    path = tmp_path / "pipeline.json"
    pipeline.save(path)
    loaded = Pipeline.load(path)
    node = loaded.nodes["index"]
    assert isinstance(node, OperatorNode)
    (predecessor,) = loaded.dag.predecessors(node)
    assert node.upstreams == ()
    schema = node.output_schema()

    node.upstreams = (predecessor,)

    assert node.upstreams[0] is predecessor
    assert node.output_schema() == schema
    different = DictSource(
        [{"id": 1, "group": "a", "x": [2], "y": "five"}],
        tag_columns=["id", "group"],
        tag_only_columns=True,
    )

    node.upstreams = (different,)

    assert node.upstreams[0] is different
    assert node.output_schema() == schema


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("kind", ["operator", "function"])
@pytest.mark.parametrize("blueprint", [False, True])
def test_rewiring_raw_stream_ignores_data_meta(
    kind: str, reverse: bool, blueprint: bool
) -> None:
    """A raw stream's data meta columns do not restrict a replacement."""
    before = _raw(4, reverse, note=8 if kind == "operator" else None)
    after = _raw(14, not reverse, note="replacement" if reverse else 18)
    _ = before.output_schema(columns=_SYSTEM_TAGS)
    _ = after.output_schema(columns=_SYSTEM_TAGS)
    if kind == "operator":
        node_class = OperatorNode if blueprint else OperatorJobNode
        node = node_class(MapData({"x": "xx", "y": "yy"}), (before,), label="step")
        expected = {"id": 1, "group": "a", "xx": 14, "yy": 5}
    else:
        pod = _total.pod
        assert isinstance(pod, FunctionPod)
        if blueprint:
            node = FunctionNode(pod, before, label="step")
        else:
            node = FunctionJobNode(
                pod, before, label="step", pipeline_database=InMemoryArrowDatabase()
            )
        expected = {"id": 1, "group": "a", "total": 19}

    node.upstreams = (after,)

    assert node.upstreams == (after,)
    tag, data = node.output_schema()
    assert set(tag) | set(data) == set(expected)
    if isinstance(node, (OperatorJobNode, FunctionJobNode)):
        node.run()
        assert node.as_table().to_pylist() == [expected]


@pytest.mark.parametrize("reverse", [False, True])
def test_rewiring_accepts_undeclared_system_tag_arrow_width(reverse: bool) -> None:
    """The declared schema does not expose a system-tag field's Arrow width."""
    before = _raw(4, reverse, system_type=pa.int32())
    after = _raw(14, not reverse, system_type=pa.int64())
    assert before.output_schema(columns=_SYSTEM_TAGS) == after.output_schema(
        columns=_SYSTEM_TAGS
    )
    node = OperatorJobNode(MapData({"x": "xx", "y": "yy"}), (before,), label="step")
    assert (
        before.as_table(columns=_SYSTEM_TAGS).schema.field("_tag_custom_id").type
        == pa.int32()
    )
    assert (
        after.as_table(columns=_SYSTEM_TAGS).schema.field("_tag_custom_id").type
        == pa.int64()
    )

    node.upstreams = (after,)

    assert node.upstreams[0] is after
    _ = node.run()
    assert node.as_table().column("xx").to_pylist() == [14]


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    "orchestrator", [None, SyncPipelineOrchestrator, AsyncPipelineOrchestrator]
)
def test_rewiring_join_accepts_permuted_operands(
    orchestrator: type[SyncPipelineOrchestrator]
    | type[AsyncPipelineOrchestrator]
    | None,
    reverse: bool,
) -> None:
    """Swapping the same operands preserves the prediction, identity and stored rows."""
    tags = [("id", 1), ("group", "a")]
    rows = [[*tags, ("x", 4), ("y", 5)], [*tags, ("q", 8), ("z", 9)]]
    if reverse:
        rows = [list(reversed(row)) for row in reversed(rows)]
        tags.reverse()
    sources = [
        DictSource(
            [dict(row)],
            tag_columns=[name for name, _ in tags],
            tag_only_columns=True,
        )
        for row in rows
    ]
    db = InMemoryArrowDatabase()
    pipeline = (
        Pipeline(name="rewire")
        if orchestrator is None
        else PipelineJob(name="rewire", database=db)
    )
    with pipeline:
        _ = Join()(*sources, label="join")
    node = pipeline.nodes["join"]
    assert isinstance(node, (OperatorNode, OperatorJobNode))
    if isinstance(node, OperatorJobNode):
        node.attach_databases(db, CacheMode.LOG)
    replacements = tuple(reversed(node.upstreams))
    schema = node.output_schema(columns=_SYSTEM_TAGS)
    pipeline_hash = node.pipeline_hash()
    path = node.node_identity_path if isinstance(node, OperatorJobNode) else None

    node.upstreams = replacements

    assert all(
        old is new for old, new in zip(node.upstreams, replacements, strict=True)
    )
    assert node.output_schema(columns=_SYSTEM_TAGS) == schema
    assert node.pipeline_hash() == pipeline_hash
    if orchestrator is not None:
        assert isinstance(pipeline, PipelineJob)
        assert isinstance(node, OperatorJobNode)
        assert node.node_identity_path == path
        assert pipeline.run(orchestrator=orchestrator()).ok
        assert node.as_source().as_table().to_pylist() == [
            {"id": 1, "group": "a", "x": 4, "y": 5, "q": 8, "z": 9}
        ]


@pytest.mark.parametrize("reverse", [False, True])
def test_rewiring_join_accepts_permutation_with_replacement(reverse: bool) -> None:
    """A permuted LOG Join writes the replacement's rows at the expected path."""
    tags = [("id", 1), ("group", "a")]
    if reverse:
        tags.reverse()

    def source(name: str, columns: tuple[str, str], value: int) -> DictSource:
        row = [*tags, *((column, value) for column in columns)]
        return DictSource(
            [dict(reversed(row) if reverse else row)],
            tag_columns=[key for key, _ in tags],
            tag_only_columns=True,
            source_id=name,
        )

    left = source("left", ("x", "y"), 2)
    replacement = source("replacement", ("x", "y"), 20)
    right = source("right", ("q", "z"), 3)
    db = InMemoryArrowDatabase()
    node = OperatorJobNode(
        Join(),
        (left, right),
        label="join",
        pipeline_database=db,
        cache_mode=CacheMode.LOG,
    )
    fresh = OperatorJobNode(Join(), (right, replacement), label="fresh")
    path = node.node_identity_path
    schema = node.output_schema(columns=_SYSTEM_TAGS)
    assert schema == fresh.output_schema(columns=_SYSTEM_TAGS)
    assert node.pipeline_hash() == fresh.pipeline_hash()

    node.upstreams = (right, replacement)

    assert node.upstreams[0] is right
    assert node.upstreams[1] is replacement
    assert node.output_schema(columns=_SYSTEM_TAGS) == schema
    assert node.pipeline_hash() == fresh.pipeline_hash()
    assert node.node_identity_path == fresh.node_identity_path == path
    node.run()
    assert db.get_table_schema(path + (OPERATOR_DB_SCHEMA_VERSION,)) is not None
    assert node.as_source().as_table().to_pylist() == [
        {"id": 1, "group": "a", "x": 20, "y": 20, "q": 3, "z": 3}
    ]


def test_rewiring_join_permutation_does_not_hash_nested_raw_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cold nested Join's pipeline hash can require hashing the raw input rows."""

    def inner(value: int) -> OperatorNode:
        left = ArrowTableStream(
            pa.table({"id": [1], "group": ["a"], "x": [value], "y": [2]}),
            tag_columns=["id", "group"],
        )
        right = ArrowTableStream(
            pa.table({"id": [1], "group": ["a"], "q": [3], "z": [4]}),
            tag_columns=["id", "group"],
        )
        return OperatorNode(Join(), (left, right), label="inner")

    original = inner(1)
    replacement = inner(20)
    right = DictSource(
        [{"id": 1, "group": "a", "r": 8, "s": 9}],
        tag_columns=["id", "group"],
        tag_only_columns=True,
    )
    node = OperatorNode(Join(), (original, right), label="outer")

    def require_no_rows(self: ArrowTableStream) -> pa.Table:
        raise AssertionError("The setter hashed raw input rows")

    monkeypatch.setattr(ArrowTableStream, "_identity_table", require_no_rows)
    node.upstreams = (right, replacement)

    assert node.upstreams[0] is right
    assert node.upstreams[1] is replacement


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    "orchestrator", [SyncPipelineOrchestrator, AsyncPipelineOrchestrator]
)
def test_refused_multi_input_rewire_preserves_job_output(
    orchestrator: type[SyncPipelineOrchestrator] | type[AsyncPipelineOrchestrator],
    reverse: bool,
) -> None:
    """A refusal leaves both real job paths able to write the original output."""
    tags = [("id", 1), ("group", "a")]
    rows = [[*tags, ("x", 4), ("y", 5)], [*tags, ("q", 8), ("z", 9)]]
    if reverse:
        rows = [list(reversed(row)) for row in reversed(rows)]
        tags.reverse()
    sources = [
        DictSource(
            [dict(row)],
            tag_columns=[name for name, _ in tags],
            tag_only_columns=["id"] if reverse else True,
            source_id=f"src_{index}",
        )
        for index, row in enumerate(rows)
    ]
    db = InMemoryArrowDatabase()
    job = PipelineJob(name="rewire", database=db)
    with job:
        joined = Join()(*sources, label="join")
        mapped_columns = [("x", "xx"), ("q", "qq")]
        if reverse:
            mapped_columns.reverse()
        MapData(dict(mapped_columns))(joined, label="mapped")
    node, downstream = job.nodes["join"], job.nodes["mapped"]
    assert isinstance(node, OperatorJobNode)
    assert isinstance(downstream, OperatorJobNode)
    downstream.attach_databases(db, CacheMode.LOG)
    upstreams = node.upstreams
    first_replacement = next(
        source
        for source in sources
        if source.output_schema() == upstreams[0].output_schema()
    )
    assert first_replacement is not upstreams[0]
    schema = downstream.output_schema(columns=_SYSTEM_TAGS)
    pipeline_hash = downstream.pipeline_hash()
    path = downstream.node_identity_path

    with pytest.raises(ValueError, match=r"'join'.*different schema multiset"):
        node.upstreams = (first_replacement, upstreams[0])

    assert node.upstreams is upstreams
    assert downstream.output_schema(columns=_SYSTEM_TAGS) is schema
    assert downstream.pipeline_hash() == pipeline_hash
    assert downstream.node_identity_path == path
    assert job.run(orchestrator=orchestrator()).ok
    expected = {"id": 1, "group": "a", "xx": 4, "y": 5, "qq": 8, "z": 9}
    assert downstream.as_table().to_pylist() == [expected]
    stored = db.get_table_schema(path + (OPERATOR_DB_SCHEMA_VERSION,))
    assert stored is not None
    assert set(expected) <= set(stored.names)
    assert downstream.as_source().as_table().to_pylist() == [expected]


def test_rewiring_refuses_a_different_input_count() -> None:
    """Adding a Join input adds a system-tag pair even if its user schema matches."""
    sources = tuple(
        DictSource(
            [{"id": 1, "group": "a"}],
            tag_columns=["id", "group"],
            tag_only_columns=False,
            source_id=name,
        )
        for name in ("left", "right")
    )
    for source in sources:
        _ = source.output_schema(columns=_SYSTEM_TAGS)
    node = OperatorJobNode(Join(), sources[:1], label="step")
    original = node.upstreams

    with pytest.raises(ValueError, match="'step'.*different upstream count"):
        node.upstreams = sources

    assert node.upstreams is original


def test_rewiring_join_accepts_permuted_filter_replacement() -> None:
    """A same-schema Filter can replace either position of a permuted Join."""
    left = DictSource(
        [{"id": 1, "group": "a", "x": 1, "y": 2}],
        tag_columns=["id", "group"],
        tag_only_columns=True,
    )
    right = DictSource(
        [{"id": 1, "group": "a", "q": 3, "z": 4}],
        tag_columns=["id", "group"],
        tag_only_columns=True,
    )
    job = PipelineJob(name="filter")
    with job:
        _ = left.filter(id=1, label="filtered")
    filtered = job.nodes["filtered"]
    assert isinstance(filtered, OperatorJobNode)
    assert left.output_schema(columns=_SYSTEM_TAGS) == filtered.output_schema(
        columns=_SYSTEM_TAGS
    )

    schemas: list[tuple[Schema, Schema]] = []
    rows: list[list[dict[str, object]]] = []
    for replacements in ((filtered, right), (right, filtered)):
        node = OperatorJobNode(
            Join(),
            (left, right),
            label="join",
            pipeline_database=InMemoryArrowDatabase(),
            cache_mode=CacheMode.LOG,
        )
        node.upstreams = replacements
        _ = node.run()
        schemas.append(node.output_schema(columns=_SYSTEM_TAGS))
        rows.append(node.as_table().to_pylist())

    assert schemas[0] == schemas[1]
    assert (
        rows[0] == rows[1] == [{"id": 1, "group": "a", "x": 1, "y": 2, "q": 3, "z": 4}]
    )


def test_rewiring_below_cold_merge_join_does_not_read_arrow_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Typing a replacement cannot run a MergeJoin or hash its nested raw inputs."""

    def merge(value: int) -> OperatorNode:
        left = _raw(value, False)
        right = ArrowTableStream(
            pa.table({"id": [1], "group": ["a"], "q": [3], "z": [4]}),
            tag_columns=["id", "group"],
        )
        inner = OperatorNode(Join(), (left, right), label="inner")
        last = ArrowTableStream(
            pa.table({"id": [1], "group": ["a"], "h": [8], "k": [9]}),
            tag_columns=["id", "group"],
        )
        return OperatorNode(MergeJoin(), (inner, last), label="middle")

    node = OperatorNode(MapData({"x": "xx"}), (merge(1),), label="map")
    replacement = merge(20)

    def require_no_hash(self: ArrowTableStream) -> pa.Table:
        raise AssertionError("The setter hashed raw input rows")

    def require_no_table(self: ArrowTableStream, **columns: object) -> pa.Table:
        raise AssertionError("The setter materialized an Arrow table")

    monkeypatch.setattr(ArrowTableStream, "_identity_table", require_no_hash)
    monkeypatch.setattr(ArrowTableStream, "as_table", require_no_table)
    node.upstreams = (replacement,)

    assert node.upstreams[0] is replacement


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("refused", [False, True])
def test_rewiring_probe_does_not_memoize_upstream_schema(
    reverse: bool, refused: bool
) -> None:
    """An assignment cannot warm a schema prediction on an upstream Filter."""
    left_data = [("id", 1), ("group", "a"), ("x", 4), ("y", 5)]
    right_data = [("id", 1), ("group", "a"), ("q", 8), ("z", 9)]
    tags = ["group", "id"] if reverse else ["id", "group"]
    left = DictSource(
        [dict(reversed(left_data) if reverse else left_data)],
        tag_columns=tags,
        tag_only_columns=True,
        source_id="left",
    )
    right = DictSource(
        [dict(reversed(right_data) if reverse else right_data)],
        tag_columns=tags,
        tag_only_columns=True,
        source_id="right",
    )
    with PipelineJob(name="cold_schemas") as job:
        semi = SemiJoin()(left, right, label="semi")
        middle = semi.filter(id=1, label="middle")
        _ = middle.filter(id=1, label="tail")

    semi = job.nodes["semi"]
    middle = job.nodes["middle"]
    tail = job.nodes["tail"]
    assert isinstance(semi, OperatorJobNode)
    assert isinstance(middle, OperatorJobNode)
    assert isinstance(tail, OperatorJobNode)
    original = tail.upstreams
    if refused:
        with pytest.raises(ValueError, match="different schema"):
            tail.upstreams = (right,)
        assert tail.upstreams is original
    else:
        tail.upstreams = original

    semi.upstreams = tuple(reversed(semi.upstreams))

    assert set(semi.output_schema(columns=_SYSTEM_TAGS)[1]) == {"q", "z"}
    assert set(middle.output_schema(columns=_SYSTEM_TAGS)[1]) == {"q", "z"}
    with pytest.raises(ValueError, match="different schema"):
        tail.upstreams = (left,)
    assert tail.upstreams is original
    tail.upstreams = (right,)
    assert tail.upstreams[0] is right


def _tag_by_rewire_sources(reverse: bool) -> tuple[DictSource, DictSource]:
    """Build two tagged sources with disjoint data columns."""
    left_items = [("id", 1), ("group", "a"), ("x", 4), ("y", 5)]
    right_items = [("id", 1), ("group", "a"), ("q", 8), ("z", 9)]
    tags = ["group", "id"] if reverse else ["id", "group"]
    left = DictSource(
        [dict(reversed(left_items) if reverse else left_items)],
        tag_columns=tags,
        tag_only_columns=True,
        source_id="left",
    )
    right = DictSource(
        [dict(reversed(right_items) if reverse else right_items)],
        tag_columns=tags,
        tag_only_columns=True,
        source_id="right",
    )
    return left, right


@pytest.mark.parametrize("kind", ["filter", "function"])
def test_rewiring_repairs_tail_below_a_stale_tag_by(kind: str) -> None:
    """A stale TagBy prediction cannot block a repair that runs successfully."""
    left, right = _tag_by_rewire_sources(False)
    with PipelineJob(name="repair") as job:
        semi = SemiJoin()(left, right, label="semi")
        tagged = semi.tag_by("x", label="tagged")
        if kind == "filter":
            _ = tagged.filter(id=1, label="tail")
        else:
            _ = _total.pod(tagged, strict_columns=True, label="tail")
        _ = left.tag_by("x", label="replacement")

    semi = job.nodes["semi"]
    tail = job.nodes["tail"]
    replacement = job.nodes["replacement"]
    assert isinstance(semi, OperatorJobNode)
    assert isinstance(tail, (OperatorJobNode, FunctionJobNode))
    semi.upstreams = tuple(reversed(semi.upstreams))
    assert set(semi.output_schema()[1]) == {"q", "z"}

    tail.upstreams = (replacement,)

    assert tail.upstreams == (replacement,)
    if kind == "filter":
        assert set(tail.output_schema()[1]) == {"x", "y"}
        assert tail.run().table.to_pylist() == [{"id": 1, "group": "a", "x": 4, "y": 5}]
    else:
        assert set(tail.output_schema()[1]) == {"total"}
        assert tail.run().table.to_pylist() == [
            {"id": 1, "group": "a", "x": 4, "total": 9}
        ]


@pytest.mark.parametrize("kind", ["unary", "binary", "variadic"])
@pytest.mark.parametrize("reverse", [False, True])
def test_rewiring_operator_matches_main_when_schema_read_fails(
    kind: str, reverse: bool
) -> None:
    """Main accepts assignment with an unreadable old or replacement declaration."""
    left, right = _tag_by_rewire_sources(reverse)
    with PipelineJob(name="unavailable_operator_schema") as job:
        semi = SemiJoin()(left, right, label="semi")
        tagged = semi.tag_by("x", label="tagged")
        if kind == "unary":
            _ = tagged.filter(id=1, label="tail")
        elif kind == "binary":
            _ = SemiJoin()(tagged, right, label="tail")
        else:
            _ = Join()(tagged, right, label="tail")
        _ = left.tag_by("x", label="replacement")

    semi = job.nodes["semi"]
    tail = job.nodes["tail"]
    replacement = job.nodes["replacement"]
    assert isinstance(semi, OperatorJobNode)
    assert isinstance(tail, OperatorJobNode)
    original = tail.upstreams
    repaired = (replacement, *original[1:])
    semi.upstreams = tuple(reversed(semi.upstreams))

    tail.upstreams = repaired
    assert tail.upstreams == repaired

    tail.upstreams = original
    assert tail.upstreams == original


@pytest.mark.parametrize("swapped", [False, True])
def test_rewiring_with_an_unavailable_schema_skips_the_whole_comparison(
    swapped: bool,
) -> None:
    """An unpolled operand makes the multiset unavailable in either order."""
    before = _raw(2, False)
    bad = ArrowTableStream(
        pa.table({"id": [1], "group": ["a"], "x": ["four"], "y": [5]}),
        tag_columns=["id", "group"],
    )
    feed = _PollingFeed(4)
    opaque = PollingSource(feed, ["id", "group"], record_id_columns="id")
    right = DictSource(
        [{"id": 1, "group": "a", "q": 3, "z": 4}],
        tag_columns=["id", "group"],
        tag_only_columns=True,
    )
    node = OperatorNode(Join(), (before, right), label="join")
    node.upstreams = (before, opaque)
    replacements = (opaque, bad) if swapped else (bad, opaque)

    node.upstreams = replacements

    assert node.upstreams is replacements
    assert (feed.polls, feed.fetches) == (0, 0)

    node.upstreams = (opaque,)

    assert node.upstreams[0] is opaque
    assert (feed.polls, feed.fetches) == (0, 0)


def test_rewiring_only_requests_declared_output_schemas(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Only the schema read is attempted, and assignment never converts Arrow types."""
    current = _raw(2, False)
    compatible = _raw(4, True)
    incompatible = ArrowTableStream(
        pa.table({"id": [1], "group": ["a"], "x": ["four"], "y": [5]}),
        tag_columns=["id", "group"],
    )
    cold = ArrowTableStream(
        pa.table(
            {
                "id": [1],
                "group": ["a"],
                "x": [4],
                "y": [5],
                "__note": pa.array([0], type=pa.duration("ms")),
            }
        ),
        tag_columns=["id", "group"],
    )
    for stream in (current, compatible, incompatible):
        _ = stream.output_schema(columns=_SYSTEM_TAGS)

    converter = current.data_context.type_converter
    for replacement, refused in (
        (compatible, False),
        (incompatible, True),
        (cold, False),
    ):
        old_spy = MagicMock(spec_set=StreamProtocol, wraps=current)
        new_spy = MagicMock(spec_set=StreamProtocol, wraps=replacement)
        original = (cast(StreamProtocol, old_spy),)
        proposed = (cast(StreamProtocol, new_spy),)
        node = OperatorNode(MapData({"x": "xx"}), original, label="step")
        old_spy.reset_mock()
        with (
            caplog.at_level("DEBUG"),
            patch.object(
                converter,
                "arrow_schema_to_python_schema",
                wraps=converter.arrow_schema_to_python_schema,
            ) as convert,
        ):
            caplog.clear()
            if refused:
                with pytest.raises(ValueError, match="different schema multiset"):
                    node.upstreams = proposed
            else:
                node.upstreams = proposed

            convert.assert_not_called()
        assert not caplog.records
        assert node.upstreams is (original if refused else proposed)
        for spy in (old_spy, new_spy):
            assert spy.mock_calls == [
                call.output_schema(columns=ColumnConfig(system_tags=True))
            ]
