"""Outputs held as rows, built where a successor reads them (ITL-1347; Codex on PR #485).

On every route where building a node's output from its whole table is not provably
``main``'s result, the node hands on its rows (``RowsOnRead``), built by ``main``'s row
path where the sync orchestrator gives them to a successor (``at_edge``). So the
order, the error and the moment it surfaces are ``main``'s: a narrower bind, a source
whose whole-table build is unavailable (its rows read once), a held node. A leaf
nobody reads is never built.
"""

from __future__ import annotations

from typing import Any, cast

import pyarrow as pa
import pytest

from orcapod import PipelineJob
from orcapod.core.streams import ArrowTableStream
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import InputValidationError
from orcapod.operators import Batch
from orcapod.pipeline.dag import OrcaDAG
from orcapod.pipeline.sync_orchestrator import SyncPipelineOrchestrator
from orcapod.sources import ArrowTableSource, DictSource
from orcapod.types import CacheMode
from tests.test_core.operators.test_row_built_form import (
    _NESTED,  # pyright: ignore[reportPrivateUsage]  # the shared provenance fixtures
    _NodeEvents,  # pyright: ignore[reportPrivateUsage]
    _source,  # pyright: ignore[reportPrivateUsage]
    _source_table,  # pyright: ignore[reportPrivateUsage]
    _with_source_x,  # pyright: ignore[reportPrivateUsage]
)

# PolarsFilter is built here on purpose; the warning of every construction is tested in
# test_polars_filter_warning.py (ITL-1296).
pytestmark = pytest.mark.filterwarnings("ignore::orcapod.errors.PolarsFilterWarning")

_UNCONVERTIBLE = pa.large_list(_NESTED)


def _unconvertible() -> ArrowTableStream:
    """Tokens ``[[], [[]]]``, three list levels deep: no value shows that type.

    Before ITL-1491 a row typed each token from its value, so building these rows
    into one table raised ``ArrowTypeError``. The rows now keep the stream's type.
    """
    return _with_source_x([[[], [[]]], [[], [[]]]], _UNCONVERTIBLE)


def _plain() -> DictSource:
    return DictSource(
        [{"k": 1, "x": 1}, {"k": 2, "x": 2}],
        tag_columns=["k"],
        tag_only_columns=True,
        source_id="s",
    )


# ``x`` as ``_unconvertible`` has it: the three list layers of its token (the
# token-shape rule, ITL-1491: a list token needs list data of the same layers).
NestedX = list[list[list[int]]]


def _nested() -> Any:
    """The source whose slot ``_unconvertible`` is bound to: ``x`` three lists deep."""
    return _source(_UNCONVERTIBLE)


def test_a_bound_raw_source_with_nested_tokens_reads_its_rows_once() -> None:
    """A bound raw stream with nested tokens: its rows are read once, when it runs,
    and the run completes: the successor's edge builds the rows into one table with
    the stream's token type (ITL-1491; it used to raise the rows' ``ArrowTypeError``
    there, after the source's end, as on ``main``)."""
    job = PipelineJob(name="read_once", database=InMemoryArrowDatabase())
    with job:
        Batch(batch_size=2)(
            _nested().select_data_columns(["x"], label="selected"), label="batched"
        )
    source: Any = _unconvertible()
    reads: list[int] = []
    read = source.iter_data

    def counted() -> Any:
        reads.append(1)
        return read()

    source.iter_data = counted
    job.bind(sources={"s": source})
    observer = _NodeEvents()
    job.run(observer=observer)
    assert len(reads) == 1
    assert observer.events == [
        (event, label)
        for label in ("s", "selected", "batched")
        for event in ("start", "end")
    ]
    batched = job.nodes["batched"].as_table(columns={"source": True})
    assert batched.schema.field("_source_x").type == pa.large_list(_UNCONVERTIBLE)
    assert batched.column("_source_x").to_pylist() == [[[[], [[]]], [[], [[]]]]]


def test_a_fallback_source_nobody_reads_completes() -> None:
    """A source whose rows cannot be built, as a leaf of a direct sync run: it completes.

    ``main`` never rebuilt a leaf's rows; neither does the branch (``RowsOnRead``).
    """
    job = PipelineJob(name="leaf", database=InMemoryArrowDatabase())
    with job:
        _nested().select_data_columns(["x"], label="selected")
    job.bind(sources={"s": _unconvertible()})
    dag: OrcaDAG[Any] = OrcaDAG()
    dag.add_node(job.nodes["s"])
    observer = _NodeEvents()
    SyncPipelineOrchestrator().run(dag, observer=observer, materialize_results=False)
    assert observer.events == [("start", "s"), ("end", "s")]


def test_a_narrower_raw_bind_keeps_the_slots_system_tag_order() -> None:
    """A raw stream whose system tags are record id then source id, bound narrower.

    ``main`` gives each row the slot's order (source id, then record id); so do the
    kept and the raw stored tables (Codex on PR #485, round 3).
    """
    from orcapod.system_constants import constants

    table = _source_table()
    source_id = next(n for n in table.column_names if "source_id" in n)
    record_id = next(n for n in table.column_names if "record_id" in n)
    others = [n for n in table.column_names if n not in (source_id, record_id)]
    reversed_pair = table.select([*others, record_id, source_id])
    raw = ArrowTableStream._from_derived_table(reversed_pair, tag_columns=["k"])

    database = InMemoryArrowDatabase()
    job = PipelineJob(name="reversed_pair", database=database)
    with job:
        declared = DictSource(
            [{"k": 1, "x": 1}, {"k": 2, "x": None}],
            tag_columns=["k"],
            tag_only_columns=True,
            source_id="s",
        )
        Batch(batch_size=2)(declared, label="batched")
    job.nodes["batched"].attach_databases(
        pipeline_database=database.at("log"), cache_mode=CacheMode.LOG
    )
    job.bind(sources={"s": raw})
    job.run()
    node = job.nodes["batched"]
    kept = node.as_table(columns={"system_tags": True}).column_names
    system_tags = [n for n in kept if n.startswith(constants.SYSTEM_TAG_PREFIX)]
    assert ["source_id" in n for n in system_tags] == [True, False]
    stored = node.get_all_records(columns={"system_tags": True})
    assert stored is not None
    stored_tags = [
        n for n in stored.column_names if n.startswith(constants.SYSTEM_TAG_PREFIX)
    ]
    assert ["source_id" in n for n in stored_tags] == [True, False]


def test_a_narrower_bind_is_described_from_its_declared_schema() -> None:
    """A narrower bind's description never places columns: its types are undeclared.

    With one data-tag among two tags (ITL-1366's input), the description does not
    raise; ``arrow_types_declared`` is false (Codex on PR #485, round 3).
    """
    table = pa.table(
        {
            "x": pa.array([1, 2], pa.int64()),
            "k": pa.array([5, 6], pa.int64()),
            "j": pa.array([3, 4], pa.int64()),
            "y": pa.array([7.5, 8.5], pa.float64()),
        }
    )

    def source(nullable_x: bool) -> ArrowTableSource:
        fields = [f.with_nullable(f.name == "x" and nullable_x) for f in table.schema]
        return ArrowTableSource(
            table.cast(pa.schema(fields)),
            tag_columns=["j", "k"],
            tag_only_columns=("j",),
            source_id="s",
        )

    job = PipelineJob(name="narrower_description", database=InMemoryArrowDatabase())
    with job:
        source(True).select_data_columns(["y", "x"], label="selected")
    slot = next(label for label in job.nodes if label != "selected")
    job.bind(sources={slot: source(False)})
    node = job.nodes[slot]
    schema = node.arrow_schema()
    assert not node.arrow_types_declared
    assert set(node.keys()[0]) <= set(schema.names)


def test_a_narrower_bind_channel_delivers_its_rows() -> None:
    """The source node's channel carries its rows: ITL-1366's input, which ``main``
    completes since 4d192bfc (a tag schema in tag order, #486).

    ``open_channel()`` reads the node's output, the rows built when read: the table of
    the node's rows by ``main``'s row path.
    """
    from orcapod.core.operators.static_output_pod import StaticOutputOperatorPod

    import asyncio

    table = pa.table(
        {
            "x": pa.array([1, 2], pa.int64()),
            "k": pa.array([5, 6], pa.int64()),
            "j": pa.array([3, 4], pa.int64()),
            "y": pa.array([7.5, 8.5], pa.float64()),
        }
    )

    def source(nullable_x: bool) -> ArrowTableSource:
        fields = [f.with_nullable(f.name == "x" and nullable_x) for f in table.schema]
        return ArrowTableSource(
            table.cast(pa.schema(fields)),
            tag_columns=["j", "k"],
            tag_only_columns=("j",),
            source_id="s",
        )

    job = PipelineJob(name="narrower_channel", database=InMemoryArrowDatabase())
    with job:
        source(True).select_data_columns(["y", "x"], label="selected")
    slot = next(label for label in job.nodes if label != "selected")
    job.bind(sources={slot: source(False)})
    node: Any = job.nodes[slot]
    batches = asyncio.run(node.open_channel().collect())
    delivered = pa.Table.from_batches(batches)
    expected = StaticOutputOperatorPod._rows_to_table(list(node.iter_data()))[0]  # pyright: ignore[reportPrivateUsage]  # main's row path
    assert delivered.column_names == expected.column_names
    assert delivered.to_pylist() == expected.to_pylist()


def _replay_job(database: InMemoryArrowDatabase, *, with_successor: bool) -> Any:
    """``source -> select x`` with the select node replaying from ``database``."""
    job = PipelineJob(name="replay_odd", database=InMemoryArrowDatabase())
    with job:
        selected = _nested().select_data_columns(["x"], label="selected")
        if with_successor:
            Batch(batch_size=2)(selected, label="batched")
    job.nodes["selected"].attach_databases(
        pipeline_database=database, cache_mode=CacheMode.REPLAY
    )
    return job


@pytest.mark.parametrize("with_successor", [False, True], ids=["leaf", "successor"])
def test_replay_of_a_table_the_whole_table_build_cannot_use(
    with_successor: bool,
) -> None:
    """REPLAY of a stored table with nested tokens hands on its rows.

    The node ends as usual and a leaf completes (Codex on PR #485, round 3). A
    successor builds the rows with the stored token type and completes too
    (ITL-1491; its edge used to raise the rows' ``ArrowTypeError``).
    """
    logged = InMemoryArrowDatabase()
    job = PipelineJob(name="replay_odd", database=InMemoryArrowDatabase())
    with job:
        _nested().select_data_columns(["x"], label="selected")
    node: Any = job.nodes["selected"]
    node.attach_databases(pipeline_database=logged, cache_mode=CacheMode.LOG)
    job.run()
    path = node._stored_table_path  # pyright: ignore[reportPrivateUsage]  # the table to seed
    stored = logged.get_all_records(path, record_id_column="__record_id")
    assert stored is not None
    position = stored.schema.get_field_index("_source_x")
    odd = stored.set_column(
        position,
        pa.field("_source_x", _UNCONVERTIBLE, nullable=True),
        pa.array([[[], [[]]]] * stored.num_rows, _UNCONVERTIBLE),
    )
    seeded = InMemoryArrowDatabase()
    seeded.add_records(path, odd, record_id_column="__record_id")

    replay = _replay_job(seeded, with_successor=with_successor)
    observer = _NodeEvents()
    replay.run(observer=observer)
    assert ("end", "selected") in observer.events
    if with_successor:
        assert ("end", "batched") in observer.events
        batched = replay.nodes["batched"].as_table(columns={"source": True})
        assert batched.schema.field("_source_x").type == pa.large_list(_UNCONVERTIBLE)
        assert batched.column("_source_x").to_pylist() == [
            [[[], [[]]]] * stored.num_rows
        ]


# ── round 4: the boundary of the eager route, and the lazy output itself ──────


DELIVERED: list[Any] = []


def _deliver(x: NestedX, ctx: Any) -> None:
    DELIVERED.append(x[0][0][0])


def _leaf_run(job: PipelineJob, label: str) -> _NodeEvents:
    """Run only ``label`` (a source node), as a leaf of a direct sync DAG."""
    dag: OrcaDAG[Any] = OrcaDAG()
    dag.add_node(job.nodes[label])
    observer = _NodeEvents()
    SyncPipelineOrchestrator().run(dag, observer=observer, materialize_results=False)
    return observer


def test_a_bound_tap_stream_delivers_every_row_as_main_does() -> None:
    """A side-effect stream bound to a slot is not a library source kind: its rows.

    The node iterates it as ``main`` did, delivering every row, and a leaf completes
    (Codex on PR #485, round 4: the eager route read ``as_table()`` instead).
    """
    from orcapod.side_effects import tap_pod

    tap: Any = tap_pod(_deliver)
    DELIVERED.clear()
    raw = _with_source_x([[[], [[]]], [[], [[]]]], _UNCONVERTIBLE)
    tapped: Any = tap.process(raw)
    job = PipelineJob(name="tap_bound", database=InMemoryArrowDatabase())
    with job:
        _nested().select_data_columns(["x"], label="selected")
    job.bind(sources={"s": tapped})
    observer = _leaf_run(job, "s")
    assert DELIVERED == [1, 2]
    assert observer.events == [("start", "s"), ("end", "s")]


@pytest.mark.parametrize(
    "make",
    [
        pytest.param(lambda: _plain().select_data_columns(["x"]), id="operator"),
        pytest.param(
            lambda: ArrowTableStream._from_derived_table(
                _source_table(), tag_columns=["k"]
            ),
            id="raw",
        ),
    ],
)
def test_a_bound_stream_that_is_not_a_source_kind_hands_on_its_rows(make: Any) -> None:
    """Only a library source kind whose table is its rows (``TABLE_IS_ROWS``) is eager."""
    from orcapod.core.operators.static_output_pod import RowsOnRead

    job = PipelineJob(name="bound_kinds", database=InMemoryArrowDatabase())
    with job:
        _plain().select_data_columns(["x"], label="selected")
    job.bind(sources={"s": make()})
    assert isinstance(job.nodes["s"].execute(), RowsOnRead)


def test_a_library_source_kind_is_eager() -> None:
    from orcapod.core.operators.static_output_pod import RowsOnRead

    job = PipelineJob(name="eager_kind", database=InMemoryArrowDatabase())
    with job:
        _plain().select_data_columns(["x"], label="selected")
    assert not isinstance(job.nodes["s"].execute(), RowsOnRead)


def test_an_empty_output_is_derived_at_the_edge(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A source with no row: its zero-row input is built where the successor reads it,
    after the source has ended and before the successor starts, as ``main`` rebuilt
    it (Codex on PR #485, round 4)."""
    from orcapod.core.operators.static_output_pod import StaticOutputOperatorPod

    field = pa.field("x", pa.int64(), nullable=False)
    table = pa.Table.from_arrays(
        [pa.array([], pa.int64()), pa.array([], pa.int64())],
        schema=pa.schema([pa.field("k", pa.int64(), nullable=False), field]),
    )
    job = PipelineJob(name="empty_edge", database=InMemoryArrowDatabase())
    with job:
        ArrowTableSource(
            table, tag_columns=["k"], tag_only_columns=True, source_id="s"
        ).select_data_columns(["x"], label="selected")
    slot = next(label for label in job.nodes if label != "selected")
    observer = _NodeEvents()
    original = StaticOutputOperatorPod._materialize_upstream  # pyright: ignore[reportPrivateUsage]  # the row path, watched

    def watched(rows: Any, upstream: Any) -> Any:
        observer.events.append(("build", str(upstream.label)))
        return original(rows, upstream)

    monkeypatch.setattr(
        StaticOutputOperatorPod, "_materialize_upstream", staticmethod(watched)
    )
    job.run(observer=observer)
    events = observer.events
    built = events.index(("build", slot))
    assert events.index(("end", slot)) < built < events.index(("start", "selected"))
    assert job.nodes["selected"].as_table().num_rows == 0


def test_an_operator_with_an_empty_result_is_not_called_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An empty result's zero-row form is derived at the edge, never by a second call.

    An operator that raises on empty input completes as a leaf, as on ``main``
    (Codex on PR #485, round 4).
    """
    from orcapod.operators import SelectDataColumns

    calls: list[int] = []

    select = SelectDataColumns.unary_static_process

    def empty_then_raise(self: SelectDataColumns, stream: Any) -> Any:
        rows = stream.as_table().num_rows
        calls.append(rows)
        if rows == 0:
            raise ValueError("cannot process empty input")
        result: Any = select(self, stream)
        return result.polars_filter(x=-1)

    monkeypatch.setattr(SelectDataColumns, "unary_static_process", empty_then_raise)

    job = PipelineJob(name="empty_result", database=InMemoryArrowDatabase())
    with job:
        SelectDataColumns(["x"])(_plain(), label="emptied")
    observer = _NodeEvents()
    job.run(observer=observer)
    assert ("end", "emptied") in observer.events
    assert 0 not in calls


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_returned_function_rows_keep_their_meta(asynchronous: bool) -> None:
    """``node_outputs[node].iter_data()`` gives the node's own rows, meta included."""
    from orcapod import function_pod
    from orcapod.pipeline import AsyncPipelineOrchestrator

    @function_pod(output_keys="y")
    def plus(x: int) -> int:
        return x + 1

    job = PipelineJob(name="returned_rows", database=InMemoryArrowDatabase())
    with job:
        plus.pod(_plain(), label="plus")
    dag: OrcaDAG[Any] = OrcaDAG()
    dag.add_edge(job.nodes["s"], job.nodes["plus"])
    orchestrator: Any = (
        AsyncPipelineOrchestrator() if asynchronous else SyncPipelineOrchestrator()
    )
    result = orchestrator.run(dag)
    rows = list(result.node_outputs[job.nodes["plus"]].iter_data())
    assert rows
    assert all("__computed" in data.keys(columns={"meta": True}) for _, data in rows)


def test_a_lazy_output_is_described_and_opened_without_reading() -> None:
    """Describing an unread output, or opening its channel, builds nothing.

    The first read of the channel builds the rows (Codex on PR #485, round 4), with
    the token type their stream declares (ITL-1491; the build used to raise the
    rows' ``ArrowTypeError``).
    """
    import asyncio

    from orcapod.core.operators.static_output_pod import RowsOnRead
    from orcapod.protocols.core_protocols import StreamProtocol

    job = PipelineJob(name="lazy_out", database=InMemoryArrowDatabase())
    with job:
        _nested().select_data_columns(["x"], label="selected")
    job.bind(sources={"s": _unconvertible()})
    out: Any = job.nodes["s"].execute()
    assert isinstance(out, RowsOnRead)
    assert isinstance(out, StreamProtocol)
    assert not out.arrow_types_declared
    assert "x" in out.arrow_schema().names
    channel = out.open_channel()
    assert out._stream is None  # pyright: ignore[reportPrivateUsage]  # nothing built
    batches = asyncio.run(channel.collect())
    assert out._stream is not None  # pyright: ignore[reportPrivateUsage]  # built by the read
    read = pa.Table.from_batches(batches)
    assert read.schema.field("_source_x").type == _UNCONVERTIBLE
    assert read.column("_source_x").to_pylist() == [[[], [[]]], [[], [[]]]]


# ── round 5 ──────────────────────────────────────────────────────────────────


def _subclass_overriding(member: str) -> type:
    """An ``ArrowTableSource`` subclass that overrides ``member`` (reading as before)."""
    from orcapod.core.sources import ArrowTableSource as Base

    def through(self: Any, *args: Any, **kwargs: Any) -> Any:
        return getattr(super(cls, self), member)(*args, **kwargs)

    cls = type(f"Overrides_{member}", (Base,), {member: through})
    return cls


@pytest.mark.parametrize(
    "member",
    ["iter_data", "as_table", "__iter__", "async_iter_data", "keys", "output_schema"],
)
def test_a_subclass_that_overrides_a_reader_is_not_a_table_is_rows_kind(
    member: str,
) -> None:
    """``TABLE_IS_ROWS`` is not inherited past an override of how rows are read."""
    from orcapod.core.sources.base import table_is_rows

    table = _source_table().select(["k", "x"])
    cls = _subclass_overriding(member)
    source = cls(table, tag_columns=["k"], tag_only_columns=True, source_id="s")
    assert not table_is_rows(source)
    plain = ArrowTableSource(
        table, tag_columns=["k"], tag_only_columns=True, source_id="s"
    )
    assert table_is_rows(plain)
    # Exact, never by inspection: a subclass that overrides nothing is not proven.
    subclass = type("Plain", (ArrowTableSource,), {})
    assert not table_is_rows(
        subclass(table, tag_columns=["k"], tag_only_columns=True, source_id="s")
    )


def test_a_filtering_subclass_delivers_only_its_rows() -> None:
    """A subclass whose ``iter_data`` filters is read through it, as on ``main``."""

    class AboveTen(ArrowTableSource):
        def iter_data(self) -> Any:
            return (row for row in super().iter_data() if cast(int, row[1]["x"]) > 10)

    table = pa.table({"k": pa.array([1, 2]), "x": pa.array([10, 20])})
    job = PipelineJob(name="filtering", database=InMemoryArrowDatabase())
    with job:
        ArrowTableSource(
            table, tag_columns=["k"], tag_only_columns=True, source_id="s"
        ).select_data_columns(["x"], label="selected")
    job.bind(
        sources={
            "s": AboveTen(
                table, tag_columns=["k"], tag_only_columns=True, source_id="s"
            )
        }
    )
    job.run()
    assert job.nodes["selected"].as_table()["x"].to_pylist() == [20]


def test_an_operator_result_keeps_its_own_column_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A result laid out ``y, x`` against a prediction ``x, y`` is kept, stored and
    handed on as ``y, x``, as ``main`` built it from the result's rows."""
    from orcapod.operators import SelectDataColumns

    select = SelectDataColumns.unary_static_process

    def reorder(self: SelectDataColumns, stream: Any) -> Any:
        out: Any = select(self, stream)
        table = out.as_table(columns={"source": True, "system_tags": True})
        names = [n for n in table.column_names if n not in ("x", "y")]
        plain = [n for n in names if not n.startswith("_source_")]
        source = ["_source_y", "_source_x"]
        rest = [n for n in names if n.startswith("_source_") and n not in source]
        return ArrowTableStream._from_derived_table(
            table.select([*plain, "y", "x", *source, *rest]), tag_columns=["k"]
        )

    monkeypatch.setattr(SelectDataColumns, "unary_static_process", reorder)

    database = InMemoryArrowDatabase()
    job = PipelineJob(name="reordered", database=database)
    with job:
        source = DictSource(
            [{"k": 1, "x": 1, "y": 2}, {"k": 2, "x": 3, "y": 4}],
            tag_columns=["k"],
            tag_only_columns=True,
            source_id="s",
        )
        Batch(batch_size=2)(
            SelectDataColumns(["x", "y"])(source, label="reordered"), label="b"
        )
    job.nodes["reordered"].attach_databases(
        pipeline_database=database.at("log"), cache_mode=CacheMode.LOG
    )
    job.run()
    expected = ["k", "y", "x", "_source_y", "_source_x"]
    node = job.nodes["reordered"]
    assert node.as_table(columns={"source": True}).column_names == expected
    stored = node.get_all_records(columns={"source": True})
    assert stored is not None
    assert [n for n in stored.column_names if not n.startswith("__")] == expected
    assert job.nodes["b"].as_table(columns={"source": True}).column_names == expected


# ── final check: the eager route is positive and exact ────────────────────────


def _only_above_ten(rows: Any) -> Any:
    return (row for row in rows if row[1]["x"] > 10)


class _FilteringStream(ArrowTableStream):
    def iter_data(self) -> Any:
        return _only_above_ten(super().iter_data())


class _ReadsThroughAProperty(ArrowTableSource):
    """Reads through a ``_stream`` property that hands on a filtering stream."""

    @property
    def _stream(self) -> Any:
        return getattr(self, "saved_stream")

    @_stream.setter
    def _stream(self, base: Any) -> None:
        self.saved_stream = _FilteringStream._from_derived_table(
            base.as_table(columns={"source": True, "system_tags": True}),
            tag_columns=["k"],
        )


def _bound_selection(source: Any) -> list[int]:
    """Bind ``source`` to a slot feeding a selection; return what the sync run keeps."""
    table = pa.table({"k": pa.array([1, 2]), "x": pa.array([10, 20])})
    job = PipelineJob(name="exact", database=InMemoryArrowDatabase())
    with job:
        ArrowTableSource(
            table, tag_columns=["k"], tag_only_columns=True, source_id="s"
        ).select_data_columns(["x"], label="selected")
    job.bind(sources={"s": source})
    job.run()
    return job.nodes["selected"].as_table()["x"].to_pylist()


@pytest.mark.parametrize("how", ["instance_reader", "property", "plain_subclass"])
def test_only_an_exact_unshadowed_library_source_is_eager(how: str) -> None:
    """An ``iter_data`` replaced on the instance and a ``_stream`` property both read
    the rows the reader gives (``[20]``, as ``main``); a plain subclass is not proven
    either, and gives ``main``'s rows (Codex on PR #485, final check)."""
    from orcapod.core.sources.base import table_is_rows

    table = pa.table({"k": pa.array([1, 2]), "x": pa.array([10, 20])})
    kwargs: dict[str, Any] = {
        "tag_columns": ["k"],
        "tag_only_columns": True,
        "source_id": "s",
    }
    if how == "instance_reader":
        source: Any = ArrowTableSource(table, **kwargs)
        read = source.iter_data
        source.iter_data = lambda: _only_above_ten(read())
        expected = [20]
    elif how == "property":
        source = _ReadsThroughAProperty(table, **kwargs)
        expected = [20]
    else:
        source = type("Plain", (ArrowTableSource,), {})(table, **kwargs)
        expected = [10, 20]
    assert not table_is_rows(source)
    assert _bound_selection(source) == expected


def test_an_exact_library_source_is_eager() -> None:
    """The exact class, with nothing replaced on the instance, takes the eager route."""
    from orcapod.core.sources.base import table_is_rows

    table = pa.table({"k": pa.array([1, 2]), "x": pa.array([10, 20])})
    source = ArrowTableSource(
        table, tag_columns=["k"], tag_only_columns=True, source_id="s"
    )
    source.as_table()
    list(source.iter_data())
    assert table_is_rows(source)
    assert _bound_selection(source) == [10, 20]


def _swapped(stream: Any, first: str, second: str, tags: list[str]) -> Any:
    """``stream``'s table with ``first`` and ``second`` swapped, over ``tags``."""
    from orcapod.core.streams.base import ZERO_ROW_INPUT_COLUMNS

    table = stream.as_table(columns=ZERO_ROW_INPUT_COLUMNS)
    names = list(table.column_names)
    a, b = names.index(first), names.index(second)
    names[a], names[b] = names[b], names[a]
    return ArrowTableStream._from_derived_table(table.select(names), tag_columns=tags)


@pytest.mark.parametrize("replay", [False, True], ids=["log", "replay"])
@pytest.mark.parametrize("layout", ["data", "tags"])
def test_a_composed_operator_result_keeps_its_own_order(
    layout: str, replay: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An operator whose ``static_process`` returns ANOTHER operator's result keeps,
    stores and hands on the order of the rows that result yields, to any depth: data
    ``y, x`` (laid out so) and tags ``b, a`` (declared so), as ``main`` built them from
    the rows; REPLAY of the stored table too (Codex on PR #485, final check)."""
    from orcapod.operators import SelectDataColumns

    class Reordered(SelectDataColumns):
        def unary_static_process(self, stream: Any) -> Any:
            if layout == "data":
                return _swapped(stream, "x", "y", ["a", "b"])
            return _swapped(stream, "x", "x", ["b", "a"])

    def compose(self: SelectDataColumns, stream: Any) -> Any:
        return Reordered(["x", "y"]).process(stream)

    monkeypatch.setattr(SelectDataColumns, "unary_static_process", compose)

    database = InMemoryArrowDatabase()
    job = PipelineJob(name="composed", database=database)
    with job:
        source = DictSource(
            [{"a": 1, "b": 5, "x": 1, "y": 2}, {"a": 2, "b": 6, "x": 3, "y": 4}],
            tag_columns=["a", "b"],
            tag_only_columns=True,
            source_id="s",
        )
        Batch(batch_size=2)(
            SelectDataColumns(["x", "y"])(source, label="composed"), label="b"
        )
    node: Any = job.nodes["composed"]
    node.attach_databases(
        pipeline_database=database.at("log"), cache_mode=CacheMode.LOG
    )
    job.run()
    if replay:
        node.attach_databases(
            pipeline_database=database.at("log"), cache_mode=CacheMode.REPLAY
        )
        node.clear_cache()
        job.run()
    # ``main`` 321284ae, measured: the stored table keeps its tags in the slot's order,
    # and REPLAY hands on the stored table's order.
    data = ["a", "b", "y", "x", "_source_y", "_source_x"]
    stored_tags = ["a", "b", "x", "y", "_source_x", "_source_y"]
    result_tags = ["b", "a", "x", "y", "_source_x", "_source_y"]
    if layout == "data":
        kept, in_store = data, data
    else:
        kept, in_store = (stored_tags if replay else result_tags), stored_tags
    assert node.as_table(columns={"source": True}).column_names == kept
    stored = node.get_all_records(columns={"source": True})
    assert stored is not None
    assert [n for n in stored.column_names if not n.startswith("__")] == in_store
    assert job.nodes["b"].as_table(columns={"source": True}).column_names == kept


def test_a_result_of_another_stream_kind_takes_mains_row_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A result that is not exactly an ``ArrowTableStream`` is read as ``main`` read
    it: its rows (here, the ones its iterator yields), never its table."""
    from orcapod.core.streams.base import ZERO_ROW_INPUT_COLUMNS
    from orcapod.operators import SelectDataColumns

    def filter_rows(self: SelectDataColumns, stream: Any) -> Any:
        table = stream.as_table(columns=ZERO_ROW_INPUT_COLUMNS)
        return _FilteringStream._from_derived_table(table, tag_columns=["k"])

    monkeypatch.setattr(SelectDataColumns, "unary_static_process", filter_rows)

    database = InMemoryArrowDatabase()
    job = PipelineJob(name="other_kind", database=database)
    with job:
        source = ArrowTableSource(
            pa.table({"k": pa.array([1, 2]), "x": pa.array([10, 20])}),
            tag_columns=["k"],
            tag_only_columns=True,
            source_id="s",
        )
        Batch(batch_size=2)(
            SelectDataColumns(["x"])(source, label="filtered"), label="b"
        )
    node: Any = job.nodes["filtered"]
    node.attach_databases(
        pipeline_database=database.at("log"), cache_mode=CacheMode.LOG
    )
    job.run()
    assert node.as_table()["x"].to_pylist() == [20]
    stored = node.get_all_records()
    assert stored is not None
    assert stored["x"].to_pylist() == [20]
    assert job.nodes["b"].as_table()["x"].to_pylist() == [[20]]


# ── CodeRabbit on 352ce7b9: every wrapper proven, and the rows' data context ─────


@pytest.mark.parametrize("how", ["subclass", "instance_reader"])
def test_a_dynamic_stream_that_is_not_proven_stops_the_chain(
    how: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A ``DynamicPodStream`` subclass, or one whose ``iter_data`` is replaced on the
    instance, inside an operator's result is read through its own rows (``[20]``),
    as ``main`` read them: the chain is followed only through proven wrappers."""
    from orcapod.core.operators.static_output_pod import DynamicPodStream
    from orcapod.operators import SelectDataColumns

    class FilteringDynamic(DynamicPodStream):
        def iter_data(self) -> Any:
            return _only_above_ten(super().iter_data())

    class Inner(SelectDataColumns):
        unary_static_process = SelectDataColumns.unary_static_process

    def wrap_output(self: SelectDataColumns, stream: Any) -> Any:
        if how == "subclass":
            return FilteringDynamic(Inner(["x", "y"]), (stream,))
        inner: Any = Inner(["x", "y"]).process(stream)
        read = inner.iter_data
        inner.iter_data = lambda: _only_above_ten(read())
        return inner

    monkeypatch.setattr(SelectDataColumns, "unary_static_process", wrap_output)

    database = InMemoryArrowDatabase()
    job = PipelineJob(name="unproven", database=database)
    with job:
        source = ArrowTableSource(
            pa.table({"k": [1, 2], "x": [10, 20], "y": [1, 2], "z": [5, 6]}),
            tag_columns=["k"],
            tag_only_columns=True,
            source_id="s",
        )
        Batch(batch_size=2)(
            SelectDataColumns(["x", "y"])(source, label="outer"), label="b"
        )
    node: Any = job.nodes["outer"]
    node.attach_databases(
        pipeline_database=database.at("log"), cache_mode=CacheMode.LOG
    )
    job.run()
    assert node.as_table()["x"].to_pylist() == [20]
    stored = node.get_all_records()
    assert stored is not None
    assert stored["x"].to_pylist() == [20]
    assert job.nodes["b"].as_table()["x"].to_pylist() == [[20]]


OTHER_CONTEXT = "std:v1:test-rows-on-read-other"


def test_a_result_in_another_data_context_hands_on_its_own_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An operator node over a stream of another data context hands on the result's
    rows as ``main`` returned them (in their own data context); what it keeps is in its
    own data context, as on ``main``."""
    import dataclasses

    import orcapod.contexts as contexts
    from orcapod.core.nodes.operator_node import OperatorJobNode
    from orcapod.operators import SelectDataColumns
    from orcapod.system_constants import constants

    other = dataclasses.replace(
        contexts.get_default_context(), context_key=OTHER_CONTEXT
    )
    registry = contexts._get_registry()  # pyright: ignore[reportPrivateUsage]  # the test registers a second context
    original = registry.get_context

    def get_context(key: Any = None) -> contexts.DataContext:  # pyright: ignore[reportExplicitAny]  # the registry's own argument
        return other if key == OTHER_CONTEXT else original(key)

    monkeypatch.setattr(registry, "get_context", get_context)

    def stream() -> ArrowTableStream:
        table = pa.table(
            {
                "k": ["a", "b"],
                "x": [1, 2],
                "y": [3, 4],
                constants.CONTEXT_KEY: pa.array([OTHER_CONTEXT] * 2, pa.large_string()),
            }
        )
        return ArrowTableStream._from_derived_table(
            table, tag_columns=["k"], data_context=other
        )

    node = OperatorJobNode(SelectDataColumns(["x"]), [stream()])
    output: Any = node.execute(stream())
    assert [data.data_context_key for _, data in output.iter_data()] == [
        OTHER_CONTEXT
    ] * 2
    kept = node.as_table(columns={"context": True})[constants.CONTEXT_KEY]
    assert kept.to_pylist() == [node.data_context_key] * 2


# ── Codex round 7: the source's data context, system tags, retained lifetime ───


def test_a_source_in_another_data_context_hands_on_its_own_rows() -> None:
    """An exact ``CachedSource`` with its own data context: the rows a sync run returns
    report the source's context, as ``main`` returned them, and the edge table is built
    in the slot's context, as ``main`` rebuilt it."""
    import dataclasses

    from orcapod.contexts import get_default_context
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.core.operators.static_output_pod import at_edge
    from orcapod.sources import CachedSource
    from orcapod.system_constants import constants

    custom = dataclasses.replace(get_default_context(), context_key="review:custom")
    inner = DictSource(
        [{"k": 1, "x": 10}, {"k": 2, "x": 20}],
        tag_columns=["k"],
        tag_only_columns=True,
        source_id="s",
        data_context=custom,
    )
    source = CachedSource(
        inner,
        cache_database=InMemoryArrowDatabase(),
        data_context=custom,
    )
    slot = SourceJobNode.from_stream(source)
    dag: OrcaDAG[Any] = OrcaDAG()
    dag.add_node(slot)
    output: Any = SyncPipelineOrchestrator().run(dag).node_outputs[slot]
    assert [
        (tag.data_context_key, data.data_context_key)
        for tag, data in output.iter_data()
    ] == [("review:custom", "review:custom")] * 2
    edge = at_edge(output).as_table(columns={"context": True})
    assert edge[constants.CONTEXT_KEY].to_pylist() == [slot.data_context_key] * 2


def _system_tag_job(
    values: list[str], exact: bool, monkeypatch: pytest.MonkeyPatch
) -> tuple[Any, Any]:
    from orcapod.operators import SelectDataColumns
    from orcapod.system_constants import constants

    class Unproven(ArrowTableStream):
        """Reads through the row path."""

    kind = ArrowTableStream if exact else Unproven
    select = SelectDataColumns.unary_static_process

    def add_system_tag(self: SelectDataColumns, stream: Any) -> Any:
        out: Any = select(self, stream)
        table = out.as_table(columns={"source": True, "system_tags": True})
        table = table.append_column(
            f"{constants.SYSTEM_TAG_PREFIX}region",
            pa.array(values[: table.num_rows], pa.large_string()),
        )
        return kind._from_derived_table(table, tag_columns=["k"])

    monkeypatch.setattr(SelectDataColumns, "unary_static_process", add_system_tag)
    database = InMemoryArrowDatabase()
    job = PipelineJob(name="system_tag", database=database)
    with job:
        source = DictSource(
            [{"k": 1, "x": 1}, {"k": 2, "x": 2}],
            tag_columns=["k"],
            tag_only_columns=True,
            source_id="s",
        )
        SelectDataColumns(["x"])(source, label="marked")
    job.nodes["marked"].attach_databases(
        pipeline_database=database.at("log"), cache_mode=CacheMode.LOG
    )
    return job, database


def test_a_nullable_raw_system_tag_is_stored_with_its_declared_field(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both the exact stream and the fallback row path keep the declared field."""
    from orcapod.system_constants import constants

    name = f"{constants.SYSTEM_TAG_PREFIX}region"
    stored: dict[bool, Any] = {}
    for exact in (True, False):
        with monkeypatch.context() as patch:
            job, database = _system_tag_job(["a", "b"], exact, patch)
            job.run()
        node: Any = job.nodes["marked"]
        kept = node.as_table(columns={"system_tags": True}).schema.field(name)
        assert kept.equals(pa.field(name, pa.large_string()), check_metadata=True)
        stored[exact] = database.at("log").get_all_records(
            node._stored_table_path,  # pyright: ignore[reportPrivateUsage]  # the raw LOG table
            record_id_column="_record_hash",
        )
    for table in stored.values():
        field = table.schema.field(name)
        assert field.equals(pa.field(name, pa.large_string()), check_metadata=True)
    assert (
        stored[True]["_record_hash"].to_pylist()
        == stored[False]["_record_hash"].to_pylist()
    )


def test_a_source_refuses_a_prefixed_system_tag() -> None:
    """Public tables reserve the system-tag prefix for Orcapod."""
    from orcapod.core.streams.base import system_tags_as_rows_give

    schema = pa.schema(
        [
            pa.field("k", pa.int64(), nullable=False),
            pa.field("x", pa.int64(), nullable=False),
            pa.field("_tag_region", pa.int16(), nullable=False),
        ]
    )
    with pytest.raises(InputValidationError, match=r"'_tag_region'.*reserved"):
        ArrowTableSource(
            pa.Table.from_pylist(
                [
                    {"k": 1, "x": 10, "_tag_region": 1},
                    {"k": 2, "x": 20, "_tag_region": 2},
                ],
                schema=schema,
            ),
            tag_columns=["k"],
            tag_only_columns=True,
            source_id="s",
        )
    stock = _plain()
    assert system_tags_as_rows_give(stock.as_table(columns={"system_tags": True}))


def test_a_retained_output_keeps_only_its_rows_once_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With results retained, an output held as its rows drops its built stream once
    every successor has read it (``main`` retained only the rows): no built stream
    outlives the run, its rows are its own, and a later read builds the table again."""
    import gc
    import weakref

    from orcapod import function_pod
    from orcapod.core.operators.static_output_pod import (
        RowsOnRead,
        StaticOutputOperatorPod,
    )

    @function_pod(output_keys="y")
    def plus_one(x: int) -> int:
        return x + 1

    job = PipelineJob(name="retained", database=InMemoryArrowDatabase())
    with job:
        computed: Any = plus_one.pod(
            _plain().select_data_columns(["x"]), label="computed"
        )
        computed.select_data_columns(["y"], label="second")
        computed.select_data_columns(["y"], label="third")

    built: list[weakref.ref[Any]] = []
    original = StaticOutputOperatorPod._materialize_upstream  # pyright: ignore[reportPrivateUsage]  # the row path, watched

    def watched(*args: Any, **kwargs: Any) -> Any:
        stream = original(*args, **kwargs)
        built.append(weakref.ref(stream))
        return stream

    monkeypatch.setattr(
        StaticOutputOperatorPod, "_materialize_upstream", staticmethod(watched)
    )
    graph = job._node_graph  # pyright: ignore[reportPrivateUsage]  # the job's graph
    assert graph is not None
    result = SyncPipelineOrchestrator().run(graph)
    output: Any = result.node_outputs[job.nodes["computed"]]
    assert isinstance(output, RowsOnRead)
    gc.collect()
    assert built
    assert all(ref() is None for ref in built)
    assert len(list(output.iter_data())) == 2
    assert output.as_table().num_rows == 2


# ── CodeRabbit on dd6b7cd4: one computation per run ───────────────────────────


@pytest.mark.parametrize("mode", [CacheMode.OFF, CacheMode.LOG], ids=["off", "log"])
@pytest.mark.parametrize("route", ["eager", "rows"])
def test_an_operator_runs_once_over_an_undated_upstream(
    route: str, mode: CacheMode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Capture one populated execution even when LOG derives a zero-row declaration."""
    from orcapod.core.nodes.operator_node import OperatorJobNode
    from orcapod.operators import SelectDataColumns

    calls: list[int] = []

    class Undated(ArrowTableStream):
        @property
        def last_modified(self) -> Any:
            return None

    class Unproven(ArrowTableStream):
        """Not proven: ``main``'s row path."""

    select = SelectDataColumns.unary_static_process

    def count_execution(self: SelectDataColumns, stream: Any) -> Any:
        calls.append(stream.as_table().num_rows)
        out: Any = select(self, stream)
        if route == "eager":
            return out
        table = out.as_table(columns={"source": True, "system_tags": True})
        return Unproven._from_derived_table(table, tag_columns=["k"])

    monkeypatch.setattr(SelectDataColumns, "unary_static_process", count_execution)

    table = pa.table({"k": [1, 2], "x": [10, 20], "y": [1, 2]})
    upstream = Undated(table, tag_columns=["k"])
    node = OperatorJobNode(
        SelectDataColumns(["x"]),
        [upstream],
        pipeline_database=InMemoryArrowDatabase(),
        cache_mode=mode,
    )
    output: Any = node.execute(upstream)
    assert len(list(output.iter_data())) == 2
    assert calls == ([2, 0] if mode == CacheMode.LOG else [2])


@pytest.mark.parametrize(
    "kind",
    [pa.time64("ns"), pa.decimal256(76, 40)],
    ids=["time64ns", "decimal256"],
)
def test_a_lazy_output_describes_itself_without_converting_python_types(
    kind: pa.DataType,
) -> None:
    """Types with no Python type of their own are described from the node, never raised."""
    values = (
        pa.array([1, 2]).cast(kind)
        if pa.types.is_decimal(kind)
        else pa.array([1, 2], kind)
    )
    base = pa.table({"k": pa.array([1, 2], pa.int64()), "x": values})
    base = base.cast(pa.schema([f.with_nullable(False) for f in base.schema]))
    source = ArrowTableSource(
        base, tag_columns=["k"], tag_only_columns=True, source_id="s"
    )
    raw = ArrowTableStream._from_derived_table(
        source.as_table(columns={"source": True, "system_tags": True}),
        tag_columns=["k"],
    )
    job = PipelineJob(name="lazy_types", database=InMemoryArrowDatabase())
    with job:
        source.select_data_columns(["x"], label="selected")
    job.bind(sources={"s": raw})
    out: Any = job.nodes["s"].execute()
    assert out.arrow_schema().field("x").type == kind


# ── CodeRabbit on PR #510: the node's own reading ─────────────────────────────


def test_a_source_job_node_subclass_hands_on_the_rows_it_reads() -> None:
    """A ``SourceJobNode`` subclass whose ``iter_data`` filters hands on, from
    ``execute``, the rows it reads, as ``main`` did by iterating them: the
    whole-table route is only for an exact ``SourceJobNode`` (the one rule). The
    async path reads ``async_iter_data``, as on ``main``."""
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.core.operators.static_output_pod import at_edge

    class AboveTen(SourceJobNode):
        def iter_data(self) -> Any:
            return (row for row in super().iter_data() if cast(int, row[1]["x"]) > 10)

    source = ArrowTableSource(
        pa.table({"k": pa.array([1, 2]), "x": pa.array([10, 20])}),
        tag_columns=["k"],
        tag_only_columns=True,
        source_id="s",
    )
    node: Any = AboveTen.from_stream(source)
    assert type(node) is AboveTen
    output = at_edge(node.execute())
    assert output.as_table()["x"].to_pylist() == [20]


def test_a_held_output_reads_its_node_s_upstreams_when_read() -> None:
    """``RowsOnRead.upstreams`` is the node's, read when asked, and the built stream
    takes the node's lineage when it is built: where ``main`` built a successor's
    input from the node's rows, at the edge, from the node as it was then. A snapshot
    taken when the output is made would differ from ``main`` for a node re-wired in
    between (CodeRabbit on #510, declined; re-wiring a node during a run is
    unsupported, ITL-1369)."""
    from orcapod.core.operators.static_output_pod import RowsOnRead

    job = PipelineJob(name="lineage", database=InMemoryArrowDatabase())
    with job:
        _plain().select_data_columns(["x"], label="selected")
    node: Any = job.nodes["selected"]
    output = RowsOnRead(list(_plain().iter_data()), node)
    assert output.upstreams == node.upstreams
    assert output.built().upstreams == node.upstreams
    assert output.producer is node.producer


# ── the system-tag check looks at values and field metadata (CodeRabbit / Codex
# on the stage 3-4 review, carried to stages 1-2) ──────────────────────────────

_SYSTEM_TAG_CASES = {
    "null_in_non_null_field": (["a", None], None),
    "field_metadata": (["a", "b"], {b"ARROW:extension:name": b"file"}),
    "other_field_metadata": (["a", "b"], {b"k": b"v"}),
}


def _system_tag_outcome(
    case: str, asynchronous: bool, monkeypatch: pytest.MonkeyPatch
) -> Any:
    """A job whose operator returns an exact ``ArrowTableStream`` with one more system
    tag (``case``): what it keeps, stores and hands on, or the error it raises."""
    from orcapod.operators import SelectDataColumns
    from orcapod.pipeline import AsyncPipelineOrchestrator
    from orcapod.system_constants import constants

    values, metadata = _SYSTEM_TAG_CASES[case]
    name = f"{constants.SYSTEM_TAG_PREFIX}extra"

    select = SelectDataColumns.unary_static_process

    def add_system_tag(self: SelectDataColumns, stream: Any) -> Any:
        out: Any = select(self, stream)
        table = out.as_table(columns={"source": True, "system_tags": True})
        field = pa.field(name, pa.large_string(), nullable=False, metadata=metadata)
        table = table.append_column(field, pa.array(values, pa.large_string()))
        return ArrowTableStream._from_derived_table(table, tag_columns=["k"])

    monkeypatch.setattr(SelectDataColumns, "unary_static_process", add_system_tag)

    database = InMemoryArrowDatabase()
    job = PipelineJob(name="system_tag_kinds", database=database)
    with job:
        source = DictSource(
            [{"k": 1, "x": 1, "y": 3}, {"k": 2, "x": 2, "y": 4}],
            tag_columns=["k"],
            tag_only_columns=True,
            source_id="s",
        )
        Batch(batch_size=2)(SelectDataColumns(["x"])(source, label="marked"), label="b")
    node: Any = job.nodes["marked"]
    node.attach_databases(
        pipeline_database=database.at("log"), cache_mode=CacheMode.LOG
    )
    try:
        if asynchronous:
            job.run(orchestrator=AsyncPipelineOrchestrator())
        else:
            job.run()
    except Exception as error:  # noqa: BLE001  # the outcome is compared
        return (type(error).__name__, str(error).splitlines()[0])
    kept = node.as_table(columns={"system_tags": True, "source": True})
    stored = database.at("log").get_all_records(
        node._stored_table_path,  # pyright: ignore[reportPrivateUsage]  # the raw LOG table
        record_id_column="_record_hash",
    )
    if stored is not None:
        # The insertion time differs between two runs; everything else is compared.
        stored = stored.drop(["__recorded_at"])
    successor = job.nodes["b"].as_table(columns={"system_tags": True, "source": True})
    return (
        str(kept.schema),
        [
            (field.name, field.metadata)
            for field in kept.schema
            if field.name.startswith(constants.SYSTEM_TAG_PREFIX)
        ],
        kept.to_pylist(),
        None if stored is None else (str(stored.schema), stored.to_pylist()),
        str(successor.schema),
        successor.to_pylist(),
    )


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("case", list(_SYSTEM_TAG_CASES))
def test_a_result_whose_system_tags_rows_retype_is_main_s_row_build(
    case: str, asynchronous: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An operator result over an exact ``ArrowTableStream`` with a system tag holding
    a null under a non-null field, or carrying field metadata, is what ``main``'s row
    path gives (types, flags, metadata, values, stored record hashes, the successor),
    or raises its error: the whole-table route is refused for it."""
    from orcapod.core.nodes import operator_node

    with monkeypatch.context() as patch:
        got = _system_tag_outcome(case, asynchronous, patch)
    with monkeypatch.context() as patch:
        # The oracle: the eager route off, every result through main's row path.
        patch.setattr(operator_node, "reads_as_its_class", lambda obj, cls: False)
        expected = _system_tag_outcome(case, asynchronous, patch)
    assert got == expected


@pytest.mark.parametrize("case", list(_SYSTEM_TAG_CASES))
def test_the_source_route_refuses_the_same_system_tags(case: str) -> None:
    """The source route uses the same check (``system_tags_as_rows_give``): a table
    whose system tag holds a null under a non-null field, or carries field metadata,
    is not its rows' table. (A library source builds its own system tags, so no
    bound source reaches the route with such a column; the check is shared.)"""
    from orcapod.core.streams.base import system_tags_as_rows_give
    from orcapod.system_constants import constants

    values, metadata = _SYSTEM_TAG_CASES[case]
    field = pa.field(
        f"{constants.SYSTEM_TAG_PREFIX}extra",
        pa.large_string(),
        nullable=False,
        metadata=metadata,
    )
    table = pa.Table.from_arrays(
        [pa.array([1, 2]), pa.array(values, pa.large_string())],
        schema=pa.schema([pa.field("k", pa.int64()), field]),
    )
    assert not system_tags_as_rows_give(table)


# ── held rows that cannot make one table, without a store (they used to come from
# a store written before ITL-928, which ITL-1412 now refuses to append to) ──────


def _held_job() -> tuple[Any, Any, Any]:
    """``selected`` (to be held) -> ``after``, and an independent source node."""
    from orcapod import function_pod

    @function_pod(output_keys="y")
    def plus_one(x: NestedX) -> int:
        return len(x) + 1

    job = PipelineJob(name="held_unconvertible", database=InMemoryArrowDatabase())
    with job:
        selected = _nested().select_data_columns(["x"], label="selected")
        plus_one.pod(selected, label="after")
    other = PipelineJob(name="independent", database=InMemoryArrowDatabase())
    with other:
        _nested().select_data_columns(["x"], label="independent")
    independent = next(
        n for n in other.nodes.values() if type(n).__name__ == "SourceJobNode"
    )
    return job.nodes["selected"], job.nodes["after"], independent


def _stored_by_after(after: Any) -> pa.Table:
    """The pipeline table (``pdb_v3``) the function node ``after`` wrote."""
    database = after._pipeline_database  # pyright: ignore[reportPrivateUsage]  # the stored rows
    database.flush()
    (path,) = [p for p in database.list_table_paths() if p[-1] == "pdb_v3"]
    stored = database.get_all_records(path)
    assert stored is not None
    return stored


def _held_run(asynchronous: bool) -> tuple[list[tuple[str, str]], pa.Table]:
    """Run ``after`` over the held node's rows with nested tokens.

    Returns:
        The node and row events of the function node, and its stored rows.
    """
    from orcapod.core.operators.static_output_pod import rows_on_read
    from orcapod.pipeline import AsyncPipelineOrchestrator

    held, after, _ = _held_job()
    dag: OrcaDAG[Any] = OrcaDAG()
    dag.add_edge(held, after)
    rows: list[Any] = list(_unconvertible().iter_data())

    class DataStarts(_NodeEvents):
        def on_data_start(self, node_label: str, tag: Any, data: Any) -> None:
            self.events.append(("data", node_label))

    observer = DataStarts()
    if asynchronous:
        AsyncPipelineOrchestrator().run(dag, observer=observer, held_rows={held: rows})
    else:
        SyncPipelineOrchestrator().run(
            dag, observer=observer, held={held: rows_on_read(rows, held)}
        )
    return observer.events, _stored_by_after(after)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_held_rows_with_nested_tokens_reach_the_successor(asynchronous: bool) -> None:
    """A held node's rows with a nested token column are recorded by its successor.

    The rows are valid Arrow: their token column is a nested list whose values show
    fewer list levels than the column has. The sync orchestrator builds the held
    rows into one table at the successor's edge; the async one sends them on as they
    are. Both keep the stream's token type (ITL-1491), so the function node after
    the held node starts every row, ends, and stores both rows with the nested type.

    Before ITL-1491 the sync edge typed each token again from its value and raised
    ``ArrowTypeError`` (as ``main`` did), while the async route recorded the rows.
    """
    events, stored = _held_run(asynchronous)
    assert events == [
        ("start", "after"),
        ("data", "after"),
        ("data", "after"),
        ("end", "after"),
    ]
    assert stored.num_rows == 2
    assert stored.schema.field("_input_source_x").type == _UNCONVERTIBLE
    assert stored.column("_input_source_x").to_pylist() == [[[], [[]]], [[], [[]]]]


def test_held_rows_with_nested_tokens_are_stored_alike_on_both_routes() -> None:
    """The sync and the async route give the same events and the same stored rows:
    tags, system tags, token columns with their types, input hashes and instance ids
    (the result id, the record id that covers it and the times differ by design)."""
    sync_events, sync = _held_run(False)
    async_events, asynchronous = _held_run(True)
    assert sync_events == async_events
    random = {
        "__data_id",
        "__pipeline_record_id",
        "__recorded_at",
        "__pipeline_run_id",
    }
    kept = [name for name in sync.column_names if name not in random]
    assert sorted(kept) == sorted(
        name for name in asynchronous.column_names if name not in random
    )
    assert "__pipeline_instance_id" in kept and "_input_source_x" in kept
    left = sync.select(kept).sort_by("k")
    right = asynchronous.select(kept).sort_by("k")
    assert left.schema.equals(right.schema)
    assert left.to_pylist() == right.to_pylist()
    assert len(set(left.column("__pipeline_instance_id").to_pylist())) == 2


def test_held_rows_that_break_the_token_shape_rule_differ_by_route_itl_1534() -> None:
    """A KNOWN LIMIT, pinned here; ITL-1534 decides it.

    The token-shape rule is checked where a stream is built. The rows are built by
    hand from one-row tables, outside any stream: a null token in a list-typed
    token column. The sync orchestrator builds a held node's rows into a stream
    where its successor reads them, which refuses them. The async orchestrator
    hands held rows on without building a stream, so the function node after the
    held node receives them and records them. Rows a run really holds come from a
    stream, which was checked when it was built; only hand-built rows given to an
    orchestrator directly reach this difference.

    This test asserts each route's behaviour as it is today. When ITL-1534 makes
    the two routes agree, it changes with that decision.
    """
    from orcapod.core.datagrams import Data
    from orcapod.core.operators.static_output_pod import rows_on_read
    from orcapod.errors import InputValidationError
    from orcapod.pipeline import AsyncPipelineOrchestrator

    def bad_rows() -> list[Any]:
        return [
            (
                tag,
                Data(
                    data.as_table().append_column(
                        "_source_x", pa.array([None], _UNCONVERTIBLE)
                    )
                ),
            )
            for tag, data in _unconvertible().iter_data()
        ]

    def run(asynchronous: bool) -> Any:
        held, after, _ = _held_job()
        dag: OrcaDAG[Any] = OrcaDAG()
        dag.add_edge(held, after)
        rows = bad_rows()
        if asynchronous:
            AsyncPipelineOrchestrator().run(dag, held_rows={held: rows})
        else:
            SyncPipelineOrchestrator().run(dag, held={held: rows_on_read(rows, held)})
        return after

    # Sync: refused where the held rows are built into a stream; nothing stored.
    with pytest.raises(InputValidationError) as refused:
        _ = run(False)
    assert "'_source_x'" in str(refused.value) and "'x'" in str(refused.value)
    # Async: the rows are handed on as they are, and the successor records them
    # (a null token is stored as a ``large_string`` null).
    stored = _stored_by_after(run(True))
    assert stored.num_rows == 2
    assert stored.column("_input_source_x").to_pylist() == [None, None]
    assert stored.schema.field("_input_source_x").type == pa.large_string()


def test_held_rows_run_independent_nodes_first() -> None:
    """Sync: a held node's rows are built where its successor reads them, after an
    independent node has run (the order ``main`` gave)."""
    from orcapod.core.operators.static_output_pod import rows_on_read

    held, after, independent = _held_job()
    dag: OrcaDAG[Any] = OrcaDAG()
    dag.add_node(held)
    dag.add_node(independent)
    dag.add_edge(held, after)
    observer = _NodeEvents()
    rows = list(_unconvertible().iter_data())
    SyncPipelineOrchestrator().run(
        dag, observer=observer, held={held: rows_on_read(rows, held)}
    )
    starts = [label for event, label in observer.events if event == "start"]
    assert starts == [independent.label, after.label]


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_an_inactive_function_node_passes_rows_with_nested_tokens(
    asynchronous: bool,
) -> None:
    """A node that looks a row up never types the row's tokens again (ITL-1471).

    A function node finds a row by its instance id, which is made from the row's
    source-info tokens. The tokens are read as the typed Arrow columns the row
    carries, so rows with a nested token column (valid Arrow of a declared type,
    whose values cannot be typed again from Python values: ``_unconvertible``) are
    looked up without an error. The function is inactive: it is not called, gives no
    output, and nothing is recorded. Review of PR #583: the lookup had typed the
    tokens again from their values and raised ``ArrowTypeError`` before the function
    was reached; ``main`` completes.
    """
    import asyncio

    from orcapod import function_pod
    from orcapod.channels import Channel
    from orcapod.core.data_function import PythonDataFunction
    from orcapod.core.function_pod import FunctionPod
    from orcapod.core.nodes.function_node import FunctionJobNode

    @function_pod(output_keys="y")
    def never(x: NestedX) -> int:
        raise AssertionError("an inactive function must not be called")

    pod = never.pod
    assert isinstance(pod, FunctionPod)
    data_function = pod.data_function
    assert isinstance(data_function, PythonDataFunction)
    data_function.set_active(False)
    rows = _unconvertible()
    database = InMemoryArrowDatabase()
    node = FunctionJobNode(pod, rows, pipeline_database=database)

    async def through_channels() -> list[Any]:
        sent: Channel[Any] = Channel()
        received: Channel[Any] = Channel()
        for row in rows.iter_data():
            await sent.writer.send(row)
        await sent.writer.close()
        await node.async_execute(sent.reader, received.writer)
        return await received.reader.collect()

    if asynchronous:
        out = asyncio.run(through_channels())
    else:
        out = list(node.execute(rows).iter_data())
    assert out == []
    assert database.list_table_paths() == []
    # Each row has its own instance id, read from the typed token column.
    ids = [node.compute_instance_id(tag, data) for tag, data in rows.iter_data()]
    assert len(set(ids)) == 2
