"""ITL-1347 stage 5a: an async job hands record batches through its batch region.

Source job nodes over snapshot sources, and the library unary operator nodes fed by
one of them, send their rows to each other as Arrow record batches
(``docs/dev/specs/itl-1347-job-table-transport.md``, stage 5a). Every other node
receives rows, as on main. Nothing a run shows may change: every node's rows, row
order, column order, Arrow types, system tags, source-info tokens and hashes are the
sync run's, under both error policies, and a node that stores its rows stores the
same records.
"""

from __future__ import annotations

import asyncio
import threading
import warnings
from collections.abc import AsyncIterator, Iterator
from typing import Any, Literal

import polars as pl
import pyarrow as pa
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.sources import ArrowTableSource, DictSource
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import PolarsFilterWarning, ProvisionalHashWarning
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.pipeline.observer import NoOpObserver
from orcapod.types import CacheMode
from tests.test_core.operators.several_items import (
    MAIN,
    Arrangement,
    arrangements,
    make_source,
    row_fingerprint,
)

Policy = Literal["continue", "fail_fast"]
POLICIES: tuple[Policy, ...] = ("continue", "fail_fast")

ALL_COLUMNS = {
    "meta": True,
    "source": True,
    "system_tags": True,
    "context": True,
    "content_hash": True,
}


@function_pod(output_keys="d1_doubled")
def doubled(d1: int) -> int:
    return 2 * d1


# Labels of the operator nodes a run must send record batches through.
REGION = (
    "selected",
    "dropped",
    "mapped",
    "no_nulls",
    "filtered",
    "nothing",
    "tagged",
    "pairs",
    "first",
    "whole_batch",
    "grouped",
    "tag_by",
    "columns",
    "dropped_columns",
    "after_no_nulls",
    "after_filtered",
    "after_nothing",
    "after_first",
    "tags_selected",
    "tags_dropped",
    "tags_mapped",
    "polars_filtered",
)

# Function nodes: a fresh computation names a fresh result, so their source-info
# tokens are compared without values, and their rows in no order (main's async
# function node yields rows as their computations end).
FUNCTIONS = ("doubled_no_nulls", "doubled_filtered", "doubled_nothing", "doubled_first")


def build_job(source: Any, database: Any = None) -> PipelineJob:
    """Every library unary operator kind but ``Pick`` (which needs a dictionary
    column: ``test_pick_and_tag_operators_show_the_sync_runs_rows``) over one source,
    two of them chained, each of several feeding a select and a function node."""
    job = PipelineJob(name="batch_region", database=database or InMemoryArrowDatabase())
    with job:
        source.select_data_columns(["d3", "d1"], label="selected")
        source.drop_data_columns(["d2", "d3"], label="dropped")
        source.map_data({"d3": "e3", "d2": "e2"}, label="mapped")
        no_nulls = source.drop_nulls(["d2", "d1"], label="no_nulls")
        filtered = source.filter(d3="x", label="filtered")
        nothing = source.filter(d1=999, label="nothing")
        source.add_tags(run="a", k=1, label="tagged")
        pairs = source.batch(batch_size=2, label="pairs")
        first = pairs.index("d1", 0, label="first")
        source.batch(label="whole_batch")
        source.group_by(["t1"], label="grouped")
        source.tag_by("d3", "d1", label="tag_by")
        source.select_columns(["d1", "d3"], label="columns")
        source.drop_columns(["d2"], label="dropped_columns")
        source.select_tag_columns(["t3", "t1"], label="tags_selected")
        source.drop_tag_columns(["t2", "t3"], label="tags_dropped")
        source.map_tags({"t3": "u3", "t1": "u1"}, label="tags_mapped")
        source.polars_filter(
            pl.col("d1") > 15, pl.col("d3") != "z", label="polars_filtered"
        )
        for name, stream in (
            ("no_nulls", no_nulls),
            ("filtered", filtered),
            ("nothing", nothing),
            ("first", first),
        ):
            kept = stream.select_data_columns(["d1"], label=f"after_{name}")
            doubled.pod(kept, label=f"doubled_{name}")
    return job


@pytest.fixture
def batch_nodes(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[str]]:
    """The labels of the operator nodes a run sent record batches through."""
    seen: list[str] = []
    original = OperatorJobNode.async_execute_batches

    async def recorded(self: Any, *args: Any, **kwargs: Any) -> None:
        seen.append(self.label)
        await original(self, *args, **kwargs)

    monkeypatch.setattr(OperatorJobNode, "async_execute_batches", recorded)
    yield seen


def _run(job: PipelineJob, orchestrator: Any, **kwargs: Any) -> Any:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", ProvisionalHashWarning)
        warnings.simplefilter("ignore", PolarsFilterWarning)
        return job.run(orchestrator=orchestrator, **kwargs)


def _shown(job: PipelineJob) -> dict[str, Any]:
    """What every node shows: its rows in order, its table's columns and types."""
    shown: dict[str, Any] = {}
    for label, node in job.nodes.items():
        functional = label in FUNCTIONS
        rows = [
            row_fingerprint(tag, data, source_info=not functional)
            for tag, data in node.iter_data()
        ]
        if functional:
            # A function node is outside the region and keeps main's async form: its
            # rows in the order their computations end.
            rows.sort()
        table = node.as_table(columns=ALL_COLUMNS)
        schema = [
            (field.name, str(field.type), field.nullable)
            for field in table.schema
            if not (functional and field.name.startswith("_source_"))
        ]
        shown[label] = {
            "rows": rows,
            "schema": schema,
            "content_hash": node.content_hash().to_string(),
            "pipeline_hash": node.pipeline_hash().to_string(),
        }
    return shown


def _build(arrangement: Arrangement) -> PipelineJob:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", ProvisionalHashWarning)
        warnings.simplefilter("ignore", PolarsFilterWarning)
        return build_job(make_source(MAIN, arrangement))


@pytest.mark.parametrize("policy", POLICIES)
@pytest.mark.parametrize("arrangement", arrangements(MAIN), ids=lambda a: a.id)
def test_every_node_shows_the_sync_runs_rows(
    arrangement: Arrangement, policy: Policy, batch_nodes: list[str]
) -> None:
    """Every region operator kind, chained and feeding a function node: the async run
    shows what the sync run shows, in every tag order, layout and tag role."""
    sync_job = _build(arrangement)
    _run(sync_job, SyncPipelineOrchestrator(error_policy=policy))
    async_job = _build(arrangement)
    _run(async_job, AsyncPipelineOrchestrator(error_policy=policy))
    assert sorted(batch_nodes) == sorted(REGION)
    assert _shown(async_job) == _shown(sync_job)


# The dictionary encoding Orcapod stores a ``dict[str, int]`` in: ``Pick`` reads a key.
DICT_OF_INT = pa.large_list(
    pa.struct(
        [
            pa.field("key", pa.large_string(), nullable=False),
            pa.field("value", pa.int64()),
        ]
    )
)


def _plain_tag_source(rows: int, reverse: bool) -> ArrowTableSource:
    """Two plain tags and three data columns, one a dictionary, in a declared order
    and a table layout that ``reverse`` turns around, in record batches of 3 rows."""
    values: dict[str, list[Any]] = {
        "a": [f"u{i % 3}" for i in range(rows)],
        "b": list(range(rows)),
        "d1": list(range(rows)),
        "d2": [float(i) for i in range(rows)],
        "struct": [[{"key": "x", "value": i}] for i in range(rows)],
    }
    types = {
        "a": pa.large_string(),
        "b": pa.int64(),
        "d1": pa.int64(),
        "d2": pa.float64(),
        "struct": DICT_OF_INT,
    }
    names = list(reversed(values)) if reverse else list(values)
    schema = pa.schema([pa.field(n, types[n], nullable=False) for n in names])
    table = pa.Table.from_pydict({n: values[n] for n in names}, schema=schema)
    table = pa.Table.from_batches(table.to_batches(max_chunksize=3), schema=schema)
    return ArrowTableSource(
        table,
        tag_columns=["b", "a"] if reverse else ["a", "b"],
        tag_only_columns=True,
        source_id="numbers",
    )


TAG_REGION = (
    "tag_select",
    "tag_drop",
    "map_tags",
    "map_columns",
    "pick",
    "polars",
)


def _tag_operator_job(rows: int, reverse: bool) -> PipelineJob:
    """``Pick``, ``MapColumns``, ``MapTags``, ``SelectTagColumns``,
    ``DropTagColumns`` and ``PolarsFilter`` over one source of plain tags, each
    several-item argument given in the order ``reverse`` chooses."""

    def ordered(items: list[Any]) -> list[Any]:
        return list(reversed(items)) if reverse else items

    source = _plain_tag_source(rows, reverse)
    job = PipelineJob(name="tag_operators", database=InMemoryArrowDatabase())
    with job:
        source.select_tag_columns(ordered(["a", "b"]), label="tag_select")
        source.drop_tag_columns(ordered(["a", "b"]), label="tag_drop")
        source.map_tags(dict(ordered([("a", "a1"), ("b", "b1")])), label="map_tags")
        source.map_columns(
            dict(ordered([("a", "a1"), ("d1", "one")])), label="map_columns"
        )
        source.pick("struct", "x", out="picked", label="pick")
        source.polars_filter(
            *ordered([pl.col("d1") > 1, pl.col("d2") < 7]), label="polars"
        )
    return job


@pytest.mark.parametrize("policy", POLICIES)
@pytest.mark.parametrize("rows", [0, 8])
@pytest.mark.parametrize("reverse", [False, True])
def test_pick_and_tag_operators_show_the_sync_runs_rows(
    reverse: bool, rows: int, policy: Policy, batch_nodes: list[str]
) -> None:
    """The unary operators ``build_job`` cannot hold (``Pick`` needs a dictionary,
    ``MapColumns`` plain tags), with ``MapTags``, ``SelectTagColumns``,
    ``DropTagColumns`` and ``PolarsFilter`` again: in the batch region, in two tag
    orders and layouts, with and without rows, they show the sync run's rows."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", ProvisionalHashWarning)
        warnings.simplefilter("ignore", PolarsFilterWarning)
        sync = _tag_operator_job(rows, reverse)
        got = _tag_operator_job(rows, reverse)
    _run(sync, SyncPipelineOrchestrator(error_policy=policy))
    _run(got, AsyncPipelineOrchestrator(error_policy=policy))
    assert sorted(batch_nodes) == sorted(TAG_REGION)
    assert _shown(got) == _shown(sync)


def _stored(database: InMemoryArrowDatabase) -> list[Any]:
    """Every stored record, without the columns that hold a time or a random id."""
    records: list[Any] = []
    for path in sorted(database.list_table_paths()):
        table = database.get_all_records(path)
        if table is None:
            continue
        kept = [
            name
            for name in table.column_names
            if name not in ("__recorded_at",) and not name.startswith("__pod_ts")
        ]
        records.append((path, sorted(table.select(kept).to_pylist(), key=repr)))
    return records


@pytest.mark.parametrize("policy", POLICIES)
def test_a_logging_region_node_stores_the_sync_runs_records(
    policy: Policy, batch_nodes: list[str]
) -> None:
    """A region operator node in LOG mode stores what the sync run stores; under
    REPLAY it hands on the stored rows, as the sync run does."""

    def run(orchestrator: Any, mode: CacheMode, log: InMemoryArrowDatabase) -> Any:
        job = _build(arrangements(MAIN)[0])
        for label in ("filtered", "pairs", "first"):
            job.nodes[label].attach_databases(pipeline_database=log, cache_mode=mode)
        _run(job, orchestrator)
        return job

    sync_log = InMemoryArrowDatabase()
    async_log = InMemoryArrowDatabase()
    sync_job = run(
        SyncPipelineOrchestrator(error_policy=policy), CacheMode.LOG, sync_log
    )
    async_job = run(
        AsyncPipelineOrchestrator(error_policy=policy), CacheMode.LOG, async_log
    )
    assert _stored(async_log)
    assert _stored(async_log) == _stored(sync_log)
    assert _shown(async_job) == _shown(sync_job)

    batch_nodes.clear()
    replayed = run(
        AsyncPipelineOrchestrator(error_policy=policy),
        CacheMode.REPLAY,
        async_log,
    )
    assert {"filtered", "pairs", "first"} <= set(batch_nodes)
    assert _shown(replayed) == _shown(sync_job)
    assert _stored(async_log) == _stored(sync_log)


def test_a_load_only_run_shows_the_sync_runs_rows(batch_nodes: list[str]) -> None:
    """A load-only run over a store a full run filled sends record batches too, and
    shows the sync load-only run's rows."""
    database = InMemoryArrowDatabase()

    def build() -> PipelineJob:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", ProvisionalHashWarning)
            warnings.simplefilter("ignore", PolarsFilterWarning)
            return build_job(make_source(MAIN), database)

    _run(build(), SyncPipelineOrchestrator())
    sync = build()
    _run(sync, SyncPipelineOrchestrator(), load_only=True)
    got = build()
    _run(got, AsyncPipelineOrchestrator(), load_only=True)
    assert sorted(batch_nodes) == sorted(REGION)
    assert _shown(got) == _shown(sync)


@pytest.mark.parametrize("materialize_results", [True, False])
def test_a_source_feeding_several_region_nodes_and_rows(
    materialize_results: bool, batch_nodes: list[str]
) -> None:
    """One source feeds region operators, a function node and a join, each opening
    its reader before any node runs: every one reads every row, whether or not the
    run keeps the results."""

    def build() -> PipelineJob:
        source = make_source(MAIN)
        partner = DictSource(
            [{"t1": "a", "p1": 1}, {"t1": "b", "p1": 2}],
            tag_columns=["t1"],
            tag_only_columns=True,
            source_id="partner",
        )
        job = PipelineJob(name="fan_out", database=InMemoryArrowDatabase())
        with job:
            source.select_data_columns(["d1"], label="one")
            source.select_data_columns(["d3", "d1"], label="two")
            doubled.pod(source.select_data_columns(["d1"]), label="fn")
            source.join(partner, label="joined")
        return job

    sync = build()
    _run(sync, SyncPipelineOrchestrator(), materialize_results=materialize_results)
    got = build()
    _run(got, AsyncPipelineOrchestrator(), materialize_results=materialize_results)
    assert {"one", "two"} <= set(batch_nodes)
    assert "joined" not in batch_nodes
    for label in ("one", "two", "fn", "joined"):
        node = got.nodes[label]
        expected = sync.nodes[label]
        assert len(list(node.iter_data())) == len(list(expected.iter_data()))
    assert _shown(got)["two"] == _shown(sync)["two"]
    # The join is outside the region and keeps main's async form: rows in arrival
    # order, as on main.
    joined, expected_joined = _shown(got)["joined"], _shown(sync)["joined"]
    assert sorted(joined.pop("rows")) == sorted(expected_joined.pop("rows"))
    assert joined == expected_joined


def test_a_held_source_feeds_a_region_node_rows(batch_nodes: list[str]) -> None:
    """A second run holds the source and the select; the cleared operator after them
    runs on the held rows, as on main, and shows the first run's rows."""
    job = _build(arrangements(MAIN)[0])
    _run(job, AsyncPipelineOrchestrator())
    before = _shown(job)
    job.nodes["first"].clear_cache()
    batch_nodes.clear()
    _run(job, AsyncPipelineOrchestrator())
    assert "pairs" not in batch_nodes
    assert _shown(job) == before


def test_a_many_batch_source_shows_the_sync_runs_rows(batch_nodes: list[str]) -> None:
    """A source of 70,000 rows in many record batches, through a chain of region
    operators and a function node: the async run shows the sync run's rows, in order."""
    count = 70_000
    schema = pa.schema(
        [
            pa.field("unit", pa.large_string(), nullable=False),
            pa.field("t", pa.int64(), nullable=False),
            pa.field("d1", pa.int64(), nullable=False),
            pa.field("d2", pa.float64()),
        ]
    )
    table = pa.Table.from_pydict(
        {
            "unit": [f"u{i % 13}" for i in range(count)],
            "t": list(range(count)),
            "d1": [i % 1000 for i in range(count)],
            "d2": [None if i % 7 == 0 else i * 0.5 for i in range(count)],
        },
        schema=schema,
    )
    table = pa.Table.from_batches(table.to_batches(max_chunksize=4096))

    def build() -> PipelineJob:
        source = ArrowTableSource(
            table, tag_columns=["unit", "t"], tag_only_columns=True, source_id="many"
        )
        job = PipelineJob(name="many", database=InMemoryArrowDatabase())
        with job:
            kept = source.drop_nulls(["d2"], label="kept").filter(
                unit="u3", label="unit"
            )
            pairs = kept.batch(batch_size=3, label="triples").index(
                "d1", 0, label="first"
            )
            doubled.pod(pairs.select_data_columns(["d1"], label="d1"), label="fn")
        return job

    sync = build()
    _run(sync, SyncPipelineOrchestrator())
    got = build()
    _run(got, AsyncPipelineOrchestrator())
    assert {"kept", "unit", "triples", "first", "d1"} <= set(batch_nodes)
    for label in ("kept", "unit", "triples", "first", "d1"):
        assert (
            got.nodes[label]
            .as_table(columns=ALL_COLUMNS)
            .equals(sync.nodes[label].as_table(columns=ALL_COLUMNS))
        ), label
    assert len(list(got.nodes["fn"].iter_data())) == len(
        list(sync.nodes["fn"].iter_data())
    )


@function_pod(output_keys="z")
def fails_on_three(d1: int) -> int:
    if d1 == 3:
        raise ValueError("row 3")
    return d1 * 2


def _records(database: InMemoryArrowDatabase) -> int:
    return sum(
        (database.get_all_records(path) or pa.table({})).num_rows
        for path in database.list_table_paths()
    )


def test_a_logging_operator_after_a_failing_function_stores_nothing() -> None:
    """e7, the function case: under ``fail_fast`` a function node fails on one row and
    the LOG operator node after it stores nothing, on main and here. The operator is
    not a region node (its input is a function node), so it ends as on main."""
    job = PipelineJob(name="e7", database=InMemoryArrowDatabase())
    with job:
        source = DictSource(
            [{"k": i, "d1": i} for i in range(6)],
            tag_columns=["k"],
            tag_only_columns=True,
            source_id="six",
        )
        computed: Any = fails_on_three.pod(source, label="f")
        computed.select_data_columns(["z"], label="sz")
    log = InMemoryArrowDatabase()
    job.nodes["sz"].attach_databases(pipeline_database=log, cache_mode=CacheMode.LOG)
    with pytest.raises(Exception, match="row 3"):
        asyncio.run(
            job.run_async(
                orchestrator=AsyncPipelineOrchestrator(error_policy="fail_fast")
            )
        )
    assert _records(log) == 0


class _Recorder(NoOpObserver):
    """Records node and row events in the order they happen, from any thread."""

    def __init__(self) -> None:
        self.events: list[tuple[str, str, Any]] = []
        self._lock = threading.Lock()

    def contextualize(self, *identity_path: str) -> _Recorder:
        return self

    def _add(self, kind: str, label: str, detail: Any = None) -> None:
        with self._lock:
            self.events.append((kind, label, detail))

    def on_node_start(
        self, node_label: str, node_hash: str, tag_schema: Any = None
    ) -> None:
        self._add("start", node_label)

    def on_node_end(self, node_label: str, node_hash: str) -> None:
        self._add("end", node_label)

    def on_data_start(self, node_label: str, tag: Any, data: Any) -> None:
        self._add("data_start", node_label, repr(sorted(tag.as_dict().items())))

    def on_data_end(
        self,
        node_label: str,
        tag: Any,
        input_data: Any,
        output_data: Any,
        cached: bool,
    ) -> None:
        self._add("data_end", node_label, repr(sorted(tag.as_dict().items())))


@pytest.mark.parametrize("rows", [5, 300])
def test_observer_events_keep_mains_invariants(rows: int) -> None:
    """e9: a source, three region operators and a function node, async. Each node
    starts in topological order, its row events lie between its start and end, an
    upstream node ends before its downstream node, the function node's rows start in
    the order they arrive (the sync run's order), each node's own event sequence is
    the sync run's, and (v) holds at record-batch granularity: the source sends one
    record batch, so every upstream node ends before the function node's first row
    event."""
    # A source's node is named by its source's name.
    chain = ("numbers", "selected", "filtered", "fn")

    def build() -> PipelineJob:
        source = DictSource(
            [{"k": i, "d1": i, "d3": f"v{i % 3}"} for i in range(rows)],
            tag_columns=["k"],
            tag_only_columns=True,
            source_id="numbers",
        )
        job = PipelineJob(name="observed", database=InMemoryArrowDatabase())
        with job:
            selected = source.select_data_columns(["d1", "d3"], label="selected")
            kept = selected.filter(d3="v1", label="filtered").select_data_columns(
                ["d1"], label="after"
            )
            doubled.pod(kept, label="fn")
        return job

    sync_events = _Recorder()
    _run(build(), SyncPipelineOrchestrator(), observer=sync_events)
    recorder = _Recorder()
    _run(build(), AsyncPipelineOrchestrator(), observer=recorder)
    events = recorder.events

    def index(kind: str, label: str) -> int:
        return next(
            i for i, (k, name, _) in enumerate(events) if (k, name) == (kind, label)
        )

    labels = {name for _, name, _ in events}
    assert set(chain) <= labels
    order = (*chain[:3], "after", "fn")
    starts = [index("start", label) for label in order]
    ends = [index("end", label) for label in order]
    # (i) starts in topological order; (iii) an upstream node ends before its
    # downstream node.
    assert starts == sorted(starts)
    assert ends == sorted(ends)
    # (ii) every node's row events lie between its start and its end.
    for position, (kind, label, _) in enumerate(events):
        if kind in ("data_start", "data_end"):
            assert index("start", label) < position < index("end", label)
    # (iv) the function node's rows start in arrival order, the sync run's order, and
    # each ends once, after it started.
    row_starts = [d for k, n, d in events if (k, n) == ("data_start", "fn")]
    row_ends = [d for k, n, d in events if (k, n) == ("data_end", "fn")]
    assert row_starts == [
        d for k, n, d in sync_events.events if (k, n) == ("data_start", "fn")
    ]
    assert sorted(row_ends) == sorted(row_starts)
    for row in row_starts:
        assert events.index(("data_start", "fn", row)) < events.index(
            ("data_end", "fn", row)
        )

    # Each node's own events, in the order they happen (not as a set), are the sync
    # run's; the function node's row ends follow its computations (checked above).
    def sequence(recorded: list[tuple[str, str, Any]], label: str) -> list[Any]:
        return [
            (k, d)
            for k, n, d in recorded
            if n == label and not (label == "fn" and k == "data_end")
        ]

    for label in order:
        assert sequence(events, label) == sequence(sync_events.events, label), label
    # (v), at record-batch granularity (the approved rule): an upstream node's end
    # and a downstream node's row events interleave only between record batches.
    # This in-memory source sends its rows in one record batch, so it and the region
    # operators after it end before the function node's first row event.
    first_row = min(
        i for i, (k, n, _) in enumerate(events) if n == "fn" and k == "data_start"
    )
    for label in order[:-1]:
        assert index("end", label) < first_row, label


def test_a_source_whose_instance_replaces_its_reader_keeps_mains_route(
    batch_nodes: list[str],
) -> None:
    """A bound source whose instance replaces ``async_iter_data`` stays outside the
    region: the async run reads it through the replacement, as main does, and the
    operator after it runs on rows (CodeRabbit on PR #696)."""
    source = make_source(MAIN)
    rows = list(source.iter_data())
    read: list[int] = []

    async def first_two() -> Any:
        read.append(1)
        for pair in rows[:2]:
            yield pair

    source.async_iter_data = first_two  # pyright: ignore[reportAttributeAccessIssue]  # an instance-level reader, the case under test
    job = PipelineJob(name="replaced", database=InMemoryArrowDatabase())
    with job:
        source.select_data_columns(["d1"], label="selected")
    _run(job, AsyncPipelineOrchestrator())
    assert read == [1]
    assert "selected" not in batch_nodes
    assert len(list(job.nodes["selected"].iter_data())) == 2


def _chain() -> PipelineJob:
    """A five-row source and two selects, ``up`` then ``down``, both region nodes."""
    job = PipelineJob(name="chain", database=InMemoryArrowDatabase())
    with job:
        source = DictSource(
            [{"a": "x", "b": i, "d1": i, "d2": 2 * i, "d3": str(i)} for i in range(5)],
            tag_columns=["a", "b"],
            tag_only_columns=True,
            source_id="numbers",
        )
        up = source.select_data_columns(["d1", "d2"], label="up")
        up.select_data_columns(["d2", "d1"], label="down")
    return job


class _RefusingDatabase(InMemoryArrowDatabase):
    """A store whose every write fails."""

    def add_records(self, *args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("the store refused the write")


class _FailingEnd(NoOpObserver):
    """An observer whose end hook raises for ``up``."""

    def contextualize(self, *identity_path: str) -> _FailingEnd:
        return self

    def on_node_end(self, node_label: str, node_hash: str) -> None:
        if node_label == "up":
            raise RuntimeError("the end hook failed")


@pytest.mark.parametrize("policy", POLICIES)
@pytest.mark.parametrize("failure", ["store", "end_hook"])
def test_a_producer_failing_after_its_last_batch_stores_nothing_downstream(
    failure: str, policy: Policy, batch_nodes: list[str]
) -> None:
    """e7 (independent review of PR #696, B1): the region operator ``up`` sends every
    batch, then its LOG write or its end hook fails. Its reader ``down`` (LOG) sees
    the failure, never a normal end, and stores nothing; the run raises ``up``'s
    error, as on main."""
    job = _chain()
    log = InMemoryArrowDatabase()
    job.nodes["down"].attach_databases(pipeline_database=log, cache_mode=CacheMode.LOG)
    observer = None
    if failure == "store":
        job.nodes["up"].attach_databases(
            pipeline_database=_RefusingDatabase(), cache_mode=CacheMode.LOG
        )
        expected = "the store refused the write"
    else:
        observer = _FailingEnd()
        expected = "the end hook failed"
    with pytest.raises(Exception, match=expected):
        _run(job, AsyncPipelineOrchestrator(error_policy=policy), observer=observer)
    assert {"up", "down"} <= set(batch_nodes)
    assert _records(log) == 0


def test_a_source_whose_own_reader_has_no_pinned_snapshot_keeps_mains_route(
    batch_nodes: list[str],
) -> None:
    """A source that reads its rows its own way (``async_iter_data``) and gives
    snapshot batches, but keeps no pinned version, is not read through its batches:
    it stays on main's row route, outside the region, and its own reader runs (and
    raises), as on main; it is never read whole in its place (independent review of
    PR #696, B2)."""
    calls: list[str] = []

    class OwnReader(ArrowTableSource):
        def snapshot_batch_streams(self) -> Iterator[Any]:
            calls.append("snapshot")
            yield ArrowTableSource(
                self.as_table().slice(0, 1),
                tag_columns=["part", "idx"],
                tag_only_columns=True,
                source_id="snapshot",
            )
            raise RuntimeError("the snapshot reader failed")

        async def async_iter_data(  # pyright: ignore[reportImplicitOverride]  # the reader under test
            self,
        ) -> AsyncIterator[tuple[Any, Any]]:
            calls.append("async")
            for stream in self.snapshot_batch_streams():
                for row in stream.iter_data():
                    yield row

    schema = pa.schema(
        [
            pa.field("part", pa.large_string(), False),
            pa.field("idx", pa.int64(), False),
            pa.field("x", pa.int64(), False),
            pa.field("y", pa.int64(), False),
        ]
    )
    source = OwnReader(
        pa.Table.from_pydict(
            {"part": ["a", "b"], "idx": [1, 2], "x": [2, 3], "y": [3, 4]},
            schema=schema,
        ),
        tag_columns=["part", "idx"],
        tag_only_columns=True,
        source_id="snapshot",
    )
    job = PipelineJob(name="own_reader", database=InMemoryArrowDatabase())
    with job:
        source.select_data_columns(["y", "x"], label="selected")
    with pytest.raises(RuntimeError, match="the snapshot reader failed"):
        _run(job, AsyncPipelineOrchestrator())
    assert calls == ["async", "snapshot"]
    assert "selected" not in batch_nodes


class _KeptSync(SyncPipelineOrchestrator):
    """The sync orchestrator, keeping its last result."""

    last: Any = None

    def run(self, *args: Any, **kwargs: Any) -> Any:
        self.last = super().run(*args, **kwargs)
        return self.last


class _KeptAsync(AsyncPipelineOrchestrator):
    """The async orchestrator, keeping its last result."""

    last: Any = None

    def run(self, *args: Any, **kwargs: Any) -> Any:
        self.last = super().run(*args, **kwargs)
        return self.last


@pytest.mark.parametrize("rows", ["some", "none"])
def test_collected_outputs_compare_and_hash_as_the_sync_runs(
    rows: str, batch_nodes: list[str]
) -> None:
    """e10 (independent review of PR #696, B3): every node output a run collects has
    the sync run's form, empty or not: a region node with rows the same stream,
    equal and with an equal hash; one with none (a filter matching no row, the
    nodes after it, every node over a source with no rows) the sync run's
    ``RowsOnRead``, whose stream is equal and has an equal hash."""
    from orcapod.core.operators.static_output_pod import RowsOnRead

    def build() -> PipelineJob:
        source = make_source(MAIN)
        if rows == "none":
            source = ArrowTableSource(
                source.as_table().slice(0, 0),
                tag_columns=list(source.keys()[0]),
                tag_only_columns=True,
                source_id="none",
            )
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", ProvisionalHashWarning)
            warnings.simplefilter("ignore", PolarsFilterWarning)
            return build_job(source)

    sync, run = _KeptSync(), _KeptAsync()
    _run(build(), sync)
    _run(build(), run)
    assert sorted(batch_nodes) == sorted(REGION)
    expected = {node.label: s for node, s in sync.last.node_outputs.items()}
    got = {node.label: s for node, s in run.last.node_outputs.items()}
    assert got.keys() == expected.keys()
    empty = {"nothing", "after_nothing"} if rows == "some" else set(REGION)
    for label in REGION:
        left, right = got[label], expected[label]
        assert type(left) is type(right), label
        assert isinstance(left, RowsOnRead) == (label in empty), label
        if isinstance(left, RowsOnRead):
            left, right = left.built(), right.built()
        if label == "polars_filtered":
            # ``==`` on a ``PolarsFilter`` stream raises on main as here (it compares
            # Polars expressions); its identity is compared by its content hash.
            assert left.content_hash() == right.content_hash(), label
        else:
            assert left == right, label
        assert hash(left) == hash(right), label
