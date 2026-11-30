"""ITL-1800: the async orchestrator runs source and operator nodes as the sync path does.

A source node whose async read is its sync rows, and an operator node whose every
input is such a node, run their ``execute`` and hand on their output stream (an Arrow
table) as the sync orchestrator does; no row is made between them. A node that reads
rows (function, side-effect, an operator over one, a held node) gets the rows of that
stream. These tests check that every node of a job shows, and stores, exactly what the
sync orchestrator and the row route (the async path before ITL-1800) give, over every
operator kind, several tag orders, layouts and roles, both row error policies, failures
and cancellation.
"""

from __future__ import annotations

import asyncio
import re
import threading
import warnings
from collections.abc import AsyncIterator
from typing import Any, Literal

import pyarrow as pa
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.nodes.source_node import SourceJobNode, SourceNodeBase
from orcapod.core.operators.column_selection import SelectDataColumns
from orcapod.core.sources import ArrowTableSource
from orcapod.core.streams.base import (
    async_read_is_iter_data,
    reads_iter_data_when_async,
)
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import ProvisionalHashWarning
from orcapod.pipeline import AsyncPipelineOrchestrator, async_orchestrator
from orcapod.protocols.core_protocols import DataProtocol, TagProtocol
from orcapod.sources import PollingSource
from tests.test_core.operators.several_items import MAIN, Arrangement, arrangements
from tests.test_pipeline.test_stream_transport_equivalence import (
    DELIVERED,
    build_job,
)

pytestmark = [
    pytest.mark.filterwarnings("ignore::orcapod.errors.PolarsFilterWarning"),
    pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning"),
]

ALL_COLUMNS = {
    "meta": True,
    "source": True,
    "system_tags": True,
    "context": True,
    "content_hash": True,
}

LABELS: tuple[str, ...] = (
    "joined",
    "mapped",
    "no_nulls",
    "after_no_nulls",
    "grouped",
    "after_grouped",
    "batched",
    "tagged",
    "doubled",
    "noted",
    "semi",
    "after_semi",
    "after_merged",
    "after_rejoined",
    "nothing",
    "after_nothing",
)


def _job(arrangement: Arrangement, database: Any) -> Any:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", ProvisionalHashWarning)
        return build_job(arrangement, database)


def _tables(job: Any) -> dict[str, pa.Table]:
    """Every node's rows (each column group) after its run, by label."""
    return {
        label: job.nodes[label].as_table(columns=ALL_COLUMNS).combine_chunks()
        for label in LABELS
    }


def _stored(database: InMemoryArrowDatabase) -> dict[str, pa.Table]:
    """Every table the run stored, without its insertion times and random ids."""
    stored: dict[str, pa.Table] = {}
    for path in database.list_table_paths():
        table = database.get_all_records(path)
        assert table is not None
        volatile = [
            name
            for name in table.column_names
            if name
            in (
                "__recorded_at",
                "__pod_ts",
                "__data_id",
                "__pipeline_record_id",
                "__ctx_run_id",
                "executed_at",
            )
            or "run_id" in name
            or name.endswith("_ts")
        ]
        stored["/".join(path)] = table.drop_columns(volatile)
    return stored


# Function results carry a random result id in their source-info tokens.
_RESULT_ID = re.compile(r"::[0-9a-f]{32}::")

# The nodes that run on the table route in ``build_job``: sources' successors that
# are operators over operators and sources only.
TABLE_ROUTE: frozenset[str] = frozenset(
    label for label in LABELS if label not in ("doubled", "noted")
)


def _masked(table: pa.Table) -> pa.Table:
    """``table`` with every result id in a text column replaced by a fixed one."""
    columns = []
    for column in table.columns:
        if pa.types.is_large_string(column.type) or pa.types.is_string(column.type):
            column = pa.chunked_array(
                [
                    pa.array(
                        [
                            None if v is None else _RESULT_ID.sub("::<result>::", v)
                            for v in column.to_pylist()
                        ],
                        column.type,
                    )
                ],
                column.type,
            )
        columns.append(column)
    return pa.Table.from_arrays(columns, schema=table.schema)


def _in_any_order(table: pa.Table) -> pa.Table:
    """``table`` with its rows sorted by their values: for a comparison of row sets."""
    order = sorted(
        range(table.num_rows), key=lambda i: repr(table.slice(i, 1).to_pylist())
    )
    return table.take(pa.array(order, pa.int64()))


def _assert_same(
    got: dict[str, pa.Table],
    expected: dict[str, pa.Table],
    *,
    exact: frozenset[str] = frozenset(),
) -> None:
    """Equal tables by label: exactly for ``exact``, as row sets for the others.

    Result ids are masked everywhere (they are random per run).
    """
    assert got.keys() == expected.keys()
    for label, table in expected.items():
        mine, theirs = _masked(got[label]), _masked(table)
        assert mine.schema.equals(theirs.schema, check_metadata=True), label
        if label not in exact:
            mine, theirs = _in_any_order(mine), _in_any_order(theirs)
        assert mine.equals(theirs, check_metadata=True), label


def _without_meta(tables: dict[str, pa.Table]) -> dict[str, pa.Table]:
    """Each table without its ``__`` meta columns."""
    return {
        label: table.drop_columns([n for n in table.column_names if n.startswith("__")])
        for label, table in tables.items()
    }


def _run_three_ways(
    arrangement: Arrangement,
    monkeypatch: pytest.MonkeyPatch,
    *,
    policy: Literal["continue", "fail_fast"],
) -> list[tuple[dict[str, pa.Table], dict[str, pa.Table], list[int]]]:
    """Sync, async (table route) and async (row route) runs of one job."""
    runs = []
    for route in ("sync", "table", "row"):
        database = InMemoryArrowDatabase()
        job = _job(arrangement, database)
        DELIVERED.clear()
        with monkeypatch.context() as patch:
            if route == "row":
                patch.setattr(async_orchestrator, "_table_route", lambda *_: set())
            if route == "sync":
                from orcapod.pipeline import SyncPipelineOrchestrator

                job.run(orchestrator=SyncPipelineOrchestrator(error_policy=policy))
            else:
                job.run(orchestrator=AsyncPipelineOrchestrator(error_policy=policy))
        runs.append((_tables(job), _stored(database), sorted(DELIVERED)))
    return runs


@pytest.mark.parametrize("policy", ["continue", "fail_fast"])
# Every fourth arrangement: each tag order, layout and role at least once.
@pytest.mark.parametrize("arrangement", arrangements(MAIN)[::4], ids=lambda a: a.id)
def test_async_job_equals_sync_and_the_row_route(
    arrangement: Arrangement,
    policy: Literal["continue", "fail_fast"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every node's rows, every stored table and every delivery agree three ways.

    The table route equals the sync path exactly (row order included) on every node it
    runs, and the row route (the async path before ITL-1800) on every node as row sets,
    meta columns included: the row route's order follows arrival, and the rows a node
    reading rows gets keep their meta columns on both async routes, as before (the sync
    path's side-effect node shows none of its input's ``__computed`` meta column, a
    difference that predates this change, ITL-1807).
    """
    (sync, sync_stored, sync_delivered), table, row = _run_three_ways(
        arrangement, monkeypatch, policy=policy
    )
    assert sync_delivered
    _assert_same(
        {label: t for label, t in table[0].items() if label in TABLE_ROUTE},
        {label: t for label, t in sync.items() if label in TABLE_ROUTE},
        exact=TABLE_ROUTE,
    )
    _assert_same(_without_meta(table[0]), _without_meta(sync))
    _assert_same(table[0], row[0])
    _assert_same(table[1], sync_stored)
    _assert_same(table[1], row[1])
    assert table[2] == sync_delivered == row[2]


def test_source_and_operator_nodes_run_their_execute_and_make_no_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On the table route no operator's row form runs and no source is read by row."""
    job = _job(arrangements(MAIN)[0], InMemoryArrowDatabase())
    executed: list[str] = []
    for cls in (SourceNodeBase, OperatorJobNode):
        original = cls.execute

        def execute(
            self: Any, *args: Any, _original: Any = original, **kwargs: Any
        ) -> Any:
            executed.append(self.label)
            return _original(self, *args, **kwargs)

        monkeypatch.setattr(cls, "execute", execute)

    def refused(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("a row form ran on the table route")

    monkeypatch.setattr(SelectDataColumns, "async_execute", refused)
    monkeypatch.setattr(OperatorJobNode, "async_execute", refused)
    job.run(orchestrator=AsyncPipelineOrchestrator())
    assert {"joined", "grouped", "after_grouped", "batched", "semi"} <= set(executed)


class _ArrivalSource(ArrowTableSource):
    """A source that decides when its async rows arrive: it keeps its async read."""

    reads: int = 0

    async def async_iter_data(
        self,
    ) -> AsyncIterator[tuple[TagProtocol, DataProtocol]]:
        type(self).reads += 1
        for row in self.iter_data():
            await asyncio.sleep(0)
            yield row


def _table(n: int) -> pa.Table:
    return pa.table(
        {
            "a": pa.array([f"k{i % 3}" for i in range(n)], pa.large_string()),
            "b": pa.array(range(n), pa.int64()),
            "x": pa.array(range(n), pa.int64()),
            "y": pa.array([i * 2 for i in range(n)], pa.int64()),
        }
    )


def test_a_source_with_its_own_async_read_keeps_it() -> None:
    """An unmarked ``async_iter_data`` override is read by the async path, as before."""
    source = _ArrivalSource(
        _table(5), tag_columns=["a", "b"], tag_only_columns=True, source_id="arr"
    )
    assert not reads_iter_data_when_async(source)
    assert reads_iter_data_when_async(
        ArrowTableSource(
            _table(5), tag_columns=["a", "b"], tag_only_columns=True, source_id="t"
        )
    )
    assert not PollingSource.async_iter_data.__dict__.get(
        "_orcapod_async_read_is_iter_data", False
    )
    job = PipelineJob(database=InMemoryArrowDatabase())
    with job:
        source.select_data_columns(["y"], label="sel")
    _ArrivalSource.reads = 0
    job.run(orchestrator=AsyncPipelineOrchestrator())
    assert _ArrivalSource.reads == 1
    assert job.nodes["sel"].as_table()["y"].to_pylist() == [0, 2, 4, 6, 8]


@function_pod(output_keys="z")
def fails_on_odd(y: int | None) -> int:
    assert y is not None
    if y % 4 == 2:
        raise ValueError(f"odd {y}")
    return y + 1


def _select_then_function(database: Any) -> Any:
    source = ArrowTableSource(
        _table(8), tag_columns=["a", "b"], tag_only_columns=True, source_id="t"
    )
    job = PipelineJob(database=database)
    with job:
        selected = source.select_data_columns(["y"], label="sel")
        fails_on_odd.pod(selected, label="f")
    return job


def test_failing_rows_under_continue_match_sync() -> None:
    """Rows a function fails on are skipped alike, over a table-route select."""
    from orcapod.pipeline import SyncPipelineOrchestrator

    results = []
    for orchestrator in (
        SyncPipelineOrchestrator(error_policy="continue"),
        AsyncPipelineOrchestrator(error_policy="continue"),
    ):
        job = _select_then_function(InMemoryArrowDatabase())
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            summary = job.run(orchestrator=orchestrator)
        table = job.nodes["f"].as_table(columns=ALL_COLUMNS)
        results.append(
            (
                sorted(table.select(["a", "b", "z"]).to_pylist(), key=str),
                summary.nodes["f"].failed,
            )
        )
    assert results[0] == results[1]
    assert results[0][1] == 4


def test_failing_row_under_fail_fast_raises_as_sync() -> None:
    """``fail_fast`` raises the row's error on both orchestrators."""
    from orcapod.pipeline import SyncPipelineOrchestrator

    for orchestrator in (
        SyncPipelineOrchestrator(error_policy="fail_fast"),
        AsyncPipelineOrchestrator(error_policy="fail_fast"),
    ):
        job = _select_then_function(InMemoryArrowDatabase())
        with pytest.raises(ValueError, match="odd"):
            job.run(orchestrator=orchestrator)


def test_a_failing_table_route_node_fails_the_run_and_its_successors_do_not_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An operator that raises fails the run with its own error, alone."""
    job = _select_then_function(InMemoryArrowDatabase())

    def broken(self: Any, *args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("operator broke")

    monkeypatch.setattr(OperatorJobNode, "execute", broken)
    with pytest.raises(RuntimeError, match="operator broke") as raised:
        job.run(orchestrator=AsyncPipelineOrchestrator())
    assert not any(
        "also failed" in note for note in getattr(raised.value, "__notes__", [])
    )


def test_cancelling_an_async_run_over_the_table_route_does_not_hang() -> None:
    """A run cancelled while a function row is in flight stops."""
    started = asyncio.Event()

    @function_pod(output_keys="z")
    async def slow(y: int | None) -> int | None:
        started.set()
        await asyncio.sleep(30)
        return y

    async def scenario() -> None:
        source = ArrowTableSource(
            _table(4), tag_columns=["a", "b"], tag_only_columns=True, source_id="t"
        )
        job = PipelineJob(database=InMemoryArrowDatabase())
        with job:
            slow.pod(source.select_data_columns(["y"], label="sel"), label="f")
        run = asyncio.ensure_future(job.run_async())
        await asyncio.wait_for(started.wait(), 10)
        _ = run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(run, 10)

    asyncio.run(scenario())


class _GatedScan:
    """A source node's table read that waits, on its thread, until the test opens it.

    ``started`` is set when the read begins, ``gate`` lets it go on, and ``opened``
    records whether the gate was opened before the wait expired.
    """

    def __init__(self, wait: float) -> None:
        self.started = threading.Event()
        self.gate = threading.Event()
        self.finished = threading.Event()
        self.opened: list[bool] = []
        self.threads: list[str] = []
        self._wait = wait

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        original = SourceJobNode._rows_table  # pyright: ignore[reportPrivateUsage]  # the read under test

        def gated(node: Any) -> Any:
            self.threads.append(threading.current_thread().name)
            self.started.set()
            self.opened.append(self.gate.wait(self._wait))
            try:
                return original(node)
            finally:
                self.finished.set()

        monkeypatch.setattr(SourceJobNode, "_rows_table", gated)


class _ThreadedReadSource(ArrowTableSource):
    """A source whose async read, its sync rows, runs off the loop (as SpiralDB's)."""

    @async_read_is_iter_data
    async def async_iter_data(
        self,
    ) -> AsyncIterator[tuple[TagProtocol, DataProtocol]]:
        rows = await asyncio.to_thread(list, self.iter_data())
        for row in rows:
            yield row


def _select_job() -> Any:
    source = _ThreadedReadSource(
        _table(4), tag_columns=["a", "b"], tag_only_columns=True, source_id="t"
    )
    job = PipelineJob(database=InMemoryArrowDatabase())
    with job:
        source.select_data_columns(["y"], label="sel")
    return job


async def _until(event: threading.Event, deadline: float) -> None:
    """Wait on the loop, without blocking it, until ``event`` is set."""
    loop = asyncio.get_running_loop()
    end = loop.time() + deadline
    while not event.is_set():
        assert loop.time() < end, "timed out"
        await asyncio.sleep(0.005)


def test_the_event_loop_keeps_running_while_a_source_node_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A source that reads off the event loop is read off it on the table route too.

    Other tasks go on meanwhile. The read waits for the loop to open its gate; a read on the loop would wait out
    its time with the loop stopped (as the regression did) and the heartbeat would not
    tick until it ended.
    """
    scan = _GatedScan(wait=2.0)
    scan.install(monkeypatch)
    ticks_during_scan: list[int] = []

    async def heartbeat() -> None:
        await _until(scan.started, 10)
        ticks = 0
        while not scan.finished.is_set():
            ticks += 1
            if ticks == 3:
                scan.gate.set()
            await asyncio.sleep(0.005)
        ticks_during_scan.append(ticks)

    async def scenario() -> None:
        job = _select_job()
        beat = asyncio.ensure_future(heartbeat())
        await job.run_async()
        await asyncio.wait_for(beat, 10)
        assert job.nodes["sel"].as_table().num_rows == 4

    asyncio.run(scenario())
    assert scan.opened == [True]
    assert ticks_during_scan and ticks_during_scan[0] >= 3
    assert scan.threads and scan.threads[0].startswith("orcapod-source-read")


def test_cancelling_an_async_run_during_a_source_read_returns_promptly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run cancelled while a source node reads stops waiting at once.

    The read already running is not interrupted: it ends on its own reader thread and
    its result is dropped, as the SpiralDB reader thread did before ITL-1800.
    """
    scan = _GatedScan(wait=5.0)
    scan.install(monkeypatch)
    elapsed: list[float] = []

    async def scenario() -> None:
        loop = asyncio.get_running_loop()
        run = asyncio.ensure_future(_select_job().run_async())
        try:
            await _until(scan.started, 10)
            assert not scan.finished.is_set()
            _ = run.cancel()
            start = loop.time()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(run, 5)
            elapsed.append(loop.time() - start)
            assert not scan.finished.is_set()
        finally:
            scan.gate.set()

    asyncio.run(scenario())
    assert elapsed and elapsed[0] < 1.0
    assert scan.finished.wait(5)
    assert scan.opened == [True]


def test_materialized_outputs_of_the_table_route_equal_sync() -> None:
    """``OrchestratorResult.node_outputs`` holds the sync path's output streams."""
    from orcapod.pipeline import SyncPipelineOrchestrator

    tables = []
    for orchestrator in (SyncPipelineOrchestrator(), AsyncPipelineOrchestrator()):
        job = _job(arrangements(MAIN)[0], InMemoryArrowDatabase())
        graph = job._node_graph  # pyright: ignore[reportPrivateUsage]  # the job's graph
        assert graph is not None
        result = orchestrator.run(graph)
        tables.append(
            {
                node.label: result.node_outputs[node]
                .as_table(columns=ALL_COLUMNS)
                .combine_chunks()
                for node in result.node_outputs
            }
        )
    _assert_same(
        _without_meta(tables[1]),
        _without_meta(tables[0]),
        exact=frozenset(label for label in tables[0] if label in TABLE_ROUTE),
    )


def test_load_only_async_equals_sync(monkeypatch: pytest.MonkeyPatch) -> None:
    """A load-only run after a full run shows the same rows on both orchestrators."""
    from orcapod.pipeline import SyncPipelineOrchestrator

    shown = []
    for orchestrator in (SyncPipelineOrchestrator(), AsyncPipelineOrchestrator()):
        database = InMemoryArrowDatabase()
        job = _job(arrangements(MAIN)[0], database)
        job.run()
        for label in LABELS:
            job.nodes[label].clear_cache()
        job.run(orchestrator=orchestrator, load_only=True)
        shown.append(_tables(job))
    _assert_same(_without_meta(shown[1]), _without_meta(shown[0]), exact=TABLE_ROUTE)
