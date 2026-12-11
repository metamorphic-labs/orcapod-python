"""``PollingConfig(stop_when_idle=True)``: an async run over a finite backend ends (ITL-2253).

Without the option a ``PollingSource`` polls until ``duration`` elapses or the run is
cancelled, so ``run_async()`` over a backend that has run out of rows never ended. Every
async run here is bounded by ``asyncio.wait_for``, so a regression fails instead of
hanging.
"""

from __future__ import annotations

import asyncio
from threading import Event
from typing import Any, ClassVar, cast

import pyarrow as pa
import pytest
from typing_extensions import override

from orcapod import function_pod
from orcapod.core.sources.polling_source import PollingSource, _close_completely
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import SchemaInconsistencyError
from orcapod.pipeline.job import PipelineJob
from orcapod.types import Cursor, PollingConfig, Schema

COLUMNS = ("site", "event", "val", "weight")

TIMEOUT = 10.0
"""Seconds an async run may take before the test fails (the runs here take far less)."""


class _Batches:
    """A backend that serves its batches in turn, then reports nothing new."""

    BATCHES: ClassVar[list[dict[str, list[Any]]]] = [
        {
            "site": ["a", "b"],
            "event": [1, 2],
            "val": [10, 20],
            "weight": [0.5, 1.5],
        },
    ]

    def __init__(self) -> None:
        self.polls = 0

    def identity(self) -> str:
        return type(self).__name__

    def to_config(self) -> None:
        return None

    @classmethod
    def from_config(cls, config: Any) -> _Batches:
        return cls()

    def schema(self) -> Schema:
        return Schema({"site": str, "event": int, "val": int, "weight": float})

    async def poll(self, cursor: Cursor[int] | None = None) -> bool:
        self.polls += 1
        index = cursor.value if cursor is not None else 0
        return index < len(self.BATCHES)

    async def fetch(
        self, cursor: Cursor[int] | None = None
    ) -> tuple[Cursor[int], dict[str, list[Any]]]:
        index = cursor.value if cursor is not None else 0
        if index >= len(self.BATCHES):
            return Cursor(value=index), {}
        return Cursor(value=index + 1), self.BATCHES[index]

    async def close(self) -> None:
        pass


class _TwoBatches(_Batches):
    """New rows on the first two fetches, nothing on the third poll."""

    BATCHES: ClassVar[list[dict[str, list[Any]]]] = [
        *_Batches.BATCHES,
        {"site": ["c", "a"], "event": [3, 4], "val": [30, 40], "weight": [2.5, 3.5]},
    ]


class _ThreeBatches(_Batches):
    """Three batches: the start-of-run check, the read and the loop each find new rows."""

    BATCHES: ClassVar[list[dict[str, list[Any]]]] = [
        *_TwoBatches.BATCHES,
        {"site": ["b"], "event": [5], "val": [50], "weight": [4.5]},
    ]


class _NoBatches(_Batches):
    """A backend with no rows at all."""

    BATCHES: ClassVar[list[dict[str, list[Any]]]] = []


class _EmptyFetch(_Batches):
    """Its poll keeps reporting new data, but a fetch after the first returns no rows."""

    async def poll(self, cursor: Cursor[int] | None = None) -> bool:
        self.polls += 1
        return True


@function_pod(output_keys="score")
def _score(val: int, weight: float) -> float:
    return val * weight


def _source(
    backend: _Batches,
    tag_columns: tuple[str, ...],
    *,
    stop_when_idle: bool,
    interval: float = 30.0,
    duration: float = 0.0,
    tag_only_columns: bool = True,
) -> PollingSource[int]:
    return PollingSource(
        backend,
        tag_columns=tag_columns,
        tag_only_columns=tag_only_columns,
        record_id_columns=("site", "event"),
        polling_config=PollingConfig(
            interval=interval,
            duration=duration,
            max_missed_intervals=1000,
            stop_when_idle=stop_when_idle,
        ),
        source_id="finite_backend",
    )


def _job(source: PollingSource[int]) -> PipelineJob:
    job = PipelineJob(name="finite_polling", database=InMemoryArrowDatabase())
    with job:
        _ = _score.pod(source, label="scored")
    return job


def _rows(job: PipelineJob) -> list[dict[str, Any]]:
    table: pa.Table = job.nodes["scored"].as_table()
    return sorted(table.to_pylist(), key=lambda row: (row["site"], row["event"]))


TAG_ORDERS = [("site", "event"), ("event", "site")]


@pytest.mark.parametrize("tag_columns", TAG_ORDERS)
@pytest.mark.parametrize(
    "backend_type", [_Batches, _TwoBatches, _ThreeBatches, _NoBatches, _EmptyFetch]
)
@pytest.mark.asyncio
async def test_an_async_run_over_an_idle_backend_ends_with_the_sync_rows(
    backend_type: type[_Batches], tag_columns: tuple[str, ...]
) -> None:
    """The issue's repro (one batch, then nothing), and backends with more batches.

    ``interval=30`` as in the report: the run must end at the poll that finds nothing,
    not wait for a duration or a further tick.
    """
    sync_job = _job(
        _source(backend_type(), tag_columns, stop_when_idle=True, interval=0.01)
    )
    _ = sync_job.run()

    async_job = _job(
        _source(
            backend_type(),
            tag_columns,
            stop_when_idle=True,
            interval=30.0 if backend_type is _Batches else 0.01,
        )
    )
    _ = await asyncio.wait_for(async_job.run_async(), timeout=TIMEOUT)

    expected = [
        {"site": site, "event": event, "score": val * weight}
        for batch in backend_type.BATCHES
        for site, event, val, weight in zip(
            batch["site"], batch["event"], batch["val"], batch["weight"], strict=True
        )
    ]
    assert _rows(async_job) == sorted(
        expected, key=lambda row: (row["site"], row["event"])
    )
    assert _rows(async_job) == _rows(sync_job)


@pytest.mark.parametrize("tag_columns", TAG_ORDERS)
@pytest.mark.asyncio
async def test_a_source_iterated_on_its_own_delivers_every_batch_then_ends(
    tag_columns: tuple[str, ...],
) -> None:
    """No start-of-run check: the loop polls, fetches both batches, then the idle poll ends it."""
    backend = _TwoBatches()
    source = _source(backend, tag_columns, stop_when_idle=True, interval=0.01)

    async def collect() -> list[tuple[object, object]]:
        return [
            (tag["site"], tag["event"]) async for tag, _ in source.async_iter_data()
        ]

    keys = await asyncio.wait_for(collect(), timeout=TIMEOUT)

    assert keys == [("a", 1), ("b", 2), ("c", 3), ("a", 4)]
    assert backend.polls == 3


@pytest.mark.asyncio
async def test_the_default_keeps_polling_after_the_backend_is_idle() -> None:
    """Without the option the source is live: it polls on until ``duration`` elapses."""
    backend = _Batches()
    source = _source(
        backend, ("site", "event"), stop_when_idle=False, interval=0.01, duration=0.2
    )

    async def collect() -> int:
        return len([item async for item in source.async_iter_data()])

    rows = await asyncio.wait_for(collect(), timeout=TIMEOUT)

    assert rows == 2
    assert PollingConfig().stop_when_idle is False
    # One poll found the batch; every later one found nothing and the loop went on.
    assert backend.polls > 3


@pytest.mark.parametrize("first_poll_fails", [False, True])
@pytest.mark.asyncio
async def test_async_duration_prevents_another_poll(first_poll_fails: bool) -> None:
    """Neither the next scheduled tick nor an error retry may start after expiry."""

    class Backend(_Batches):
        async def poll(self, cursor: Cursor[int] | None = None) -> bool:
            has_new = await super().poll(cursor)
            if first_poll_fails and self.polls == 1:
                raise OSError("transient failure")
            return has_new

    backend = Backend()
    source = _source(
        backend, ("site", "event"), stop_when_idle=True, interval=1.0, duration=0.1
    )

    async def collect() -> int:
        return len([item async for item in source.async_iter_data()])

    assert await asyncio.wait_for(collect(), timeout=TIMEOUT) == (
        0 if first_poll_fails else 2
    )
    assert backend.polls == 1


@pytest.mark.asyncio
async def test_idle_close_waits_for_an_in_flight_sync_read() -> None:
    """An idle async poll must leave the backend usable by an active sync read."""
    loop = asyncio.get_running_loop()
    sync_read_started = asyncio.Event()
    async_poll_finished = asyncio.Event()
    release_sync_read = Event()
    events: list[str] = []

    class Backend(_TwoBatches):
        async def poll(self, cursor: Cursor[int] | None = None) -> bool:
            if asyncio.get_running_loop() is loop:
                async_poll_finished.set()
                return False
            if cursor is not None and cursor.value == 1:
                loop.call_soon_threadsafe(sync_read_started.set)
                assert await asyncio.to_thread(release_sync_read.wait, TIMEOUT)
                events.append("sync poll finished")
            return await super().poll(cursor)

        async def close(self) -> None:
            events.append("backend closed")

    source = _source(Backend(), ("site", "event"), stop_when_idle=True)

    async def collect() -> int:
        return len([item async for item in source.async_iter_data()])

    sync_read = asyncio.create_task(asyncio.to_thread(source.as_table))
    try:
        await asyncio.wait_for(sync_read_started.wait(), timeout=TIMEOUT)
        async_read = asyncio.create_task(collect())
        await asyncio.wait_for(async_poll_finished.wait(), timeout=TIMEOUT)
    finally:
        release_sync_read.set()

    assert (await asyncio.wait_for(sync_read, timeout=TIMEOUT)).num_rows == 4
    assert await asyncio.wait_for(async_read, timeout=TIMEOUT) == 4
    assert events == ["sync poll finished", "backend closed"]


@pytest.mark.asyncio
@pytest.mark.parametrize("restricted", [False, True])
async def test_idle_close_leaves_another_async_iterator_active(
    restricted: bool,
) -> None:
    """Each iterator finishes its rows before their shared backend closes."""

    class Backend(_TwoBatches):
        closes: int = 0

        @override
        async def poll(self, cursor: Cursor[int] | None = None) -> bool:
            assert self.closes == 0
            return await super().poll(cursor)

        @override
        async def fetch(
            self, cursor: Cursor[int] | None = None
        ) -> tuple[Cursor[int], dict[str, list[object]]]:
            assert self.closes == 0
            return await super().fetch(cursor)

        @override
        async def close(self) -> None:
            self.closes += 1

    backend = Backend()
    source = _source(backend, ("site", "event"), stop_when_idle=True, interval=0.01)
    expected = [1, 2, 3, 4]
    reader = source.where(event=expected) if restricted else source
    other_rows = reader.async_iter_data()

    async def collect() -> None:
        try:
            tag, _ = await anext(other_rows)
            assert tag["event"] == expected[0]
            assert [
                tag["event"] async for tag, _ in source.async_iter_data()
            ] == expected
            assert backend.closes == 0
            assert [tag["event"] async for tag, _ in other_rows] == expected[1:]
            assert backend.closes == 1
        finally:
            await other_rows.aclose()

    await asyncio.wait_for(collect(), timeout=TIMEOUT)


@pytest.mark.asyncio
@pytest.mark.parametrize("restricted", [False, True])
async def test_reads_during_and_after_idle_close_are_refused(
    restricted: bool,
) -> None:
    class Backend(_Batches):
        @override
        async def poll(self, cursor: Cursor[int] | None = None) -> bool:
            assert not closed
            return await super().poll(cursor)

        @override
        async def close(self) -> None:
            nonlocal closed
            close_started.set()
            _ = await release_close.wait()
            closed = True

    close_started = asyncio.Event()
    release_close = asyncio.Event()
    closed = False
    backend = Backend()
    source = _source(backend, ("site", "event"), stop_when_idle=True, interval=0.01)
    reader = source.where(site="a") if restricted else source

    async def collect() -> int:
        return len([item async for item in source.async_iter_data()])

    async_read = asyncio.create_task(collect())
    try:
        _ = await asyncio.wait_for(close_started.wait(), timeout=TIMEOUT)
        with pytest.raises(RuntimeError, match="shutdown is closing its backend"):
            _ = await asyncio.wait_for(asyncio.to_thread(reader.as_table), timeout=2)
        with pytest.raises(RuntimeError, match="shutdown is closing its backend"):
            _ = await asyncio.wait_for(anext(reader.async_iter_data()), timeout=2)
    finally:
        release_close.set()
        assert await asyncio.wait_for(async_read, timeout=TIMEOUT) == 2

    polls_before = backend.polls
    with pytest.raises(
        RuntimeError, match=r"idle shutdown closed its backend.*head\(\)"
    ):
        _ = reader.as_table()
    with pytest.raises(
        RuntimeError, match=r"idle shutdown closed its backend.*head\(\)"
    ):
        _ = await anext(reader.async_iter_data())
    assert backend.polls == polls_before
    assert source.head().total_rows == 2


@pytest.mark.asyncio
async def test_sync_drain_retries_after_an_async_reader_wins_the_commit() -> None:
    loop = asyncio.get_running_loop()
    sync_fetch_started = asyncio.Event()
    release_sync_fetch = Event()

    class Backend(_TwoBatches):
        async def fetch(
            self, cursor: Cursor[int] | None = None
        ) -> tuple[Cursor[int], dict[str, list[Any]]]:
            if cursor is None and asyncio.get_running_loop() is not loop:
                loop.call_soon_threadsafe(sync_fetch_started.set)
                assert await asyncio.to_thread(release_sync_fetch.wait, TIMEOUT)
            return await super().fetch(cursor)

    backend = Backend()
    source = _source(backend, ("site", "event"), stop_when_idle=True)
    async_rows = source.async_iter_data()
    sync_read = asyncio.create_task(asyncio.to_thread(source.as_table))
    try:
        try:
            await asyncio.wait_for(sync_fetch_started.wait(), timeout=TIMEOUT)
            _ = await asyncio.wait_for(anext(async_rows), timeout=TIMEOUT)
        finally:
            release_sync_fetch.set()
        assert (await asyncio.wait_for(sync_read, timeout=TIMEOUT)).num_rows == 4
        assert backend.polls == 3
    finally:
        await async_rows.aclose()


@pytest.mark.parametrize("stop_when_idle", [True, False])
def test_a_saved_source_keeps_the_option(stop_when_idle: bool) -> None:
    source = _source(_Batches(), ("site", "event"), stop_when_idle=stop_when_idle)
    config = source.to_config()

    assert config["polling_config"]["stop_when_idle"] is stop_when_idle
    loaded = PollingSource.from_config(config)
    assert loaded.to_config()["polling_config"] == config["polling_config"]


def test_a_saved_config_without_the_option_loads_live() -> None:
    config = _source(_Batches(), ("site", "event"), stop_when_idle=True).to_config()
    del config["polling_config"]["stop_when_idle"]

    loaded = PollingSource.from_config(config)

    assert loaded.to_config()["polling_config"]["stop_when_idle"] is False


class _NamedEmptyFetch(_Batches):
    """After its batch, the poll reports new data and the fetch returns named empty lists.

    Polars reads empty lists as Null columns; an empty fetch in that form is still no
    rows (Codex review of PR 765, item 1).
    """

    EMPTY_COLUMNS: ClassVar[tuple[str, ...]] = COLUMNS

    async def poll(self, cursor: Cursor[int] | None = None) -> bool:
        self.polls += 1
        return True

    async def fetch(
        self, cursor: Cursor[int] | None = None
    ) -> tuple[Cursor[int], dict[str, list[Any]]]:
        index = cursor.value if cursor is not None else 0
        if index >= len(self.BATCHES):
            return Cursor(value=index + 1), {name: [] for name in self.EMPTY_COLUMNS}
        return Cursor(value=index + 1), self.BATCHES[index]


class _ReorderedTables(_TwoBatches):
    """Serves each batch as an Arrow table, its columns in another order than declared."""

    async def fetch(self, cursor: Cursor[int] | None = None) -> tuple[Cursor[int], Any]:
        new_cursor, data = await super().fetch(cursor)
        if not data:
            return new_cursor, data
        return new_cursor, pa.table(
            {
                "weight": pa.array(data["weight"], pa.float64()),
                "val": pa.array(data["val"], pa.int64()),
                "event": pa.array(data["event"], pa.int64()),
                "site": pa.array(data["site"], pa.large_string()),
            }
        )


class _NeverIdle(_Batches):
    """Always has a new row: only ``duration`` ends a read of it."""

    async def poll(self, cursor: Cursor[int] | None = None) -> bool:
        self.polls += 1
        return True

    async def fetch(
        self, cursor: Cursor[int] | None = None
    ) -> tuple[Cursor[int], dict[str, list[Any]]]:
        index = cursor.value if cursor is not None else 0
        await asyncio.sleep(0.005)
        return Cursor(value=index + 1), {
            "site": ["a"],
            "event": [index],
            "val": [index],
            "weight": [1.0],
        }


class _RecordsClose(_TwoBatches):
    """Its ``close()`` awaits, then records that its cleanup finished."""

    def __init__(self) -> None:
        super().__init__()
        self.close_started = asyncio.Event()
        self.release_close = asyncio.Event()
        self.closes_finished = 0
        self.hold_close = False

    async def close(self) -> None:
        self.close_started.set()
        if self.hold_close:
            await self.release_close.wait()
        await asyncio.sleep(0)
        self.closes_finished += 1


def _expected(backend_type: type[_Batches]) -> list[dict[str, Any]]:
    return sorted(
        (
            {"site": site, "event": event, "score": val * weight}
            for batch in backend_type.BATCHES
            for site, event, val, weight in zip(
                batch["site"],
                batch["event"],
                batch["val"],
                batch["weight"],
                strict=True,
            )
        ),
        key=lambda row: (row["site"], row["event"]),
    )


@pytest.mark.parametrize("tag_columns", TAG_ORDERS)
@pytest.mark.asyncio
async def test_an_empty_fetch_of_named_empty_lists_is_no_rows(
    tag_columns: tuple[str, ...],
) -> None:
    """Named empty lists end the run without assigning types to their columns."""
    sync_job = _job(
        _source(_NamedEmptyFetch(), tag_columns, stop_when_idle=True, interval=0.01)
    )
    _ = sync_job.run()

    backend = _NamedEmptyFetch()
    source = _source(backend, tag_columns, stop_when_idle=True, interval=0.01)
    async_job = _job(source)
    _ = await asyncio.wait_for(async_job.run_async(), timeout=TIMEOUT)

    assert _rows(async_job) == _rows(sync_job) == _expected(_NamedEmptyFetch)
    # The empty fetch's cursor was committed: the next fetch starts after it.
    assert source._cursor is not None and source._cursor.value >= 2


@pytest.mark.asyncio
@pytest.mark.parametrize("async_read", [False, True])
async def test_an_undeclared_column_in_an_empty_fetch_leaves_the_cursor_unchanged(
    async_read: bool,
) -> None:
    class Backend(_NamedEmptyFetch):
        EMPTY_COLUMNS = (*COLUMNS, "undeclared")

    source = _source(Backend(), ("site", "event"), stop_when_idle=True, interval=0.01)

    async def collect() -> None:
        async for _ in source.async_iter_data():
            pass

    with pytest.raises(SchemaInconsistencyError, match="undeclared.*declared schema"):
        if async_read:
            await asyncio.wait_for(collect(), timeout=TIMEOUT)
        else:
            _ = source.as_table()
    assert source._cursor is not None and source._cursor.value == 1


def test_sync_drain_continues_after_a_batch_excluded_by_where() -> None:
    source = _source(_TwoBatches(), ("site", "event"), stop_when_idle=True)
    table = source.where(event=[3, 4]).as_table()

    assert sorted(cast("list[int]", table.column("event").to_pylist())) == [3, 4]


@pytest.mark.parametrize("tag_columns", TAG_ORDERS)
@pytest.mark.parametrize("backend_type", [_ThreeBatches, _NoBatches])
@pytest.mark.asyncio
async def test_a_sync_node_run_drains_as_the_async_job_does(
    backend_type: type[_Batches], tag_columns: tuple[str, ...]
) -> None:
    """Codex item 2: ``node.run()`` reads to the first idle poll, as ``run_async`` does."""
    node_job = _job(
        _source(backend_type(), tag_columns, stop_when_idle=True, interval=0.01)
    )
    _ = node_job.nodes["scored"].run()

    async_job = _job(
        _source(backend_type(), tag_columns, stop_when_idle=True, interval=0.01)
    )
    _ = await asyncio.wait_for(async_job.run_async(), timeout=TIMEOUT)

    assert _rows(node_job) == _rows(async_job) == _expected(backend_type)


def test_without_the_option_a_sync_read_still_polls_once() -> None:
    """The sync drain is the option's: a live source reads one poll per read."""
    source = _source(_ThreeBatches(), ("site", "event"), stop_when_idle=False)

    table = source.as_table()

    events = cast("list[int]", table.column("event").to_pylist())
    assert sorted(events) == [1, 2]


def test_a_sync_read_of_a_never_idle_backend_ends_at_duration() -> None:
    """The sync drain honours ``duration`` as a wall-clock cap."""
    backend = _NeverIdle()
    source = _source(
        backend, ("site", "event"), stop_when_idle=True, interval=0.01, duration=0.2
    )

    rows = source.as_table().num_rows

    assert rows >= 2
    assert backend.polls < 1000


def test_an_empty_backend_without_the_option_keeps_the_error() -> None:
    source = _source(_NoBatches(), ("site", "event"), stop_when_idle=False)

    with pytest.raises(ValueError, match="no data available yet"):
        _ = source.as_table()


@pytest.mark.parametrize("tag_columns", TAG_ORDERS)
@pytest.mark.asyncio
async def test_batches_as_arrow_tables_in_another_column_order(
    tag_columns: tuple[str, ...],
) -> None:
    """Codex item 4: another physical column layout gives the same rows on both paths."""
    sync_job = _job(
        _source(_ReorderedTables(), tag_columns, stop_when_idle=True, interval=0.01)
    )
    _ = sync_job.run()
    async_job = _job(
        _source(_ReorderedTables(), tag_columns, stop_when_idle=True, interval=0.01)
    )
    _ = await asyncio.wait_for(async_job.run_async(), timeout=TIMEOUT)

    assert _rows(async_job) == _rows(sync_job) == _expected(_ReorderedTables)


@pytest.mark.parametrize("tag_columns", TAG_ORDERS)
@pytest.mark.asyncio
async def test_data_tags_end_with_the_sync_rows(tag_columns: tuple[str, ...]) -> None:
    """Codex item 4: the tags as data-tags (``tag_only_columns=False``)."""

    def job_for() -> PipelineJob:
        return _job(
            _source(
                _ThreeBatches(),
                tag_columns,
                stop_when_idle=True,
                interval=0.01,
                tag_only_columns=False,
            )
        )

    sync_job = job_for()
    _ = sync_job.run()
    async_job = job_for()
    _ = await asyncio.wait_for(async_job.run_async(), timeout=TIMEOUT)

    assert _rows(async_job) == _rows(sync_job) == _expected(_ThreeBatches)


@pytest.mark.asyncio
async def test_the_backend_is_closed_once_at_the_idle_end() -> None:
    backend = _RecordsClose()
    source = _source(backend, ("site", "event"), stop_when_idle=True, interval=0.01)

    async def collect() -> int:
        return len([item async for item in source.async_iter_data()])

    assert await asyncio.wait_for(collect(), timeout=TIMEOUT) == 4
    assert backend.closes_finished == 1


@pytest.mark.parametrize("stop_when_idle", [True, False])
@pytest.mark.asyncio
async def test_a_cancellation_during_close_lets_the_close_finish(
    stop_when_idle: bool,
) -> None:
    """Codex item 3: cancelling the consumer while ``close()`` awaits completes the close.

    With ``stop_when_idle`` the idle end closes the backend; without it the
    ``duration`` end does (the same shutdown code).
    """
    backend = _RecordsClose()
    backend.hold_close = True
    source = _source(
        backend,
        ("site", "event"),
        stop_when_idle=stop_when_idle,
        interval=0.01,
        duration=0.0 if stop_when_idle else 0.1,
    )

    async def collect() -> None:
        async for _ in source.async_iter_data():
            pass

    consumer = asyncio.ensure_future(collect())
    await asyncio.wait_for(backend.close_started.wait(), timeout=TIMEOUT)
    consumer.cancel()
    await asyncio.sleep(0.01)
    # The close is still running: the cancellation did not interrupt it.
    assert backend.closes_finished == 0
    backend.release_close.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(consumer, timeout=TIMEOUT)
    assert backend.closes_finished == 1


class _SlowFirstFetch(_NeverIdle):
    """Never idle; its first fetch takes longer than the ``duration`` of the read."""

    def __init__(self) -> None:
        super().__init__()
        self.fetches = 0

    async def fetch(
        self, cursor: Cursor[int] | None = None
    ) -> tuple[Cursor[int], dict[str, list[Any]]]:
        self.fetches += 1
        if cursor is None:
            await asyncio.sleep(0.3)
        return await super().fetch(cursor)


def test_the_sync_duration_counts_the_first_poll() -> None:
    """CodeRabbit (PR 765, line 895): the sync ``duration`` clock starts before the first poll.

    A first fetch that outlasts ``duration`` used to be followed by another poll and fetch,
    because the clock started after it returned.
    """
    backend = _SlowFirstFetch()
    source = _source(
        backend, ("site", "event"), stop_when_idle=True, interval=0.01, duration=0.1
    )

    assert source.as_table().num_rows == 1
    assert backend.fetches == 1
    assert backend.polls == 0


@pytest.mark.asyncio
async def test_a_cancellation_is_raised_when_the_close_ends_before_the_caller_resumes() -> (
    None
):
    """CodeRabbit (PR 765, line 141): a cancellation is never lost to a close that just ended."""
    release = asyncio.Event()
    started = asyncio.Event()

    async def close() -> None:
        started.set()
        await release.wait()

    caller = asyncio.ensure_future(_close_completely(close))
    await asyncio.wait_for(started.wait(), timeout=TIMEOUT)
    # The close ends in the loop step before the cancelled caller resumes.
    release.set()
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(caller, timeout=TIMEOUT)


@pytest.mark.asyncio
async def test_a_cancellation_is_raised_when_the_close_then_fails() -> None:
    """CodeRabbit (PR 765, line 137): a close that raises after a cancellation keeps it."""
    release = asyncio.Event()
    started = asyncio.Event()

    async def close() -> None:
        started.set()
        await release.wait()
        raise RuntimeError("close failed")

    caller = asyncio.ensure_future(_close_completely(close))
    await asyncio.wait_for(started.wait(), timeout=TIMEOUT)
    caller.cancel()
    await asyncio.sleep(0.01)
    assert not caller.done()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(caller, timeout=TIMEOUT)


@pytest.mark.asyncio
async def test_a_close_failure_without_a_cancellation_propagates() -> None:
    async def close() -> None:
        await asyncio.sleep(0)
        raise RuntimeError("close failed")

    with pytest.raises(RuntimeError, match="close failed"):
        await asyncio.wait_for(_close_completely(close), timeout=TIMEOUT)
