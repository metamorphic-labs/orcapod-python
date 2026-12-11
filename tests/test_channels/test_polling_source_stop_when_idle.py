"""``PollingConfig(stop_when_idle=True)``: an async run over a finite backend ends (ITL-2253).

Without the option a ``PollingSource`` polls until ``duration`` elapses or the run is
cancelled, so ``run_async()`` over a backend that has run out of rows never ended. Every
async run here is bounded by ``asyncio.wait_for``, so a regression fails instead of
hanging.
"""

from __future__ import annotations

import asyncio
from typing import Any, ClassVar

import pyarrow as pa
import pytest

from orcapod import function_pod
from orcapod.core.sources.polling_source import PollingSource
from orcapod.databases import InMemoryArrowDatabase
from orcapod.pipeline.job import PipelineJob
from orcapod.types import Cursor, PollingConfig, Schema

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
) -> PollingSource[int]:
    return PollingSource(
        backend,
        tag_columns=tag_columns,
        tag_only_columns=True,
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
@pytest.mark.parametrize("backend_type", [_Batches, _TwoBatches, _EmptyFetch])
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
