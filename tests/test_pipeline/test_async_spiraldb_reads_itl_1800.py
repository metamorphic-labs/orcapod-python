"""ITL-1800: an async job reads its SpiralDB source nodes as the row route did.

On the table route a SpiralDB source node runs its ``execute`` off the event loop.
These tests check, through the public ``run_async``, three properties the row route
had: two SpiralDB sources are scanned at the same time, each on its own thread; a
cancelled run asks the service for no batch after the one in flight; and the source
node's observer hooks run on the loop, before the run ends, with no completion for a
cancelled scan.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod import PipelineJob
from orcapod.databases import InMemoryArrowDatabase
from orcapod.operators import SelectColumns
from orcapod.pipeline.observer import NoOpObserver
from orcapod.sources import SpiralDBTableSource
from orcapod.types import SchemaLike
from tests.test_databases import fake_spiral_sdk

_PROJECT = "async_reads"
_KEYS = pa.schema([pa.field("k", pa.int64(), nullable=False)])
_SCHEMA = pa.schema(
    [
        pa.field("k", pa.int64(), nullable=False),
        pa.field("x", pa.int64(), nullable=False),
        pa.field("y", pa.large_string(), nullable=True),
    ]
)


def _write(name: str, n: int) -> None:
    table = fake_spiral_sdk.ExternalProject(_PROJECT).create_table(
        f"default.{name}", key_schema=_KEYS
    )
    ks = list(range(n))
    table.write(
        pa.table(
            {"k": ks, "x": [10 * k for k in ks], "y": [f"v{k}" for k in ks]},
            schema=_SCHEMA,
        )
    )
    table.record(_SCHEMA)


@pytest.fixture
def project(tmp_path: Path) -> Iterator[None]:
    """A fake project with tables ``a`` (3 rows) and ``b`` (12 rows)."""
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        _write("a", 3)
        _write("b", 12)
        yield


def _source(name: str) -> SpiralDBTableSource:
    return SpiralDBTableSource(
        project_id=_PROJECT, table_name=name, tag_only_columns=True
    )


def _job(*names: str) -> PipelineJob:
    sources = [_source(name) for name in names]
    job = PipelineJob(database=InMemoryArrowDatabase())
    with job:
        for name, source in zip(names, sources, strict=True):
            SelectColumns(["k", "x"])(source, label=f"read_{name}")
    return job


class _GatedBatches:
    """Holds each scan's first batch, on its reader thread, until ``gate`` opens.

    ``started`` counts the scans waiting at the gate; ``threads`` records the thread
    of each scan's first read.
    """

    def __init__(self, gate: threading.Event | threading.Barrier) -> None:
        self.gate = gate
        self.started = threading.Semaphore(0)
        self.threads: dict[str, int] = {}
        self.timed_out: list[str] = []

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        original = fake_spiral_sdk.FakeReader.read_next_batch

        def gated(reader: Any) -> pa.RecordBatch:
            record = reader._record  # pyright: ignore[reportPrivateUsage]  # the fake's
            user_table = record.identifier.rsplit(".", 1)[-1] in ("a", "b")
            if user_table and record.batches_read == 0 and record.columns is None:
                self.threads[record.identifier] = threading.get_ident()
                self.started.release()
                if isinstance(self.gate, threading.Barrier):
                    try:
                        _ = self.gate.wait()
                    except threading.BrokenBarrierError:
                        self.timed_out.append(record.identifier)
                elif not self.gate.wait(10):
                    self.timed_out.append(record.identifier)
            return original(reader)

        monkeypatch.setattr(fake_spiral_sdk.FakeReader, "read_next_batch", gated)


def _record(name: str) -> fake_spiral_sdk.ScanRecord:
    (record,) = [
        r for r in fake_spiral_sdk.scan_log if r.identifier.endswith(f".{name}")
    ]
    return record


async def _until(condition: Any, deadline: float = 10) -> None:  # pyright: ignore[reportExplicitAny]  # a predicate
    loop = asyncio.get_running_loop()
    end = loop.time() + deadline
    while not condition():
        assert loop.time() < end, "timed out"
        await asyncio.sleep(0.005)


def test_two_spiraldb_sources_are_scanned_at_the_same_time(
    project: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each scan waits at a barrier for the other: one scan at a time never passes it."""
    batches = _GatedBatches(threading.Barrier(2, timeout=5))
    batches.install(monkeypatch)
    fake_spiral_sdk.scan_log.clear()
    job = _job("a", "b")

    asyncio.run(job.run_async())

    assert batches.timed_out == []
    assert len(set(batches.threads.values())) == 2
    assert job.nodes["read_a"].as_table().num_rows == 3
    assert job.nodes["read_b"].as_table().num_rows == 12


def test_a_cancelled_run_reads_no_batch_after_the_one_in_flight(
    project: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Twelve rows in batches of two: the gated first batch is the only one read."""
    gate = threading.Event()
    batches = _GatedBatches(gate)
    batches.install(monkeypatch)
    fake_spiral_sdk.scan_log.clear()

    async def scenario() -> None:
        run = asyncio.ensure_future(_job("b").run_async())
        try:
            await _until(lambda: batches.started.acquire(blocking=False))
            _ = run.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(run, 5)
        finally:
            gate.set()
        await _until(lambda: _record("b").closed)

    asyncio.run(scenario())
    assert batches.timed_out == []
    assert _record("b").batches_read == 1


class _Recorder(NoOpObserver):
    """Records each run and node hook with the thread it ran on."""

    def __init__(self) -> None:
        self.events: list[tuple[str, str, str]] = []

    def on_run_end(self, run_id: str) -> None:
        self.events.append(("run_end", "", threading.current_thread().name))

    def on_node_start(
        self, node_label: str, node_hash: str, tag_schema: SchemaLike | None = None
    ) -> None:
        self.events.append(("node_start", node_label, threading.current_thread().name))

    def on_node_end(self, node_label: str, node_hash: str) -> None:
        self.events.append(("node_end", node_label, threading.current_thread().name))


def test_source_hooks_run_on_the_loop_before_the_run_ends(project: None) -> None:
    observer = _Recorder()
    loop_thread: list[str] = []

    async def scenario() -> None:
        loop_thread.append(threading.current_thread().name)
        await _job("a").run_async(observer=observer)

    asyncio.run(scenario())
    source_events = [
        e
        for e in observer.events
        if e[0].startswith("node") and not e[1].startswith("read_")
    ]
    assert [e[0] for e in source_events] == ["node_start", "node_end"]
    assert {e[2] for e in observer.events} == {loop_thread[0]}
    assert observer.events[-1][0] == "run_end"


def test_a_cancelled_scan_reports_no_source_completion(
    project: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = threading.Event()
    batches = _GatedBatches(gate)
    batches.install(monkeypatch)
    fake_spiral_sdk.scan_log.clear()
    observer = _Recorder()

    async def scenario() -> None:
        run = asyncio.ensure_future(_job("b").run_async(observer=observer))
        try:
            await _until(lambda: batches.started.acquire(blocking=False))
            _ = run.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(run, 5)
        finally:
            gate.set()
        await _until(lambda: _record("b").closed)
        # Give a late hook on the reader thread time to arrive.
        await asyncio.sleep(0.1)

    asyncio.run(scenario())
    kinds = [e[0] for e in observer.events]
    assert kinds[-1] == "run_end"
    assert "node_end" not in kinds


def test_a_run_cancelled_while_a_batch_is_processed_asks_for_no_other(
    project: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancelled after the first batch arrived, before the next is asked for.

    Twelve rows in batches of two. The first batch is held while it is processed
    (its keys are read); the run is cancelled and returns; then the processing goes
    on. The read stops before it asks the service for the second batch.
    """
    gate = threading.Event()
    processing = threading.Event()
    original = SpiralDBTableSource._key_tokens  # pyright: ignore[reportPrivateUsage]  # the step held

    def held(source: SpiralDBTableSource, table: pa.Table) -> list[str]:
        if not processing.is_set():
            processing.set()
            assert gate.wait(10)
        return original(source, table)

    monkeypatch.setattr(SpiralDBTableSource, "_key_tokens", held)
    fake_spiral_sdk.scan_log.clear()

    async def scenario() -> None:
        run = asyncio.ensure_future(_job("b").run_async())
        try:
            await _until(processing.is_set)
            assert _record("b").batches_read == 1
            _ = run.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(run, 5)
        finally:
            gate.set()
        await _until(lambda: _record("b").closed)

    asyncio.run(scenario())
    assert _record("b").batches_read == 1
