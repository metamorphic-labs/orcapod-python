"""Function pod dispatch limits through async jobs and the channel API."""

from __future__ import annotations

import asyncio
import json
import os
from itertools import product
from typing import TYPE_CHECKING, cast, final

import pytest
from typing_extensions import override

from orcapod import PipelineJob
from orcapod.channels import Channel
from orcapod.core.data_function import CachedDataFunction
from orcapod.core.function_pod import FunctionPod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.databases import (
    DeltaTableDatabase,
    InMemoryArrowDatabase,
    NoOpArrowDatabase,
)
from orcapod.errors import RowFailuresWarning
from orcapod.pipeline import AsyncPipelineOrchestrator
from orcapod.pipeline.observer import NoOpObserver
from orcapod.side_effects import InvocationContext
from orcapod.sources import DictSource
from orcapod.system_constants import constants
from orcapod.types import (
    DEFAULT_FUNCTION_POD_CONCURRENCY_CAP,
    PipelineConfig,
    PodConfig,
)

pytestmark = pytest.mark.filterwarnings(
    "ignore:A function pod with a context argument is provisional:orcapod.errors.ProvisionalHashWarning"
)

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    import pyarrow as pa

    from orcapod.pipeline.run_summary import RunSummary
    from orcapod.protocols.core_protocols import DataProtocol, TagProtocol
    from orcapod.protocols.database_protocols import ArrowDatabaseProtocol

ROW_COUNT = 24


@final
class _RowStarts(NoOpObserver):
    """Release a function only after every row has entered the node."""

    def __init__(self, expected: int) -> None:
        self.expected = expected
        self.started: list[int] = []
        self.crashed: list[int] = []
        self.ready = asyncio.Event()

    @override
    def on_data_start(
        self, node_label: str, tag: TagProtocol, data: DataProtocol
    ) -> None:
        if node_label == "add":
            self.started.append(cast(int, tag.as_dict()["row"]))
            if len(self.started) == self.expected:
                self.ready.set()

    @override
    def on_data_crash(
        self, node_label: str, tag: TagProtocol, data: DataProtocol, error: Exception
    ) -> None:
        if node_label == "add":
            self.crashed.append(cast(int, tag.as_dict()["row"]))


def _repeated_job(
    pod: FunctionPod,
    database: InMemoryArrowDatabase,
    *,
    reverse: bool,
    shift: int = 0,
    result_database: ArrowDatabaseProtocol | None = None,
) -> PipelineJob:
    """Build four rows with distinct tags and two distinct pairs of input values."""
    rows = [
        {"group": f"g{i % 2}", "row": i + shift, "x": x, "y": 10 * x}
        for i, x in enumerate((1, 1, 1, 2))
    ]
    tag_columns = ["group", "row"]
    if reverse:
        rows = [dict(reversed(list(row.items()))) for row in rows]
        tag_columns.reverse()
    job = PipelineJob(
        name="repeated", database=database, result_database=result_database
    )
    with job:
        source = DictSource(
            data=rows, tag_columns=tag_columns, tag_only_columns=True, source_id="rows"
        )
        _ = pod(source, label="add")
    return job


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("with_ctx", [False, True], ids=["plain", "context"])
@pytest.mark.parametrize("limit", [1, None], ids=["serial", "unbounded"])
def test_equal_inputs_call_once_and_keep_every_row(
    limit: int | None, with_ctx: bool, reverse: bool
) -> None:
    """Count actual invocations and reuse across different tags and across runs."""
    observer = _RowStarts(expected=4)
    calls: list[int] = []
    gate = False

    async def add(x: int, y: int) -> int:
        calls.append(x)
        if gate:
            _ = await observer.ready.wait()
        return x + y

    async def with_context(x: int, y: int, ctx: InvocationContext) -> int:
        assert ctx.pipeline_run_id is not None
        return await add(x, y)

    pod = FunctionPod.from_fn(
        with_context if with_ctx else add,
        output_keys="total",
        ctx_arg_name="ctx" if with_ctx else None,
        pod_config=PodConfig(max_concurrency=limit),
    )

    def check(job: PipelineJob, shift: int) -> None:
        node = cast(FunctionJobNode, job.nodes_by_label["add"])
        assert node.as_table().sort_by("row").to_pylist() == [
            {"group": f"g{i % 2}", "row": i + shift, "total": 11 * x}
            for i, x in enumerate((1, 1, 1, 2))
        ]

    async def run(job: PipelineJob) -> RunSummary:
        async with asyncio.timeout(10):
            return await job.run_async(observer=observer)

    sync_job = _repeated_job(pod, InMemoryArrowDatabase(), reverse=reverse)
    sync_summary = sync_job.run()
    assert (
        sync_summary.nodes_by_label["add"].computed,
        sync_summary.nodes_by_label["add"].reused,
    ) == (
        2,
        2,
    )
    assert calls == [1, 2]
    check(sync_job, 0)

    calls.clear()
    gate = limit is None
    database = InMemoryArrowDatabase()
    async_job = _repeated_job(pod, database, reverse=reverse)
    summary = asyncio.run(run(async_job))
    assert calls == [1, 2]
    assert (
        summary.nodes_by_label["add"].computed,
        summary.nodes_by_label["add"].reused,
    ) == (2, 2)
    check(async_job, 0)

    calls.clear()
    # New tags have no pipeline records, so this run has to use the result table.
    replay = _repeated_job(pod, database, reverse=reverse, shift=10)
    summary = asyncio.run(run(replay))
    assert calls == []
    assert (
        summary.nodes_by_label["add"].computed,
        summary.nodes_by_label["add"].reused,
    ) == (0, 4)
    check(replay, 10)
    replay = _repeated_job(pod, database, reverse=reverse, shift=20)
    assert replay.run().nodes_by_label["add"].reused == 4
    assert calls == []
    check(replay, 20)


@pytest.mark.parametrize("limit", [1, None], ids=["serial", "unbounded"])
def test_permanent_failure_is_reported_for_each_waiting_row(
    limit: int | None,
) -> None:
    """Every equal row gets its own failed attempt, and a later run can retry."""
    observer = _RowStarts(expected=4)
    calls: list[int] = []
    fail = True

    async def add(x: int, y: int, ctx: InvocationContext) -> int:
        assert ctx.pipeline_run_id is not None
        calls.append(x)
        if fail and x == 1:
            if limit is None:
                _ = await observer.ready.wait()
            raise ValueError("cannot add these values")
        return x + y

    pod = FunctionPod.from_fn(
        add,
        output_keys="total",
        ctx_arg_name="ctx",
        pod_config=PodConfig(max_concurrency=limit),
    )
    job = _repeated_job(pod, InMemoryArrowDatabase(), reverse=False)
    node = cast(FunctionJobNode, job.nodes_by_label["add"])

    async def run() -> None:
        async with asyncio.timeout(10):
            with pytest.warns(RowFailuresWarning, match="3 of 4 rows failed"):
                summary = await job.run_async(observer=observer)
            assert summary.nodes_by_label["add"].failed == 3
            assert sorted(observer.crashed) == [0, 1, 2]
            assert sorted(calls) == [1, 1, 1, 2]
            assert node.as_table().to_pylist() == [
                {"group": "g1", "row": 3, "total": 22}
            ]

    asyncio.run(run())
    fail = False
    calls.clear()
    summary = asyncio.run(job.run_async())
    assert calls == [1]
    assert summary.nodes_by_label["add"].failed == 0
    assert node.as_table().num_rows == 4


@pytest.mark.parametrize("failure", [ValueError, TimeoutError, asyncio.CancelledError])
def test_only_the_invocation_that_fails_loses_its_row(
    failure: type[Exception] | type[asyncio.CancelledError],
) -> None:
    """Equal rows retain their own attempts after an error, timeout or cancellation."""
    calls: list[int] = []
    observer = _RowStarts(expected=4)
    block = False

    async def add(x: int, y: int) -> int:
        calls.append(x)
        if x == 1 and calls.count(1) == 1:
            if block:
                _ = await observer.ready.wait()
            if failure is TimeoutError:
                async with asyncio.timeout(0):
                    _ = await asyncio.Event().wait()
            raise failure()
        return x + y

    pod = FunctionPod.from_fn(
        add, output_keys="total", pod_config=PodConfig(max_concurrency=None)
    )

    def check(job: PipelineJob, summary: RunSummary, failures: int) -> None:
        node = cast(FunctionJobNode, job.nodes_by_label["add"])
        assert node.as_table().sort_by("row").to_pylist() == [
            {"group": "g1", "row": 1, "total": 11},
            {"group": "g0", "row": 2, "total": 11},
            {"group": "g1", "row": 3, "total": 22},
        ]
        stored = node.get_all_records(all_info=True)
        assert stored is not None
        assert stored.sort_by("row")["row"].to_pylist() == [1, 2, 3]
        stats = summary.nodes_by_label["add"]
        assert (stats.failed, stats.computed, stats.reused) == (failures, 2, 1)

    sync_job = _repeated_job(pod, InMemoryArrowDatabase(), reverse=False)
    cancelled = failure is asyncio.CancelledError
    if cancelled:
        with pytest.raises(asyncio.CancelledError):
            _ = sync_job.run()
        assert calls == [1]
    else:
        with pytest.warns(RowFailuresWarning, match="1 of 4 rows failed"):
            summary = sync_job.run()
        assert calls == [1, 1, 2]
        check(sync_job, summary, 1)

    calls.clear()
    block = True
    job = _repeated_job(pod, InMemoryArrowDatabase(), reverse=False)

    async def run() -> RunSummary:
        async with asyncio.timeout(10):
            if cancelled:
                return await job.run_async(observer=observer)
            with pytest.warns(RowFailuresWarning, match="1 of 4 rows failed"):
                return await job.run_async(observer=observer)

    summary = asyncio.run(run())
    assert sorted(calls) == [1, 1, 1, 2]
    assert observer.crashed == ([] if cancelled else [0])
    check(job, summary, int(not cancelled))


@pytest.mark.parametrize("store", ["delta", "memory", "discard"])
@pytest.mark.parametrize("limit", [1, 2, None], ids=["serial", "two", "unbounded"])
def test_async_reuse_requires_a_result_store_hit(
    tmp_path: Path, store: str, limit: int | None
) -> None:
    """Match the sync path's calls, result identity and source tokens for each row."""
    calls: list[tuple[int, int]] = []
    observer = _RowStarts(expected=4 if limit is None else limit)
    async_run = False

    async def add(x: int, y: int) -> int:
        calls.append((x, y))
        if async_run:
            _ = await observer.ready.wait()
        return x + y

    pod = FunctionPod.from_fn(
        add, output_keys="total", pod_config=PodConfig(max_concurrency=limit)
    )

    def make_job(name: str) -> tuple[PipelineJob, InMemoryArrowDatabase]:
        result_db: ArrowDatabaseProtocol
        if store == "delta":
            result_db = DeltaTableDatabase(tmp_path / name)
        elif store == "memory":
            result_db = InMemoryArrowDatabase()
        else:
            result_db = NoOpArrowDatabase()
        pipeline_db = InMemoryArrowDatabase()
        job = _repeated_job(pod, pipeline_db, reverse=False, result_database=result_db)
        return job, pipeline_db

    def row_provenance(
        job: PipelineJob, pipeline_db: InMemoryArrowDatabase
    ) -> list[tuple[int, int, str]]:
        (path,) = pipeline_db.list_table_paths()
        stored = pipeline_db.get_all_records(path, record_id_column="storage_key")
        assert stored is not None
        records = stored.sort_by("row").to_pylist()
        assert [row["row"] for row in records] == [0, 1, 2, 3]
        assert len({row["storage_key"] for row in records}) == 4
        seen: dict[bytes, int] = {}
        delivered = {
            tag.as_dict()["row"]: out
            for tag, out in job.nodes_by_label["add"].iter_data()
        }
        assert set(delivered) == {0, 1, 2, 3}
        provenance: list[tuple[int, int, str]] = []
        for row in records:
            i = cast(int, row["row"])
            out = delivered[i]
            assert out.as_dict() == {"total": 11 if i < 3 else 22}
            result_id = out.datagram_uuid
            assert result_id.bytes == row[constants.DATA_RECORD_ID]
            token = cast(
                str, out.source_info_table().column("_source_total")[0].as_py()
            )
            assert result_id.hex in token
            # Fresh stores generate fresh IDs. Compare which rows share an ID and
            # the complete token with its generated ID replaced by that row index.
            first = seen.setdefault(result_id.bytes, i)
            provenance.append((i, first, token.replace(result_id.hex, str(first))))
        return provenance

    sync_job, sync_db = make_job("sync")
    sync_stats = sync_job.run().nodes_by_label["add"]
    sync_calls = calls.copy()
    sync_provenance = row_provenance(sync_job, sync_db)
    if store == "discard":
        assert sync_calls == [(1, 10)] * 3 + [(2, 20)]
        assert [first for _, first, _ in sync_provenance] == [0, 1, 2, 3]
    else:
        assert sync_calls == [(1, 10), (2, 20)]
        assert [first for _, first, _ in sync_provenance] == [0, 0, 0, 3]

    async def run(job: PipelineJob) -> RunSummary:
        async with asyncio.timeout(10):
            return await job.run_async(observer=observer)

    calls.clear()
    async_run = True
    async_job, async_db = make_job("async")
    async_stats = asyncio.run(run(async_job)).nodes_by_label["add"]
    assert row_provenance(async_job, async_db) == sync_provenance
    assert sorted(calls) == sync_calls
    assert (async_stats.computed, async_stats.reused) == (
        sync_stats.computed,
        sync_stats.reused,
    )


@pytest.mark.parametrize("concurrent", [False, True], ids=["sync", "async"])
def test_rows_use_the_latest_stored_result_at_lookup(concurrent: bool) -> None:
    """A standalone write between the first row and later lookups can win."""
    observer = _RowStarts(expected=4)
    calls: list[int] = []
    standalone_started = asyncio.Event()
    release = asyncio.Event()

    async def add(x: int, y: int) -> int:
        calls.append(x)
        if concurrent:
            task = asyncio.current_task()
            assert task is not None
            if task.get_name() == "standalone":
                standalone_started.set()
            _ = await release.wait()
        return x + y

    pod = FunctionPod.from_fn(
        add, output_keys="total", pod_config=PodConfig(max_concurrency=None)
    )

    result_db = InMemoryArrowDatabase()
    pipeline_db = InMemoryArrowDatabase()
    job = _repeated_job(pod, pipeline_db, reverse=False, result_database=result_db)
    standalone = CachedDataFunction(pod.data_function, result_database=result_db)
    node = cast(FunctionJobNode, job.nodes_by_label["add"])
    _, data = next(node.upstreams[0].iter_data())

    @final
    class WriteBetweenRows(NoOpObserver):
        written: DataProtocol | None = None

        @override
        def on_data_start(
            self, node_label: str, tag: TagProtocol, data: DataProtocol
        ) -> None:
            if node_label == "add" and tag.as_dict()["row"] == 1:
                self.written = standalone.call(data, skip_cache_lookup=True)

    async def run() -> bytes:
        async with asyncio.timeout(10):
            running = asyncio.create_task(job.run_async(observer=observer))
            _ = await observer.ready.wait()
            writing = asyncio.create_task(
                standalone.async_call(data, skip_cache_lookup=True), name="standalone"
            )
            _ = await standalone_started.wait()
            release.set()
            written = await writing
            assert written is not None
            _ = await running
            return written.datagram_uuid.bytes

    if concurrent:
        standalone_id = asyncio.run(run())
        assert calls == [1, 2, 1]
    else:
        writer = WriteBetweenRows()
        _ = job.run(observer=writer)
        assert writer.written is not None
        standalone_id = writer.written.datagram_uuid.bytes
        assert calls == [1, 1, 2]

    (pipeline_path,) = pipeline_db.list_table_paths()
    stored = pipeline_db.get_all_records(pipeline_path, record_id_column="storage_key")
    assert stored is not None
    records = stored.sort_by("row").to_pylist()
    delivered = {tag.as_dict()["row"]: out for tag, out in node.iter_data()}
    assert [row["row"] for row in records] == [0, 1, 2, 3]
    assert [row["__computed"] for row in records] == [True, False, False, True]
    result_ids = [row[constants.DATA_RECORD_ID] for row in records]
    assert result_ids[0] != standalone_id
    assert result_ids[1:3] == [standalone_id, standalone_id]
    assert len(set(result_ids)) == 3
    assert len({row["storage_key"] for row in records}) == 4
    for i, result_id in enumerate(result_ids):
        out = delivered[i]
        assert out.as_dict() == {"total": 11 if i < 3 else 22}
        assert out.datagram_uuid.bytes == result_id
        assert out.datagram_uuid.hex in str(out.source_info_table().to_pylist())
    assert delivered[1].source_info_table().equals(delivered[2].source_info_table())
    (path,) = result_db.list_table_paths()
    results = result_db.get_all_records(path)
    assert results is not None and results.num_rows == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("fail_fast", [False, True], ids=["cancel", "fail-fast"])
async def test_stopping_an_async_run_with_waiters_allows_retry(fail_fast: bool) -> None:
    """Task group cancellation releases waiting rows and the next run starts fresh."""
    observer = _RowStarts(expected=4)
    blocker = asyncio.Event()
    calls: list[int] = []
    retry = False

    async def add(x: int, y: int) -> int:
        calls.append(x)
        if not retry:
            _ = await observer.ready.wait()
            if x == 2 and fail_fast:
                raise ValueError("stop this run")
            _ = await blocker.wait()
        return x + y

    pod = FunctionPod.from_fn(
        add, output_keys="total", pod_config=PodConfig(max_concurrency=None)
    )
    job = _repeated_job(pod, InMemoryArrowDatabase(), reverse=False)
    async with asyncio.timeout(10):
        if fail_fast:
            with pytest.raises(ValueError, match="stop this run"):
                _ = await job.run_async(
                    orchestrator=AsyncPipelineOrchestrator(error_policy="fail_fast"),
                    observer=observer,
                )
        else:
            task = asyncio.create_task(job.run_async(observer=observer))
            _ = await observer.ready.wait()
            _ = task.cancel()
            with pytest.raises(asyncio.CancelledError):
                _ = await task
        assert calls == [1, 2]
        retry = True
        calls.clear()
        summary = await job.run_async()
        assert calls == [1, 2]
        assert summary.nodes_by_label["add"].rows == 4


def _source(reverse: bool, *, tag_only: bool | list[str] = True) -> DictSource:
    """Build rows with the requested tag roles in either layout."""
    rows = [
        {"group": f"g{i % 3}", "row": i, "x": i * 2, "y": i + 1}
        for i in range(ROW_COUNT)
    ]
    tag_columns = ["group", "row"]
    if reverse:
        rows = [dict(reversed(list(row.items()))) for row in rows]
        tag_columns.reverse()
    return DictSource(
        data=rows, tag_columns=tag_columns, tag_only_columns=tag_only, source_id="rows"
    )


class _Calls:
    def __init__(self, *, reverse_outputs: bool = False) -> None:
        self.active: int = 0
        self.peak: int = 0
        self.reverse_outputs: bool = reverse_outputs

    async def add(self, x: int, y: int) -> int:
        """Yield while active so work from the job's next channel batch overlaps."""
        self.active += 1
        self.peak = max(self.peak, self.active)
        try:
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            return x + y
        finally:
            self.active -= 1

    async def add_and_subtract(self, x: int, y: int) -> tuple[int, int]:
        """Return the same named outputs in either declaration order."""
        total = await self.add(x, y)
        difference = x - y
        return (difference, total) if self.reverse_outputs else (total, difference)


def _node_identity(
    node: FunctionJobNode, table: pa.Table
) -> tuple[str, str, tuple[str, ...]]:
    """Capture the two hashes and the source's system-tag column names."""
    system_tags = tuple(
        name
        for name in table.column_names
        if name.startswith(constants.SYSTEM_TAG_PREFIX)
    )
    assert len(system_tags) == 2
    return (
        node.content_hash().to_string(),
        node.pipeline_hash().to_string(),
        system_tags,
    )


@pytest.mark.parametrize(
    ("cpu_count", "default_peak"), [(4, 4), (64, DEFAULT_FUNCTION_POD_CONCURRENCY_CAP)]
)
@pytest.mark.parametrize(
    ("tag_only", "multiple_outputs"),
    [
        pytest.param(True, False, id="single-output"),
        pytest.param(True, True, id="plain-tags"),
        pytest.param(["row"], True, id="mixed-tags"),
        pytest.param([], True, id="data-tags"),
    ],
)
def test_async_job_bounds_calls_and_preserves_sync_results(
    monkeypatch: pytest.MonkeyPatch,
    cpu_count: int,
    default_peak: int,
    tag_only: bool | list[str],
    multiple_outputs: bool,
) -> None:
    """Exercise default, numeric and unlimited dispatch through a real job."""
    monkeypatch.setattr(os, "process_cpu_count", lambda: cpu_count, raising=False)
    expected_rows = [
        {"group": f"g{i % 3}", "row": i, "total": 3 * i + 1} for i in range(ROW_COUNT)
    ]
    if multiple_outputs:
        for i, row in enumerate(expected_rows):
            row["difference"] = i - 1

    dispatch_settings = [
        (PodConfig(max_concurrency=3), 3),
        (PodConfig(max_concurrency=None), ROW_COUNT),
        (None, default_peak),
    ]
    baseline_identity: tuple[str, str, tuple[str, ...]] | None = None
    for reverse, (config, expected_peak) in product((False, True), dispatch_settings):
        output_keys = ["total", "difference"] if multiple_outputs else ["total"]
        if reverse:
            output_keys.reverse()
        tag_order = ["row", "group"] if reverse else ["group", "row"]
        data_tags = (
            [tag for tag in tag_order if tag not in tag_only]
            if isinstance(tag_only, list)
            else []
        )
        expected_data_keys = [*data_tags, *output_keys]
        columns = [*tag_order, *output_keys]

        calls = _Calls(reverse_outputs=reverse)
        function = calls.add_and_subtract if multiple_outputs else calls.add
        pod = FunctionPod.from_fn(function, output_keys=output_keys, pod_config=config)
        job = PipelineJob(name="concurrency", database=InMemoryArrowDatabase())
        with job:
            _ = pod(_source(reverse, tag_only=tag_only), label="add")

        async def run() -> None:
            async with asyncio.timeout(60):
                _ = await job.run_async()

        asyncio.run(run())
        async_node = cast(FunctionJobNode, job.nodes_by_label["add"])
        assert list(async_node.keys()[1]) == expected_data_keys
        async_table = async_node.as_table(columns={"system_tags": True})
        assert async_table.select(columns).sort_by("row").to_pylist() == expected_rows
        async_identity = _node_identity(async_node, async_table)
        if baseline_identity is None:
            baseline_identity = async_identity
        # Only presentation order changes when the layout and equally typed outputs reverse.
        assert async_identity == baseline_identity, (reverse, config)
        assert calls.peak == expected_peak, config

        # A fresh store ensures that the sync run calls the function again.
        calls.peak = 0
        sync_job = PipelineJob(name="concurrency", database=InMemoryArrowDatabase())
        with sync_job:
            _ = pod(_source(reverse, tag_only=tag_only), label="add")
        _ = sync_job.run()
        sync_node = cast(FunctionJobNode, sync_job.nodes_by_label["add"])
        assert list(sync_node.keys()[1]) == expected_data_keys
        sync_table = sync_node.as_table(columns={"system_tags": True})
        assert sync_table.select(columns).sort_by("row").to_pylist() == expected_rows
        assert _node_identity(sync_node, sync_table) == baseline_identity, (
            reverse,
            config,
        )
        assert calls.peak == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("reverse", [False, True])
async def test_pod_concurrency_takes_precedence_over_pipeline(reverse: bool) -> None:
    """Count actual calls through the async API that accepts PipelineConfig."""
    for config, pipeline_limit, expected_peak in [
        (PodConfig(), 4, 4),
        (PodConfig(max_concurrency=3), 4, 3),
        (PodConfig(), None, ROW_COUNT),
        (PodConfig(max_concurrency=None), 4, ROW_COUNT),
    ]:
        calls = _Calls()
        pod = FunctionPod.from_fn(calls.add, output_keys="total", pod_config=config)
        input_channel: Channel[tuple[TagProtocol, DataProtocol]] = Channel(
            buffer_size=ROW_COUNT
        )
        output_channel: Channel[tuple[TagProtocol, DataProtocol]] = Channel(
            buffer_size=ROW_COUNT
        )
        for row in cast(
            "Iterator[tuple[TagProtocol, DataProtocol]]", _source(reverse).iter_data()
        ):
            await input_channel.writer.send(row)
        await input_channel.writer.close()

        async with asyncio.timeout(60):
            await pod.async_execute(
                [input_channel.reader],
                output_channel.writer,
                pipeline_config=PipelineConfig(default_max_concurrency=pipeline_limit),
            )
        rows = await output_channel.reader.collect()
        actual = [
            (tag.as_dict()["row"], tag.as_dict()["group"], data.as_dict()["total"])
            for tag, data in rows
        ]
        assert sorted(actual) == [(i, f"g{i % 3}", 3 * i + 1) for i in range(ROW_COUNT)]
        assert calls.peak == expected_peak, (config, pipeline_limit)


def add(x: int, y: int) -> int:
    """Importable function for the public config round trip."""
    return x + y


def test_function_pod_concurrency_config_round_trip() -> None:
    """Preserve omission and numbers while round-tripping explicit unlimited."""
    cases: list[tuple[PodConfig | None, dict[str, int | None] | None]] = [
        (None, None),
        (PodConfig(max_concurrency=3), {"max_concurrency": 3}),
        (PodConfig(max_concurrency=None), {"max_concurrency": None}),
    ]
    for config, expected in cases:
        pod = FunctionPod.from_fn(add, output_keys="total", pod_config=config)
        saved = json.dumps(pod.to_config())
        payload = cast(dict[str, object], json.loads(saved))
        assert payload["pod_config"] == expected
        restored = FunctionPod.from_config(payload)
        assert json.dumps(restored.to_config()) == saved
        assert restored.pod_config == pod.pod_config
