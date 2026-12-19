"""A run commits the database objects its nodes actually write to (ITL-1383)."""

from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import Mock

import deltalake
import psycopg
import pyarrow as pa
import pytest
from typing_extensions import override

import orcapod.pipeline.job as job_module
from orcapod import PipelineJob, function_pod
from orcapod.core.database_writes import shared_database_queue
from orcapod.core.function_pod import FunctionPod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.operators import GroupBy, SelectDataColumns
from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    ExtensionAwareDatabase,
    InMemoryArrowDatabase,
    NoOpArrowDatabase,
)
from orcapod.errors import OrcapodDatabaseWriteError
from orcapod.invocation import InvocationContext
from orcapod.pipeline import AsyncPipelineOrchestrator
from orcapod.pipeline.observer import NoOpObserver
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.protocols.observability_protocols import ExecutionObserverProtocol
from orcapod.semantic_types.universal_converter import UniversalTypeConverter
from orcapod.side_effects import SideEffectPod, SideEffectPodConfig
from orcapod.sources import ArrowTableSource
from orcapod.types import CacheMode

from .test_mixed_function_commits import CommitConnector, ProtocolDatabase

JOB_RUNNERS = ("sync", "async", "run_async")
RUNNERS = (*JOB_RUNNERS, "node")


@pytest.fixture(params=["tags_first", "data_first"])
def source(request: pytest.FixtureRequest) -> ArrowTableSource:
    """Give the same input in two physical layouts and tag orders."""
    schema = pa.schema(
        [
            pa.field("group", pa.int64(), nullable=False),
            pa.field("site", pa.string(), nullable=False),
            pa.field("x", pa.int64(), nullable=False),
            pa.field("y", pa.int64(), nullable=False),
        ]
    )
    table = pa.table(
        {"group": [0, 1], "site": ["a", "b"], "x": [1, 2], "y": [3, 4]}, schema=schema
    )
    tags = ["group", "site"]
    if request.param == "data_first":
        table = table.select(["y", "x", "site", "group"])
        tags.reverse()
    return ArrowTableSource(
        table, tag_columns=tags, tag_only_columns=True, source_id="source"
    )


@function_pod(output_keys="total")
def total(x: int, y: int) -> int:
    """Add the two inputs."""
    return x + y


async def _run(
    job: PipelineJob,
    runner: str,
    *,
    load_only: bool = False,
    observer: ExecutionObserverProtocol | None = None,
) -> None:
    """Run the job or its operator node via the selected entry point."""
    if runner == "node":
        job.nodes["grouped"].run(load_only=load_only)
    elif runner == "run_async":
        await job.run_async(load_only=load_only, observer=observer)
    else:
        orchestrator = AsyncPipelineOrchestrator() if runner == "async" else None
        job.run(orchestrator=orchestrator, load_only=load_only, observer=observer)


def _make_job(
    store: ArrowDatabaseProtocol,
    attached: ArrowDatabaseProtocol,
    source: ArrowTableSource,
) -> PipelineJob:
    """Route an operator's log to an independently constructed database."""
    job = PipelineJob(name="job", database=store)
    with job:
        selected = SelectDataColumns(list(source.output_schema()[1].keys()))(
            source, label="other"
        )
        GroupBy(by=list(source.output_schema()[0].keys()))(selected, label="grouped")
    job.nodes["other"].attach_databases(
        pipeline_database=store.at("job"), cache_mode=CacheMode.LOG
    )
    job.nodes["grouped"].attach_databases(
        pipeline_database=attached, cache_mode=CacheMode.LOG
    )
    return job


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", RUNNERS)
async def test_a_run_commits_a_manually_attached_operator_log(
    tmp_path: Path, runner: str, source: ArrowTableSource
) -> None:
    """Read the two logged operator rows from disk as soon as the run returns."""
    job = _make_job(
        DeltaTableDatabase(tmp_path), DeltaTableDatabase(tmp_path).at("mine"), source
    )
    await _run(job, runner)
    node = job.nodes["grouped"]
    assert node.as_table().num_rows == node.stored_source().as_table().num_rows == 2
    for prefix in ("job", "mine"):
        logs = list((tmp_path / prefix).rglob("_delta_log"))
        assert len(logs) == 1
        (log,) = logs
        assert deltalake.DeltaTable(str(log.parent)).to_pyarrow_table().num_rows == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_a_manually_attached_function_store_is_committed(
    tmp_path: Path, runner: str, source: ArrowTableSource
) -> None:
    """The job flushes the attachment even after its function tables committed."""
    job = PipelineJob(name="job", database=DeltaTableDatabase(tmp_path))
    with job:
        total.pod(source, label="sum")
    attachment = DeltaTableDatabase(tmp_path).at("mine")
    job.nodes["sum"].attach_databases(pipeline_database=attachment)
    attachment.add_record(("pending",), b"pending", pa.table({"value": [3]}))

    await _run(job, runner)
    assert (tmp_path / "mine" / "pending" / "_delta_log").is_dir()
    logs = list((tmp_path / "mine").rglob("_delta_log"))
    assert {log.parent.name for log in logs} == {"pdb_v3", "rdb_v1", "pending"}
    assert all(
        deltalake.DeltaTable(str(log.parent)).to_pyarrow_table().num_rows == 2
        for log in logs
        if log.parent.name != "pending"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", RUNNERS)
async def test_load_only_does_not_commit_a_manually_attached_store(
    tmp_path: Path, runner: str, source: ArrowTableSource
) -> None:
    """A buffered write from outside the job stays pending during load-only runs."""
    attached = DeltaTableDatabase(tmp_path).at("mine")
    job = _make_job(DeltaTableDatabase(tmp_path), attached, source)
    attached.add_record(("pending",), b"pending", pa.table({"x": [1]}))
    await _run(job, runner, load_only=True)
    assert job.nodes["grouped"].as_table().num_rows == 2
    assert not list(tmp_path.rglob("_delta_log"))


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", RUNNERS)
async def test_a_failed_attached_flush_clears_only_the_nodes_that_ran(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The new run loses its rows and an already current node keeps its rows."""
    attached = DeltaTableDatabase(tmp_path).at("mine")
    job = _make_job(DeltaTableDatabase(tmp_path), attached, source)
    held = job.nodes["other"]
    held.run()

    def fail() -> None:
        raise OSError("disk full")

    monkeypatch.setattr(attached, "flush", fail)
    with pytest.raises(OrcapodDatabaseWriteError, match="mine") as exc_info:
        await _run(job, runner)
    assert exc_info.value.flush
    assert isinstance(exc_info.value.__cause__, OSError)
    assert job.nodes["grouped"].as_table().num_rows == 0
    assert held.as_table().num_rows == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_reattaching_an_operator_flushes_the_store_that_received_its_rows(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run-end observer can change the node's attachment after it writes."""
    store = DeltaTableDatabase(tmp_path / "owned")
    attached = DeltaTableDatabase(tmp_path / "attached")
    job = _make_job(store, attached, source)
    replacement = DeltaTableDatabase(tmp_path / "unused")
    owned_view = store.at("job")
    job.nodes["other"].attach_databases(
        pipeline_database=owned_view, cache_mode=CacheMode.LOG
    )

    def flush_unused_store() -> None:
        pytest.fail("The replacement store received no write")

    def flush_owned_view() -> None:
        pytest.fail("The scheduled flush already covers this view")

    monkeypatch.setattr(replacement, "flush", flush_unused_store)
    monkeypatch.setattr(owned_view, "flush", flush_owned_view)

    class Reattach(NoOpObserver):
        def on_run_end(self, run_id: str) -> None:
            job.nodes["grouped"].attach_databases(
                pipeline_database=replacement, cache_mode=CacheMode.LOG
            )
            job.nodes["other"].attach_databases(
                pipeline_database=replacement, cache_mode=CacheMode.LOG
            )

    await _run(job, runner, observer=Reattach())
    for store_path in (tmp_path / "owned", tmp_path / "attached"):
        (log,) = store_path.rglob("_delta_log")
        assert deltalake.DeltaTable(str(log.parent)).to_pyarrow_table().num_rows == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_execution_error_still_flushes_a_manually_attached_store(
    tmp_path: Path, runner: str, source: ArrowTableSource
) -> None:
    """An observer exception propagates after the completed operator log commits."""
    attached = DeltaTableDatabase(tmp_path / "attached")
    job = _make_job(DeltaTableDatabase(tmp_path / "owned"), attached, source)

    class FailRun(NoOpObserver):
        def on_run_end(self, run_id: str) -> None:
            raise RuntimeError("observer failed")

    with pytest.raises(RuntimeError, match="observer failed"):
        await _run(job, runner, observer=FailRun())
    (log,) = (tmp_path / "attached").rglob("_delta_log")
    assert deltalake.DeltaTable(str(log.parent)).to_pyarrow_table().num_rows == 2
    assert job.nodes["grouped"].as_table().num_rows == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_interrupted_best_effort_flush_clears_run_and_retries_both_attachments(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed run clears both nodes as on main and retries both unfinished logs."""
    first = DeltaTableDatabase(tmp_path / "first")
    second = DeltaTableDatabase(tmp_path / "second")
    job = _make_job(InMemoryArrowDatabase(), second, source)
    job.nodes["other"].attach_databases(
        pipeline_database=first, cache_mode=CacheMode.LOG
    )

    class FailRun(NoOpObserver):
        def on_run_end(self, run_id: str) -> None:
            raise RuntimeError("observer failed")

    def interrupt() -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(first, "flush", interrupt)
        with pytest.raises(KeyboardInterrupt):
            await _run(job, runner, observer=FailRun())
    assert job.nodes["other"].as_table().num_rows == 0
    assert job.nodes["grouped"].as_table().num_rows == 0
    assert not list(tmp_path.rglob("_delta_log"))

    # Rebind so the retry can commit the original logs only through enrollment.
    replacement = InMemoryArrowDatabase()
    for label in ("other", "grouped"):
        job.nodes[label].attach_databases(
            pipeline_database=replacement, cache_mode=CacheMode.LOG
        )
    await _run(job, runner)
    for name in ("first", "second"):
        (log,) = (tmp_path / name).rglob("_delta_log")
        assert deltalake.DeltaTable(str(log.parent)).to_pyarrow_table().num_rows == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_owned_best_effort_interrupt_retains_attachment(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The interrupt propagates, and a later committing run can flush the attachment."""
    attached = DeltaTableDatabase(tmp_path)
    job = _make_job(InMemoryArrowDatabase(), attached, source)

    class FailRun(NoOpObserver):
        def on_run_end(self, run_id: str) -> None:
            raise RuntimeError("observer failed")

    def interrupt(_database: InMemoryArrowDatabase) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(InMemoryArrowDatabase, "flush", interrupt)
        with pytest.raises(KeyboardInterrupt):
            await _run(job, runner, observer=FailRun())
    assert not list(tmp_path.rglob("_delta_log"))
    assert job.nodes["grouped"].as_table().num_rows == 2

    job.nodes["grouped"].attach_databases(
        pipeline_database=InMemoryArrowDatabase(), cache_mode=CacheMode.LOG
    )
    job.nodes["grouped"].clear_cache()
    await _run(job, runner)
    (log,) = tmp_path.rglob("_delta_log")
    assert deltalake.DeltaTable(str(log.parent)).to_pyarrow_table().num_rows == 2


@pytest.mark.asyncio
async def test_cancelled_run_retains_pending_attachment(
    tmp_path: Path, source: ArrowTableSource
) -> None:
    """Cancelling a task with a completed log leaves it buffered until the retry."""
    attached = DeltaTableDatabase(tmp_path)
    job = PipelineJob(name="job", database=InMemoryArrowDatabase())
    log_written = asyncio.Event()
    unblock = asyncio.Event()

    async def wait_for_cancel(x: int) -> int:
        await unblock.wait()
        return x

    class ObserveLog(NoOpObserver):
        def on_node_end(self, node_label: str, node_hash: str) -> None:
            if node_label == "selected":
                log_written.set()

    with job:
        selected = SelectDataColumns(["x"])(source, label="selected")
        FunctionPod.from_fn(wait_for_cancel, output_keys="waited")(
            selected, label="slow"
        )
    job.nodes["selected"].attach_databases(
        pipeline_database=attached, cache_mode=CacheMode.LOG
    )
    task = asyncio.create_task(job.run_async(observer=ObserveLog()))
    async with asyncio.timeout(10):
        await log_written.wait()
    _ = task.cancel()
    with pytest.raises(asyncio.CancelledError):
        _ = await task
    assert not list(tmp_path.rglob("_delta_log"))

    unblock.set()
    _ = await job.run_async()
    (log,) = tmp_path.rglob("_delta_log")
    assert deltalake.DeltaTable(str(log.parent)).to_pyarrow_table().num_rows == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_persistent_cache_hits_leave_the_unused_ephemeral_store_alone(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A persistent hit leaves even another pending table in the ephemeral store alone."""
    database = InMemoryArrowDatabase()
    job = PipelineJob(name="job", database=database)
    with job:
        total.pod(source, label="sum")
    await _run(job, runner)

    # The same step, ephemeral, over the same database: every result is a
    # persistent hit.
    job = PipelineJob(name="job", database=database)
    with job:
        total.pod(source, label="sum", ephemeral=True)
    node = job.nodes["sum"]
    ephemeral = DeltaTableDatabase(tmp_path)
    ephemeral.add_record(("pending",), b"pending", pa.table({"value": [3]}))
    job.set_ephemeral_database(ephemeral)

    def fail() -> None:
        raise OSError("the unused store cannot commit")

    monkeypatch.setattr(ephemeral, "flush", fail)
    await _run(job, runner)
    assert node.as_table().num_rows == 2
    assert not (tmp_path / "pending" / "_delta_log").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_owned_pipeline_flush_precedes_a_failing_split_result_flush(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The ready pipeline write survives a failed commit of the split result store."""
    pipeline = DeltaTableDatabase(tmp_path / "pipeline")
    result = DeltaTableDatabase(tmp_path / "result")
    job = PipelineJob(name="job", database=pipeline, result_database=result)
    with job:
        total.pod(source, label="sum")

    def fail() -> None:
        raise OSError("result commit failed")

    class QueueReadyWrite(NoOpObserver):
        def on_run_end(self, run_id: str) -> None:
            pipeline.at("job").add_record(
                ("ready",), b"ready", pa.table({"value": [3]})
            )
            monkeypatch.setattr(result, "flush", fail)

    with pytest.raises(OrcapodDatabaseWriteError) as error:
        await _run(job, runner, observer=QueueReadyWrite())
    assert isinstance(error.value.__cause__, OSError)
    assert (tmp_path / "pipeline" / "job" / "ready" / "_delta_log").is_dir()


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
@pytest.mark.parametrize("scoped", [False, True], ids=["same_view", "scoped_views"])
async def test_logging_nodes_sharing_one_database_flush_it_once(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
    *,
    scoped: bool,
) -> None:
    """Both logs are durable after one shared flush following the owned flush."""
    store = DeltaTableDatabase(tmp_path / "owned")
    attached = DeltaTableDatabase(tmp_path / "attached")
    first = attached.at("first") if scoped else attached
    second = attached.at("second") if scoped else attached
    job = _make_job(store, second, source)
    job.nodes["other"].attach_databases(
        pipeline_database=first, cache_mode=CacheMode.LOG
    )
    flush = attached.flush
    calls = 0

    def count_flush() -> None:
        nonlocal calls
        assert (tmp_path / "owned" / "job" / "ready" / "_delta_log").is_dir()
        calls += 1
        flush()

    class QueueReadyWrite(NoOpObserver):
        def on_run_end(self, run_id: str) -> None:
            store.at("job").add_record(("ready",), b"ready", pa.table({"value": [3]}))

    monkeypatch.setattr(first, "flush", count_flush)
    monkeypatch.setattr(second, "flush", count_flush)
    await _run(job, runner, observer=QueueReadyWrite())
    assert calls == 1
    logs = list((tmp_path / "attached").rglob("_delta_log"))
    assert len(logs) == 2
    assert all(
        deltalake.DeltaTable(str(log.parent)).to_pyarrow_table().num_rows == 2
        for log in logs
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
@pytest.mark.parametrize("wrapped", [False, True], ids=["native", "protocol"])
async def test_duplicate_operator_logs_do_not_flush_an_attached_store(
    tmp_path: Path, runner: str, source: ArrowTableSource, *, wrapped: bool
) -> None:
    """An all-duplicate insert leaves unrelated pending writes alone on a rerun."""
    store = DeltaTableDatabase(tmp_path / "attached")
    attached = ProtocolDatabase(store) if wrapped else store
    job = _make_job(DeltaTableDatabase(tmp_path / "owned"), attached, source)
    job.nodes["grouped"].run()
    assert len(list((tmp_path / "attached").rglob("_delta_log"))) == 1
    for label in ("other", "grouped"):
        job.nodes[label].clear_cache()

    attached.add_record(("pending",), b"pending", pa.table({"value": [3]}))
    await _run(job, runner)
    assert job.nodes["grouped"].as_table().num_rows == 2
    assert not (tmp_path / "attached" / "pending" / "_delta_log").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_durable_delta_duplicates_after_failed_flush_leave_other_rows_pending(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A second handle's durable rows take precedence over the first handle's queue."""
    root = tmp_path / "attached"
    attached = DeltaTableDatabase(root)
    second = DeltaTableDatabase(root)
    job = _make_job(DeltaTableDatabase(tmp_path / "owned"), attached, source)
    other = _make_job(DeltaTableDatabase(tmp_path / "other"), second, source)

    def fail() -> None:
        raise OSError("temporary attachment flush failure")

    with monkeypatch.context() as patch:
        patch.setattr(attached, "flush", fail)
        with pytest.raises(OrcapodDatabaseWriteError):
            await _run(job, runner)

    other.nodes["grouped"].run()
    (log,) = root.rglob("_delta_log")
    attached.refresh_table(log.parent.relative_to(root).parts)
    assert deltalake.DeltaTable(str(log.parent)).to_pyarrow_table().num_rows == 2
    attached.add_record(("pending",), b"pending", pa.table({"value": [3]}))

    await _run(job, runner)
    assert job.nodes["grouped"].as_table().num_rows == 2
    assert not (root / "pending" / "_delta_log").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_noop_pipeline_still_flushes_durable_function_result_attachment(
    tmp_path: Path, runner: str, source: ArrowTableSource
) -> None:
    """A durable result write enrolls its store even when pipeline records are discarded."""
    job = PipelineJob(name="job", database=InMemoryArrowDatabase())
    with job:
        total.pod(source, label="sum")
    attached = DeltaTableDatabase(tmp_path)
    job.nodes["sum"].attach_databases(
        pipeline_database=NoOpArrowDatabase(), result_database=attached
    )
    attached.add_record(("pending",), b"pending", pa.table({"value": [3]}))

    await _run(job, runner)
    (results,) = tmp_path.rglob("rdb_v1/_delta_log")
    assert deltalake.DeltaTable(str(results.parent)).to_pyarrow_table().num_rows == 2
    assert (tmp_path / "pending" / "_delta_log").is_dir()


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_retry_flushes_function_attachment_after_its_tables_are_durable(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed whole flush is retried even when function writes hit the cache."""
    job = PipelineJob(name="job", database=InMemoryArrowDatabase())
    with job:
        total.pod(source, label="sum")
    attached = DeltaTableDatabase(tmp_path)
    job.nodes["sum"].attach_databases(
        pipeline_database=attached, result_database=attached
    )
    attached.add_record(("pending",), b"pending", pa.table({"value": [3]}))

    def fail() -> None:
        raise OSError("temporary attachment flush failure")

    with monkeypatch.context() as patch:
        patch.setattr(attached, "flush", fail)
        with pytest.raises(OrcapodDatabaseWriteError):
            await _run(job, runner)
    assert len(list(tmp_path.rglob("_delta_log"))) == 2
    assert not (tmp_path / "pending" / "_delta_log").exists()

    await _run(job, runner)
    assert job.nodes["sum"].as_table().num_rows == 2
    assert (tmp_path / "pending" / "_delta_log").is_dir()


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
@pytest.mark.parametrize("wrapped", [False, True], ids=["native", "protocol"])
async def test_connector_log_duplicates_use_the_native_upsert(
    tmp_path: Path, runner: str, source: ArrowTableSource, *, wrapped: bool
) -> None:
    """Native queues use ordinary whole flushes and the connector deduplicates."""
    connector = CommitConnector()
    store = ConnectorArrowDatabase(connector)
    attachment = ProtocolDatabase(store) if wrapped else store
    job = _make_job(DeltaTableDatabase(tmp_path), attachment, source)
    job.nodes["grouped"].run()
    reopened = ConnectorArrowDatabase(connector)
    existing_paths = reopened.list_table_paths()
    assert len(existing_paths) == 1
    attachment.add_record(("pending",), b"pending", pa.table({"value": [3]}))

    for _ in range(2):
        for label in ("other", "grouped"):
            job.nodes[label].clear_cache()
        await _run(job, runner)
        assert job.nodes["grouped"].as_table().num_rows == 2
        assert (("pending",) in reopened.list_table_paths()) is not wrapped
        committed = reopened.get_all_records(existing_paths[0])
        assert committed is not None and committed.num_rows == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
@pytest.mark.parametrize("scopes", ["descendant", "sibling", "sibling_auto_commit"])
@pytest.mark.parametrize("fail_run", [False, True])
async def test_an_alias_of_a_wrapped_job_store_keeps_main_flush_order(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
    scopes: str,
    *,
    fail_run: bool,
) -> None:
    """The existing whole flushes cover an alias behind a protocol wrapper."""
    database = DeltaTableDatabase(
        tmp_path, batch_size=2 if scopes == "sibling_auto_commit" else 1000
    )
    owner = () if scopes == "descendant" else ("owned",)
    store = ProtocolDatabase(database.at(*owner))
    alias = store.at("alias") if scopes == "descendant" else database.at("alias")
    job = _make_job(store, alias, source)
    original_flush = DeltaTableDatabase.flush
    paths: list[tuple[str, ...]] = []

    def record_flush(database: DeltaTableDatabase) -> None:
        paths.append(database.base_path)
        original_flush(database)

    class FailRun(NoOpObserver):
        def on_run_end(self, run_id: str) -> None:
            raise RuntimeError("observer failed")

    monkeypatch.setattr(DeltaTableDatabase, "flush", record_flush)
    if fail_run:
        with pytest.raises(RuntimeError, match="observer failed"):
            await _run(job, runner, observer=FailRun())
    else:
        await _run(job, runner)
    assert paths == [(*owner, "job"), (*owner, "job", "_result")]
    (log,) = (tmp_path / "alias").rglob("_delta_log")
    assert deltalake.DeltaTable(str(log.parent)).to_pyarrow_table().num_rows == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
@pytest.mark.parametrize("wrapped", [False, True], ids=["native", "extension_aware"])
async def test_retry_commits_operator_logs_left_pending_by_a_failed_flush(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
    *,
    wrapped: bool,
) -> None:
    """A retry commits the same record IDs even though the queue deduplicates them."""
    store = DeltaTableDatabase(tmp_path / "attached")
    attached = (
        ExtensionAwareDatabase(store, UniversalTypeConverter()) if wrapped else store
    )
    job = _make_job(DeltaTableDatabase(tmp_path / "owned"), attached, source)

    def fail() -> None:
        raise OSError("temporary attachment flush failure")

    with monkeypatch.context() as patch:
        patch.setattr(attached, "flush", fail)
        with pytest.raises(OrcapodDatabaseWriteError) as error:
            await _run(job, runner)
    assert error.value.flush
    assert isinstance(error.value.__cause__, OSError)
    assert job.nodes["grouped"].as_table().num_rows == 0
    assert not list((tmp_path / "attached").rglob("_delta_log"))

    await _run(job, runner)
    (log,) = (tmp_path / "attached").rglob("_delta_log")
    assert deltalake.DeltaTable(str(log.parent)).to_pyarrow_table().num_rows == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
@pytest.mark.parametrize("rebind", ["empty_source", "new_attachment"])
async def test_retry_commits_pending_operator_logs_after_rebinding(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
    rebind: str,
) -> None:
    """A failed attachment remains pending even when the node writes elsewhere."""
    old_root = tmp_path / "old"
    attached = DeltaTableDatabase(old_root)
    job = PipelineJob(name="job", database=InMemoryArrowDatabase())
    tags, data = source.output_schema()
    with job:
        _ = SelectDataColumns(list(data))(source, label="sink")
    sink = job.nodes["sink"]
    assert isinstance(sink, OperatorJobNode)
    sink.attach_databases(pipeline_database=attached, cache_mode=CacheMode.LOG)

    def fail() -> None:
        raise OSError("temporary attachment flush failure")

    with monkeypatch.context() as patch:
        patch.setattr(attached, "flush", fail)
        with pytest.raises(OrcapodDatabaseWriteError):
            await _run(job, runner)
    assert not list(old_root.rglob("_delta_log"))

    new_root = tmp_path / "new"
    if rebind == "empty_source":
        empty = ArrowTableSource(
            source.table.select([*tags, *data]).slice(0, 0),
            tag_columns=list(tags),
            tag_only_columns=True,
            source_id="empty",
        )
        job.bind(sources={next(iter(job.sources)): empty})
    else:
        sink.attach_databases(
            pipeline_database=DeltaTableDatabase(new_root), cache_mode=CacheMode.LOG
        )

    await _run(job, runner)
    (log,) = old_root.rglob("_delta_log")
    assert deltalake.DeltaTable(str(log.parent)).to_pyarrow_table().num_rows == 2
    if rebind == "empty_source":
        assert sink.as_table().num_rows == 0
    else:
        (new_log,) = new_root.rglob("_delta_log")
        assert (
            deltalake.DeltaTable(str(new_log.parent)).to_pyarrow_table().num_rows == 2
        )

    attached.add_record(("pending",), b"pending", pa.table({"value": [3]}))
    sink.clear_cache()
    await _run(job, runner)
    assert not (old_root / "pending" / "_delta_log").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_an_attached_database_flush_includes_other_writes_after_auto_commit(
    tmp_path: Path, runner: str, source: ArrowTableSource
) -> None:
    """An automatic table commit still leaves the object eligible for a whole flush."""
    attached = DeltaTableDatabase(tmp_path / "attached", batch_size=2)
    job = _make_job(DeltaTableDatabase(tmp_path / "owned"), attached, source)
    attached.add_record(("pending",), b"pending", pa.table({"value": [3]}))

    await _run(job, runner)
    assert (tmp_path / "attached" / "pending" / "_delta_log").is_dir()
    assert len(list((tmp_path / "attached").rglob("_delta_log"))) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
@pytest.mark.parametrize("fail_run", [False, True])
async def test_retry_flushes_operator_attachment_after_auto_commit(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
    *,
    fail_run: bool,
) -> None:
    """Retry the whole flush even when the log table committed during the write."""
    root = tmp_path / "attached"
    attached = DeltaTableDatabase(root, batch_size=2)
    job = _make_job(DeltaTableDatabase(tmp_path / "owned"), attached, source)
    attached.add_record(("pending",), b"pending", pa.table({"value": [3]}))
    original_flush = attached.flush
    calls = 0

    def flush() -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise OSError("temporary attachment flush failure")
        original_flush()

    class FailRun(NoOpObserver):
        @override
        def on_run_end(self, run_id: str) -> None:
            raise RuntimeError("observer failed")

    monkeypatch.setattr(attached, "flush", flush)
    if fail_run:
        with pytest.raises(RuntimeError, match="observer failed"):
            await _run(job, runner, observer=FailRun())
    else:
        with pytest.raises(OrcapodDatabaseWriteError) as error:
            await _run(job, runner)
        assert isinstance(error.value.__cause__, OSError)
    assert calls == 1
    (log,) = root.rglob("_delta_log")
    assert deltalake.DeltaTable(str(log.parent)).to_pyarrow_table().num_rows == 2
    assert not (root / "pending" / "_delta_log").exists()

    await _run(job, runner)
    assert calls == 2
    assert (root / "pending" / "_delta_log").is_dir()
    node = job.nodes["grouped"]
    assert isinstance(node, OperatorJobNode)
    node.clear_cache()
    await _run(job, runner)
    assert calls == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
@pytest.mark.parametrize("binding", ["same_view", "sibling", "wrapped_sibling"])
async def test_retry_does_not_flush_an_attachment_again_after_binding_it_to_the_job(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
    binding: str,
) -> None:
    """The regular job commit now covers the failed attachment's underlying store."""
    root = DeltaTableDatabase(tmp_path)
    attached = root.at("attached")
    job = PipelineJob(name="job", database=InMemoryArrowDatabase())
    with job:
        _ = total.pod(source, label="sum")
    node = job.nodes["sum"]
    assert isinstance(node, FunctionJobNode)
    node.attach_databases(
        pipeline_database=InMemoryArrowDatabase(), result_database=attached
    )
    attached.add_record(("pending",), b"pending", pa.table({"value": [3]}))
    original_flush = DeltaTableDatabase.flush
    paths: list[tuple[str, ...]] = []
    fail_next = True

    def flush(database: DeltaTableDatabase) -> None:
        nonlocal fail_next
        paths.append(database.base_path)
        if fail_next:
            fail_next = False
            raise OSError("temporary attachment flush failure")
        original_flush(database)

    monkeypatch.setattr(DeltaTableDatabase, "flush", flush)
    with pytest.raises(OrcapodDatabaseWriteError) as error:
        await _run(job, runner)
    assert isinstance(error.value.__cause__, OSError)
    assert paths == [("attached",)]

    result = attached if binding == "same_view" else root.at("result")
    job.bind(
        result_database=ProtocolDatabase(result)
        if binding == "wrapped_sibling"
        else result
    )
    node.clear_cache()
    paths.clear()
    await _run(job, runner)
    expected_count = 1 if binding == "wrapped_sibling" else 2
    assert paths == [result.base_path] * expected_count
    assert (tmp_path / "attached" / "pending" / "_delta_log").is_dir()


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_a_side_effect_log_is_committed_to_its_attachment(
    tmp_path: Path, runner: str, source: ArrowTableSource
) -> None:
    """A node that records delivery completion also enrolls its attached store."""
    job = PipelineJob(name="job", database=InMemoryArrowDatabase())

    def deliver(ctx: InvocationContext, x: int, y: int) -> None:
        """Successfully deliver the row."""

    with job:
        _ = SideEffectPod(deliver)(source, label="delivery")
    job.nodes["delivery"].attach_databases(DeltaTableDatabase(tmp_path))

    await _run(job, runner)
    (log,) = tmp_path.rglob("_delta_log")
    assert deltalake.DeltaTable(str(log.parent)).to_pyarrow_table().num_rows == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_failed_receipt_promotion_keeps_delivery_queued(
    runner: str, source: ArrowTableSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failure inside the flush keeps completed deliveries available for retry."""
    attached = InMemoryArrowDatabase()
    job = PipelineJob(name="job", database=InMemoryArrowDatabase())
    delivered: list[tuple[int, int]] = []

    def deliver(ctx: InvocationContext, x: int, y: int) -> None:
        delivered.append((x, y))

    with job:
        _ = SideEffectPod(deliver)(source, label="delivery")
    sink = job.nodes["delivery"]
    sink.attach_databases(pipeline_database=attached)

    with monkeypatch.context() as patch:
        patch.setattr(
            attached, "_promote", Mock(side_effect=OSError("promotion failed"))
        )
        with pytest.raises(OrcapodDatabaseWriteError, match="flush"):
            await _run(job, runner)
    (path,) = attached.list_table_paths()
    buffered = attached.get_all_records(path)
    assert buffered is not None and buffered.num_rows == 2

    sink.clear_cache()
    await _run(job, runner)
    assert sorted(delivered) == [(1, 3), (2, 4)]
    promote = Mock(wraps=attached._promote)  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setattr(attached, "_promote", promote)
    attached.flush()
    promote.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
@pytest.mark.parametrize("wrapped", [False, True], ids=["native", "extension_aware"])
async def test_retry_commits_a_pending_side_effect_receipt_without_redelivery(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
    *,
    wrapped: bool,
) -> None:
    """A remembered delivery remains eligible for commit until it is durable."""
    job = PipelineJob(name="job", database=InMemoryArrowDatabase())
    delivered: list[tuple[int, int]] = []

    def deliver(ctx: InvocationContext, x: int, y: int) -> None:
        """Record each delivery to detect a repeated call."""
        delivered.append((x, y))

    with job:
        _ = SideEffectPod(deliver)(source, label="delivery")
    store = DeltaTableDatabase(tmp_path)
    attachment = (
        ExtensionAwareDatabase(store, UniversalTypeConverter()) if wrapped else store
    )
    job.nodes["delivery"].attach_databases(attachment)

    def fail() -> None:
        raise OSError("temporary attachment flush failure")

    with monkeypatch.context() as patch:
        patch.setattr(attachment, "flush", fail)
        with pytest.raises(OrcapodDatabaseWriteError):
            await _run(job, runner)
    assert not list(tmp_path.rglob("_delta_log"))

    await _run(job, runner)
    assert sorted(delivered) == [(1, 3), (2, 4)]
    (log,) = tmp_path.rglob("_delta_log")
    assert deltalake.DeltaTable(str(log.parent)).to_pyarrow_table().num_rows == 2
    attachment.add_record(("pending",), b"pending", pa.table({"value": [3]}))
    job.nodes["delivery"].clear_cache()
    await _run(job, runner)
    assert sorted(delivered) == [(1, 3), (2, 4)]
    assert not (tmp_path / "pending" / "_delta_log").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
@pytest.mark.parametrize("scenario", ["partial_threshold_failure", "durable_receipts"])
async def test_attachment_retry_checks_all_receipts(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
    scenario: str,
) -> None:
    """Retire a receipt retry only when all its IDs are durable."""
    partial = scenario == "partial_threshold_failure"
    job = PipelineJob(name="job", database=InMemoryArrowDatabase())
    attached = DeltaTableDatabase(tmp_path, batch_size=2 if partial else 100)
    second = DeltaTableDatabase(tmp_path)
    delivered: list[tuple[int, int]] = []

    def deliver(ctx: InvocationContext, x: int, y: int) -> None:
        delivered.append((x, y))

    with job:
        _ = SideEffectPod(
            deliver, config=SideEffectPodConfig(track_completion=not partial)
        )(source, label="delivery")
    job.nodes["delivery"].attach_databases(pipeline_database=attached)

    def fail_flush() -> None:
        raise OSError("temporary whole-flush failure")

    def fail_threshold(path: tuple[str, ...]) -> None:
        raise OSError("temporary threshold failure")

    with monkeypatch.context() as patch:
        add_record = Mock(wraps=attached.add_record)
        patch.setattr(attached, "add_record", add_record)
        patch.setattr(attached, "flush", fail_flush)
        if partial:
            patch.setattr(attached, "flush_batch", fail_threshold)
        with pytest.raises(OrcapodDatabaseWriteError):
            await _run(job, runner)
    path = add_record.call_args.args[0]
    receipts = attached.get_all_records(path, "__record_id")
    assert receipts is not None and receipts.num_rows == 2
    second.add_records(path, receipts.slice(0, 1) if partial else receipts, flush=True)
    attached.refresh_table(path)
    attached.add_record(("pending",), b"unrelated", pa.table({"value": [3]}))
    await _run(job, runner)

    committed = DeltaTableDatabase(tmp_path).get_all_records(path)
    assert committed is not None and committed.num_rows == 2
    assert (tmp_path / "pending" / "_delta_log").exists() == partial
    if not partial:
        assert sorted(delivered) == [(1, 3), (2, 4)]


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_failed_attachment_write_preserves_original_error(
    runner: str, source: ArrowTableSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A driver failure during the pending-row lookup cannot replace a write error."""
    connector = CommitConnector()
    attached = ConnectorArrowDatabase(connector)
    job = _make_job(InMemoryArrowDatabase(), attached, source)
    write_error = OSError("original write failure")
    write_failed = False
    get_tables = connector.get_table_names

    def fail_write(records: pa.Table) -> None:
        nonlocal write_failed
        write_failed = True
        raise write_error

    def get_table_names() -> list[str]:
        if write_failed:
            raise psycopg.OperationalError("pending-row lookup failed")
        return get_tables()

    monkeypatch.setattr(connector, "validate_records", fail_write)
    monkeypatch.setattr(connector, "get_table_names", get_table_names)
    with pytest.raises(OrcapodDatabaseWriteError) as error:
        await _run(job, runner)
    assert error.value.__cause__ is write_error


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_load_only_skips_opaque_queue_probe(
    runner: str, source: ArrowTableSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A forwarding wrapper needs no queue identity for a load-only run."""
    database = ConnectorArrowDatabase(CommitConnector())
    job = PipelineJob(name="job", database=ProtocolDatabase(database))
    with job:
        total.pod(source, label="sum")

    probe = Mock(wraps=shared_database_queue)
    monkeypatch.setattr(job_module, "shared_database_queue", probe)
    await _run(job, runner, load_only=True)
    probe.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
@pytest.mark.parametrize("backend", ["delta", "connector"])
async def test_wrapped_duplicate_replay_leaves_other_rows_pending(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
    backend: str,
) -> None:
    """A forwarding attachment keeps main's whole-flush behavior on replay."""
    if backend == "delta":
        root = tmp_path / "attached"
        first, second = DeltaTableDatabase(root), DeltaTableDatabase(root)
    else:
        connector = CommitConnector()
        first, second = (
            ConnectorArrowDatabase(connector),
            ConnectorArrowDatabase(connector),
        )
    attachment = ProtocolDatabase(first)
    job = _make_job(InMemoryArrowDatabase(), attachment, source)
    other = _make_job(InMemoryArrowDatabase(), second, source)
    flushes: list[bool] = []
    original = attachment.flush

    def flush() -> None:
        flushes.append(True)
        if len(flushes) == 1:
            raise OSError("temporary attachment flush failure")
        original()

    monkeypatch.setattr(attachment, "flush", flush)
    await _run(job, runner)
    other.nodes["grouped"].run()
    (log_path,) = second.list_table_paths()
    attachment.refresh_table(log_path)
    attachment.add_record(("pending",), b"pending", pa.table({"value": [3]}))
    job.nodes["grouped"].clear_cache()

    await _run(job, runner)
    assert second.list_table_paths() == [log_path]
    assert not flushes


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_successful_owned_preflush_retires_attachment_retry(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A later owned commit error does not undo the successful pre-run flush."""
    attached = DeltaTableDatabase(tmp_path)
    job = _make_job(InMemoryArrowDatabase(), attached, source)

    def fail() -> None:
        raise OSError("temporary attachment flush failure")

    with monkeypatch.context() as patch:
        patch.setattr(attached, "flush", fail)
        with pytest.raises(OrcapodDatabaseWriteError):
            await _run(job, runner)

    job.bind(database=attached)
    job.nodes["grouped"].clear_cache()
    original = DeltaTableDatabase.flush
    phases: list[tuple[str, ...]] = []

    def fail_final(database: DeltaTableDatabase) -> None:
        phases.append(database.base_path)
        if len(phases) == 2:
            raise OSError("owned final flush failed after pre-run flush")
        original(database)

    with monkeypatch.context() as patch:
        patch.setattr(DeltaTableDatabase, "flush", fail_final)
        with pytest.raises(OrcapodDatabaseWriteError):
            await _run(job, runner)
    assert phases == [("job",), ("job",)]
    assert list(tmp_path.rglob("_delta_log"))

    job.bind(database=InMemoryArrowDatabase())
    job.nodes["grouped"].clear_cache()
    attached.add_record(("pending",), b"pending", pa.table({"value": [3]}))
    await _run(job, runner)
    assert not (tmp_path / "pending" / "_delta_log").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_retry_commits_operator_log_after_interrupted_attachment_flush(
    tmp_path: Path,
    runner: str,
    source: ArrowTableSource,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An interruption propagates and the pending log remains eligible for retry."""
    attached = DeltaTableDatabase(tmp_path)
    job = _make_job(InMemoryArrowDatabase(), attached, source)

    def interrupt() -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(attached, "flush", interrupt)
        with pytest.raises(KeyboardInterrupt):
            await _run(job, runner)
    assert job.nodes["grouped"].as_table().num_rows == 0
    assert not list(tmp_path.rglob("_delta_log"))

    await _run(job, runner)
    (log,) = tmp_path.rglob("_delta_log")
    assert deltalake.DeltaTable(str(log.parent)).to_pyarrow_table().num_rows == 2
