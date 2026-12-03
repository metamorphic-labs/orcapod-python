"""Write scope and optional lock behavior on the fake SpiralDB SDK."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from collections.abc import Callable
from typing import Any

import pyarrow as pa
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.channels import Channel
from orcapod.contexts import get_default_context
from orcapod.core.operators import SelectDataColumns
from orcapod.databases import (
    ConnectorArrowDatabase,
    SpiralDBConnector,
    spiral_database_identity,
    spiraldb_connector,
)
from orcapod.databases.spiraldb_write_scope import database_writes
from orcapod.errors import SpiralDBScopeOpenError
from orcapod.invocation import InvocationContext
from orcapod.protocols.core_protocols import DataProtocol, TagProtocol
from orcapod.side_effects import SideEffectJobNode, SideEffectPod, sink_pod
from orcapod.sources import ArrowTableSource
from orcapod.types import CacheMode, NodeConfig
from tests.test_databases import fake_spiral_sdk as fake
from tests.test_databases.test_spiraldb_writable_runs import (
    ENTRIES,
    JOB,
    _cached,  # pyright: ignore[reportPrivateUsage]
    _comparable,  # pyright: ignore[reportPrivateUsage]
    _job,  # pyright: ignore[reportPrivateUsage]
    _rows,  # pyright: ignore[reportPrivateUsage]
    _run,  # pyright: ignore[reportPrivateUsage]
    calls,
    combine,
    delivered,
    root,  # noqa: F401
)

pytestmark = [
    pytest.mark.usefixtures("root"),
    pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning"),
]


class RecordingLock:
    """Record calls and optionally refuse or fail release."""

    def __init__(
        self,
        events: list[str],
        refusal: BaseException | None = None,
        release_error: BaseException | None = None,
    ) -> None:
        self.events = events
        self.refusal = refusal
        self.release_error = release_error
        self.targets: list[tuple[str, str]] = []

    def acquire(self, project_id: str, dataset: str) -> RecordingHandle:
        self.targets.append((project_id, dataset))
        self.events.append("acquire")
        if self.refusal is not None:
            raise self.refusal
        return RecordingHandle(self.events, self.release_error)


class RecordingHandle:
    def __init__(self, events: list[str], error: BaseException | None) -> None:
        self.events = events
        self.error = error

    def release(self) -> None:
        self.events.append("release")
        if self.error is not None:
            raise self.error


def _database(
    dataset: str = "d", lock: RecordingLock | None = None
) -> ConnectorArrowDatabase:
    return ConnectorArrowDatabase(
        SpiralDBConnector("p", dataset, writable=True, write_lock=lock)
    )


def _versions(dataset: str = "d") -> dict[str, str]:
    """Each database table of the dataset (no lease table) by name, with its version:
    an append moves it, so equal versions mean nothing was written."""
    client = fake.FakeClient()
    return {
        t["name"]: client.keyed_table_by_id(t["id"]).version_id
        for t in client._store.tables()  # pyright: ignore[reportPrivateUsage]
        if t["dataset"] == dataset
    }


def _source(n: int = 3) -> ArrowTableSource:
    """The rows as a plain source: reading it writes nothing."""
    return ArrowTableSource(
        _rows(n),
        tag_columns=["unit", "trial"],
        tag_only_columns=True,
        source_id="trials",
        record_id_columns=["unit", "trial"],
    )


EVENTS: list[str] = []


def _deliver(x: int) -> None:
    EVENTS.append("deliver")
    delivered.append(x)


def _sink_job(database: Any, n: int) -> PipelineJob:
    """A tracked sink over a plain source: its log is the only table written."""
    job = PipelineJob(name=JOB, database=database)
    with job:
        sink = sink_pod(lambda x, y, ctx: _deliver(x))
        assert isinstance(sink, SideEffectPod)
        sink.process(_source(n), label="sink")
    return job


def _context_job(database: Any, n: int) -> PipelineJob:
    """A function pod taking the invocation context over a plain source."""

    @function_pod(output_keys="z", ctx_arg="ctx")
    def act(x: int, ctx: InvocationContext) -> int:
        _deliver(x)
        return x

    job = PipelineJob(name=JOB, database=database)
    with job:
        act.pod(_source(n).select_data_columns(["x"]), label="act")
    return job


SIDE_EFFECTS = {"sink": _sink_job, "context function": _context_job}


def _run_side_effect(job: PipelineJob, entry: str) -> None:
    """Run ``job`` by ``entry``; a node run runs its one side-effect node on its own."""
    if entry == "node run":
        (label,) = (k for k in job.nodes if k in ("sink", "act"))
        _ = job.nodes[label].run()
    else:
        _ = _run(job, entry)


# The tables a side-effect node reads to decide what it delivers: a sink's invocation
# log; a context-taking function's pipeline and result tables.
LOG_LAYOUTS = ("tdb_v2", "pdb_v2", "rdb_v1")


def _operator_cache_job(database: Any) -> PipelineJob:
    """A logged operator node over a plain source: its cache is the only table."""
    job = PipelineJob(name=JOB, database=database)
    with job:
        SelectDataColumns(["x"])(_source(), label="select")
    job.nodes["select"].attach_databases(
        pipeline_database=database.at(JOB), cache_mode=CacheMode.LOG
    )
    return job


def _result_database_job(database: Any) -> PipelineJob:
    """A job whose function results go to ``database``, its pipeline tables elsewhere."""
    job = PipelineJob(name=JOB, database=_database("other"), result_database=database)
    with job:
        combine.pod(_source(), label="combine")
    return job


def _ephemeral_job(database: Any) -> PipelineJob:
    """A job whose function results are ephemeral, kept in ``database``."""
    job = PipelineJob(name=JOB, database=_database("other"))
    with job:
        combine.pod(_source(), label="combine")
    job.set_ephemeral_database(database)
    job.nodes["combine"].node_config = NodeConfig(is_result_ephemeral=True)
    return job


def _cached_source_job(database: Any) -> PipelineJob:
    """A job reading a cached source stored in ``database``, its own tables elsewhere."""
    job = PipelineJob(name=JOB, database=_database("other"))
    with job:
        combine.pod(_cached(database, _rows()), label="combine")
    return job


ROUTES: dict[str, Callable[[Any], PipelineJob]] = {
    "job tables": lambda database: _job(database),
    "cached source": _cached_source_job,
    "side-effect log": lambda database: _sink_job(database, 3),
    "operator cache": _operator_cache_job,
    "separate result database": _result_database_job,
    "ephemeral result database": _ephemeral_job,
}


def _two_tables(database: ConnectorArrowDatabase) -> list[tuple[str, ...]]:
    """Write two tables of one row each; return their paths."""
    paths = [("kept_a", "rdb_v1"), ("kept_b", "rdb_v1")]
    for path in paths:
        database.add_records(
            path,
            pa.table(
                {
                    "__record_id": pa.array([b"r"], pa.large_binary()),
                    "value": [1],
                    "__data_context": [get_default_context().context_key],
                }
            ),
            record_id_column="__record_id",
            flush=True,
        )
    return paths


@pytest.mark.usefixtures("root")
def test_kept_reads_stay_within_their_byte_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Finding M2: a run keeps whole reads within ``KEPT_ROWS_BUDGET_BYTES``: the
    oldest is dropped to make room, a read that does not fit is not kept, and a
    dropped table is read again with the same rows."""
    from orcapod.databases import spiraldb_tables

    database = _database()
    with database_writes([database]):
        paths = _two_tables(database)
    kept_sizes: list[int] = []
    real_keep = spiraldb_tables.SpiralDBTables._keep_read  # pyright: ignore[reportPrivateUsage]

    def keep(self: Any, name: str, table_id: str, stored: pa.Table) -> None:
        kept_sizes.append(stored.nbytes)
        real_keep(self, name, table_id, stored)

    monkeypatch.setattr(spiraldb_tables.SpiralDBTables, "_keep_read", keep)
    with database_writes([database]):
        first = [database.get_all_records(p) for p in paths]
    one = max(kept_sizes)
    for budget, expected in ((10 * one, 2), (one, 3), (0, 4)):
        monkeypatch.setattr(spiraldb_tables, "KEPT_ROWS_BUDGET_BYTES", budget)
        kept_sizes.clear()  # one entry per read from the service
        reader = _database()
        with database_writes([reader]):
            order = [paths[0], paths[1], paths[1], paths[0]]
            got = [reader.get_all_records(p) for p in order]
        # Within budget both stay kept; at one table's size the first is dropped
        # for the second (kept for its second read) and read again; with none,
        # every read goes to the service.
        assert len(kept_sizes) == expected, budget
        assert [_comparable(t) for t in got if t is not None] == [
            _comparable(t)
            for t in (first[0], first[1], first[1], first[0])
            if t is not None
        ]


@pytest.fixture
def sdk_events(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    EVENTS.clear()
    create = fake.FakeProject.create_keyed_table
    append = fake.FakeKeyedTable.append
    scan = fake.FakeKeyedTable.scan

    def create_table(project: fake.FakeProject, *args: Any, **kwargs: Any) -> Any:
        EVENTS.append("create")
        return create(project, *args, **kwargs)

    def append_rows(table: fake.FakeKeyedTable, *args: Any, **kwargs: Any) -> Any:
        EVENTS.append("append")
        return append(table, *args, **kwargs)

    def read(table: fake.FakeKeyedTable, *args: Any, **kwargs: Any) -> Any:
        record = spiral_database_identity.read_table_identity_metadata(
            table.get_metadata()
        )
        if record is not None and record.path[-1] in LOG_LAYOUTS:
            EVENTS.append("log read")
        return scan(table, *args, **kwargs)

    monkeypatch.setattr(fake.FakeProject, "create_keyed_table", create_table)
    monkeypatch.setattr(fake.FakeKeyedTable, "append", append_rows)
    monkeypatch.setattr(fake.FakeKeyedTable, "scan", read)
    return EVENTS


@pytest.mark.parametrize("entry", ENTRIES)
def test_storage_acquires_before_creates_and_appends(
    entry: str, sdk_events: list[str]
) -> None:
    lock = RecordingLock(sdk_events)
    for n, operation in ((3, "create"), (4, "append")):
        sdk_events.clear()
        lock.targets.clear()
        job = PipelineJob(name=JOB, database=_database(lock=lock))
        with job:
            combine.pod(_source(n), label="combine")
        if entry == "node run":
            _ = job.nodes["combine"].run()
        else:
            _ = _run(job, entry)
        assert lock.targets == [("p", "d")]
        assert sdk_events.index("acquire") < sdk_events.index(operation)
        assert sdk_events[-1] == "release"
        assert sdk_events.count("release") == 1


@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("kind", SIDE_EFFECTS)
def test_side_effect_reads_log_then_acquires_before_delivery(
    entry: str, kind: str, sdk_events: list[str]
) -> None:
    build = SIDE_EFFECTS[kind]
    _run_side_effect(build(_database(), 3), entry)
    delivered.clear()
    sdk_events.clear()
    lock = RecordingLock(sdk_events)
    _run_side_effect(build(_database(lock=lock), 4), entry)
    assert delivered == [4]
    assert (
        sdk_events.index("log read")
        < sdk_events.index("acquire")
        < sdk_events.index("deliver")
    )
    assert sdk_events[-1] == "release"
    sdk_events.clear()
    _run_side_effect(build(_database(lock=lock), 4), entry)
    assert "log read" in sdk_events
    assert "acquire" not in sdk_events and "deliver" not in sdk_events


@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("kind", SIDE_EFFECTS)
def test_raising_provider_prevents_side_effects_and_writes(
    entry: str, kind: str, sdk_events: list[str]
) -> None:
    build = SIDE_EFFECTS[kind]
    _run_side_effect(build(_database(), 3), entry)
    before = _versions()
    delivered.clear()
    sdk_events.clear()
    refusal = OSError("write lock refused")
    with pytest.raises(OSError) as raised:
        _run_side_effect(
            build(_database(lock=RecordingLock(sdk_events, refusal)), 4), entry
        )
    assert raised.value is refusal
    assert delivered == []
    assert _versions() == before
    assert not {"create", "append", "release"}.intersection(sdk_events)


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("entry", ENTRIES[:3])
def test_lock_refuses_each_write_route(route: str, entry: str) -> None:
    refusal = OSError("write lock refused")
    lock = RecordingLock([], refusal)
    with pytest.raises(OSError) as raised:
        _run(ROUTES[route](_database(lock=lock)), entry)
    assert raised.value is refusal
    assert _versions() == {}
    assert delivered == []
    assert lock.targets == [("p", "d")]
    assert lock.events == ["acquire"]


@pytest.mark.parametrize("entry", ENTRIES[:3])
def test_context_function_acquires_its_nested_store_before_call(entry: str) -> None:
    refusal = OSError("nested write lock refused")
    nested = _database("n", RecordingLock([], refusal))

    @function_pod(output_keys="z", ctx_arg="ctx", result_database=nested.at("own"))
    def act(x: int, ctx: InvocationContext) -> int:
        _deliver(x)
        return x

    job = PipelineJob(name=JOB, database=_database())
    with job:
        act.pod(_source().select_data_columns(["x"]), label="act")
    with pytest.raises(OSError) as raised:
        _run(job, entry)
    assert raised.value is refusal
    assert not delivered and not _versions("n")


def _queue(database: ConnectorArrowDatabase, path: tuple[str, ...], key: bytes) -> None:
    """Buffer a row for the test to flush separately."""
    database.add_records(
        path,
        pa.table(
            {
                "__record_id": pa.array([key], pa.large_binary()),
                "__data_context": [get_default_context().context_key],
                "value": [1],
            }
        ),
        record_id_column="__record_id",
    )


def test_direct_flush_has_one_fresh_scope_per_call(sdk_events: list[str]) -> None:
    lock = RecordingLock(sdk_events)
    database = _database(lock=lock)
    for key in (b"first", b"second"):
        sdk_events.clear()
        for p in ("example_a", "example_b"):
            _queue(database, (p, "rdb_v1"), key)
        database.flush()
        assert sdk_events.index("acquire") < sdk_events.index("append")
        assert sdk_events[-1] == "release"
        assert sdk_events.count("acquire") == sdk_events.count("release") == 1
    assert lock.targets == [("p", "d")] * 2


@pytest.mark.parametrize("same_connector", [False, True])
def test_thread_cannot_open_second_scope_or_flush_during_run(
    same_connector: bool,
) -> None:
    database = _database()
    other = database.at("other") if same_connector else _database().at("other")
    _queue(other, ("example", "rdb_v1"), b"r")

    def open_scope() -> None:
        with database_writes([other]):
            pass

    with database_writes([database]), ThreadPoolExecutor(max_workers=1) as pool:
        for action in (open_scope, other.flush):
            with pytest.raises(SpiralDBScopeOpenError, match="p/d"):
                pool.submit(action).result()
        assert _versions() == {}
    other.flush()
    assert _versions()


def test_release_runs_on_failure_and_scope_can_reopen() -> None:
    events: list[str] = []
    database = _database(lock=RecordingLock(events))
    failure = RuntimeError("body failed")
    with pytest.raises(RuntimeError) as raised:
        with database_writes([database]):
            database.spiral_acquire_write_lock()
            raise failure
    assert raised.value is failure
    assert events == ["acquire", "release"]
    events.clear()
    with database_writes([database]):
        pass
    assert events == []


def test_all_handles_release_even_if_a_release_fails() -> None:
    events: list[str] = []
    error = RuntimeError("first release failed")
    first = _database("first", RecordingLock(events))
    second = _database("second", RecordingLock(events, release_error=error))
    with pytest.raises(RuntimeError) as raised:
        with database_writes([first, second]):
            first.spiral_acquire_write_lock()
            second.spiral_acquire_write_lock()
    assert raised.value is error
    assert events == ["acquire", "acquire", "release", "release"]
    with database_writes([first, second]):
        pass


def test_listing_failure_falls_back_to_resolving_names(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _run(_job(_database()), "sync")

    def fail_listing(client: Any, project: str, dataset: str) -> dict[str, str]:
        """Fail the implicit listing once and let explicit listings proceed."""
        monkeypatch.setattr(spiraldb_connector, "_list_dataset", listing)
        raise TimeoutError("listing timed out")

    listing = spiraldb_connector._list_dataset  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setattr(spiraldb_connector, "_list_dataset", fail_listing)
    _run(_job(_database(), table=_rows(4)), "sync")
    assert calls[-1] == (4, 8)


@pytest.mark.parametrize("entry", ENTRIES)
@pytest.mark.parametrize("mode", ["held", "replay", "load-only"])
def test_no_write_run_does_not_acquire(entry: str, mode: str) -> None:
    lock = RecordingLock([])
    database = _database(lock=lock)
    _run(_job(database), entry)
    lock.events.clear()
    _run(
        _job(
            database, cache_mode=CacheMode.REPLAY if mode == "replay" else CacheMode.LOG
        ),
        entry,
        load_only=mode == "load-only",
    )
    assert lock.events == []


def test_first_writes_in_one_scope_share_one_handle() -> None:
    lock = RecordingLock([])
    first, second = (_database(lock=lock) for _ in range(2))
    for db, p in ((first, "example_a"), (second, "example_b")):
        _queue(db, (p, "rdb_v1"), b"r")

    with database_writes([first, second]), ThreadPoolExecutor(max_workers=2) as pool:
        writes = [pool.submit(copy_context().run, db.flush) for db in (first, second)]
        for write in writes:
            write.result()
        assert lock.events == ["acquire"]
    assert lock.events == ["acquire", "release"]
    assert len(_versions()) == 2


@pytest.mark.parametrize("entry", ENTRIES[:3])
@pytest.mark.parametrize("cache", ["result_database", "pod_cache_database"])
def test_live_context_pod_stream_acquires_before_call(entry: str, cache: str) -> None:
    refusal = OSError("live pod cache refused")
    lock = RecordingLock([], refusal)
    shared = _database("cache", lock)

    def act(x: int, ctx: InvocationContext) -> int:
        _deliver(x)
        return x

    pod = function_pod(
        output_keys="total",
        ctx_arg="ctx",
        result_database=shared if cache == "result_database" else None,
        pod_cache_database=shared if cache == "pod_cache_database" else None,
    )(act)
    outside = pod.pod(_source().select_data_columns(["x"]))
    job = PipelineJob(name=JOB, database=_database())
    with job:
        SelectDataColumns(["total"])(outside, label="select")
    with pytest.raises(OSError) as raised:
        _run(job, entry)
    assert raised.value is refusal
    assert delivered == []
    assert _versions("cache") == {}
    assert lock.events == ["acquire"]


@pytest.mark.parametrize("entry", ENTRIES[:3])
@pytest.mark.parametrize("cache", ["result_database", "pod_cache_database"])
def test_shared_context_cache_hit_skips_its_provider(entry: str, cache: str) -> None:
    lock = RecordingLock([])
    shared = _database("cache", lock)

    def act(x: int, ctx: InvocationContext) -> int:
        _deliver(x)
        return x

    pod = function_pod(
        output_keys="total",
        ctx_arg="ctx",
        result_database=shared if cache == "result_database" else None,
        pod_cache_database=shared if cache == "pod_cache_database" else None,
    )(act)

    def build(dataset: str) -> PipelineJob:
        job = PipelineJob(name=JOB, database=_database(dataset))
        with job:
            pod.pod(_source().select_data_columns(["x"]), label="act")
        return job

    _ = _run(build("first"), entry)
    assert sorted(delivered) == [1, 2, 3]
    assert lock.events == ["acquire", "release"]
    lock.refusal = OSError("the populated cache should never be written")
    lock.events.clear()
    delivered.clear()
    replay = build("second")
    _ = _run(replay, entry)
    assert replay.nodes["act"].as_table().num_rows == 3
    assert delivered == []
    assert lock.events == []


@pytest.mark.parametrize("refuse", [False, True])
def test_direct_sink_execute_uses_one_scope_before_delivering(refuse: bool) -> None:
    refusal = OSError("direct sink refused")
    lock = RecordingLock([], refusal if refuse else None)
    database = _database(lock=lock)
    node = _sink_job(database, 3).nodes["sink"]
    assert isinstance(node, SideEffectJobNode)
    if refuse:
        with pytest.raises(OSError) as raised:
            _ = node.execute(_source())
        assert raised.value is refusal
        assert not delivered and not _versions()
        assert lock.events == ["acquire"]
    else:
        _ = node.execute(_source())
        assert sorted(delivered) == [1, 2, 3]
        assert lock.events == ["acquire", "release"]
        database.flush()


@pytest.mark.parametrize("entry", ["async orchestrator", "run_async"])
def test_async_sink_raises_cancelled_provider_error_once(entry: str) -> None:
    refusal = asyncio.CancelledError("provider cancelled acquisition")
    lock = RecordingLock([], refusal)
    with pytest.raises(asyncio.CancelledError) as raised:
        _run_side_effect(_sink_job(_database(lock=lock), 3), entry)
    assert raised.value is refusal
    assert lock.events == ["acquire"]
    assert not delivered and not _versions()


@pytest.mark.parametrize("cache", ["result_database", "pod_cache_database"])
def test_direct_context_cache_keeps_its_lock_through_storage(
    cache: str, sdk_events: list[str]
) -> None:
    lock = RecordingLock(sdk_events)
    database = _database(lock=lock)

    def act(x: int, ctx: InvocationContext) -> int:
        _deliver(x)
        return x

    pod = function_pod(
        output_keys="total",
        ctx_arg="ctx",
        result_database=database if cache == "result_database" else None,
        pod_cache_database=database if cache == "pod_cache_database" else None,
    )(act)
    assert pod.pod(_source(1).select_data_columns(["x"])).as_table().num_rows == 1
    assert delivered == [1]
    assert sdk_events.count("acquire") == sdk_events.count("release") == 1
    assert (
        sdk_events.index("acquire")
        < sdk_events.index("deliver")
        < sdk_events.index("append")
        < sdk_events.index("release")
    )


def test_direct_nested_context_caches_share_one_dataset_scope(
    sdk_events: list[str],
) -> None:
    lock = RecordingLock(sdk_events)
    pod_cache = _database().at("outer")
    result_cache = _database(lock=lock).at("inner")

    def act(x: int, ctx: InvocationContext) -> int:
        _deliver(x)
        return x

    pod = function_pod(
        output_keys="total",
        ctx_arg="ctx",
        pod_cache_database=pod_cache,
        result_database=result_cache,
    )(act)
    assert pod.pod(_source(1).select_data_columns(["x"])).as_table().num_rows == 1
    assert delivered == [1]
    assert pod_cache.list_table_paths()
    assert result_cache.list_table_paths()
    assert sdk_events.count("acquire") == sdk_events.count("release") == 1
    assert sdk_events.index("acquire") < sdk_events.index("deliver")
    assert sdk_events[-1] == "release"

    sdk_events.clear()
    lock.refusal = OSError("a cache hit must skip acquisition")
    assert pod.pod(_source(1).select_data_columns(["x"])).as_table().num_rows == 1
    assert delivered == [1]
    assert "acquire" not in sdk_events


@pytest.mark.parametrize("cache", ["result_database", "pod_cache_database"])
@pytest.mark.parametrize("takes_context", [False, True])
@pytest.mark.parametrize("refusal_type", [None, OSError, asyncio.CancelledError])
def test_standalone_async_cache_shares_scope_and_raises_provider_error(
    cache: str, takes_context: bool, refusal_type: type[BaseException] | None
) -> None:
    refusal = refusal_type("cache lock refused") if refusal_type is not None else None
    lock = RecordingLock([], refusal)
    database = _database(lock=lock)

    async def act(x: int) -> int:
        await asyncio.sleep(0)
        _deliver(x)
        return x

    async def contextual_act(x: int, ctx: InvocationContext) -> int:
        return await act(x)

    pod = function_pod(
        output_keys="total",
        ctx_arg="ctx" if takes_context else None,
        result_database=database if cache == "result_database" else None,
        pod_cache_database=database if cache == "pod_cache_database" else None,
    )(contextual_act if takes_context else act)

    async def run() -> list[int]:
        inputs: Channel[tuple[TagProtocol, DataProtocol]] = Channel(8)
        outputs: Channel[tuple[TagProtocol, DataProtocol]] = Channel(8)
        for item in _source().select_data_columns(["x"]).iter_data():
            await inputs.writer.send(item)
        await inputs.writer.close()
        await pod.pod.async_execute([inputs.reader], outputs.writer)
        totals: list[int] = []
        async for _, data in outputs.reader:
            total = data.as_dict()["total"]
            assert isinstance(total, int)
            totals.append(total)
        return totals

    if refusal is not None:
        with pytest.raises(type(refusal)) as raised:
            _ = asyncio.run(run())
        assert raised.value is refusal
        assert not _versions()
        if takes_context:
            assert not delivered
        assert lock.events == ["acquire"]
    else:
        assert sorted(asyncio.run(run())) == [1, 2, 3]
        assert sorted(delivered) == [1, 2, 3]
        assert len(_versions()) == 1
        assert lock.events == ["acquire", "release"]


@pytest.mark.parametrize("entry", ["task", "thread", "sync row", "async row", "stream"])
def test_a_nested_standalone_pod_cannot_share_an_execution_scope(
    entry: str,
) -> None:
    """A copied context cannot let a separate pod deliver under the first lock."""
    lock = RecordingLock([])
    refused: list[bool] = []

    async def execute(pod: Any) -> list[dict[str, Any]]:
        """Execute one standalone row through an input and output channel."""
        inputs: Channel[tuple[TagProtocol, DataProtocol]] = Channel(8)
        outputs: Channel[tuple[TagProtocol, DataProtocol]] = Channel(8)
        await inputs.writer.send(
            next(_source(1).select_data_columns(["x"]).iter_data())
        )
        await inputs.writer.close()
        await pod.async_execute([inputs.reader], outputs.writer)
        return [data.as_dict() async for _, data in outputs.reader]

    @function_pod(
        output_keys="inner",
        ctx_arg="ctx",
        result_database=_database(lock=lock).at("inner"),
    )
    def inner(x: int, ctx: InvocationContext) -> int:
        _deliver(x)
        return x

    @function_pod(
        output_keys="outer",
        ctx_arg="ctx",
        result_database=_database(lock=lock).at("outer"),
    )
    async def outer(x: int, ctx: InvocationContext) -> int:
        source = _source(1).select_data_columns(["x"])
        tag, data = next(source.iter_data())
        try:
            if entry == "task":
                _ = await asyncio.create_task(execute(inner.pod))
            elif entry == "thread":
                _ = await asyncio.to_thread(lambda: asyncio.run(execute(inner.pod)))
            elif entry == "sync row":
                _ = inner.pod.process_data(tag, data)
            elif entry == "async row":
                _ = await inner.pod.async_process_data(tag, data)
            else:
                _ = inner.pod(source).as_table()
        except SpiralDBScopeOpenError:
            refused.append(True)
        return x

    assert asyncio.run(execute(outer.pod)) == [{"outer": 1}]
    assert refused == [True]
    assert delivered == []
    assert lock.events == ["acquire", "release"]
    assert len(_versions()) == 1


def test_empty_standalone_async_cache_makes_no_sdk_calls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Closing an empty input reaches no SDK method and never invokes the function."""

    @function_pod(output_keys="total", result_database=_database())
    async def act(x: int) -> int:
        _deliver(x)
        return x

    def unexpected(*args: Any, **kwargs: Any) -> Any:
        """Fail if an empty execution talks to the fake service."""
        pytest.fail("empty execution made an SDK call")

    monkeypatch.setattr(spiraldb_connector, "_list_dataset", unexpected)
    for cls, methods in (
        (fake.FakeClient, ("keyed_table", "keyed_table_by_id", "project")),
        (fake.FakeProject, ("create_keyed_table",)),
        (fake.FakeKeyedTable, ("get_metadata", "scan", "set_metadata", "append")),
    ):
        for method in methods:
            monkeypatch.setattr(cls, method, unexpected)

    async def execute() -> None:
        """Run the pod with no rows and check that its output closes empty."""
        inputs: Channel[tuple[TagProtocol, DataProtocol]] = Channel(1)
        outputs: Channel[tuple[TagProtocol, DataProtocol]] = Channel(1)
        await inputs.writer.close()
        await act.pod.async_execute([inputs.reader], outputs.writer)
        assert not [data async for _, data in outputs.reader]

    asyncio.run(execute())
    assert delivered == []
