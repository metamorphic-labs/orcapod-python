"""The writer lease taken at the first write (ITL-1900), on the fake SDK.

A run observes each leased dataset's newest lease generation when its write scope
opens, and claims the lease at its first write to that dataset (a side-effect node:
after it reads its invocation log, just before its first delivery). The claim is refused when the generation moved
since the observation (``LeaseChangedError``) or is held (``LeaseBusyError``), with
nothing written. A run that writes nothing takes no lease.
"""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Callable
from typing import Any

import pytest

import pyarrow as pa

from orcapod import PipelineJob, function_pod
from orcapod.contexts import get_default_context
from orcapod.core.operators import SelectDataColumns
from orcapod.databases import ConnectorArrowDatabase, SpiralDBConnector
from orcapod.databases import spiraldb_lease, spiraldb_write_scope
from orcapod.databases.spiraldb_write_scope import database_writes, take_lease
from orcapod.databases.store_table_names import is_spiral_lease_table_name
from orcapod.invocation import InvocationContext
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.side_effects import SideEffectPod, sink_pod
from orcapod.sources import ArrowTableSource
from orcapod.types import CacheMode, NodeConfig
from orcapod.databases import spiral_database_identity
from tests.test_databases import fake_spiral_sdk as fake
from tests.test_databases.test_spiraldb_writable_runs import (
    ENTRIES,
    JOB,
    _cached,  # pyright: ignore[reportPrivateUsage]
    _comparable,  # pyright: ignore[reportPrivateUsage]
    _database,  # pyright: ignore[reportPrivateUsage]
    _job,  # pyright: ignore[reportPrivateUsage]
    _lease_tables,  # pyright: ignore[reportPrivateUsage]
    _rows,  # pyright: ignore[reportPrivateUsage]
    _run,  # pyright: ignore[reportPrivateUsage]
    calls,
    combine,
    delivered,
    root,  # noqa: F401  # pyright: ignore[reportUnusedImport]  # the fixture
)


def _versions(dataset: str = "d") -> dict[str, str]:
    """Each database table of the dataset (no lease table) by name, with its version:
    an append moves it, so equal versions mean nothing was written."""
    client = fake.FakeClient()
    return {
        t["name"]: client.keyed_table_by_id(t["id"]).version_id
        for t in client._store.tables()  # pyright: ignore[reportPrivateUsage]
        if t["dataset"] == dataset and not is_spiral_lease_table_name(t["name"])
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


@pytest.fixture
def acquisitions(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The datasets of every lease acquisition."""
    seen: list[str] = []
    real = spiraldb_lease.acquire

    def counted(client: Any, project_id: str, dataset: str, *a: Any, **k: Any) -> Any:
        seen.append(dataset)
        return real(client, project_id, dataset, *a, **k)

    monkeypatch.setattr(spiraldb_lease, "acquire", counted)
    return seen


def _another_writer_inside_the_window(
    monkeypatch: pytest.MonkeyPatch, dataset: str = "d"
) -> list[None]:
    """After the run's first observation of ``dataset``, another writer takes and
    releases its lease: the generation the run observed is no longer the newest."""
    real = spiraldb_lease.observe
    done: list[None] = []

    def observe_then_write(client: Any, project_id: str, observed: str) -> Any:
        result = real(client, project_id, observed)
        if observed == dataset and not done:
            done.append(None)
            _, release = take_lease(
                SpiralDBConnector("p", dataset, writable=True), "writer A"
            )
            release()
        return result

    monkeypatch.setattr(spiraldb_lease, "observe", observe_then_write)
    return done


# --------------------------------------------- another writer inside the window


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
def test_a_writer_releasing_inside_the_window_refuses_the_first_write(
    monkeypatch: pytest.MonkeyPatch, entry: str
) -> None:
    """Writer A takes and releases the lease after this run observed the dataset: the
    run is refused at its first write, with nothing written, computed or delivered."""
    _ = _job(_database()).run()
    calls.clear()
    delivered.clear()
    before = _versions()
    leases = _lease_tables()
    done = _another_writer_inside_the_window(monkeypatch)
    job = _job(_database(), table=_rows(4))
    with pytest.raises(
        spiraldb_lease.LeaseChangedError,
        match="lease of SpiralDB dataset p/d changed since this run started",
    ) as raised:
        _ = _run(job, entry)
    # Review of e82c9f276: the message says the lease changed and this write wrote
    # nothing, never that the other writer wrote.
    assert "wrote nothing to the dataset" in str(raised.value)
    assert "Another writer wrote" not in str(raised.value)
    assert done
    assert _versions() == before
    assert calls == [] and delivered == []
    # Writer A's generation, and no claim of this run's.
    assert len(_lease_tables()) == len(leases) + 1
    # Run again: the run goes ahead.
    monkeypatch.undo()
    _ = _run(job, entry)
    assert calls == [(4, 8)]


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
def test_a_lease_held_from_start_to_claim_is_the_busy_refusal(entry: str) -> None:
    """A generation held when the run starts and still held at its first write gives
    the busy refusal (not the changed one), with nothing written."""
    _ = _job(_database()).run()
    before = _versions()
    _, release = take_lease(SpiralDBConnector("p", "d", writable=True), "writer A")
    try:
        with pytest.raises(spiraldb_lease.LeaseBusyError, match="writer A") as raised:
            _ = _run(_job(_database(), table=_rows(4)), entry)
        assert not isinstance(raised.value, spiraldb_lease.LeaseChangedError)
    finally:
        release()
    assert _versions() == before


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
def test_an_unchanged_generation_stores_what_an_eager_lease_stores(
    monkeypatch: pytest.MonkeyPatch, entry: str
) -> None:
    """With nobody else writing, the run's stored tables equal those of a run that
    took its lease when its scope opened: here on dataset ``e``, claimed eagerly."""
    real_init = spiraldb_write_scope._LazyLease.__init__  # pyright: ignore[reportPrivateUsage]

    def eager_on_e(self: Any, connector: Any, owner: str) -> None:
        real_init(self, connector, owner)
        if self._dataset == "e":  # pyright: ignore[reportPrivateUsage]
            self._claim()

    monkeypatch.setattr(spiraldb_write_scope._LazyLease, "__init__", eager_on_e)  # pyright: ignore[reportPrivateUsage]
    lazy, eager = _database("d"), _database("e")
    for table in (_rows(), _rows(4)):
        _ = _run(_job(lazy, table=table), entry)
        _ = _run(_job(eager, table=table), entry)
    _ = _run(_job(lazy, table=_rows(4), cache_mode=CacheMode.REPLAY), entry)
    _ = _run(_job(eager, table=_rows(4), cache_mode=CacheMode.REPLAY), entry)
    paths = sorted(lazy.list_table_paths())
    assert paths == sorted(eager.list_table_paths())
    for path in paths:
        on_lazy, on_eager = lazy.get_all_records(path), eager.get_all_records(path)
        assert on_lazy is not None and on_eager is not None, path
        assert on_lazy.schema == on_eager.schema, path
        assert _comparable(on_lazy) == _comparable(on_eager), path


# ------------------------------------------------------- side-effect deliveries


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


SIDE_EFFECT_ENTRIES = ["sync", "async orchestrator", "run_async", "node run"]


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


def _recorded(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The run's observations, claims, reads of the side-effect node's log tables
    (``"log read"``) and deliveries, in order."""
    events = EVENTS
    events.clear()
    real_observe, real_acquire = spiraldb_lease.observe, spiraldb_lease.acquire
    real_scan = fake.FakeKeyedTable.scan

    def observe(*args: Any, **kwargs: Any) -> Any:
        events.append("observe")
        return real_observe(*args, **kwargs)

    def acquire(*args: Any, **kwargs: Any) -> Any:
        events.append("claim")
        return real_acquire(*args, **kwargs)

    def scan(table: fake.FakeKeyedTable, *args: Any, **kwargs: Any) -> Any:
        if not is_spiral_lease_table_name(table._table["name"]):  # pyright: ignore[reportPrivateUsage]
            record = spiral_database_identity.read_table_identity_metadata(
                table.get_metadata()
            )
            if record is not None and record.path[-1] in LOG_LAYOUTS:
                events.append("log read")
        return real_scan(table, *args, **kwargs)

    monkeypatch.setattr(spiraldb_lease, "observe", observe)
    monkeypatch.setattr(spiraldb_lease, "acquire", acquire)
    monkeypatch.setattr(fake.FakeKeyedTable, "scan", scan)
    return events


@pytest.mark.usefixtures("root")
@pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning")
@pytest.mark.parametrize("kind", SIDE_EFFECTS)
@pytest.mark.parametrize("entry", SIDE_EFFECT_ENTRIES)
def test_a_side_effect_node_claims_just_before_its_first_delivery(
    monkeypatch: pytest.MonkeyPatch, kind: str, entry: str
) -> None:
    """The run observes the dataset before any read of it; a side-effect node reads
    its log, then claims the lease just before its first delivery, and delivers each
    new row once. With nothing to deliver it claims nothing."""
    build = SIDE_EFFECTS[kind]
    _run_side_effect(build(_database(), 3), entry)
    assert sorted(delivered) == [1, 2, 3]
    delivered.clear()
    events = _recorded(monkeypatch)
    _run_side_effect(build(_database(), 4), entry)
    assert sorted(delivered) == [4]
    # Observe, read the log, claim, deliver: in that order, the claim once.
    assert events[0] == "observe", events
    assert events.count("claim") == 1 and events.count("deliver") == 1, events
    first_read = events.index("log read")
    assert first_read < events.index("claim") < events.index("deliver"), events
    # A fresh job with nothing new to deliver reads its log and claims nothing.
    events.clear()
    _run_side_effect(build(_database(), 4), entry)
    assert events[0] == "observe" and "log read" in events, events
    assert "claim" not in events and "deliver" not in events, events


@pytest.mark.usefixtures("root")
@pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning")
@pytest.mark.parametrize("kind", SIDE_EFFECTS)
@pytest.mark.parametrize("entry", SIDE_EFFECT_ENTRIES)
def test_a_side_effect_node_never_delivers_when_another_writer_acts_in_the_window(
    monkeypatch: pytest.MonkeyPatch, kind: str, entry: str
) -> None:
    """Another writer takes and releases the lease after the run observed the
    dataset: the side-effect node read its log before that, so its claim is refused
    and it delivers nothing."""
    build = SIDE_EFFECTS[kind]
    _run_side_effect(build(_database(), 3), entry)
    delivered.clear()
    before = _versions()
    _ = _another_writer_inside_the_window(monkeypatch)
    with pytest.raises(spiraldb_lease.LeaseChangedError):
        _run_side_effect(build(_database(), 4), entry)
    assert delivered == []
    assert _versions() == before


# ---------------------------------------------------------------- every route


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


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("entry", ["sync", "async orchestrator", "run_async"])
def test_every_route_is_refused_at_its_first_write(route: str, entry: str) -> None:
    """Each kind of table a run writes, on a dataset another writer holds: the run is
    refused at its first write there, with nothing written to that dataset."""
    _, release = take_lease(SpiralDBConnector("p", "d", writable=True), "writer A")
    try:
        with pytest.raises(spiraldb_lease.LeaseBusyError, match="writer A"):
            _ = _run(ROUTES[route](_database()), entry)
    finally:
        release()
    assert _versions() == {}
    assert delivered == []
    _ = _run(ROUTES[route](_database()), entry)
    assert _versions() != {}


@pytest.mark.usefixtures("root")
def test_node_runs_are_refused_at_their_first_write() -> None:
    """``node.run()`` claims at the first write too, also for a side-effect node."""
    for route in ("job tables", "side-effect log", "operator cache"):
        job = ROUTES[route](_database())
        label = {"job tables": "sink", "side-effect log": "sink"}.get(route, "select")
        _, release = take_lease(SpiralDBConnector("p", "d", writable=True), "A")
        try:
            with pytest.raises(spiraldb_lease.LeaseBusyError):
                _ = job.nodes[label].run()
        finally:
            release()
        assert _versions() == {}, route
        assert delivered == [], route


# ------------------------------------------------------------ runs that write none


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ENTRIES)
def test_a_run_that_writes_nothing_takes_no_lease(
    acquisitions: list[str], entry: str
) -> None:
    """A held rerun, a REPLAY run and a load-only run write nothing and acquire no
    lease; they only observe the generation."""
    _ = _run(_job(_database()), entry)
    _ = _run(_job(_database(), cache_mode=CacheMode.REPLAY), entry)
    acquisitions.clear()
    leases, before = _lease_tables(), _versions()
    job = _job(_database())
    _ = _run(job, entry)
    _ = _run(job, entry)  # held
    _ = _run(_job(_database(), cache_mode=CacheMode.REPLAY), entry)
    _ = _run(_job(_database()), entry, load_only=True)
    assert acquisitions == []
    assert _lease_tables() == leases
    assert _versions() == before


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "async orchestrator", "run_async"])
def test_a_run_failing_before_any_write_leaves_no_lease(entry: str) -> None:
    @function_pod(output_keys="z")
    def boom(x: int) -> int:
        raise RuntimeError("boom")

    job = PipelineJob(name=JOB, database=_database())
    with job:
        boom.pod(_source().select_data_columns(["x"]), label="boom")
    orchestrator = (
        SyncPipelineOrchestrator(error_policy="fail_fast")
        if entry == "sync"
        else AsyncPipelineOrchestrator(error_policy="fail_fast")
    )
    with pytest.raises(Exception, match="boom"):
        if entry == "run_async":
            assert isinstance(orchestrator, AsyncPipelineOrchestrator)
            _ = asyncio.run(job.run_async(orchestrator=orchestrator))
        else:
            _ = job.run(orchestrator=orchestrator)
    assert _lease_tables() == []


# ------------------------------------------------------------------ racing claims


def _slow_acquire(monkeypatch: pytest.MonkeyPatch) -> list[None]:
    """Acquisitions that take a while, so racing claims overlap."""
    seen: list[None] = []
    real = spiraldb_lease.acquire

    def slow(*args: Any, **kwargs: Any) -> Any:
        seen.append(None)
        time.sleep(0.05)
        return real(*args, **kwargs)

    monkeypatch.setattr(spiraldb_lease, "acquire", slow)
    return seen


@pytest.mark.usefixtures("root")
def test_racing_first_writes_from_threads_take_one_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen = _slow_acquire(monkeypatch)
    databases = [_database() for _ in range(4)]
    with database_writes(databases, owner="test"):
        start = threading.Barrier(len(databases))
        errors: list[BaseException] = []

        def claim(database: ConnectorArrowDatabase) -> None:
            try:
                _ = start.wait()
                database.spiral_claim_writer_lease()
            except BaseException as exc:  # pragma: no cover - reported below
                errors.append(exc)

        threads = [threading.Thread(target=claim, args=(d,)) for d in databases]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert errors == []
        assert len(seen) == 1
        assert len(_lease_tables()) == 1


@pytest.mark.usefixtures("root")
def test_racing_first_writes_from_tasks_take_one_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen = _slow_acquire(monkeypatch)
    databases = [_database() for _ in range(4)]

    async def race() -> None:
        _ = await asyncio.gather(
            *(asyncio.to_thread(d.spiral_claim_writer_lease) for d in databases)
        )

    with database_writes(databases, owner="test"):
        asyncio.run(race())
        assert len(seen) == 1
        assert len(_lease_tables()) == 1


# ------------------------------------------- recently verified leases (ITL-1901)


def _clock(monkeypatch: pytest.MonkeyPatch, *times: float) -> None:
    """The write scope's clock returns ``times`` in turn, then the last one."""
    left = list(times)

    def now() -> float:
        return left.pop(0) if len(left) > 1 else left[0]

    monkeypatch.setattr(spiraldb_write_scope, "_clock", now)


@pytest.fixture
def verifications(monkeypatch: pytest.MonkeyPatch) -> list[None]:
    """Every verification of a lease's claim (the acquisition's included)."""
    seen: list[None] = []
    real = spiraldb_lease.check

    def counted(*args: Any, **kwargs: Any) -> Any:
        seen.append(None)
        return real(*args, **kwargs)

    monkeypatch.setattr(spiraldb_lease, "check", counted)
    return seen


def _write(database: ConnectorArrowDatabase, key: bytes) -> None:
    """Write one row with record id ``key`` to a result table of ``database``."""
    database.add_records(
        ("recent", "rdb_v1"),
        pa.table(
            {
                "__record_id": pa.array([key], pa.large_binary()),
                "value": [1],
                "__data_context": [get_default_context().context_key],
            }
        ),
        record_id_column="__record_id",
        flush=True,
    )


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize(
    ("elapsed", "expected"),
    [
        (0.0, 1),
        (59.9, 1),
        (spiraldb_write_scope.RECENTLY_VERIFIED_SECONDS, 2),
        (61.0, 2),
    ],
)
def test_the_first_write_verifies_only_a_lease_not_verified_recently(
    monkeypatch: pytest.MonkeyPatch,
    verifications: list[None],
    elapsed: float,
    expected: int,
) -> None:
    """The lazy claim verifies the lease when it acquires it; its first write verifies
    it again only when 60 seconds or more passed since (ITL-1901)."""
    _clock(monkeypatch, 100.0, 100.0 + elapsed)
    database = _database()
    with database_writes([database], owner="test"):
        _write(database, b"a")
        _write(database, b"b")
    assert len(verifications) == expected


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize(("elapsed", "expected"), [(30.0, 1), (60.0, 2)])
def test_a_lease_taken_at_once_verifies_at_its_first_write_after_60_seconds(
    monkeypatch: pytest.MonkeyPatch,
    verifications: list[None],
    elapsed: float,
    expected: int,
) -> None:
    """A lease taken by ``take_lease`` follows the same rule: its first check after
    the acquisition reads the lease state only after 60 seconds (ITL-1901)."""
    _clock(monkeypatch, 100.0, 100.0 + elapsed)
    check, release = take_lease(SpiralDBConnector("p", "d", writable=True), "test")
    try:
        check.verify()
        check.verify()
    finally:
        release()
    assert len(verifications) == expected


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "async orchestrator", "run_async"])
def test_a_run_lists_its_dataset_once_when_it_starts(
    monkeypatch: pytest.MonkeyPatch, acquisitions: list[str], entry: str
) -> None:
    """The observation's listing finds the newest generation and is the run's
    catalog; the claim starts from the observed generation without listing again
    (ITL-1899)."""
    from orcapod.databases import spiraldb_connector

    listings: list[str] = []
    real = spiraldb_connector._list_dataset  # pyright: ignore[reportPrivateUsage]

    def counted(client: Any, project: str, dataset: str) -> dict[str, str]:
        listings.append(dataset)
        return real(client, project, dataset)

    monkeypatch.setattr(spiraldb_connector, "_list_dataset", counted)
    for table in (_rows(), _rows(4)):
        listings.clear()
        acquisitions.clear()
        _ = _run(_job(_database(), table=table), entry)
        assert acquisitions == ["d"]
        assert listings == ["d"]


# ------------------------------------------------------ review of e82c9f276 (#701)


def _failing_lease_listing(
    monkeypatch: pytest.MonkeyPatch, times: int | None = None
) -> list[None]:
    """The writer lease's listing of the dataset fails (the first ``times`` calls, or
    every call); opens by name still work."""
    from orcapod.databases import spiraldb_connector

    failed: list[None] = []
    real = spiraldb_connector._list_dataset_for_lease  # pyright: ignore[reportPrivateUsage]

    def failing(*args: Any, **kwargs: Any) -> dict[str, str]:
        if times is not None and len(failed) >= times:
            return real(*args, **kwargs)
        failed.append(None)
        raise TimeoutError("the listing timed out")

    monkeypatch.setattr(spiraldb_connector, "_list_dataset_for_lease", failing)
    return failed


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "async orchestrator", "run_async"])
def test_a_failed_listing_leaves_the_observation_to_the_name_search(
    monkeypatch: pytest.MonkeyPatch, entry: str
) -> None:
    """Finding M1: a listing that fails does not block the run: the observation finds
    the newest generation by name, and the run stores as it would."""
    _ = _run(_job(_database()), entry)
    failed = _failing_lease_listing(monkeypatch)
    _ = _run(_job(_database(), table=_rows(4)), entry)
    assert failed
    assert calls[-1] == (4, 8)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("entry", ["sync", "async orchestrator", "run_async"])
def test_a_failed_listing_still_refuses_a_writer_inside_the_window(
    monkeypatch: pytest.MonkeyPatch, entry: str
) -> None:
    """Finding M1: with the listing failing, a writer that takes the lease after the
    observation still has the run refused at its first write, with nothing written;
    one held all along still gives the busy refusal."""
    _ = _run(_job(_database()), entry)
    before = _versions()
    # The run's observation lists and fails; the other writer's own listing works.
    failed = _failing_lease_listing(monkeypatch, times=1)
    done = _another_writer_inside_the_window(monkeypatch)
    with pytest.raises(spiraldb_lease.LeaseChangedError):
        _ = _run(_job(_database(), table=_rows(4)), entry)
    assert failed and done and _versions() == before
    _, release = take_lease(SpiralDBConnector("p", "d", writable=True), "writer A")
    try:
        with pytest.raises(spiraldb_lease.LeaseBusyError, match="writer A"):
            _ = _run(_job(_database(), table=_rows(4)), entry)
    finally:
        release()
    assert _versions() == before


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
    with database_writes([database], owner="seed"):
        paths = _two_tables(database)
    kept_sizes: list[int] = []
    real_keep = spiraldb_tables.SpiralDBTables._keep_read  # pyright: ignore[reportPrivateUsage]

    def keep(self: Any, name: str, table_id: str, stored: pa.Table) -> None:
        kept_sizes.append(stored.nbytes)
        real_keep(self, name, table_id, stored)

    monkeypatch.setattr(spiraldb_tables.SpiralDBTables, "_keep_read", keep)
    with database_writes([database], owner="test"):
        first = [database.get_all_records(p) for p in paths]
    one = max(kept_sizes)
    for budget, expected in ((10 * one, 2), (one, 3), (0, 4)):
        monkeypatch.setattr(spiraldb_tables, "KEPT_ROWS_BUDGET_BYTES", budget)
        kept_sizes.clear()  # one entry per read from the service
        reader = _database()
        with database_writes([reader], owner="test"):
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


@pytest.mark.usefixtures("root")
@pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning")
@pytest.mark.parametrize("entry", ["sync", "async orchestrator", "run_async"])
def test_a_context_function_claims_its_nested_result_store_before_it_is_called(
    entry: str,
) -> None:
    """Finding M4: the function's own result store (``result_database=``), on a
    dataset another writer holds, is claimed before the function is called: the run
    is refused with the function not called and nothing written there."""
    nested = _database("n")

    @function_pod(output_keys="z", ctx_arg="ctx", result_database=nested.at("own"))
    def act(x: int, ctx: InvocationContext) -> int:
        _deliver(x)
        return x

    job = PipelineJob(name=JOB, database=_database())
    with job:
        act.pod(_source().select_data_columns(["x"]), label="act")
    _, release = take_lease(SpiralDBConnector("p", "n", writable=True), "writer A")
    try:
        with pytest.raises(spiraldb_lease.LeaseBusyError, match="writer A"):
            _ = _run(job, entry)
    finally:
        release()
    assert delivered == []
    assert _versions("n") == {}


@pytest.mark.usefixtures("root")
def test_a_write_long_after_a_claim_verifies_the_lease(
    monkeypatch: pytest.MonkeyPatch, verifications: list[None]
) -> None:
    """Finding m4: a side-effect node's claim before a delivery does not stand in
    for the write that follows 60 seconds or more later: that write verifies the
    lease once; later writes do not."""
    _clock(monkeypatch, 100.0, 100.0, 161.0)
    database = _database()
    with database_writes([database], owner="test"):
        database.spiral_claim_writer_lease()  # the claim before a delivery
        assert len(verifications) == 1  # the acquisition's own
        _write(database, b"a")
        _write(database, b"b")
    assert len(verifications) == 2


@pytest.mark.usefixtures("root")
def test_an_interrupted_cleanup_of_kept_reads_still_releases_the_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Finding m8: an interruption while forgetting a run's kept reads does not skip
    the lease's release."""
    from orcapod.databases import spiraldb_tables

    def interrupted(self: Any) -> None:
        raise KeyboardInterrupt

    database = _database()
    monkeypatch.setattr(spiraldb_tables.WriterLease, "forget_reads", interrupted)
    with pytest.raises(KeyboardInterrupt):
        with database_writes([database], owner="interrupted"):
            database.spiral_claim_writer_lease()
    monkeypatch.undo()
    _, release = take_lease(SpiralDBConnector("p", "d", writable=True), "after")
    release()
