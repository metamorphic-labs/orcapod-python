"""Bound the I/O of attachment tracking by the same public runs on origin/main."""

from __future__ import annotations

import json
import re
import sqlite3
import uuid
from collections import Counter
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast
from unittest.mock import Mock, patch

import psycopg
import pyarrow as pa
import pytest
from psycopg import sql

from orcapod import PipelineJob, function_pod
from orcapod.core.operators import SelectDataColumns
from orcapod.databases import (
    ConnectorArrowDatabase,
    ExtensionAwareDatabase,
    InMemoryArrowDatabase,
    PostgreSQLConnector,
    SQLiteConnector,
)
from orcapod.errors import OrcapodDatabaseWriteError
from orcapod.invocation import InvocationContext
from orcapod.pipeline import AsyncPipelineOrchestrator
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.protocols.db_connector_protocol import DBConnectorProtocol
from orcapod.semantic_types.universal_converter import UniversalTypeConverter
from orcapod.side_effects import SideEffectPod, SideEffectPodConfig
from orcapod.sources import DictSource
from orcapod.types import CacheMode
from tests.test_databases.test_postgresql_connector_integration import _base_dsn

from .test_mixed_function_commits import ProtocolDatabase

JOB_RUNNERS = ("sync", "async", "run_async")


async def _run(job: PipelineJob, runner: str, *, load_only: bool = False) -> None:
    """Use each public job runner against the same scenario."""
    if runner == "run_async":
        _ = await job.run_async(load_only=load_only)
    else:
        orchestrator = AsyncPipelineOrchestrator() if runner == "async" else None
        _ = job.run(orchestrator=orchestrator, load_only=load_only)


BASELINE = Path(__file__).with_name("fixtures") / "attachment_store_io.json"
SCENARIOS = (
    "delivery",
    "failed_flush",
    "failed_flush_then_fresh_receipt",
    "replay",
    "pending_replay",
    "rebind",
    "load_only",
    "forwarding_store",
    "forwarding_load_only",
    "wrappers",
    "forwarding_attachment",
    "duplicate_operator",
    "function",
)
# These entries allow the statements and returned metadata rows that main uses
# for an explicit flush of the same additional attachment after the run.
ATTACHMENT_FLUSHES = {
    "delivery": "Publish the newly delivered receipt before returning.",
    "failed_flush_then_fresh_receipt": "Publish the failed receipt and the fresh receipt.",
    "pending_replay": "Publish the buffered completion receipts without delivering them again.",
    "rebind": "Publish the old attachment's pending log and the new attachment's log.",
    "wrappers": "Publish the receipt queued through the library's extension wrapper.",
    "function": "Flush the other buffered writes in the function's attachment.",
}

Counts = dict[str, dict[str, int]]


class StoreIO:
    """Count explicit SQL executions and data returned by each read."""

    def __init__(self) -> None:
        self.statements: Counter[str] = Counter()
        self.rows: Counter[str] = Counter()

    def reset(self) -> None:
        """Start measuring a new phase."""
        self.statements.clear()
        self.rows.clear()

    def snapshot(self) -> Counts:
        """Freeze the statement counts and counts of rows fetched from the driver."""
        return {"statements": dict(self.statements), "rows": dict(self.rows)}

    def statement(self, query: str | sql.Composable, count: int = 1) -> str:
        """Normalize formatting and the disposable PostgreSQL schema name."""
        query = query.as_string() if isinstance(query, sql.Composable) else query
        key = re.sub(r'"io_[0-9a-f]+"', '"schema"', " ".join(query.split()))
        self.statements[key] += count
        return key


class CountingCursor:
    """Forward each store statement and charge fetched rows to that statement."""

    def __init__(self, cursor: Any, log: StoreIO) -> None:
        self.cursor = cursor
        self.log = log
        self.query = ""

    def __getattr__(self, name: str) -> Any:
        return getattr(self.cursor, name)

    def __enter__(self) -> CountingCursor:
        _ = self.cursor.__enter__()
        return self

    def __exit__(self, *exc: Any) -> None:
        self.cursor.__exit__(*exc)

    def __iter__(self) -> Iterator[Any]:
        for row in self.cursor:
            self.log.rows[self.query] += 1
            yield row

    def execute(
        self, query: str | sql.Composable, *args: Any, **kwargs: Any
    ) -> CountingCursor:
        """Capture attempts even when the driver rejects the statement."""
        self.query = self.log.statement(query)
        self.cursor.execute(query, *args, **kwargs)
        return self

    def executemany(
        self, query: str | sql.Composable, params: Iterable[Any], **kwargs: Any
    ) -> CountingCursor:
        """Count the number of parameter sets executed for a batched upsert."""
        values = list(params)
        self.query = self.log.statement(query, len(values))
        self.cursor.executemany(query, values, **kwargs)
        return self

    def fetchone(self) -> Any:
        """Count a successful single-row fetch."""
        row = self.cursor.fetchone()
        self.log.rows[self.query] += int(row is not None)
        return row

    def fetchall(self) -> list[Any]:
        """Count rows fetched in full."""
        rows = cast("list[Any]", self.cursor.fetchall())
        self.log.rows[self.query] += len(rows)
        return rows

    def fetchmany(self, *args: Any) -> list[Any]:
        """Count rows fetched in a batch."""
        rows = cast("list[Any]", self.cursor.fetchmany(*args))
        self.log.rows[self.query] += len(rows)
        return rows


class CountingConnection:
    """Instrument both direct executions and regular or server-side cursors."""

    def __init__(self, connection: Any, log: StoreIO) -> None:
        self.connection = connection
        self.log = log

    def __getattr__(self, name: str) -> Any:
        return getattr(self.connection, name)

    def __enter__(self) -> CountingConnection:
        _ = self.connection.__enter__()
        return self

    def __exit__(self, *exc: Any) -> None:
        self.connection.__exit__(*exc)

    @property
    def row_factory(self) -> Any:
        """Forward the SQLite connector's row factory."""
        return self.connection.row_factory

    @row_factory.setter
    def row_factory(self, value: Any) -> None:
        self.connection.row_factory = value

    def cursor(self, *args: Any, **kwargs: Any) -> CountingCursor:
        """Count SQL and reads from the connection's cursor."""
        return CountingCursor(self.connection.cursor(*args, **kwargs), self.log)

    def execute(self, query: str, *args: Any, **kwargs: Any) -> CountingCursor:
        """Count connection-level SQLite statements."""
        return self.cursor().execute(query, *args, **kwargs)

    def executemany(self, query: str, params: Iterable[Any]) -> CountingCursor:
        """Count connection-level SQLite upserts."""
        return self.cursor().executemany(query, params)

    def commit(self) -> None:
        """Count explicitly requested transaction commits."""
        if isinstance(self.connection, sqlite3.Connection):
            _ = self.log.statement("COMMIT")
        self.connection.commit()

    def rollback(self) -> None:
        """Count explicitly requested transaction rollbacks."""
        if isinstance(self.connection, sqlite3.Connection):
            _ = self.log.statement("ROLLBACK")
        self.connection.rollback()


@contextmanager
def _measured_store(
    backend: str,
    log: StoreIO,
    monkeypatch: pytest.MonkeyPatch,
    *,
    generic: bool = False,
) -> Iterator[ArrowDatabaseProtocol]:
    """Use real SQL drivers and count public in-memory lookups."""
    for method in (
        "get_all_records",
        "get_record_by_id",
        "get_records_by_ids",
        "get_records_with_column_value",
        "get_table_schema",
        "table_exists",
    ):
        original = getattr(InMemoryArrowDatabase, method)

        def observe(
            store: InMemoryArrowDatabase,
            *args: Any,
            method: str = method,
            original: Any = original,
            **kwargs: Any,
        ) -> Any:
            log.statements[method] += 1
            result = original(store, *args, **kwargs)
            if isinstance(result, pa.Table):
                log.rows[method] += result.num_rows
            return result

        monkeypatch.setattr(InMemoryArrowDatabase, method, observe)
    if backend == "memory":
        yield InMemoryArrowDatabase()
    elif backend == "sqlite":
        connect = sqlite3.connect

        def sqlite_connect(*args: Any, **kwargs: Any) -> CountingConnection:
            return CountingConnection(connect(*args, **kwargs), log)

        monkeypatch.setattr(sqlite3, "connect", sqlite_connect)
        with SQLiteConnector() as connector:
            yield ConnectorArrowDatabase(
                Mock(spec=DBConnectorProtocol, wraps=connector)
                if generic
                else connector
            )
    else:
        schema = f"io_{uuid.uuid4().hex[:12]}"
        dsn = _base_dsn()
        connect = psycopg.connect

        class CountingPGConnection(psycopg.Connection[Any]):
            """Include transaction control and commands for server-side cursors."""

            def _exec_command(self, command: Any, *args: Any, **kwargs: Any) -> Any:
                if isinstance(command, bytes):
                    command = command.decode("ascii")
                _ = log.statement(command)
                return super()._exec_command(command, *args, **kwargs)

        def postgres_connect(*args: Any, **kwargs: Any) -> CountingConnection:
            return CountingConnection(
                CountingPGConnection.connect(*args, **kwargs), log
            )

        with connect(dsn, autocommit=True) as admin:
            identifier = sql.Identifier(schema)
            _ = admin.execute(sql.SQL("CREATE SCHEMA {}").format(identifier))
            try:
                with monkeypatch.context() as scoped:
                    scoped.setattr(psycopg, "connect", postgres_connect)
                    with PostgreSQLConnector(
                        f"{dsn} options=-csearch_path={schema}"
                    ) as connector:
                        yield ConnectorArrowDatabase(
                            Mock(spec=DBConnectorProtocol, wraps=connector)
                            if generic
                            else connector
                        )
            finally:
                _ = admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(identifier))


def _source(*values: int, reverse: bool = False) -> DictSource:
    """Return schema-compatible input with stable identities across rebinding."""
    tags = ["group", "tag"]
    rows = [{"group": 0, "tag": i, "value": i + 1, "other": i + 2} for i in values]
    if reverse:
        tags.reverse()
        rows = [dict(reversed(tuple(row.items()))) for row in rows]
    return DictSource(
        data=rows,
        tag_columns=tags,
        tag_only_columns=True,
        source_id="input",
    )


def _deliver(ctx: InvocationContext, value: int, other: int) -> None:
    """Complete delivery without introducing another store."""


@function_pod(output_keys="total")
def _total(value: int, other: int) -> int:
    """Exercise both function storage tables."""
    return value + other


async def _capture_scenario(
    backend: str,
    runner: str,
    scenario: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    record_main: bool = False,
) -> tuple[Counts, Counts]:
    """Capture the job and, on main, the equivalent explicit attachment flush."""
    log = StoreIO()
    second: ConnectorArrowDatabase | None = None
    with _measured_store(backend, log, monkeypatch) as root:
        owned = root.at("owned")
        attached = root.at("attached")
        other = root.at("other")
        # Use distinct queues for independent attachments. The SQL stores share
        # the physical connector and its statement log.
        if isinstance(root, ConnectorArrowDatabase):
            connector = root._connector  # pyright: ignore[reportPrivateUsage]  # share the measured SQL connection
            attached = ConnectorArrowDatabase(connector).at("attached")
            other = ConnectorArrowDatabase(connector).at("other")
        else:
            attached = InMemoryArrowDatabase().at("attached")
            other = InMemoryArrowDatabase().at("other")

        forwarding = scenario in ("forwarding_store", "forwarding_load_only")
        load_only = scenario.endswith("load_only")
        operator = scenario == "duplicate_operator" or (
            scenario == "rebind" and backend == "memory"
        )
        # SQLite rejects the timezone-aware receipt and operator log schemas.
        # Both SQL backends reject function tables. Keep the node attachments
        # in memory on those paths and still measure the real SQL job store.
        use_memory_attachment = backend == "sqlite" or scenario in (
            "duplicate_operator",
            "function",
        )
        if use_memory_attachment and backend != "memory":
            attached = InMemoryArrowDatabase().at("attached")
            other = InMemoryArrowDatabase().at("other")
        tracked = scenario in ("replay", "pending_replay")
        job = PipelineJob(
            name="io_job",
            database=ProtocolDatabase(owned)
            if forwarding or use_memory_attachment
            else owned,
        )
        source = (
            _source(*range(8))
            if scenario
            in ("delivery", "failed_flush", "failed_flush_then_fresh_receipt")
            else _source(0, 1)
        )
        with job:
            if operator:
                _ = SelectDataColumns(["value", "other"])(source, label="sink")
            elif scenario == "function":
                _ = _total.pod(source, label="sink")
            else:
                _ = SideEffectPod(
                    _deliver, config=SideEffectPodConfig(track_completion=tracked)
                )(source, label="sink")
        sink = job.nodes["sink"]
        if scenario == "function":
            sink.attach_databases(pipeline_database=attached, result_database=attached)
            attached.add_record(("extra",), b"extra", pa.table({"value": [10]}))
        elif (forwarding or load_only) and backend != "sqlite":
            # A sibling view behind the forwarding job database shares its queue.
            sink.attach_databases(pipeline_database=root.at("sibling"))
        elif operator:
            sink.attach_databases(pipeline_database=attached, cache_mode=CacheMode.LOG)
        elif scenario == "forwarding_attachment":
            sink.attach_databases(pipeline_database=ProtocolDatabase(attached))
        else:
            store = (
                ExtensionAwareDatabase(attached, UniversalTypeConverter())
                if scenario == "wrappers"
                else attached
            )
            sink.attach_databases(pipeline_database=store)

        def bind_input(*values: int) -> None:
            job.bind(sources={next(iter(job.sources)): _source(*values, reverse=True)})

        if scenario in (
            "delivery",
            "failed_flush",
            "failed_flush_then_fresh_receipt",
            "duplicate_operator",
        ):
            await _run(job, runner)
            attached.flush()
            sink.clear_cache()
        if scenario in ("delivery", "failed_flush"):
            bind_input(8)

        async def run_with_failed_flush() -> None:
            def fail() -> None:
                raise OSError("temporary first attachment flush failure")

            with patch.object(attached, "flush", side_effect=fail):
                try:
                    await _run(job, runner)
                except OrcapodDatabaseWriteError as error:
                    assert isinstance(error.__cause__, OSError)
                else:
                    assert record_main, "the attachment should have reached its flush"

        if scenario in (
            "failed_flush_then_fresh_receipt",
            "replay",
            "pending_replay",
            "rebind",
        ):
            if scenario == "failed_flush_then_fresh_receipt":
                bind_input(8)

            await run_with_failed_flush()
            sink.clear_cache()
        if scenario == "failed_flush_then_fresh_receipt":
            bind_input(9)
        elif scenario == "rebind":
            sink.attach_databases(
                pipeline_database=other,
                **({"cache_mode": CacheMode.LOG} if operator else {}),
            )
        elif scenario == "replay":
            # A second handle has made the receipts durable. Replay leaves this
            # handle's unrelated row queued with the same reads as main.
            if isinstance(attached, ConnectorArrowDatabase):
                second = ConnectorArrowDatabase(attached._connector).at("attached")  # pyright: ignore[reportPrivateUsage]  # preserve the same physical store
                (path,) = attached.list_table_paths()
                rows = attached.get_all_records(path, "__record_id")
                assert rows is not None
                second.add_records(
                    path, rows, record_id_column="__record_id", flush=True
                )
            else:
                attached.flush()
            attached.add_record(("extra",), b"extra", pa.table({"value": [10]}))

        if use_memory_attachment and backend != "memory":
            owned.add_record(("queued",), b"queued", pa.table({"value": [10]}))
        log.reset()
        if scenario == "failed_flush":
            await run_with_failed_flush()
        else:
            await _run(job, runner, load_only=load_only)
        actual = log.snapshot()
        if second is not None:
            assert not second.table_exists(("extra",))
        log.reset()
        if record_main and scenario in ATTACHMENT_FLUSHES:
            attached.flush()
            if scenario == "rebind":
                other.flush()
        return actual, log.snapshot()


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", SCENARIOS)
@pytest.mark.parametrize("runner", JOB_RUNNERS)
@pytest.mark.parametrize(
    "backend",
    ("memory", "sqlite", pytest.param("postgres", marks=pytest.mark.postgres)),
)
async def test_attachment_runs_stay_within_main_store_io(
    backend: str, runner: str, scenario: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Permit only main's operations and its explicit attachment flush I/O."""
    actual, _ = await _capture_scenario(backend, runner, scenario, monkeypatch)
    baseline = json.loads(BASELINE.read_text())
    expected, flush = baseline["cases"][backend][scenario]
    for kind in ("statements", "rows"):
        budget = Counter(expected[kind])
        if scenario in ATTACHMENT_FLUSHES:
            budget.update(flush[kind])
        assert not (extra := Counter(actual[kind]) - budget), (kind, dict(extra))


@pytest.mark.parametrize(
    ("backend", "generic"),
    (
        ("memory", False),
        ("sqlite", False),
        ("sqlite", True),
        pytest.param("postgres", False, marks=pytest.mark.postgres),
        pytest.param("postgres", True, marks=pytest.mark.postgres),
    ),
)
def test_strict_append_io_is_bounded_by_incoming_ids(
    backend: str, generic: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Read no data rows for new keys, then fetch only the existing duplicates."""
    path = ("records",)
    ids = [i.to_bytes(4, "big") for i in range(40)]
    log = StoreIO()
    with _measured_store(backend, log, monkeypatch, generic=generic) as store:
        table_name = (
            store._path_to_table_name(path)  # pyright: ignore[reportPrivateUsage]  # match the physical SQL relation
            if isinstance(store, ConnectorArrowDatabase)
            else path[0]
        )
        log.reset()
        for record_id in ids:
            store.add_record(path, record_id, pa.table({"payload": [1]}), flush=True)
        distinct = log.snapshot()

        duplicate_ids = [ids[0], ids[-1]]
        fresh = b"new"
        log.reset()
        with pytest.raises(ValueError, match="already exist.*stored") as exc:
            store.add_records(
                path,
                pa.table({"id": [*duplicate_ids, fresh], "payload": [2, 3, 4]}),
                flush=True,
            )
        duplicates = log.snapshot()
        for record_id in duplicate_ids:
            assert repr(record_id) in str(exc.value)
        assert repr(fresh) not in str(exc.value)
        stored = store.get_all_records(path)
        assert stored is not None and stored["payload"].to_pylist() == [1] * len(ids)

    if backend == "memory":
        assert distinct == duplicates == {"statements": {}, "rows": {}}
        return

    relation = f'"{table_name}"'
    if not generic:
        relation = ('"main".' if backend == "sqlite" else '"schema".') + relation
    lookup = f'SELECT "__record_id" FROM {relation} WHERE "__record_id"'
    if backend == "sqlite":
        one_key, three_keys = f"{lookup} IN (?)", f"{lookup} IN (?, ?, ?)"
    else:
        one_key = three_keys = f"{lookup} = ANY(%s::bytea[])"

    for phase, query, calls, rows in (
        (distinct, one_key, len(ids) - 1, 0),
        (duplicates, three_keys, 1, len(duplicate_ids)),
    ):
        data_reads = {
            statement: count
            for statement, count in phase["statements"].items()
            if statement.startswith("SELECT ") and f"FROM {relation}" in statement
        }
        assert data_reads == {query: calls}
        assert phase["rows"].get(query, 0) == rows
