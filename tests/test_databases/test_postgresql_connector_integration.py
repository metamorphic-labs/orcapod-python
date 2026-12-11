# tests/test_databases/test_postgresql_connector_integration.py
"""Integration tests for PostgreSQLConnector — requires a live PostgreSQL instance.

Run with: pytest -m postgres tests/test_databases/test_postgresql_connector_integration.py

Connects to a running PostgreSQL instance via standard PG* environment variables:

    PGHOST      (default: localhost)
    PGPORT      (default: 5432)
    PGDATABASE  (default: testdb)
    PGUSER      (default: postgres)
    PGPASSWORD  (default: postgres)

In CI, a PostgreSQL service container is started by the GitHub Actions workflow
and these variables are set automatically. Locally, point them at any running
PostgreSQL instance (e.g. `docker run -e POSTGRES_PASSWORD=postgres -p 5432:5432 postgres:16`).

Each test gets an isolated schema (created fresh, dropped after), so tests can
share a single database without interfering with each other.
"""

from __future__ import annotations

import datetime
import os
import uuid
from collections.abc import Iterator
from contextlib import ExitStack
from typing import Any, cast
from unittest.mock import DEFAULT, patch

import psycopg
import pyarrow as pa
import pytest
from psycopg import sql

from orcapod import PipelineJob, PipelineRepository
from orcapod.databases import (
    ConnectorArrowDatabase,
    InMemoryArrowDatabase,
    PostgreSQLConnector,
)
from orcapod.databases._sql_store import STORE_PATH_CATALOG
from orcapod.errors import OrcapodDatabaseError, OrcapodDatabaseWriteError
from orcapod.invocation import InvocationContext
from orcapod.side_effects import SideEffectPod, SideEffectPodConfig
from orcapod.sources import DictSource
from orcapod.types import ColumnInfo
from tests.test_databases.test_sqlite_connector_integration import (
    _check_catalog_operation,
    _check_pending_collision,
    _check_sql_listing_normalizes_subclass_prefix,
    _check_sql_path_rejects_hidden_separator,
)
from tests.test_core.test_result_cache import (
    TIE_ORDERS,
    check_result_lookup_timestamp_tie,
)
from tests.test_pipeline.test_job_attached_database_commit import JOB_RUNNERS, _run
from tests.test_pipeline.test_pipeline_repository import (
    _check_overlapping_publications,
    _run_job,
    _totals,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _base_dsn() -> str:
    """Build a DSN from standard PG* environment variables."""
    host = os.environ.get("PGHOST", "localhost")
    port = os.environ.get("PGPORT", "5432")
    dbname = os.environ.get("PGDATABASE", "testdb")
    user = os.environ.get("PGUSER", "postgres")
    password = os.environ.get("PGPASSWORD", "postgres")
    return f"host={host} port={port} dbname={dbname} user={user} password={password}"


@pytest.fixture
def connector() -> Iterator[PostgreSQLConnector]:
    """Function-scoped connector with per-test schema isolation.

    Creates a fresh schema for each test and drops it on teardown, so every
    test starts with an empty namespace without needing a dedicated database.
    """
    base_dsn = _base_dsn()
    schema = f"test_{uuid.uuid4().hex[:12]}"
    dsn = f"{base_dsn} options=-csearch_path={schema}"

    with psycopg.connect(base_dsn, autocommit=True) as admin:
        admin.execute(f"CREATE SCHEMA {schema}")

    c = PostgreSQLConnector(dsn)
    yield c
    c.close()

    with psycopg.connect(base_dsn, autocommit=True) as admin:
        admin.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


def _make_columns() -> list[ColumnInfo]:
    return [
        ColumnInfo("__record_id", pa.large_string(), nullable=False),
        ColumnInfo("value", pa.float64(), nullable=True),
    ]


def _make_table(ids: list[str], values: list[float | None]) -> pa.Table:
    return pa.table(
        {
            "__record_id": pa.array(ids, type=pa.large_string()),
            "value": pa.array(values, type=pa.float64()),
        }
    )


# ---------------------------------------------------------------------------
# Lifecycle
# ---------------------------------------------------------------------------


@pytest.mark.postgres
@pytest.mark.parametrize("skip_duplicates", [False, True])
def test_connector_database_rejects_stored_ids_and_skips_lost_commit_races(
    connector: PostgreSQLConnector, skip_duplicates: bool
) -> None:
    """PostgreSQL preserves the winning row even when the other writer flushes last."""
    path = ("write_conflict",)
    first = ConnectorArrowDatabase(connector)
    with PostgreSQLConnector(connector._dsn) as second_connector:
        second = ConnectorArrowDatabase(second_connector)
        first.add_record(
            path, b"x", pa.table({"value": [1]}), skip_duplicates=skip_duplicates
        )
        second.add_record(path, b"x", pa.table({"value": [2]}), flush=True)
        first.flush()
        with pytest.raises(ValueError, match="already exist.*stored"):
            first.add_record(path, b"x", pa.table({"value": [3]}))
        rows = second.get_all_records(path)
        assert rows is not None and rows.to_pylist() == [{"value": 2}]


@pytest.mark.postgres
@pytest.mark.parametrize("order", TIE_ORDERS)
def test_postgresql_result_lookup_timestamp_tie(
    connector: PostgreSQLConnector,
    order: tuple[int, ...],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    check_result_lookup_timestamp_tie(
        ConnectorArrowDatabase(connector), order, monkeypatch
    )


@pytest.mark.postgres
class TestLifecycle:
    def test_open_and_close(self, connector: PostgreSQLConnector) -> None:
        connector._require_open()  # must not raise
        connector.close()
        with pytest.raises(RuntimeError, match="closed"):
            connector._require_open()

    def test_close_is_idempotent(self, connector: PostgreSQLConnector) -> None:
        connector.close()
        connector.close()  # must not raise

    def test_context_manager(self) -> None:
        dsn = _base_dsn()
        with PostgreSQLConnector(dsn) as c:
            c._require_open()
        with pytest.raises(RuntimeError, match="closed"):
            c._require_open()


# ---------------------------------------------------------------------------
# Schema introspection
# ---------------------------------------------------------------------------


@pytest.mark.postgres
class TestGetTableNames:
    def test_empty_database(self, connector: PostgreSQLConnector) -> None:
        assert connector.get_table_names() == []

    def test_returns_table_names(self, connector: PostgreSQLConnector) -> None:
        with connector._conn.cursor() as cur:
            cur.execute('CREATE TABLE "foo" (id INTEGER PRIMARY KEY)')
            cur.execute('CREATE TABLE "bar" (id INTEGER PRIMARY KEY)')
        connector._conn.commit()
        assert connector.get_table_names() == ["bar", "foo"]

    def test_excludes_views(self, connector: PostgreSQLConnector) -> None:
        with connector._conn.cursor() as cur:
            cur.execute('CREATE TABLE "base_tbl" (id INTEGER PRIMARY KEY)')
            cur.execute('CREATE VIEW "v_base" AS SELECT * FROM "base_tbl"')
        connector._conn.commit()
        assert "v_base" not in connector.get_table_names()
        assert "base_tbl" in connector.get_table_names()


@pytest.mark.postgres
class TestGetPkColumns:
    def test_single_pk(self, connector: PostgreSQLConnector) -> None:
        with connector._conn.cursor() as cur:
            cur.execute('CREATE TABLE "t" (id TEXT PRIMARY KEY, val REAL)')
        connector._conn.commit()
        assert connector.get_pk_columns("t") == ["id"]

    def test_composite_pk_order_preserved(self, connector: PostgreSQLConnector) -> None:
        with connector._conn.cursor() as cur:
            cur.execute(
                'CREATE TABLE "t" (a TEXT, b INTEGER, c REAL, PRIMARY KEY (a, b))'
            )
        connector._conn.commit()
        assert connector.get_pk_columns("t") == ["a", "b"]

    def test_no_pk_returns_empty(self, connector: PostgreSQLConnector) -> None:
        with connector._conn.cursor() as cur:
            cur.execute('CREATE TABLE "t" (val TEXT)')
        connector._conn.commit()
        assert connector.get_pk_columns("t") == []

    def test_nonexistent_table_returns_empty(
        self, connector: PostgreSQLConnector
    ) -> None:
        assert connector.get_pk_columns("no_such_table") == []

    def test_raises_on_invalid_table_name(self, connector: PostgreSQLConnector) -> None:
        with pytest.raises(ValueError, match="double-quote"):
            connector.get_pk_columns('table"name')


@pytest.mark.postgres
class TestGetColumnInfo:
    def test_all_pg_types(self, connector: PostgreSQLConnector) -> None:
        with connector._conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE "t" (
                    a BOOLEAN,
                    b SMALLINT,
                    c INTEGER,
                    d BIGINT,
                    e REAL,
                    f DOUBLE PRECISION,
                    g TEXT,
                    h BYTEA,
                    i UUID,
                    j JSONB,
                    k DATE,
                    l TIMESTAMP,
                    m TIMESTAMPTZ
                )
            """)
        connector._conn.commit()
        infos = {ci.name: ci for ci in connector.get_column_info("t")}
        assert infos["a"].arrow_type == pa.bool_()
        assert infos["b"].arrow_type == pa.int32()
        assert infos["c"].arrow_type == pa.int32()
        assert infos["d"].arrow_type == pa.int64()
        assert infos["e"].arrow_type == pa.float32()
        assert infos["f"].arrow_type == pa.float64()
        assert infos["g"].arrow_type == pa.large_string()
        assert infos["h"].arrow_type == pa.large_binary()
        assert infos["i"].arrow_type == pa.binary(16)
        assert infos["j"].arrow_type == pa.large_string()
        assert infos["k"].arrow_type == pa.date32()
        assert infos["l"].arrow_type == pa.timestamp("us")
        assert infos["m"].arrow_type == pa.timestamp("us", tz="UTC")

    def test_nullable_flag(self, connector: PostgreSQLConnector) -> None:
        with connector._conn.cursor() as cur:
            cur.execute('CREATE TABLE "t" (a TEXT NOT NULL, b TEXT)')
        connector._conn.commit()
        infos = {ci.name: ci for ci in connector.get_column_info("t")}
        assert infos["a"].nullable is False
        assert infos["b"].nullable is True

    def test_nonexistent_table_returns_empty(
        self, connector: PostgreSQLConnector
    ) -> None:
        assert connector.get_column_info("no_such_table") == []

    def test_accepts_a_decoded_quoted_table_name(
        self, connector: PostgreSQLConnector
    ) -> None:
        _, _, _, schema = connector.current_location()
        table = sql.Identifier(schema, 'order"items')
        conn = connector._require_open()
        _ = conn.execute(
            sql.SQL("CREATE TABLE {} (value BIGINT NOT NULL)").format(table)
        )
        _ = conn.execute(sql.SQL("INSERT INTO {} VALUES (7)").format(table))
        conn.commit()

        query = sql.SQL("SELECT value FROM {}").format(table).as_string(conn)
        batches = list(connector.iter_batches(query))

        assert len(batches) == 1
        assert batches[0].schema == pa.schema([pa.field("value", pa.int64(), False)])
        assert batches[0].column(0).to_pylist() == [7]

    def test_array_column(self, connector: PostgreSQLConnector) -> None:
        with connector._conn.cursor() as cur:
            cur.execute('CREATE TABLE "t" (ids INTEGER[])')
        connector._conn.commit()
        infos = {ci.name: ci for ci in connector.get_column_info("t")}
        assert infos["ids"].arrow_type == pa.large_list(pa.int32())


# ---------------------------------------------------------------------------
# Write path
# ---------------------------------------------------------------------------


@pytest.mark.postgres
class TestCreateTableIfNotExists:
    def test_creates_table(self, connector: PostgreSQLConnector) -> None:
        connector.create_table_if_not_exists("tbl", _make_columns(), "__record_id")
        assert "tbl" in connector.get_table_names()

    def test_idempotent(self, connector: PostgreSQLConnector) -> None:
        cols = _make_columns()
        connector.create_table_if_not_exists("tbl", cols, "__record_id")
        connector.create_table_if_not_exists(
            "tbl", cols, "__record_id"
        )  # must not raise

    def test_pk_column_set(self, connector: PostgreSQLConnector) -> None:
        connector.create_table_if_not_exists("tbl", _make_columns(), "__record_id")
        assert connector.get_pk_columns("tbl") == ["__record_id"]

    def test_not_null_respected(self, connector: PostgreSQLConnector) -> None:
        connector.create_table_if_not_exists("tbl", _make_columns(), "__record_id")
        infos = {ci.name: ci for ci in connector.get_column_info("tbl")}
        assert infos["__record_id"].nullable is False
        assert infos["value"].nullable is True

    def test_raises_when_pk_column_not_in_columns(
        self, connector: PostgreSQLConnector
    ) -> None:
        with pytest.raises(ValueError, match="not found in columns"):
            connector.create_table_if_not_exists("tbl", _make_columns(), "missing_pk")

    def test_raises_on_invalid_table_name(self, connector: PostgreSQLConnector) -> None:
        with pytest.raises(ValueError, match="double-quote"):
            connector.create_table_if_not_exists(
                'bad"name', _make_columns(), "__record_id"
            )


@pytest.mark.postgres
class TestUpsertRecords:
    def setup_table(self, connector: PostgreSQLConnector) -> None:
        connector.create_table_if_not_exists("tbl", _make_columns(), "__record_id")

    def test_insert_new_records(self, connector: PostgreSQLConnector) -> None:
        self.setup_table(connector)
        connector.upsert_records(
            "tbl", _make_table(["a", "b"], [1.0, 2.0]), "__record_id"
        )
        batches = list(connector.iter_batches('SELECT * FROM "tbl"'))
        assert sum(b.num_rows for b in batches) == 2

    def test_replace_existing(self, connector: PostgreSQLConnector) -> None:
        self.setup_table(connector)
        connector.upsert_records("tbl", _make_table(["a"], [1.0]), "__record_id")
        connector.upsert_records(
            "tbl", _make_table(["a"], [99.0]), "__record_id", skip_existing=False
        )
        batches = list(
            connector.iter_batches('SELECT * FROM "tbl" WHERE "__record_id" = \'a\'')
        )
        table = pa.Table.from_batches(batches)
        assert table.column("value")[0].as_py() == 99.0

    def test_skip_existing_keeps_original(self, connector: PostgreSQLConnector) -> None:
        self.setup_table(connector)
        connector.upsert_records("tbl", _make_table(["a"], [1.0]), "__record_id")
        connector.upsert_records(
            "tbl", _make_table(["a"], [99.0]), "__record_id", skip_existing=True
        )
        batches = list(
            connector.iter_batches('SELECT * FROM "tbl" WHERE "__record_id" = \'a\'')
        )
        table = pa.Table.from_batches(batches)
        assert table.column("value")[0].as_py() == 1.0

    def test_raises_on_invalid_table_name(self, connector: PostgreSQLConnector) -> None:
        with pytest.raises(ValueError, match="double-quote"):
            connector.upsert_records(
                'bad"name', _make_table(["a"], [1.0]), "__record_id"
            )


# ---------------------------------------------------------------------------
# iter_batches
# ---------------------------------------------------------------------------


@pytest.mark.postgres
class TestIterBatches:
    def setup_data(self, connector: PostgreSQLConnector) -> None:
        cols = [
            ColumnInfo("id", pa.large_string(), nullable=False),
            ColumnInfo("score", pa.float64(), nullable=True),
            ColumnInfo("count", pa.int64(), nullable=True),
            ColumnInfo("active", pa.bool_(), nullable=True),
        ]
        connector.create_table_if_not_exists("data", cols, "id")
        records = pa.table(
            {
                "id": pa.array(["a", "b", "c"], type=pa.large_string()),
                "score": pa.array([1.5, 2.5, 3.5], type=pa.float64()),
                "count": pa.array([10, 20, 30], type=pa.int64()),
                "active": pa.array([True, False, True], type=pa.bool_()),
            }
        )
        connector.upsert_records("data", records, "id")

    def test_returns_all_rows(self, connector: PostgreSQLConnector) -> None:
        self.setup_data(connector)
        batches = list(connector.iter_batches('SELECT * FROM "data"'))
        assert sum(b.num_rows for b in batches) == 3

    def test_correct_types_roundtrip(self, connector: PostgreSQLConnector) -> None:
        self.setup_data(connector)
        table = pa.Table.from_batches(connector.iter_batches('SELECT * FROM "data"'))
        schema = {f.name: f.type for f in table.schema}
        assert schema["score"] == pa.float64()
        assert schema["count"] == pa.int64()
        assert schema["active"] == pa.bool_()

    def test_batch_size(self, connector: PostgreSQLConnector) -> None:
        self.setup_data(connector)
        batches = list(connector.iter_batches('SELECT * FROM "data"', batch_size=2))
        assert len(batches) == 2
        assert batches[0].num_rows == 2
        assert batches[1].num_rows == 1

    def test_empty_result(self, connector: PostgreSQLConnector) -> None:
        self.setup_data(connector)
        batches = list(connector.iter_batches('SELECT * FROM "data" WHERE 1=0'))
        assert batches == []

    def test_early_termination_closes_cursor(
        self, connector: PostgreSQLConnector
    ) -> None:
        """Abandoning the generator mid-iteration must not leak server-side cursors."""
        self.setup_data(connector)
        gen = connector.iter_batches('SELECT * FROM "data"', batch_size=1)
        next(gen)  # consume one batch
        gen.close()  # abandon — must send CLOSE to PG without raising
        # Subsequent queries must still work
        batches = list(connector.iter_batches('SELECT * FROM "data"'))
        assert sum(b.num_rows for b in batches) == 3


# ---------------------------------------------------------------------------
# Type roundtrip
# ---------------------------------------------------------------------------


@pytest.mark.postgres
class TestTypeRoundtrip:
    """Write each PG type and read it back; verify Arrow types are correct."""

    def test_bool_roundtrip(self, connector: PostgreSQLConnector) -> None:
        with connector._conn.cursor() as cur:
            cur.execute('CREATE TABLE "t" (id TEXT PRIMARY KEY, v BOOLEAN)')
            cur.execute('INSERT INTO "t" VALUES (%s, %s)', ("r1", True))
        connector._conn.commit()
        table = pa.Table.from_batches(connector.iter_batches('SELECT * FROM "t"'))
        assert table.schema.field("v").type == pa.bool_()
        assert table.column("v")[0].as_py() is True

    def test_int_types_roundtrip(self, connector: PostgreSQLConnector) -> None:
        with connector._conn.cursor() as cur:
            cur.execute('CREATE TABLE "t" (i2 SMALLINT, i4 INTEGER, i8 BIGINT)')
            cur.execute('INSERT INTO "t" VALUES (%s, %s, %s)', (1, 2, 3))
        connector._conn.commit()
        table = pa.Table.from_batches(connector.iter_batches('SELECT * FROM "t"'))
        assert table.schema.field("i2").type == pa.int32()
        assert table.schema.field("i4").type == pa.int32()
        assert table.schema.field("i8").type == pa.int64()

    def test_timestamptz_roundtrip(self, connector: PostgreSQLConnector) -> None:
        with connector._conn.cursor() as cur:
            cur.execute('CREATE TABLE "t" (id TEXT PRIMARY KEY, ts TIMESTAMPTZ)')
            cur.execute("INSERT INTO \"t\" VALUES ('r1', '2024-01-15 12:00:00+00')")
        connector._conn.commit()
        table = pa.Table.from_batches(connector.iter_batches('SELECT * FROM "t"'))
        assert table.schema.field("ts").type == pa.timestamp("us", tz="UTC")

    def test_int_array_roundtrip(self, connector: PostgreSQLConnector) -> None:
        with connector._conn.cursor() as cur:
            cur.execute('CREATE TABLE "t" (id TEXT PRIMARY KEY, vals INTEGER[])')
            cur.execute("INSERT INTO \"t\" VALUES ('r1', ARRAY[1,2,3])")
        connector._conn.commit()
        infos = {ci.name: ci for ci in connector.get_column_info("t")}
        assert infos["vals"].arrow_type == pa.large_list(pa.int32())


# ---------------------------------------------------------------------------
# ConnectorArrowDatabase integration
# ---------------------------------------------------------------------------


@pytest.mark.postgres
class TestConnectorArrowDatabaseWithPostgreSQL:
    @pytest.fixture
    def db(self, connector: PostgreSQLConnector) -> ConnectorArrowDatabase:
        return ConnectorArrowDatabase(connector)

    def test_add_and_get_record(self, db: ConnectorArrowDatabase) -> None:
        record = pa.table({"x": pa.array([1, 2, 3], type=pa.int64())})
        db.add_record(("fn", "test"), record_id="r1", record=record, flush=True)
        result = db.get_record_by_id(("fn", "test"), "r1")
        assert result is not None
        assert result.num_rows == 1
        assert result.column("x")[0].as_py() == 3  # last row kept (dedup)

    def test_add_multiple_records(self, db: ConnectorArrowDatabase) -> None:
        r1 = pa.table({"x": pa.array([1], type=pa.int64())})
        r2 = pa.table({"x": pa.array([2], type=pa.int64())})
        db.add_record(("fn", "multi"), record_id="r1", record=r1)
        db.add_record(("fn", "multi"), record_id="r2", record=r2)
        db.flush()
        result = db.get_all_records(("fn", "multi"))
        assert result is not None
        assert result.num_rows == 2

    def test_skip_duplicates(self, db: ConnectorArrowDatabase) -> None:
        record_v1 = pa.table({"x": pa.array([1], type=pa.int64())})
        record_v2 = pa.table({"x": pa.array([99], type=pa.int64())})
        db.add_record(("fn", "dup"), record_id="r1", record=record_v1, flush=True)
        db.add_record(
            ("fn", "dup"),
            record_id="r1",
            record=record_v2,
            skip_duplicates=True,
            flush=True,
        )
        result = db.get_record_by_id(("fn", "dup"), "r1")
        assert result is not None
        assert result.column("x")[0].as_py() == 1  # original preserved

    def test_schema_mismatch_raises(self, db: ConnectorArrowDatabase) -> None:
        r1 = pa.table({"x": pa.array([1], type=pa.int64())})
        db.add_record(("fn", "mismatch"), record_id="r1", record=r1, flush=True)
        r2 = pa.table({"x": pa.array([2.0], type=pa.float64())})
        db.add_record(("fn", "mismatch"), record_id="r2", record=r2)
        with pytest.raises(ValueError, match="Schema mismatch"):
            db.flush()


# ---------------------------------------------------------------------------
# What the connector states it stores reads back as written (ITL-1162)
# ---------------------------------------------------------------------------


def _attachment_job(attached: ConnectorArrowDatabase) -> PipelineJob:
    """Log each delivery, including repeats, using the connector attachment."""

    def deliver(ctx: InvocationContext, value: int) -> None:
        pass

    source = DictSource(
        data=[{"tag": 1, "value": 2}],
        tag_columns=["tag"],
        tag_only_columns=True,
        source_id="input",
    )
    job = PipelineJob(name="job", database=InMemoryArrowDatabase())
    with job:
        _ = SideEffectPod(deliver, config=SideEffectPodConfig(track_completion=False))(
            source, label="sink"
        )
    job.nodes["sink"].attach_databases(pipeline_database=attached)
    return job


@pytest.mark.postgres
@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_delivery_appends_receipt_without_reading_history(
    connector: PostgreSQLConnector, monkeypatch: pytest.MonkeyPatch, runner: str
) -> None:
    """A warm untracked delivery needs only insert and record-ID privileges."""
    attached = ConnectorArrowDatabase(connector)
    job = _attachment_job(attached)
    await _run(job, runner)
    attached.flush()
    (path,) = attached.list_table_paths()
    _, _, _, schema = connector.current_location()
    role_name = f"writer_{uuid.uuid4().hex[:12]}"
    role = sql.Identifier(role_name)
    reads: list[str] = []
    fetched_rows = 0
    with psycopg.connect(_base_dsn(), autocommit=True) as admin:
        (name,) = admin.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname = %s AND tablename <> %s",
            (schema, STORE_PATH_CATALOG),
        ).fetchone() or ("",)
        assert name
        table = sql.Identifier(schema, name)
        catalog = sql.Identifier(schema, STORE_PATH_CATALOG)

        _ = admin.execute(sql.SQL("CREATE ROLE {}").format(role))
        try:
            _ = admin.execute(
                sql.SQL("GRANT USAGE, CREATE ON SCHEMA {} TO {}").format(
                    sql.Identifier(schema), role
                )
            )
            _ = admin.execute(
                sql.SQL("GRANT SELECT, INSERT ON {}, {} TO {}").format(
                    catalog, table, role
                )
            )
            dsn = f"{_base_dsn()} options='-csearch_path={schema} -crole={role_name}'"
            with PostgreSQLConnector(dsn) as writer:
                store = ConnectorArrowDatabase(writer)
                warmed = _attachment_job(store)
                await _run(warmed, runner)
                store.flush()
                warmed.nodes["sink"].clear_cache()
                warmed.bind(
                    sources={
                        next(iter(warmed.sources)): DictSource(
                            data=[{"tag": 2, "value": 3}],
                            tag_columns=["tag"],
                            tag_only_columns=True,
                            source_id="input",
                        )
                    }
                )
                _ = admin.execute(
                    sql.SQL("REVOKE SELECT ON {} FROM {}").format(table, role)
                )
                _ = admin.execute(
                    sql.SQL('GRANT SELECT ("__record_id") ON {} TO {}').format(
                        table, role
                    )
                )
                read = writer.iter_batches

                def observe_read(
                    query: str, params: Any = None, batch_size: int = 1000
                ) -> Iterator[pa.RecordBatch]:
                    nonlocal fetched_rows
                    if name in query:
                        reads.append(query)
                    for batch in read(query, params, batch_size):
                        if name in query:
                            fetched_rows += batch.num_rows
                        yield batch

                with monkeypatch.context() as patch:
                    patch.setattr(writer, "iter_batches", observe_read)
                    await _run(warmed, runner)
                assert reads == []
                assert fetched_rows == 0
            (count,) = admin.execute(
                sql.SQL("SELECT count(*) FROM {}").format(table)
            ).fetchone() or (0,)
            assert count == 2
        finally:
            _ = admin.execute(sql.SQL("DROP OWNED BY {}").format(role))
            _ = admin.execute(sql.SQL("DROP ROLE {}").format(role))
    assert attached.get_all_records(path) is not None


@pytest.mark.postgres
@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
@pytest.mark.parametrize("failure", ["missing_create", "one_connection"])
async def test_postgresql_attachment_receipt_retry(
    connector: PostgreSQLConnector,
    monkeypatch: pytest.MonkeyPatch,
    runner: str,
    failure: str,
) -> None:
    """A rolled-back flush keeps the receipt, and a durable replay needs no probe."""
    delivered: list[int] = []

    def deliver(ctx: InvocationContext, value: int) -> None:
        delivered.append(value)

    def job_for(store: ConnectorArrowDatabase, *values: int) -> PipelineJob:
        source = DictSource(
            data=[{"tag": value, "value": value} for value in values],
            tag_columns=["tag"],
            tag_only_columns=True,
            source_id="input",
        )
        job = PipelineJob(name="job", database=InMemoryArrowDatabase())
        with job:
            _ = SideEffectPod(deliver)(source, label="sink")
        job.nodes["sink"].attach_databases(pipeline_database=store)
        return job

    def fail_flush() -> None:
        raise OSError("temporary flush failure")

    _, _, _, schema = connector.current_location()
    schema_name = sql.Identifier(schema)
    role = f"writer_{uuid.uuid4().hex[:12]}"
    role_name = sql.Identifier(role)
    peer = ConnectorArrowDatabase(connector)
    base_dsn = _base_dsn()
    one_connection = failure == "one_connection"
    with psycopg.connect(base_dsn, autocommit=True) as admin:
        _ = admin.execute(
            sql.SQL(
                "CREATE ROLE {} LOGIN PASSWORD 'test_writer' CONNECTION LIMIT {}"
            ).format(role_name, sql.Literal(1 if one_connection else -1))
        )
        try:
            if not one_connection:
                await _run(job_for(peer, 0), runner)
            delivered.clear()
            _ = admin.execute(
                sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(schema_name, role_name)
            )
            _ = admin.execute(
                sql.SQL("GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA {} TO {}").format(
                    schema_name, role_name
                )
            )
            if one_connection:
                _ = admin.execute(
                    sql.SQL("GRANT CREATE ON SCHEMA {} TO {}").format(
                        schema_name, role_name
                    )
                )

            dsn = f"{base_dsn} user={role} password=test_writer options=-csearch_path={schema}"
            with PostgreSQLConnector(dsn) as writer:
                attached = ConnectorArrowDatabase(writer)
                job = job_for(attached, 1, 2)
                with monkeypatch.context() as scoped:
                    if one_connection:
                        scoped.setattr(attached, "flush", fail_flush)
                    with pytest.raises(OrcapodDatabaseWriteError) as error:
                        await _run(job, runner)
                expected_error = (
                    OSError if one_connection else psycopg.errors.InsufficientPrivilege
                )
                assert isinstance(error.value.__cause__, expected_error)
                assert delivered == [1, 2]
                (path,) = attached.list_table_paths()
                receipts = attached.get_all_records(path, record_id_column="receipt_id")
                expected_count = 2 if one_connection else 3
                assert receipts is not None and receipts.num_rows == expected_count

                if one_connection:
                    peer.add_records(
                        path,
                        receipts,
                        record_id_column="receipt_id",
                        skip_duplicates=True,
                        flush=True,
                    )
                    _ = admin.execute(
                        sql.SQL(
                            "GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA {} TO {}"
                        ).format(schema_name, role_name)
                    )
                    attached.add_record(
                        ("unrelated",), b"extra", pa.table({"value": [10]})
                    )
                else:
                    committed = peer.get_all_records(path)
                    assert committed is not None and committed.num_rows == 1
                    _ = admin.execute(
                        sql.SQL("GRANT CREATE ON SCHEMA {} TO {}").format(
                            schema_name, role_name
                        )
                    )

                job.nodes["sink"].clear_cache()
                await _run(job, runner)
                assert delivered == [1, 2]
                committed = peer.get_all_records(path)
                assert committed is not None and committed.num_rows == expected_count
                if one_connection:
                    assert not peer.table_exists(("unrelated",))
                    attached.flush()
                    assert peer.table_exists(("unrelated",))
        finally:
            _ = admin.execute(sql.SQL("DROP OWNED BY {}").format(role_name))
            _ = admin.execute(sql.SQL("DROP ROLE {}").format(role_name))


@pytest.mark.postgres
@pytest.mark.asyncio
@pytest.mark.parametrize("runner", JOB_RUNNERS)
async def test_attachment_receipt_replay_checks_the_writer_backend(
    connector: PostgreSQLConnector,
    monkeypatch: pytest.MonkeyPatch,
    runner: str,
) -> None:
    """A proxy endpoint can route two open connections to different backends."""
    delivered: list[int] = []

    def deliver(ctx: InvocationContext, value: int) -> None:
        delivered.append(value)

    def job_for(value: int) -> PipelineJob:
        source = DictSource(
            data=[{"tag": value, "value": value}],
            tag_columns=["tag"],
            tag_only_columns=True,
            source_id="input",
        )
        job = PipelineJob(name="job", database=InMemoryArrowDatabase())
        with job:
            _ = SideEffectPod(deliver)(source, label="sink")
        job.nodes["sink"].attach_databases(pipeline_database=attached)
        return job

    # Model the libpq endpoint reported by a routing proxy. The actual
    # connectors still have independent tables and transactions.
    monkeypatch.setattr(
        PostgreSQLConnector, "_receipt_store_identity", lambda _: ("proxy", 5432, "db")
    )
    attached = ConnectorArrowDatabase(connector)
    await _run(job_for(0), runner)
    (path,) = attached.list_table_paths()
    job = job_for(1)
    with patch.object(
        attached, "flush", side_effect=OSError("temporary flush failure")
    ):
        with pytest.raises(OrcapodDatabaseWriteError):
            await _run(job, runner)
    receipts = attached.get_all_records(path, record_id_column="receipt_id")
    assert receipts is not None and receipts.num_rows == 2

    _, _, _, schema = connector.current_location()
    other_name = f"test_{uuid.uuid4().hex[:12]}"
    other_database = sql.Identifier(other_name)
    base_dsn = _base_dsn()
    other_dsn = f"{base_dsn} dbname={other_name} options=-csearch_path={schema}"
    with psycopg.connect(base_dsn, autocommit=True) as admin:
        _ = admin.execute(sql.SQL("CREATE DATABASE {}").format(other_database))
        try:
            with psycopg.connect(other_dsn, autocommit=True) as other_admin:
                _ = other_admin.execute(
                    sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema))
                )
            with PostgreSQLConnector(other_dsn) as other_connector:
                peer = ConnectorArrowDatabase(other_connector)
                peer.add_records(
                    path, receipts, record_id_column="receipt_id", flush=True
                )

            # Use a fresh queue to verify what is actually durable on the writer.
            committed = ConnectorArrowDatabase(connector)
            rows = committed.get_all_records(path)
            assert rows is not None and rows.num_rows == 1
            job.nodes["sink"].clear_cache()
            await _run(job, runner)
            rows = committed.get_all_records(path)
            assert rows is not None and rows.num_rows == 2
            assert delivered == [0, 1]
        finally:
            _ = admin.execute(sql.SQL("DROP DATABASE {}").format(other_database))


@pytest.mark.postgres
def test_attachment_retry_survives_replay_in_a_different_schema(
    connector: PostgreSQLConnector, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Durable IDs in the new schema do not publish the same IDs in the old one."""
    _, _, _, original = connector.current_location()
    alternate = f"test_{uuid.uuid4().hex[:12]}"
    base_dsn = _base_dsn()
    attached = ConnectorArrowDatabase(connector)
    job = _attachment_job(attached)
    sink = job.nodes["sink"]

    def fail_flush() -> None:
        raise OSError("temporary attachment flush failure")

    with monkeypatch.context() as patch:
        patch.setattr(attached, "flush", fail_flush)
        with pytest.raises(OrcapodDatabaseWriteError) as first_error:
            _ = job.run()
        assert isinstance(first_error.value.__cause__, OSError), repr(
            first_error.value.__cause__
        )
    (path,) = attached.list_table_paths()

    with psycopg.connect(base_dsn, autocommit=True) as admin:
        _ = admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(alternate)))
        try:
            with PostgreSQLConnector(
                f"{base_dsn} options=-csearch_path={alternate}"
            ) as other:
                sink.attach_databases(
                    pipeline_database=ConnectorArrowDatabase(other),
                )
                sink.run()
            connection = connector._require_open()
            _ = connection.execute(
                sql.SQL("SET search_path TO {}").format(sql.Identifier(alternate))
            )
            connection.commit()
            sink.attach_databases(pipeline_database=attached)
            sink.clear_cache()
            with pytest.raises(OrcapodDatabaseWriteError, match="switch back"):
                _ = job.run()
            _ = connection.execute(
                sql.SQL("SET search_path TO {}").format(sql.Identifier(original))
            )
            connection.commit()
            # The original batch commits first. The connector may also be
            # holding a duplicate upsert under the alternate schema.
            with pytest.raises(OrcapodDatabaseWriteError, match="switch back"):
                _ = job.run()
            with PostgreSQLConnector(
                f"{base_dsn} options=-csearch_path={original}"
            ) as reopened:
                committed = ConnectorArrowDatabase(reopened).get_all_records(path)
                assert committed is not None and committed.num_rows == 1
        finally:
            connection = connector._require_open()
            _ = connection.execute(
                sql.SQL("SET search_path TO {}").format(sql.Identifier(original))
            )
            connection.commit()
            _ = admin.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(alternate))
            )


@pytest.mark.postgres
@pytest.mark.parametrize(
    "arrow_type, values",
    [
        pytest.param(pa.bool_(), [True, None], id="bool"),
        pytest.param(pa.int32(), [1, None], id="int32"),
        pytest.param(pa.int64(), [1, None], id="int64"),
        pytest.param(pa.float32(), [1.5, None], id="float32"),
        pytest.param(pa.float64(), [1.5, None], id="float64"),
        pytest.param(pa.large_string(), ["a", None], id="large_string"),
        pytest.param(pa.large_binary(), [b"a", None], id="large_binary"),
        pytest.param(pa.date32(), [datetime.date(2026, 1, 1), None], id="date32"),
        pytest.param(
            pa.timestamp("us"),
            [datetime.datetime(2026, 1, 1, 12), None],
            id="timestamp",
        ),
        pytest.param(
            pa.timestamp("us", tz="UTC"),
            [datetime.datetime(2026, 1, 1, 12, tzinfo=datetime.timezone.utc), None],
            id="timestamp_utc",
        ),
    ],
)
def test_storable_types_read_back_as_written(
    connector: PostgreSQLConnector, arrow_type: pa.DataType, values: list[object]
) -> None:
    """Each type ``unstorable_column_reason`` accepts round-trips, twice (ITL-1162)."""
    assert (
        connector.unstorable_column_reason("v", arrow_type, primary_key=False) is None
    )
    db = ConnectorArrowDatabase(connector)
    table = pa.table({"v": pa.array(values, type=arrow_type)})
    db.add_record(("t",), b"1", table.slice(0, 1), flush=True)
    db.add_record(("t",), b"2", table.slice(1, 1), flush=True)

    stored = db.get_all_records(("t",))
    assert stored is not None
    assert stored.schema.field("v").type == arrow_type
    assert sorted(stored["v"].to_pylist(), key=lambda v: v is None) == values


@pytest.mark.postgres
def test_function_node_job_refused(connector: PostgreSQLConnector) -> None:
    """A function node's result table cannot be stored; the job refuses it (ITL-1162)."""
    from orcapod import PipelineJob, function_pod
    from orcapod.errors import UnstorableColumnError
    from orcapod.sources import DictSource

    @function_pod(output_keys="double")
    def double(x: int) -> int:
        return 2 * x

    job = PipelineJob(name="p", database=ConnectorArrowDatabase(connector))
    source = DictSource(
        data=[{"k": "a", "x": 1}],
        tag_columns=["k"],
        tag_only_columns=True,
        source_id="src",
    )
    with pytest.raises(UnstorableColumnError) as exc_info:
        with job:
            _ = double.pod(source, label="dbl")
    assert exc_info.value.column == "__pf_var_output_keys"
    assert connector.get_table_names() == []


@pytest.mark.postgres
def test_pipeline_repository(connector: PostgreSQLConnector) -> None:
    results = InMemoryArrowDatabase()
    first = _run_job("daily", results, 10)
    second = _run_job(("measurements", "weekly"), results, 20)
    repository = PipelineRepository(ConnectorArrowDatabase(connector))
    second_entry = repository.publish(second)
    first_entry = repository.publish(first)
    assert (
        first_entry.author
        == second_entry.author
        == os.environ.get("PGUSER", "postgres")
    )

    reader = PipelineRepository(ConnectorArrowDatabase(connector))
    assert reader.list_pipelines() == [first_entry, second_entry]
    assert reader.list_versions(second.name) == [second_entry]
    assert _totals(reader.load("daily", ver=1, database=results)) == [11, 12]
    assert _totals(reader.load(second.name, database=results)) == [21, 22]


@pytest.mark.postgres
@pytest.mark.parametrize("overlap_at_flush", [False, True], ids=["add", "flush"])
def test_pipeline_repository_overlapping_publications(
    connector: PostgreSQLConnector, overlap_at_flush: bool
) -> None:
    with ExitStack() as cleanup:

        def open_repository_database() -> ConnectorArrowDatabase:
            session = cleanup.enter_context(PostgreSQLConnector(connector._dsn))
            return ConnectorArrowDatabase(session)

        _check_overlapping_publications(
            open_repository_database, overlap_at_flush=overlap_at_flush
        )


@pytest.mark.postgres
def test_long_column_name_refused_and_nothing_written(
    connector: PostgreSQLConnector,
) -> None:
    """A name PostgreSQL would truncate is refused before the table exists (ITL-1162)."""
    from orcapod.errors import UnstorableColumnError

    db = ConnectorArrowDatabase(connector)
    name = "_tag_source_id::" + "0" * 64
    table = pa.table({name: pa.array(["s"], type=pa.large_string())})
    with pytest.raises(UnstorableColumnError):
        db.add_record(("t",), b"1", table)
    db.flush()
    assert connector.get_table_names() == []


@pytest.mark.postgres
def test_operator_cache_refused_at_write_and_nothing_written(
    connector: PostgreSQLConnector,
) -> None:
    """An operator cache's system-tag column names exceed 63 bytes (ITL-1162)."""
    from orcapod import PipelineJob
    from orcapod.core.operators import SelectDataColumns
    from orcapod.errors import UnstorableColumnError
    from orcapod.sources import DictSource
    from orcapod.types import CacheMode

    db = ConnectorArrowDatabase(connector)
    job = PipelineJob(name="p", database=db)
    source = DictSource(
        data=[{"k": "a", "x": 1, "y": 2}],
        tag_columns=["k"],
        tag_only_columns=True,
        source_id="src",
    )
    with job:
        _ = SelectDataColumns(["x"])(source, label="sel")
    job.nodes["sel"].attach_databases(
        pipeline_database=db.at("p"), cache_mode=CacheMode.LOG
    )
    with pytest.raises(Exception) as exc_info:
        _ = job.run()
    # The system-tag column names are refused before any write.
    chain: list[BaseException] = []
    err: BaseException | None = exc_info.value
    while err is not None:
        chain.append(err)
        err = err.__cause__ or err.__context__
    assert any(isinstance(e, UnstorableColumnError) for e in chain), chain
    assert connector.get_table_names() == []


@pytest.mark.postgres
def test_long_non_ascii_paths_fit_postgresql_table_names(
    connector: PostgreSQLConnector,
) -> None:
    """Keep separate tables even when PostgreSQL would truncate the old names."""
    db = ConnectorArrowDatabase(connector)
    first = ("job", "é" * 70 + "a", "pdb_v3")
    second = ("job", "é" * 70 + "b", "pdb_v3")
    db.add_record(first, b"one", pa.table({"value": [1]}), flush=True)
    db.add_record(second, b"one", pa.table({"value": [2]}), flush=True)

    names = [name for name in connector.get_table_names() if name.startswith("o1_")]
    assert len(names) == 2
    assert all(len(name.encode("utf-8")) == 63 for name in names)
    with PostgreSQLConnector(connector._dsn) as reopened:
        store = ConnectorArrowDatabase(reopened)
        assert store.list_table_paths(("job", first[1])) == [first]
        assert store.at("job").list_table_paths() == [first[1:], second[1:]]
        first_rows = store.get_all_records(first)
        second_rows = store.get_all_records(second)
    assert first_rows is not None and first_rows.to_pylist() == [{"value": 1}]
    assert second_rows is not None and second_rows.to_pylist() == [{"value": 2}]


@pytest.mark.postgres
def test_record_write_failure_rolls_back_the_table_and_registration(
    connector: PostgreSQLConnector, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The catalog, record table and rows are committed together."""
    store = ConnectorArrowDatabase(connector)
    path = ("job", "new")
    record = pa.table({"value": [1]})

    def fail_write(*args: object, **kwargs: object) -> None:
        raise RuntimeError("simulated write failure")

    with monkeypatch.context() as patch:
        patch.setattr(connector, "upsert_records", fail_write)
        with pytest.raises(RuntimeError, match="simulated write failure"):
            store.add_record(path, b"one", record, flush=True)

    with PostgreSQLConnector(connector._dsn) as reopened:
        assert reopened.get_table_names() == []
        other = ConnectorArrowDatabase(reopened)
        assert other.list_table_paths() == []
        other.add_record(path, b"one", record, flush=True)
        assert other.list_table_paths() == [path]


@pytest.mark.postgres
def test_unknown_catalog_entries_are_ignored(connector: PostgreSQLConnector) -> None:
    path = ("job", "pdb_v3")
    store = ConnectorArrowDatabase(connector)
    store.add_record(path, b"one", pa.table({"value": [1]}), flush=True)
    catalog = sql.Identifier(STORE_PATH_CATALOG)
    with psycopg.connect(connector._dsn) as conn:
        row = conn.execute(
            sql.SQL("SELECT layout_version, table_name FROM {}").format(catalog)
        ).fetchone()
        assert row is not None
        version, name = row
        assert version == 1
        _ = conn.execute(
            sql.SQL("""
                INSERT INTO {} (layout_version, table_name, entry_kind, entry_name, entry_value)
                VALUES (%s, %s, 'future', 'short_name', 'an opaque value')
                """).format(catalog),
            (version, name),
        )
    assert store.list_table_paths(("job",)) == [path]
    rows = store.get_all_records(path)
    assert rows is not None and rows.to_pylist() == [{"value": 1}]
    store.add_record(path, b"two", pa.table({"value": [2]}), flush=True)


@pytest.mark.postgres
def test_catalog_uses_the_first_schema_on_the_search_path(
    connector: PostgreSQLConnector,
) -> None:
    _, _, _, primary = connector.current_location()
    fallback = f'JOIN."%{uuid.uuid4().hex[:12]}'
    base_dsn = _base_dsn()
    path = ("job", "pdb_v3")
    with psycopg.connect(base_dsn, autocommit=True) as admin:
        _ = admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(fallback)))
        try:
            with (
                PostgreSQLConnector(base_dsn) as other,
                PostgreSQLConnector(base_dsn) as first,
            ):
                _ = other._require_open().execute(
                    sql.SQL("SET search_path TO {}").format(sql.Identifier(fallback))
                )
                _ = first._require_open().execute(
                    sql.SQL("SET search_path TO {}, {}").format(
                        sql.Identifier(primary), sql.Identifier(fallback)
                    )
                )
                other_store = ConnectorArrowDatabase(other)
                store = ConnectorArrowDatabase(first)
                other_store.add_record(
                    path, b"one", pa.table({"value": [1]}), flush=True
                )

                assert store.list_table_paths() == []
                assert store.get_all_records(path) is None
                store.add_record(path, b"one", pa.table({"value": [2]}), flush=True)

                assert len(STORE_PATH_CATALOG.encode("utf-8")) <= 63
                assert STORE_PATH_CATALOG in first.get_table_names()
                assert STORE_PATH_CATALOG in other.get_table_names()
                assert (
                    store.list_table_paths() == other_store.list_table_paths() == [path]
                )
                primary_rows = store.get_all_records(path)
                fallback_rows = other_store.get_all_records(path)
                assert primary_rows is not None and primary_rows.to_pylist() == [
                    {"value": 2}
                ]
                assert fallback_rows is not None and fallback_rows.to_pylist() == [
                    {"value": 1}
                ]
                _ = first._require_open().execute(
                    sql.SQL("SET search_path TO {}").format(sql.Identifier(fallback))
                )
                switched_rows = store.get_all_records(path)
                assert switched_rows is not None and switched_rows.equals(fallback_rows)
        finally:
            _ = admin.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(fallback))
            )


@pytest.mark.postgres
@pytest.mark.parametrize(
    "operation", ["list", "read", "pending_point", "queue", "flush"]
)
def test_unsupported_catalog_layout_is_refused(
    connector: PostgreSQLConnector, operation: str
) -> None:
    db = ConnectorArrowDatabase(connector)
    path = ("versioned",)
    one, two = pa.table({"value": [1]}), pa.table({"value": [2]})
    db.add_record(path, b"id", one, flush=True)
    if operation in ("flush", "pending_point"):
        db.add_record(path, b"pending", two)
        connector._require_open().commit()
    catalog = sql.Identifier(STORE_PATH_CATALOG)
    with psycopg.connect(connector._dsn) as conn:
        _ = conn.execute(
            sql.SQL("ALTER TABLE {} DROP CONSTRAINT {}").format(
                catalog, sql.Identifier(f"{STORE_PATH_CATALOG}_layout_version_check")
            )
        )
        _ = conn.execute(sql.SQL("UPDATE {} SET layout_version = 2").format(catalog))
    with pytest.raises(
        OrcapodDatabaseError, match="unsupported catalog layout version 2"
    ):
        _check_catalog_operation(db, path, two, operation)
    name = next(n for n in connector.get_table_names() if n.startswith("o1_"))
    with psycopg.connect(connector._dsn) as conn:
        assert conn.execute(
            sql.SQL("SELECT value FROM {}").format(sql.Identifier(name))
        ).fetchone() == (1,)


@pytest.mark.postgres
def test_missing_record_table_ignores_unsupported_catalog_version(
    connector: PostgreSQLConnector,
) -> None:
    db = ConnectorArrowDatabase(connector)
    path = ("orphan",)
    db.add_record(path, b"id", pa.table({"value": [1]}), flush=True)
    name = next(n for n in connector.get_table_names() if n.startswith("o1_"))
    catalog = sql.Identifier(STORE_PATH_CATALOG)
    with psycopg.connect(connector._dsn) as conn:
        _ = conn.execute(
            sql.SQL("ALTER TABLE {} DROP CONSTRAINT {}").format(
                catalog, sql.Identifier(f"{STORE_PATH_CATALOG}_layout_version_check")
            )
        )
        _ = conn.execute(sql.SQL("UPDATE {} SET layout_version = 2").format(catalog))
        _ = conn.execute(sql.SQL("DROP TABLE {}").format(sql.Identifier(name)))

    assert db.get_all_records(path) is None
    assert db.list_table_paths() == []


@pytest.mark.postgres
def test_str_subclass_path_reopens_as_ordinary_string(
    connector: PostgreSQLConnector,
) -> None:
    class OddString(str):
        def __eq__(self, other: object) -> bool:
            return self is other

        __hash__ = str.__hash__

    db = ConnectorArrowDatabase(connector)
    db.add_record(("same",), b"id", pa.table({"value": [1]}), flush=True)

    rows = db.get_all_records((OddString("same"),))
    assert rows is not None and rows.to_pylist() == [{"value": 1}]


@pytest.mark.postgres
@pytest.mark.parametrize("scoped", [False, True])
def test_sql_path_rejects_hidden_separator(
    connector: PostgreSQLConnector, scoped: bool
) -> None:
    _check_sql_path_rejects_hidden_separator(
        ConnectorArrowDatabase(connector), scoped=scoped
    )


@pytest.mark.postgres
@pytest.mark.parametrize("flush", [False, True])
def test_sql_listing_normalizes_subclass_prefix(
    connector: PostgreSQLConnector, flush: bool
) -> None:
    _check_sql_listing_normalizes_subclass_prefix(
        ConnectorArrowDatabase(connector), flush=flush
    )


@pytest.mark.postgres
def test_metadata_lookup_folds_unquoted_schema_identifier(
    connector: PostgreSQLConnector,
) -> None:
    _, _, _, schema = connector.current_location()
    _ = connector._require_open().execute(
        "CREATE TABLE records (value BIGINT NOT NULL)"
    )
    _ = connector._require_open().execute("INSERT INTO records VALUES (7)")
    connector._require_open().commit()

    batches = list(
        connector.iter_batches(f"SELECT value FROM {schema.upper()}.records")
    )

    assert len(batches) == 1
    assert batches[0].schema.field("value").type == pa.int64()
    assert batches[0].schema.field("value").nullable is False
    assert batches[0].column(0).to_pylist() == [7]

    _ = connector._require_open().execute(
        'CREATE TABLE "MixedCase" (value BIGINT NOT NULL)'
    )
    _ = connector._require_open().execute('INSERT INTO "MixedCase" VALUES (8)')
    connector._require_open().commit()
    quoted = list(connector.iter_batches(f'SELECT value FROM "{schema}"."MixedCase"'))
    assert quoted[0].schema.field("value").type == pa.int64()
    assert quoted[0].column(0).to_pylist() == [8]


@pytest.mark.postgres
def test_standalone_catalog_lookup_releases_its_transaction(
    connector: PostgreSQLConnector,
) -> None:
    db = ConnectorArrowDatabase(connector)
    db.add_record(("lock-test",), b"id", pa.table({"value": [1]}), flush=True)

    paths = connector.get_store_table_paths("o1_", exact=False)

    assert paths
    assert connector._require_open().info.transaction_status.name == "IDLE"


@pytest.mark.postgres
@pytest.mark.parametrize("read", ["get_all_records", "get_table_schema"])
def test_public_store_read_and_listing_release_catalog_lock(
    connector: PostgreSQLConnector, read: str
) -> None:
    db = ConnectorArrowDatabase(connector)
    path = ("lock-test",)
    db.add_record(path, b"id", pa.table({"value": [1]}), flush=True)

    assert getattr(db, read)(path) is not None
    assert db.list_table_paths() == [path]

    _check_catalog_can_be_locked(connector)
    assert connector._require_open().info.transaction_status.name == "IDLE"


def _check_catalog_can_be_locked(connector: PostgreSQLConnector) -> None:
    """Verify the store's catalog can take an exclusive lock from another connection."""
    with psycopg.connect(connector._dsn) as independent:
        _ = independent.execute(
            sql.SQL("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE NOWAIT").format(
                sql.Identifier(STORE_PATH_CATALOG)
            )
        )


@pytest.mark.postgres
def test_catalog_lookup_does_not_commit_a_callers_transaction(
    connector: PostgreSQLConnector,
) -> None:
    db = ConnectorArrowDatabase(connector)
    path = ("lock-test",)
    db.add_record(path, b"id", pa.table({"value": [1]}), flush=True)
    conn = connector._require_open()
    _ = conn.execute("CREATE TABLE caller_work (value INTEGER)")

    assert db.list_table_paths() == [path]
    _check_catalog_can_be_locked(connector)

    assert conn.info.transaction_status.name == "INTRANS"
    conn.rollback()
    with psycopg.connect(connector._dsn) as check:
        assert check.execute("SELECT to_regclass('caller_work')").fetchone() == (None,)


@pytest.mark.postgres
def test_pending_rows_remain_bound_to_their_postgresql_schema(
    connector: PostgreSQLConnector,
) -> None:
    base_dsn = _base_dsn()
    schema_b = f"pending_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(base_dsn, autocommit=True) as admin:
        _ = admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema_b)))
    try:
        db = ConnectorArrowDatabase(connector)
        path = ("same",)
        (schema_a,) = (
            connector._require_open().execute("SELECT current_schema()").fetchone()
        )
        db.add_record(path, b"a", pa.table({"value": [1]}))

        _ = connector._require_open().execute(
            sql.SQL("SET search_path TO {}").format(sql.Identifier(schema_b))
        )
        assert db.get_record_by_id(path, b"a") is None
        with pytest.raises(OrcapodDatabaseError, match="pending.*schema"):
            db.flush()

        _ = connector._require_open().execute(
            sql.SQL("SET search_path TO {}").format(sql.Identifier(schema_a))
        )
        db.flush()
        rows = db.get_all_records(path)
        assert rows is not None and rows.to_pylist() == [{"value": 1}]
    finally:
        with psycopg.connect(base_dsn, autocommit=True) as admin:
            _ = admin.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema_b))
            )


@pytest.mark.postgres
@pytest.mark.parametrize("operation", ["read", "flush"])
def test_store_uses_the_queued_schema_when_a_preferred_schema_appears(
    connector: PostgreSQLConnector, operation: str
) -> None:
    base_dsn = _base_dsn()
    preferred = f"preferred_{uuid.uuid4().hex[:12]}"
    fallback = connector.get_current_store_schema()
    conn = connector._require_open()
    _ = conn.execute(
        sql.SQL("SET search_path TO {}, {}").format(
            sql.Identifier(preferred), sql.Identifier(fallback)
        )
    )
    conn.commit()
    db = ConnectorArrowDatabase(connector)
    path = ("same",)
    db.add_record(path, b"stored", pa.table({"value": [1]}), flush=True)
    db.add_record(path, b"queued", pa.table({"value": [2]}))

    def create_preferred_schema(*_args: object, **_kwargs: object) -> object:
        with psycopg.connect(base_dsn, autocommit=True) as admin:
            _ = admin.execute(
                sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(preferred))
            )
        with PostgreSQLConnector(
            f"{base_dsn} options=-csearch_path={preferred}"
        ) as other:
            ConnectorArrowDatabase(other).add_record(
                path, b"queued", pa.table({"value": [3]}), flush=True
            )
        return DEFAULT

    try:
        if operation == "read":
            with patch.object(
                connector,
                "get_store_table_paths",
                wraps=connector.get_store_table_paths,
                side_effect=create_preferred_schema,
            ):
                rows = db.get_all_records(path)
            assert rows is not None and rows.to_pylist() == [{"value": 1}, {"value": 2}]
        else:
            with patch.object(
                connector,
                "store_table_transaction",
                wraps=connector.store_table_transaction,
                side_effect=create_preferred_schema,
            ):
                db.flush()
            rows = db.get_all_records(path)
            assert rows is not None and rows.to_pylist() == [{"value": 3}]
            _ = conn.execute(
                sql.SQL("SET search_path TO {}").format(sql.Identifier(fallback))
            )
            rows = db.get_all_records(path, record_id_column="id")
            assert rows is not None
            assert {row["id"]: row["value"] for row in rows.to_pylist()} == {
                b"stored": 1,
                b"queued": 2,
            }
    finally:
        conn.rollback()
        with psycopg.connect(base_dsn, autocommit=True) as admin:
            _ = admin.execute(
                sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(
                    sql.Identifier(preferred)
                )
            )


@pytest.mark.postgres
def test_store_writes_to_the_verified_schema_when_a_temp_table_shadows_its_name(
    connector: PostgreSQLConnector,
) -> None:
    db = ConnectorArrowDatabase(connector)
    path = ("shadow",)
    db.add_record(path, b"id", pa.table({"value": [1]}), flush=True)
    name = next(n for n in connector.get_table_names() if n.startswith("o1_"))
    conn = connector._require_open()
    _ = conn.execute(
        sql.SQL(
            'CREATE TEMP TABLE {} ("__record_id" BYTEA PRIMARY KEY, value BIGINT)'
        ).format(sql.Identifier(name))
    )
    temp = sql.Identifier("pg_temp", name)
    _ = conn.execute(
        sql.SQL("INSERT INTO {} VALUES (%s, %s)").format(temp), (b"new", 99)
    )
    db.add_record(path, b"new", pa.table({"value": [2]}), flush=True)
    assert conn.execute(sql.SQL("SELECT value FROM {}").format(temp)).fetchone() == (
        99,
    )
    rows = db.get_record_by_id(path, b"new")
    assert rows is not None and rows.to_pylist() == [{"value": 2}]


@pytest.mark.postgres
@pytest.mark.parametrize("operation", ["list", "queue", "flush"])
@pytest.mark.parametrize("toast", [False, True], ids=["pg_temp", "temporary_toast"])
def test_store_refuses_a_temporary_schema(
    connector: PostgreSQLConnector, operation: str, toast: bool
) -> None:
    db = ConnectorArrowDatabase(connector)
    path = ("temporary",)
    data = pa.table({"value": [1]})
    if operation == "flush":
        db.add_record(path, b"id", data)
    conn = connector._require_open()
    _ = conn.execute("CREATE TEMP TABLE seed (value INTEGER)")
    schema = "pg_temp"
    if toast:
        (temporary_schema,) = conn.execute(
            "SELECT nspname FROM pg_catalog.pg_namespace WHERE oid = pg_my_temp_schema()"
        ).fetchone()
        schema = cast(str, temporary_schema).replace("pg_temp_", "pg_toast_temp_", 1)
    _ = conn.execute(
        sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema))
    )
    conn.commit()

    with pytest.raises(OrcapodDatabaseError, match="temporary PostgreSQL schema"):
        _check_catalog_operation(db, path, data, operation)

    assert conn.execute(
        """
        SELECT relname FROM pg_catalog.pg_class
        WHERE relnamespace = pg_my_temp_schema() AND relkind = 'r'
        """
    ).fetchall() == [("seed",)]


@pytest.mark.postgres
def test_pending_path_is_refused_if_another_writer_claims_name(
    connector: PostgreSQLConnector, monkeypatch: pytest.MonkeyPatch
) -> None:
    from orcapod.databases import store_table_names

    monkeypatch.setattr(store_table_names, "store_table_digest", lambda path: "a" * 64)
    with PostgreSQLConnector(connector._dsn) as other:
        _check_pending_collision(connector, other)


@pytest.mark.postgres
def test_paths_with_a_forced_digest_collision_cannot_share_a_table(
    connector: PostgreSQLConnector, monkeypatch: pytest.MonkeyPatch
) -> None:
    from orcapod.databases import store_table_names

    monkeypatch.setattr(store_table_names, "store_table_digest", lambda path: "a" * 64)
    db = ConnectorArrowDatabase(connector)
    committed, colliding = ("name-part",), ("name:part",)
    one, two = pa.table({"value": [1]}), pa.table({"value": [2]})
    db.add_record(committed, b"id", one)
    with pytest.raises(OrcapodDatabaseError, match="name-part.*name:part"):
        db.add_record(colliding, b"id", two)
    db.flush_batch(committed)
    with pytest.raises(OrcapodDatabaseError, match="name-part.*name:part"):
        db.add_record(colliding, b"id", two)
    with pytest.raises(OrcapodDatabaseError, match="name-part.*name:part"):
        db.get_all_records(colliding)
    rows = db.get_all_records(committed)
    assert rows is not None and rows.equals(one)
