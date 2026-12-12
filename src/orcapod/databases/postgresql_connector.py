"""PostgreSQLConnector — DBConnectorProtocol implementation backed by psycopg3.

Uses a named server-side cursor for iter_batches so PostgreSQL streams results
incrementally rather than buffering the full result set in memory.

Example::

    connector = PostgreSQLConnector("postgresql://user:pass@localhost:5432/mydb")
    db = ConnectorArrowDatabase(connector)
    db.add_record(("results", "my_fn"), record_id="abc", record=table)
    db.flush()
"""

from __future__ import annotations

import itertools
import logging
import os
import re
import threading
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, cast

import pyarrow as pa

from orcapod.databases._sql_store import (
    STORE_PATH_CATALOG,
    STORE_PATH_CATALOG_FIELDS,
    STORE_PATH_LAYOUT_VERSION,
    TABLE_PATH_ENTRY_KIND,
    catalog_name_pattern,
    require_catalog_layout,
    require_catalog_pair,
)
from orcapod.databases.utils import (
    SQL_FROM_TABLE,
    is_direct_projection,
    match_direct_projection,
    sql_table_identifier,
    unquote_sql_identifier,
)
from orcapod.errors import (
    OrcapodDatabaseError,
    SavedCredentialError,
    UnstorableTableNameError,
)
from orcapod.types import ColumnInfo
from orcapod.utils.lazy_module import LazyModule

if TYPE_CHECKING:
    import psycopg
else:
    psycopg = LazyModule("psycopg")

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Module-level helpers (pure functions, no I/O)
# These are kept module-level so AsyncPostgreSQLConnector (future) can reuse
# them without subclassing.
# ---------------------------------------------------------------------------


def _pg_type_to_arrow(pg_type_name: str, udt_name: str) -> pa.DataType:
    """Map a PostgreSQL type name to an Arrow DataType.

    Args:
        pg_type_name: The ``data_type`` value from ``information_schema.columns``
            (e.g. ``"integer"``, ``"text"``, ``"ARRAY"``).
        udt_name: The ``udt_name`` value from ``information_schema.columns``
            (e.g. ``"int4"``, ``"text"``, ``"_int4"`` for int4 arrays).

    Returns:
        The corresponding Arrow DataType. Falls back to ``pa.large_string()``
        for unknown types (with a logged warning).
    """
    import pyarrow as _pa

    # Array type: udt_name starts with "_", element type follows
    if pg_type_name.upper() == "ARRAY":
        elem_udt = udt_name.lstrip("_")
        elem_type = _pg_type_to_arrow(elem_udt, elem_udt)
        return _pa.large_list(elem_type)

    t = udt_name.lower()

    if t in ("bool", "boolean"):
        return _pa.bool_()
    if t in ("int2", "smallint"):
        return _pa.int32()
    if t in ("int4", "integer", "int"):
        return _pa.int32()
    if t in ("int8", "bigint"):
        return _pa.int64()
    if t in ("float4", "real"):
        return _pa.float32()
    if t in ("float8", "double precision", "numeric", "decimal"):
        return _pa.float64()
    if t == "uuid":
        return _pa.binary(16)

    if t in (
        "text",
        "varchar",
        "character varying",
        "char",
        "bpchar",
        "name",
        "json",
        "jsonb",
        "time",
        "timetz",
    ):
        if t in ("time", "timetz"):
            logger.warning(
                "PostgreSQL type %r mapped to pa.large_string() (known gap)", t
            )
        return _pa.large_string()
    if t == "bytea":
        return _pa.large_binary()
    if t == "date":
        return _pa.date32()
    if t in ("timestamp", "timestamp without time zone"):
        return _pa.timestamp("us")
    if t in ("timestamptz", "timestamp with time zone"):
        return _pa.timestamp("us", tz="UTC")

    # Fallback: also handle pg_type_name-based matches for information_schema values
    p = pg_type_name.lower()
    if p == "timestamp without time zone":
        return _pa.timestamp("us")
    if p == "timestamp with time zone":
        return _pa.timestamp("us", tz="UTC")
    if p in ("character varying", "character"):
        return _pa.large_string()
    if p in ("time without time zone", "time with time zone"):
        logger.warning("PostgreSQL type %r mapped to pa.large_string() (known gap)", p)
        return _pa.large_string()

    logger.warning(
        "Unknown PostgreSQL type %r (udt_name=%r); mapping to pa.large_string()",
        pg_type_name,
        udt_name,
    )
    return _pa.large_string()


# PostgreSQL truncates an identifier (a quoted one too) to NAMEDATALEN - 1 bytes, 63 on a
# default build, so a longer column name reads back as another name (ITL-1162).
_PG_MAX_IDENTIFIER_BYTES = 63

# Every PostgreSQL table has these system columns; a user column of the same name is
# refused by CREATE TABLE, quoted or not (ITL-1162).
_PG_SYSTEM_COLUMNS = frozenset({"tableoid", "xmin", "cmin", "xmax", "cmax", "ctid"})


def _pg_sql_type(arrow_type: pa.DataType) -> str | None:
    """Return the PostgreSQL column type for an Arrow type, or ``None`` when there is none.

    Args:
        arrow_type: The Arrow DataType to convert.

    Returns:
        A PostgreSQL SQL type string (e.g. ``"TEXT"``, ``"BIGINT"``), or ``None``
        for a type with no column type here (lists, structs, extension types and
        the rest).
    """
    import pyarrow as _pa

    from orcapod.utils.arrow_utils import normalize_to_large_types

    # View layouts map as their large variants, as the storability rule reads them.
    arrow_type = normalize_to_large_types(arrow_type, keep_null=True)
    if arrow_type == _pa.bool_():
        return "BOOLEAN"
    if _pa.types.is_integer(arrow_type):
        if arrow_type in (
            _pa.int8(),
            _pa.int16(),
            _pa.int32(),
            _pa.uint8(),
            _pa.uint16(),
        ):
            return "INTEGER"
        return "BIGINT"
    if arrow_type == _pa.float32():
        return "REAL"
    if _pa.types.is_floating(arrow_type):
        return "DOUBLE PRECISION"
    if _pa.types.is_string(arrow_type) or _pa.types.is_large_string(arrow_type):
        return "TEXT"
    if _pa.types.is_binary(arrow_type) or _pa.types.is_large_binary(arrow_type):
        return "BYTEA"
    if arrow_type == _pa.date32():
        return "DATE"
    if _pa.types.is_timestamp(arrow_type):
        return "TIMESTAMPTZ" if arrow_type.tz is not None else "TIMESTAMP"
    return None


def _arrow_type_to_pg_sql(arrow_type: pa.DataType) -> str:
    """Map an Arrow DataType to a PostgreSQL SQL type string for CREATE TABLE.

    Args:
        arrow_type: The Arrow DataType to convert.

    Returns:
        A PostgreSQL SQL type string (e.g. ``"TEXT"``, ``"BIGINT"``).

    Raises:
        ValueError: If PostgreSQL has no column type here for ``arrow_type``:
            array columns (``pa.large_list(...)``) are read-only from existing
            tables, and there is no fallback to TEXT for any other type
            (ITL-1162).
    """
    import pyarrow as _pa

    sql_type = _pg_sql_type(arrow_type)
    if sql_type is not None:
        return sql_type
    if _pa.types.is_large_list(arrow_type) or _pa.types.is_list(arrow_type):
        raise ValueError(
            f"Arrow type {arrow_type!r} (list/array) is not supported for "
            "CREATE TABLE. Array columns can only be read from existing tables."
        )
    raise ValueError(
        f"Arrow type {arrow_type!r} is not supported for CREATE TABLE: "
        "PostgreSQL has no column type for it here."
    )


def _pg_unstorable_reason(arrow_type: pa.DataType) -> str | None:
    """Say why PostgreSQL cannot store a column of ``arrow_type``, or ``None`` when it can.

    A type is stored when the column type it is written as reads back as the same
    type in its large variant (``_pg_type_to_arrow``): ``bool``, ``int32``,
    ``int64``, ``float``, ``double``, ``large_string``, ``large_binary``,
    ``date32``, ``timestamp[us]`` and ``timestamp[us, tz=UTC]``.

    Args:
        arrow_type: The column's Arrow type.

    Returns:
        A short reason, or ``None`` when PostgreSQL stores the type.
    """
    from orcapod.utils.arrow_utils import normalize_to_large_types

    arrow_type = normalize_to_large_types(arrow_type, keep_null=True)
    sql_type = _pg_sql_type(arrow_type)
    if sql_type is None:
        return "PostgreSQL has no column type for it here"
    read_back = _pg_type_to_arrow(sql_type.lower(), sql_type.lower())
    if read_back != arrow_type:
        return f"PostgreSQL stores it as {sql_type}, which reads back as {read_back}"
    return None


def _coerce_pg_value(value: Any, arrow_type: "pa.DataType") -> Any:
    """Coerce a psycopg driver value to match the target Arrow type.

    Args:
        value: Raw value from the psycopg cursor.
        arrow_type: The Arrow type the value will be stored as.

    Returns:
        A Python value compatible with ``pa.array(..., type=arrow_type)``.
    """
    import pyarrow as _pa

    if value is None:
        return None
    # psycopg returns uuid columns as uuid.UUID objects; binary(16) needs raw bytes
    if arrow_type == _pa.binary(16) and isinstance(value, uuid.UUID):
        return value.bytes
    return value


def _require_persistent_store_schema(schema: str, temporary: object) -> None:
    """Refuse a store namespace that would disappear with a PostgreSQL session."""
    # PostgreSQL's namespace checks omit the current session's temporary
    # TOAST namespace, whose name uses this reserved system prefix.
    if temporary or schema.startswith("pg_toast_temp_"):
        raise OrcapodDatabaseError(
            f"Cannot use temporary PostgreSQL schema {schema!r} for a connector store"
        )


def _resolve_column_type_lookup(
    query: str,
    connector: "PostgreSQLConnector",
) -> dict[str, ColumnInfo]:
    """Parse the FROM clause of query to find the source table, then return
    a column-name → column info (Arrow type and nullability) dict from
    get_column_info.

    Returns an empty dict if no single unambiguous table can be identified,
    causing iter_batches to fall back to pa.large_string() for all columns.

    Args:
        query: SQL query string.
        connector: The connector to call get_column_info on.

    Returns:
        Dict mapping column name to its ``ColumnInfo``.
    """
    # Be conservative: only resolve types when we can unambiguously identify
    # a single source table. For multi-table queries (JOINs, comma-separated
    # tables, multiple FROM clauses, subqueries, etc.) return {} so callers
    # fall back to treating all columns as pa.large_string().

    match = match_direct_projection(query)
    if match is None:
        if re.search(r"\bJOIN\b", query, re.IGNORECASE):
            return {}
        # A non-projection is ambiguous if it has several FROM clauses.
        from_matches = list(SQL_FROM_TABLE.finditer(query))
        if len(from_matches) != 1:
            return {}
        match = from_matches[0]
    table_name = _normalize_pg_identifier(match["table"])

    # Inspect the text after the table name up to the next major SQL clause.
    # A comma before the clause boundary means comma-joined tables ("FROM a, b").
    from_tail = query[match.end() :]
    clause_boundary = re.search(
        r"\b(WHERE|GROUP\s+BY|ORDER\s+BY|LIMIT|OFFSET|HAVING|UNION|EXCEPT|INTERSECT)\b",
        from_tail,
        re.IGNORECASE,
    )
    if clause_boundary:
        from_tail = from_tail[: clause_boundary.start()]

    if "," in from_tail:
        return {}

    namespace = match["schema"]
    columns = (
        connector.get_column_info(table_name)
        if namespace is None
        else connector.get_column_info(
            table_name, schema=_normalize_pg_identifier(namespace)
        )
    )
    return {ci.name: ci for ci in columns}


def _normalize_pg_identifier(identifier: str) -> str:
    """Resolve a parsed PostgreSQL identifier as the server would."""
    if identifier.startswith('"'):
        return unquote_sql_identifier(identifier)
    return identifier.translate(
        str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")
    )


def _field_has_metadata(field: pa.Field) -> bool:
    """Return True if ``field`` or any nested child carries Arrow metadata.

    Recursively walks struct and list type trees so that metadata on child
    fields is detected and not silently dropped.

    Args:
        field: The Arrow field to inspect.

    Returns:
        True if the field or any descendant carries field metadata or is an
        Arrow extension type; False otherwise.
    """
    import pyarrow as _pa  # noqa: PLC0415

    if isinstance(field.type, _pa.ExtensionType) or field.metadata:
        return True
    if _pa.types.is_struct(field.type):
        return any(
            _field_has_metadata(field.type.field(i))
            for i in range(field.type.num_fields)
        )
    if (
        _pa.types.is_list(field.type)
        or _pa.types.is_large_list(field.type)
        or _pa.types.is_fixed_size_list(field.type)
    ):
        return _field_has_metadata(field.type.value_field)
    return False


def _parse_dsn(dsn: str) -> list[psycopg.pq.ConninfoOption]:
    """Parse a libpq DSN without echoing invalid input in an error."""
    from psycopg import OperationalError, ProgrammingError, pq

    try:
        return pq.Conninfo.parse(dsn.encode())
    except (OperationalError, UnicodeError):
        pass
    raise ProgrammingError("Invalid PostgreSQL connection string.")


# Reader-owned libpq parameters (ITL-2143; docs/dev/specs/itl-2143-postgres-dsn-credentials.md):
# a saved connection string says where to connect, never who the reader is or how
# they prove it. Each is omitted on save and refused on load.
_DSN_SECRET_KEYS = frozenset(
    {
        "password",
        "sslpassword",
        "oauth_client_secret",
        "scram_client_key",
        "scram_server_key",
    }
)
# Settings that hold no secret but choose or control the reader's credential.
_DSN_CREDENTIAL_SOURCE_KEYS = frozenset(
    {
        "passfile",
        "service",
        "servicefile",
        "sslcert",
        "sslkey",
        "sslcertmode",
        "krbsrvname",
        "gsslib",
        "gssdelegation",
        "oauth_issuer",
        "oauth_client_id",
        "oauth_scope",
        "sslkeylogfile",
    }
)
_DSN_READER_OWNED_KEYS = _DSN_SECRET_KEYS | _DSN_CREDENTIAL_SOURCE_KEYS


def _dsn_options(dsn: str) -> dict[str, Any] | None:
    """Return the parameters psycopg reads from the whole string.

    ``None`` when the string cannot be checked: it holds a NUL (libpq stops there) or
    psycopg cannot parse it. Raises ``ImportError`` when psycopg is unavailable.
    """
    if "\0" in dsn:
        return None
    from psycopg import Error
    from psycopg.conninfo import conninfo_to_dict

    try:
        return conninfo_to_dict(dsn)
    except (Error, UnicodeError):
        return None


def _dsn_for_save(dsn: str) -> str:
    """Omit reader-owned parameters when psycopg can parse the full string."""
    try:
        options = _dsn_options(dsn)
    except ImportError:
        return dsn
    if options is None or _DSN_READER_OWNED_KEYS.isdisjoint(options):
        return dsn
    from psycopg.conninfo import make_conninfo

    return make_conninfo(
        "",
        **{
            key: value
            for key, value in options.items()
            if key not in _DSN_READER_OWNED_KEYS
        },
    )


def dsn_may_hold_secret(dsn: str) -> bool:
    """Say whether a connection string holds, or may hold, a reader-owned parameter.

    True when psycopg parses the full string and finds a top-level secret
    (`password`, `sslpassword`, `oauth_client_secret`, `scram_client_key`,
    `scram_server_key`) or a setting that chooses or controls a credential
    (`passfile`, `service`, `servicefile`, `sslcert`, `sslkey`, `sslcertmode`,
    `krbsrvname`, `gsslib`, `gssdelegation`, `oauth_issuer`, `oauth_client_id`,
    `oauth_scope`, `sslkeylogfile`), and also when the string cannot be checked (it
    holds a NUL, which libpq stops at, or psycopg cannot parse it). False when
    psycopg is unavailable: no connection can be opened then.

    Args:
        dsn: A libpq connection string or URI.

    Returns:
        Whether the string must not be used to connect on a reader's behalf.
    """
    try:
        options = _dsn_options(dsn)
    except ImportError:
        return False
    return options is None or not _DSN_READER_OWNED_KEYS.isdisjoint(options)


def refuse_saved_dsn(dsn: str) -> None:
    """Refuse a saved connection string that chooses or holds the reader's credential.

    The error names the reader-owned parameters found, sorted, and never a value or
    any other part of the string. Nothing is refused when psycopg is unavailable: no
    connection can be opened then.

    Args:
        dsn: A connection string read from a saved configuration.

    Raises:
        SavedCredentialError: If the string holds a reader-owned parameter, or
            cannot be checked.
    """
    try:
        options = _dsn_options(dsn)
    except ImportError:
        return
    if options is None:
        raise SavedCredentialError(
            "the saved PostgreSQL connection string cannot be checked for "
            "credentials (it cannot be parsed); bind your own source, or pass your "
            "own database, built with your own connection string"
        )
    found = sorted(_DSN_READER_OWNED_KEYS.intersection(options))
    if found:
        names = ", ".join(repr(name) for name in found)
        raise SavedCredentialError(
            f"the saved PostgreSQL connection string sets {names}, which a saved "
            "job never holds: a password, key or credential source is the reader's "
            "own. Remove them from the saved file and supply credentials from your "
            "own environment (PGPASSWORD, PGPASSFILE, PGSERVICE, PGSERVICEFILE, "
            "PGSSLCERT, PGSSLKEY, a password file or a service file), or bind your "
            "own source"
        )


def _psycopg_server(dsn: str) -> tuple[str, str]:
    """Return the ``host`` and ``hostaddr`` psycopg reads for ``dsn``, now.

    Each from the DSN, else from ``PGHOST`` / ``PGHOSTADDR`` (a service file is
    libpq's, and psycopg does not read it), ``""`` when neither gives one. psycopg
    decides from these whether it resolves the host itself.
    """
    given = {
        option.keyword.decode(): option.val.decode()
        for option in _parse_dsn(dsn)
        if option.val is not None
    }

    def supplied(key: str, envvar: str) -> str:
        return str((given[key] if key in given else os.environ.get(envvar)) or "")

    return supplied("host", "PGHOST"), supplied("hostaddr", "PGHOSTADDR")


# ---------------------------------------------------------------------------
# PostgreSQLConnector
# ---------------------------------------------------------------------------


class PostgreSQLConnector:
    """DBConnectorProtocol implementation backed by psycopg3 (psycopg).

    Holds a single psycopg.Connection opened at construction time.
    Thread-safe via an internal threading.RLock.

    Uses named server-side cursors in iter_batches so PostgreSQL streams
    results row-by-row rather than buffering the full result set.

    Args:
        dsn: libpq connection string.
            URI form: ``"postgresql://user:pass@host:5432/dbname"``
            Keyword form: ``"host=localhost dbname=mydb user=alice"``
    """

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        # The host and hostaddr psycopg reads for this connection (the DSN, else
        # PGHOST / PGHOSTADDR), taken when it connects: ``given_server`` must not
        # read an environment changed since (ITL-1267).
        self._psycopg_server = _psycopg_server(dsn)
        self._conn: Any = psycopg.connect(dsn, autocommit=False)
        self._lock = threading.RLock()  # RLock required: iter_batches → _resolve_column_type_lookup → get_column_info re-enters the lock
        self._cursor_seq = itertools.count()
        self._store_transaction_active = False

    # ── Internal helpers ──────────────────────────────────────────────────────

    def _require_open(self) -> Any:
        """Return the open connection or raise RuntimeError if closed."""
        if self._conn is None:
            raise RuntimeError("PostgreSQLConnector is closed")
        return self._conn

    def _receipt_store_identity(self) -> tuple[str, int, str]:
        """Group connections that report the same endpoint and database name."""
        with self._lock:
            conn = cast("psycopg.Connection[tuple[object, ...]]", self._require_open())
            info = conn.info
            return info.hostaddr or info.host, info.port, info.dbname

    def _has_committed_record(
        self, table: tuple[str | None, str], id_column: str, record_id: bytes
    ) -> bool:
        """Confirm a peer's commit on this writer's session using the record ID."""
        from psycopg import sql as pg_sql

        schema, name = table
        assert schema is not None
        query = pg_sql.SQL("SELECT 1 FROM {} WHERE {} = %s LIMIT 1").format(
            pg_sql.Identifier(schema.replace("%", "%%"), name.replace("%", "%%")),
            pg_sql.Identifier(id_column.replace("%", "%%")),
        )
        with self._lock:
            conn = cast("psycopg.Connection[tuple[object, ...]]", self._require_open())
            try:
                with conn.transaction(force_rollback=True), conn.cursor() as cur:
                    _ = cur.execute(query, (record_id,))
                    return cur.fetchone() is not None
            except psycopg.Error:
                # Without confirmation the job can still retry its ordinary flush.
                return False

    @staticmethod
    def _validate_table_name(table_name: str) -> None:
        """Raise ValueError if table_name contains a double-quote character."""
        if '"' in table_name:
            raise ValueError(
                f"Table name {table_name!r} contains an invalid double-quote character."
            )

    # ── Schema introspection ──────────────────────────────────────────────────

    def get_table_names(self) -> list[str]:
        """Return all user table names in this database (sorted, excludes views)."""
        with self._lock:
            conn = self._require_open()
            with conn.transaction(force_rollback=True), conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT table_name
                    FROM information_schema.tables
                    WHERE table_schema = current_schema()
                      AND table_type = 'BASE TABLE'
                    ORDER BY table_name
                    """
                )
                return [row[0] for row in cur.fetchall()]

    def get_store_table_paths(
        self, name: str, *, exact: bool = False, schema: str | None = None
    ) -> list[tuple[str, str, str]]:
        """Return registered record tables matching a physical name or prefix."""
        from psycopg import sql as pg_sql

        conn = cast("psycopg.Connection[tuple[object, ...]]", self._require_open())
        # Rolling back the read scope also releases its catalog lock when
        # psycopg uses a savepoint inside a caller-owned transaction.
        with self._lock, conn.transaction(force_rollback=True), conn.cursor() as cur:
            _ = cur.execute(
                """
                SELECT ns.nspname, ns.oid,
                       ns.oid = pg_my_temp_schema() OR pg_is_other_temp_schema(ns.oid),
                       rel.oid IS NOT NULL
                FROM pg_catalog.pg_namespace AS ns
                LEFT JOIN pg_catalog.pg_class AS rel ON rel.relnamespace = ns.oid
                  AND rel.relname = %s AND rel.relkind = 'r'
                WHERE ns.nspname = COALESCE(%s, current_schema())
                """,
                (STORE_PATH_CATALOG, schema),
            )
            row = cur.fetchone()
            if row is None:
                return []
            schema = cast(str, row[0])
            _require_persistent_store_schema(schema, row[2])
            if not row[3]:
                return []
            # Psycopg scans percent signs even inside quoted identifiers when
            # the statement also has bound parameters.
            catalog = pg_sql.Identifier(schema.replace("%", "%%"), STORE_PATH_CATALOG)
            match = pg_sql.SQL("= %s" if exact else "LIKE %s ESCAPE '!'")
            _ = cur.execute(
                pg_sql.SQL("""
                    SELECT paths.table_name, paths.entry_value, paths.layout_version,
                           physical.oid IS NOT NULL
                    FROM {catalog} AS paths
                    LEFT JOIN pg_catalog.pg_class AS physical ON physical.relname = paths.table_name
                      AND physical.relnamespace = %s AND physical.relkind IN ('r', 'p')
                    WHERE paths.table_name {match}
                      AND paths.entry_kind = %s AND paths.entry_name = ''
                    """).format(catalog=catalog, match=match),
                (
                    row[1],
                    name if exact else catalog_name_pattern(name),
                    TABLE_PATH_ENTRY_KIND,
                ),
            )
            paths: list[tuple[str, str, str]] = []
            for table_name, path_json, version, exists in cast(
                "list[tuple[str, str, int, bool]]", cur.fetchall()
            ):
                if exists:
                    require_catalog_layout(table_name, version)
                    paths.append((schema, table_name, path_json))
            return paths

    def get_current_store_schema(self) -> str:
        """Return the persistent schema selected for connector stores."""
        conn = cast("psycopg.Connection[tuple[object, ...]]", self._require_open())
        with self._lock, conn.transaction(force_rollback=True), conn.cursor() as cur:
            _ = cur.execute(
                """
                SELECT ns.nspname,
                       ns.oid = pg_my_temp_schema() OR pg_is_other_temp_schema(ns.oid)
                FROM pg_catalog.pg_namespace AS ns
                WHERE ns.nspname = current_schema()
                """
            )
            row = cur.fetchone()
            if row is None:
                raise OrcapodDatabaseError("PostgreSQL has no current schema")
            schema = cast(str, row[0])
            _require_persistent_store_schema(schema, row[1])
            return schema

    def get_publisher_identity(self) -> str | None:
        """Return the authenticated PostgreSQL session user."""
        conn = cast("psycopg.Connection[tuple[str]]", self._require_open())
        with self._lock, conn.transaction(force_rollback=True), conn.cursor() as cur:
            _ = cur.execute("SELECT SESSION_USER")
            row = cur.fetchone()
            return None if row is None else row[0]

    def existing_record_ids(
        self,
        table_name: str,
        id_column: str,
        ids: set[bytes],
        *,
        schema: str | None = None,
    ) -> set[bytes]:
        """Look up existing record IDs using the table's primary key."""
        from psycopg import sql

        relation = (table_name,) if schema is None else (schema, table_name)
        table = sql.Identifier(*(part.replace("%", "%%") for part in relation))
        column = sql.Identifier(id_column.replace("%", "%%"))
        conn = cast("psycopg.Connection[tuple[object, ...]]", self._require_open())
        with self._lock, conn.transaction(force_rollback=True), conn.cursor() as cur:
            _ = cur.execute(
                sql.SQL(
                    "SELECT {id} FROM {table} WHERE {id} = ANY(%s::bytea[])"
                ).format(id=column, table=table),
                (list(ids),),
            )
            return {cast(bytes, row[0]) for row in cur}

    def insert_store_records(
        self,
        table_name: str,
        records: pa.Table,
        id_column: str,
        *,
        skip_duplicates: bool,
        schema: str,
    ) -> None:
        """Insert rows, skipping only ID conflicts at commit in either mode."""
        self.upsert_records(table_name, records, id_column, True, schema=schema)

    @contextmanager
    def store_table_transaction(
        self, table_name: str, path_json: str, *, schema: str
    ) -> Iterator[tuple[str, bool]]:
        """Register and write a record table, yielding whether it already exists."""
        from psycopg import sql as pg_sql

        with self._lock:
            conn = cast("psycopg.Connection[tuple[object, ...]]", self._require_open())
            self._store_transaction_active = True
            try:
                with conn.cursor() as cur:
                    # Serialize registrations in this schema, including when the
                    # catalog does not exist yet. 0x4F524341 is the Orcapod lock key.
                    _ = cur.execute(
                        """
                        SELECT oid = pg_my_temp_schema() OR pg_is_other_temp_schema(oid),
                               pg_advisory_xact_lock(%s, oid::integer)
                        FROM pg_catalog.pg_namespace WHERE nspname = %s
                        """,
                        (0x4F524341, schema),
                    )
                    location = cur.fetchone()
                    if location is None:
                        raise OrcapodDatabaseError(
                            f"PostgreSQL store schema {schema!r} no longer exists"
                        )
                    _require_persistent_store_schema(schema, location[0])
                    catalog = pg_sql.Identifier(schema, STORE_PATH_CATALOG)
                    fields = pg_sql.SQL(STORE_PATH_CATALOG_FIELDS).format(
                        layout_version=pg_sql.Literal(STORE_PATH_LAYOUT_VERSION)
                    )
                    _ = cur.execute(
                        pg_sql.SQL("CREATE TABLE IF NOT EXISTS {} {}").format(
                            catalog, fields
                        )
                    )
                    catalog = pg_sql.Identifier(
                        schema.replace("%", "%%"), STORE_PATH_CATALOG
                    )
                    _ = cur.execute(
                        pg_sql.SQL("""
                            SELECT entry_value, layout_version FROM {}
                            WHERE table_name = %s AND entry_kind = %s AND entry_name = ''
                            """).format(catalog),
                        (table_name, TABLE_PATH_ENTRY_KIND),
                    )
                    row = cur.fetchone()
                    if row is not None:
                        require_catalog_layout(table_name, row[1])
                    _ = cur.execute(
                        """
                        SELECT rel.relkind FROM pg_catalog.pg_class AS rel
                        JOIN pg_catalog.pg_namespace AS ns ON ns.oid = rel.relnamespace
                        WHERE ns.nspname = %s AND rel.relname = %s
                        """,
                        (schema, table_name),
                    )
                    physical = cur.fetchone()
                    if physical is not None and physical[0] not in ("r", "p"):
                        raise OrcapodDatabaseError(
                            f"Relation {table_name!r} is not a record table"
                        )
                    require_catalog_pair(
                        table_name,
                        physical is not None,
                        cast(str, row[0]) if row else None,
                        path_json,
                    )
                    if row is None:
                        _ = cur.execute(
                            pg_sql.SQL("""
                                INSERT INTO {} (table_name, entry_kind, entry_name, entry_value, layout_version)
                                VALUES (%s, %s, '', %s, %s)
                                """).format(catalog),
                            (
                                table_name,
                                TABLE_PATH_ENTRY_KIND,
                                path_json,
                                STORE_PATH_LAYOUT_VERSION,
                            ),
                        )
                yield schema, physical is not None
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
            finally:
                self._store_transaction_active = False

    def current_location(self) -> tuple[str, int, str, str]:
        """Return the server, database and schema the connection reached.

        ``(host, port, current_database(), current_schema())``: where the connector
        finds its tables. The host and port are what libpq reports for the live
        connection (``PQhost``, ``PQport``): the host name or IP address as given
        (with ``host`` and ``hostaddr`` both given, the host; ``given_server`` tells
        that case apart), or the directory of a Unix-domain socket; the port is the
        one used (when the DSN gives none, a service file's, else ``PGPORT``, else
        libpq's compiled default). Never the resolved address, the user, the password
        or any other connection parameter (ITL-1267).

        Returns:
            The host, the port, the database and the schema.

        Raises:
            ValueError: If the connection has no current schema.
        """
        with self._lock:
            conn = self._require_open()
            host, port = conn.info.host, conn.info.port
            with conn.transaction(force_rollback=True), conn.cursor() as cur:
                cur.execute("SELECT current_database(), current_schema()")
                row = cur.fetchone()
        if row is None or row[0] is None or row[1] is None:
            raise ValueError("the PostgreSQL connection has no current schema")
        return str(host), int(port), str(row[0]), str(row[1])

    def given_server(self) -> tuple[str, str]:
        """Return the ``host`` and the user's ``hostaddr`` of the connection.

        libpq takes each parameter from the DSN, else from a service file, else from
        the environment (``PGHOST``, ``PGHOSTADDR``); the connection reports what it
        took (its parameters), so the host and the address returned are the ones the
        connection used, wherever they came from. One address is not the user's:
        psycopg resolves a single host of the DSN or the environment itself (not a
        Unix-socket directory, and only when neither gives a ``hostaddr``) and passes
        the address it reached as ``hostaddr``, which overrides a service file's.
        That address is dropped (``""``) when the host the connection reports is the
        host psycopg resolved; when a service file's host overrode the environment's,
        the connection was sent to the environment host's address, which is
        returned. A value may be a comma-separated list (``host=a,b``,
        ``postgresql://a:5432,b:5433/db``): libpq then connects to the first server
        that answers. psycopg splits such a list of the DSN or the environment into
        one attempt per server, so that list is returned as given.

        This relies on one psycopg behaviour, that of ``Connection.connect`` in
        psycopg 3.1.17 and later (earlier releases passed the DSN to libpq
        unchanged): a single host name of the DSN or ``PGHOST``, with no
        ``hostaddr`` there, is resolved by psycopg and passed to libpq as
        ``hostaddr`` (``TestPsycopgResolvesTheHost`` pins it).

        What psycopg read from the DSN and the environment is taken when the
        connector connected, so a later change of ``PGHOST`` or ``PGHOSTADDR``
        changes nothing here; the host and the address are what the connection
        reports.

        Returns:
            The host and the host address, each ``""`` when there is none.
        """
        host, hostaddr = self._psycopg_server
        if "," in host or "," in hostaddr:
            return host, hostaddr
        with self._lock:
            reported = self._require_open().info.get_parameters()
        used_host = str(reported.get("host", ""))
        used_hostaddr = str(reported.get("hostaddr", ""))
        resolved_by_psycopg = (
            bool(host)
            and not hostaddr
            and not host.startswith("/")
            and host[1:2] != ":"  # a Windows socket directory, as psycopg tests it
        )
        if resolved_by_psycopg and used_host == host:
            used_hostaddr = ""
        return used_host, used_hostaddr

    def get_pk_columns(self, table_name: str) -> list[str]:
        """Return primary-key column names in key-sequence order."""
        self._require_table_name(table_name)
        with self._lock:
            conn = self._require_open()
            self._validate_table_name(table_name)
            with conn.transaction(force_rollback=True), conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT kcu.column_name
                    FROM information_schema.key_column_usage kcu
                    JOIN information_schema.table_constraints tc
                      ON kcu.constraint_name = tc.constraint_name
                     AND kcu.table_schema    = tc.table_schema
                     AND kcu.table_name      = tc.table_name
                    WHERE tc.constraint_type = 'PRIMARY KEY'
                      AND kcu.table_schema   = current_schema()
                      AND kcu.table_name     = %s
                    ORDER BY kcu.ordinal_position
                    """,
                    (table_name,),
                )
                return [row[0] for row in cur.fetchall()]

    def get_column_info(
        self, table_name: str, *, schema: str | None = None
    ) -> list[ColumnInfo]:
        """Return column metadata with Arrow-mapped types."""
        self._require_table_name(table_name)
        with self._lock:
            conn = self._require_open()
            with conn.transaction(force_rollback=True), conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT column_name, data_type, udt_name, is_nullable
                    FROM information_schema.columns
                    WHERE table_schema = COALESCE(%s, current_schema())
                      AND table_name   = %s
                    ORDER BY ordinal_position
                    """,
                    (schema, table_name),
                )
                return [
                    ColumnInfo(
                        name=row[0],
                        arrow_type=_pg_type_to_arrow(row[1], row[2]),
                        nullable=(row[3].upper() == "YES"),
                    )
                    for row in cur.fetchall()
                ]

    # ── Read ──────────────────────────────────────────────────────────────────

    def iter_batches(
        self,
        query: str,
        params: Any = None,
        batch_size: int = 1000,
    ) -> Iterator[pa.RecordBatch]:
        """Execute a query and yield results as Arrow RecordBatches."""
        import pyarrow as _pa

        # Open a *dedicated* connection for this generator so that concurrent
        # writes on self._conn (which commit/rollback their own transactions)
        # cannot invalidate the server-side cursor portal mid-stream.  The
        # dedicated connection is fully closed in the finally block regardless
        # of how the generator is consumed or abandoned.
        #
        # NOTE: Named server-side cursors hold an open portal on the PostgreSQL
        # server until explicitly closed. The `finally: cur.close()` handles
        # normal exhaustion and explicit `.close()` on the generator. However,
        # if callers abandon the generator without calling `.close()`, the
        # portal persists until Python GC runs. To avoid accumulating open
        # portals, callers should exhaust the iterator or use:
        # `with contextlib.closing(connector.iter_batches(...)) as it: ...`
        with self._lock:
            self._require_open()  # raise early if the connector is already closed
            dsn = self._dsn

        read_conn = psycopg.connect(dsn, autocommit=False)
        cursor_name = f"orcapod_{next(self._cursor_seq)}"
        cur = read_conn.cursor(name=cursor_name)

        try:
            cur.execute(query, params)
            if cur.description is None:
                return
            col_names = [d.name for d in cur.description]
            infos = _resolve_column_type_lookup(query, self)
            arrow_types = [
                infos[n].arrow_type if n in infos else _pa.large_string()
                for n in col_names
            ]
            # A column created NOT NULL reads back non-null (ITL-1276), only as a
            # direct projection of its table (an outer join can give it nulls).
            direct = is_direct_projection(query)
            schema = _pa.schema(
                [
                    _pa.field(
                        n, t, infos[n].nullable or not direct if n in infos else True
                    )
                    for n, t in zip(col_names, arrow_types)
                ]
            )
            rows = cur.fetchmany(batch_size)

            while rows:
                arrays = [
                    _pa.array([_coerce_pg_value(r[i], t) for r in rows], type=t)
                    for i, t in enumerate(arrow_types)
                ]
                yield _pa.RecordBatch.from_arrays(arrays, schema=schema)
                rows = cur.fetchmany(batch_size)
        finally:
            cur.close()
            try:
                read_conn.rollback()
            except Exception:
                pass
            read_conn.close()

    # ── Write ─────────────────────────────────────────────────────────────────

    def create_table_if_not_exists(
        self,
        table_name: str,
        columns: list[ColumnInfo],
        pk_column: str,
        *,
        schema: str | None = None,
    ) -> None:
        """Create a table with the given columns if it does not already exist."""
        self._require_table_name(table_name)
        col_names = [col.name for col in columns]
        if pk_column not in col_names:
            raise ValueError(
                f"pk_column {pk_column!r} not found in columns: {col_names}"
            )
        with self._lock:
            conn = self._require_open()
            self._validate_table_name(table_name)
            col_defs = []
            for col in columns:
                pg_type = _arrow_type_to_pg_sql(col.arrow_type)
                not_null = " NOT NULL" if not col.nullable else ""
                pk = " PRIMARY KEY" if col.name == pk_column else ""
                escaped = col.name.replace('"', '""')
                col_defs.append(f'    "{escaped}" {pg_type}{not_null}{pk}')
            ddl = f"CREATE TABLE IF NOT EXISTS {sql_table_identifier(table_name, schema)} (\n"
            ddl += ",\n".join(col_defs)
            ddl += "\n)"
            try:
                with conn.cursor() as cur:
                    cur.execute(ddl)
                if not self._store_transaction_active:
                    conn.commit()
            except Exception:
                if not self._store_transaction_active:
                    conn.rollback()
                raise

    def upsert_records(
        self,
        table_name: str,
        records: pa.Table,
        id_column: str,
        skip_existing: bool = False,
        *,
        schema: str | None = None,
    ) -> None:
        """Write records to a table using upsert semantics."""
        self._require_table_name(table_name)
        with self._lock:
            conn = self._require_open()
            self._validate_table_name(table_name)
            cols = list(records.column_names)
            col_list = ", ".join('"' + c.replace('"', '""') + '"' for c in cols)
            placeholders = ", ".join("%s" for _ in cols)

            escaped_id = id_column.replace('"', '""')
            if skip_existing:
                conflict_clause = f'ON CONFLICT ("{escaped_id}") DO NOTHING'
            else:
                non_pk_cols = [c for c in cols if c != id_column]
                if non_pk_cols:
                    set_parts = []
                    for c in non_pk_cols:
                        ec = c.replace('"', '""')
                        set_parts.append(f'"{ec}" = EXCLUDED."{ec}"')
                    set_clause = ", ".join(set_parts)
                    conflict_clause = (
                        f'ON CONFLICT ("{escaped_id}") DO UPDATE SET {set_clause}'
                    )
                else:
                    conflict_clause = f'ON CONFLICT ("{escaped_id}") DO NOTHING'

            target = sql_table_identifier(table_name, schema)
            if schema is not None:
                target = target.replace("%", "%%")
            sql = (
                f"INSERT INTO {target} ({col_list}) VALUES ({placeholders}) "
                f"{conflict_clause}"
            )
            rows_iter = (tuple(row[c] for c in cols) for row in records.to_pylist())
            try:
                with conn.cursor() as cur:
                    cur.executemany(sql, rows_iter)
                if not self._store_transaction_active:
                    conn.commit()
            except Exception:
                if not self._store_transaction_active:
                    conn.rollback()
                raise

    @property
    def keeps_field_metadata(self) -> bool:
        """Whether this connector keeps Arrow field metadata: it does not (ITL-1019)."""
        return False

    def unstorable_column_reason(
        self, name: str, arrow_type: pa.DataType, *, primary_key: bool
    ) -> str | None:
        """Say why PostgreSQL cannot store a column, or ``None`` when it can (ITL-1162).

        PostgreSQL stores a column only when it reads it back as written:
        ``bool``, ``int32``, ``int64``, ``float``, ``double``, ``large_string``,
        ``large_binary``, ``date32``, ``timestamp[us]`` and
        ``timestamp[us, tz=UTC]`` (``string`` and ``binary`` read back in their
        large variants). Other integer widths, and timestamps of another unit or
        time zone, read back as another type, and lists, structs and extension types have no column type here.
        A name longer than 63 bytes (UTF-8) is refused: PostgreSQL truncates it,
        so it would read back as another name. So is a system column name
        (``xmin``, ``ctid``, ...). The key role does not matter.

        Args:
            name: The column's name.
            arrow_type: The column's Arrow type.
            primary_key: Whether the column is the table's primary key.

        Returns:
            A short reason, or ``None`` when PostgreSQL stores the column.
        """
        if name in _PG_SYSTEM_COLUMNS:
            return f"PostgreSQL reserves {name!r} as a system column name"
        size = len(name.encode("utf-8"))
        if size > _PG_MAX_IDENTIFIER_BYTES:
            return (
                f"PostgreSQL truncates a column name to {_PG_MAX_IDENTIFIER_BYTES} "
                f"bytes, and this name has {size}"
            )
        return _pg_unstorable_reason(arrow_type)

    def unstorable_table_name_reason(self, table_name: str) -> str | None:
        """Say why PostgreSQL cannot hold a table of this name, or ``None`` (ITL-1162).

        PostgreSQL truncates a name longer than 63 bytes (UTF-8), so two such
        names with the same first 63 bytes would be one table.

        Args:
            table_name: The table name.

        Returns:
            A short reason, or ``None`` when PostgreSQL holds the name.
        """
        size = len(table_name.encode("utf-8"))
        if size > _PG_MAX_IDENTIFIER_BYTES:
            return (
                f"PostgreSQL truncates a table name to {_PG_MAX_IDENTIFIER_BYTES} "
                f"bytes, and this name has {size}"
            )
        return None

    def _require_table_name(self, table_name: str) -> None:
        """Refuse a table name PostgreSQL would truncate, before it is sent."""
        reason = self.unstorable_table_name_reason(table_name)
        if reason is not None:
            raise UnstorableTableNameError(
                database_kind=type(self).__name__, table_name=table_name, reason=reason
            )

    def validate_records(self, records: pa.Table) -> None:
        """Reject tables carrying any Arrow field or schema metadata.

        ``PostgreSQLConnector`` does not preserve Arrow field or schema metadata
        across read/write cycles — any metadata present would be silently lost.
        This includes Arrow extension types, which encode their identity in field
        metadata and would be demoted to their plain storage type on read.
        Nested field metadata (inside struct or list columns) is also detected.

        Args:
            records: Arrow table to validate.

        Raises:
            ValueError: If any field (or any nested child field) carries
                metadata, or if the schema itself carries metadata.
        """
        problem_fields = [f.name for f in records.schema if _field_has_metadata(f)]
        has_schema_meta = bool(records.schema.metadata)
        if problem_fields or has_schema_meta:
            parts: list[str] = []
            if problem_fields:
                fields_str = ", ".join(repr(n) for n in problem_fields)
                parts.append(f"fields with metadata: {fields_str}")
            if has_schema_meta:
                parts.append("schema-level metadata")
            raise ValueError(
                f"PostgreSQLConnector does not preserve Arrow metadata "
                f"({', '.join(parts)})."
            )

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    def close(self) -> None:
        """Close the database connection. Idempotent."""
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    def __enter__(self) -> PostgreSQLConnector:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    # ── Serialization ─────────────────────────────────────────────────────────

    def to_config(self) -> dict[str, Any]:
        """Serialize libpq connection settings.

        When psycopg parses the full DSN, omit every reader-owned parameter (a
        secret such as `password`, or a setting that chooses or controls a
        credential, such as `passfile`, `service` or `sslkey`; ITL-2143) and
        serialize the remaining settings. Save the original DSN verbatim if
        psycopg is unavailable, the full DSN cannot be parsed, or none of those
        parameters is present; ``from_config`` refuses a string it cannot check.
        """
        return self.config_for_resave(
            {"connector_type": "postgresql", "dsn": self._dsn}
        )

    @classmethod
    def config_for_resave(cls, config: dict[str, Any]) -> dict[str, Any]:
        """Apply the connection string save policy to a retained config."""
        dsn: object = config.get("dsn")
        if not isinstance(dsn, str):
            return config
        return {**config, "dsn": _dsn_for_save(dsn)}

    @classmethod
    def from_config(cls, config: dict[str, Any]) -> PostgreSQLConnector:
        """Reconstruct a PostgreSQLConnector from a config dict.

        Raises:
            ValueError: If the config is not a PostgreSQL connector's.
            SavedCredentialError: If the saved connection string holds a
                reader-owned parameter (ITL-2143) or cannot be checked, before
                anything connects.
        """
        if config.get("connector_type") != "postgresql":
            raise ValueError(
                f"Expected connector_type 'postgresql', got "
                f"{config.get('connector_type')!r}"
            )
        dsn = config["dsn"]
        if isinstance(dsn, str):
            # A saved string never chooses the reader's credential (ITL-2143).
            refuse_saved_dsn(dsn)
        return cls(dsn=dsn)
