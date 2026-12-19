"""ConnectorArrowDatabase — generic ArrowDatabaseProtocol backed by any DBConnectorProtocol.

Implements the full ArrowDatabaseProtocol on top of any DBConnectorProtocol,
owning all record-management logic: record_path → table name mapping,
``__record_id`` column convention, in-memory pending-batch management,
deduplication and flush.

Connector implementations (SQLiteConnector, PostgreSQLConnector, SpiralDBKeyedConnector)
need only satisfy DBConnectorProtocol; they do not implement ArrowDatabaseProtocol.

Examples:
    connector = SQLiteConnector(":memory:")
    db = ConnectorArrowDatabase(connector)
    db.add_record(("results", "my_fn"), record_id=b"sha256:abc", record=table)
    db.flush()
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable, Collection, Mapping
from contextlib import AbstractContextManager, nullcontext
from functools import wraps
from threading import Lock
from typing import TYPE_CHECKING, Any, Concatenate, ParamSpec, TypeVar, cast
from weakref import WeakKeyDictionary, WeakValueDictionary

import pyarrow as pa
import pyarrow.compute as pc

from orcapod.databases._pending_commits import (
    PendingCommit,
    PendingCommits,
    observing_records,
    report_queue,
    report_records,
)
from orcapod.databases._sql_store import (
    SQLStoreConnector,
    require_store_table_owner,
    stored_path,
)
from orcapod.databases.postgresql_connector import PostgreSQLConnector
from orcapod.databases.spiraldb_keyed.connector import SpiralDBKeyedConnector
from orcapod.databases.spiraldb_keyed.identity import (
    SpiralTableCollisionError,
    refuse_other_format_path,
)
from orcapod.databases.spiraldb_keyed.tables import (
    SpiralDBTables,
    declared_keeping_identifier,
)
from orcapod.databases.store_table_names import (
    STORE_TABLE_NAME_PREFIX,
    require_store_path_domain,
    store_table_name,
    store_table_path_json,
    table_name_hint,
)
from orcapod.databases.utils import (
    coerce_record_id,
    first_changed_column,
    first_logical_identity_change,
    in_held_column_order,
    sql_table_identifier,
)
from orcapod.errors import (
    TableListingNotSupportedError,
    InputValidationError,
    OrcapodDatabaseError,
    OrcapodDatabaseReadError,
    UnstorableColumnError,
    UnstorableTableNameError,
)
from orcapod.logical_types.canonical_form import storage_form_schema
from orcapod.protocols.database_protocols import PublisherIdentityProtocol
from orcapod.protocols.db_connector_protocol import ColumnInfo, DBConnectorProtocol
from orcapod.utils.arrow_utils import (
    normalize_schema_to_large_types,
    normalize_table_to_large_types,
    normalize_to_large_types,
)

if TYPE_CHECKING:
    from orcapod.logical_types.protocols import (
        TypeConverterProtocol as LogicalTypeConverterProtocol,
    )

#: The ``type`` of a connector database's saved configuration.
CONNECTOR_DATABASE_TYPE = "connector_arrow_database"

# The name prefix and separator use four bytes. The hint and the SHA-256
# suffix use the rest of the 63-byte PostgreSQL identifier budget.
_SQL_HINT_LENGTH = 27
_SQL_DIGEST_LENGTH = 32

# A shared endpoint identifies candidates for peer evidence. The queued table
# key also carries the schema. Nothing records receipt history.
_ReceiptPeers = WeakKeyDictionary[PendingCommits, PostgreSQLConnector]
_receipt_queues: WeakValueDictionary[tuple[str, int, str], _ReceiptPeers] = (
    WeakValueDictionary()
)
_receipt_queue_lock = Lock()


def _connect_receipt_queue(
    connector: PostgreSQLConnector, pending: PendingCommits
) -> _ReceiptPeers:
    """Register a pending queue for commits by another local PostgreSQL handle."""
    identity = connector._receipt_store_identity()  # pyright: ignore[reportPrivateUsage]  # private store tracking
    with _receipt_queue_lock:
        queues = _receipt_queues.get(identity)
        if queues is None:
            queues = _receipt_queues[identity] = WeakKeyDictionary()
        queues[pending] = connector
    return queues


def _arrow_schema_to_column_infos(schema: pa.Schema) -> list[ColumnInfo]:
    """Convert a PyArrow schema to a list of ColumnInfo."""
    return [
        ColumnInfo(name=field.name, arrow_type=field.type, nullable=field.nullable)
        for field in schema
    ]


def _with_live_logical_types(
    records: pa.Table, converter: "LogicalTypeConverterProtocol"
) -> pa.Table:
    """Return ``records`` with each column given in a logical type's storage form live,
    when that changes nothing about its identifier.

    For a writable SpiralDB database only (ITL-1840): rows are buffered and recorded in
    one form, so a column given in storage form (its identifier as ``ARROW:extension:*``
    field metadata) is wrapped as the live type the rows' data context resolves for it,
    the one rule a read and a table's schema apply too (``declared_keeping_identifier``:
    a registered type, or one a factory rebuilds from the identifier). A column is
    wrapped only when the live type states
    exactly the identifier bytes given: one the reader also reads under other bytes (an
    older identifier) is kept as given, so the bytes are never replaced
    (ITL-1371). Any other column, an identifier nothing resolves included, is kept
    exactly as given.

    Args:
        records: The rows, in their large variants.
        converter: The type converter of the rows' data context.

    Returns:
        The rows, with the columns wrapped.

    Raises:
        LogicalTypeIdentifierError: If a column names a known logical type with
            metadata or storage that type does not read, naming the column.
    """
    for position, field in enumerate(records.schema):
        if isinstance(field.type, pa.BaseExtensionType):
            continue
        declared = declared_keeping_identifier(field, converter)
        live = declared.type
        if not isinstance(live, pa.ExtensionType) or live.storage_type != field.type:
            continue  # kept as given: no logical type, or another identifier's bytes
        column = live.wrap_array(records.column(position))
        records = records.set_column(position, declared, column)
    return records


_P = ParamSpec("_P")
_R = TypeVar("_R")


def _one_spiral_operation(
    method: "Callable[Concatenate[ConnectorArrowDatabase, _P], _R]",
) -> "Callable[Concatenate[ConnectorArrowDatabase, _P], _R]":
    """Run a public method as one operation of a writable SpiralDB database.

    One ``SpiralDBTables.operation``: each table name is opened once inside it and its
    handle reused. Any other
    connector calls the method as it is.
    """

    @wraps(method)
    def wrapped(
        self: ConnectorArrowDatabase, *args: _P.args, **kwargs: _P.kwargs
    ) -> _R:
        if self._spiral_connector is None:  # pyright: ignore[reportPrivateUsage]
            return method(self, *args, **kwargs)
        tables = self._spiral  # pyright: ignore[reportPrivateUsage]
        assert tables is not None
        with tables.operation():
            return method(self, *args, **kwargs)

    return wrapped


def _spiral_write_call(
    method: Callable[Concatenate[ConnectorArrowDatabase, _P], _R],
) -> Callable[Concatenate[ConnectorArrowDatabase, _P], _R]:
    """Group a direct flush and its retries in one write scope."""

    @wraps(method)
    def wrapped(
        self: ConnectorArrowDatabase, *args: _P.args, **kwargs: _P.kwargs
    ) -> _R:
        tables = self._spiral  # pyright: ignore[reportPrivateUsage]  # wrapper for this class
        if tables is None or not self._pending_batches:  # pyright: ignore[reportPrivateUsage]  # wrapper for this class
            return method(self, *args, **kwargs)
        with tables.write_scope(), tables.operation():
            return method(self, *args, **kwargs)

    return wrapped


def _alike(parts: list[pa.Table]) -> list[pa.Table]:
    """Stored and queued rows under one schema when they differ only in a column's
    nullability: a store may read a column back ``NOT NULL`` (PostgreSQL's primary
    key) that the queued rows declare nullable. Each such field is nullable when
    either side's is, and the arrays are re-wrapped under it, never cast. Any other
    difference is left for ``pa.concat_tables`` to refuse, as before."""
    first = parts[0].schema
    if any(part.schema.names != first.names for part in parts):
        return parts
    fields = []
    for i, field in enumerate(first):
        others = [part.schema.field(i) for part in parts[1:]]
        loose = field.with_nullable(True)
        if not all(
            other.with_nullable(True).equals(loose, check_metadata=True)
            for other in others
        ):
            return parts
        fields.append(
            field.with_nullable(field.nullable or any(o.nullable for o in others))
        )
    schema = pa.schema(fields, metadata=cast(Any, first.metadata))
    return [
        part
        if part.schema.equals(schema, check_metadata=True)
        else pa.Table.from_arrays(part.columns, schema=schema)
        for part in parts
    ]


class ConnectorArrowDatabase:
    """Generic ``ArrowDatabaseProtocol`` implementation backed by a ``DBConnectorProtocol``.

    Records are buffered in memory (pending batch) and written to the connector
    on ``flush()``. SQLite and PostgreSQL table names use a readable path hint
    and a digest of the full path. A catalog records the original path.

    A writable SpiralDB database, ``SpiralDBKeyedConnector(..., writable=True)`` (provisional
    in 0.4.0), is read and written through its database tables (``spiraldb_keyed.tables``):
    names computed from the full path, identity and manifest in each table's metadata,
    rows through the database codec. Its writes use a write scope
    (``spiraldb_keyed.write_scope``). A plain ``SpiralDBKeyedConnector`` refuses every write, as
    before.

    Args:
        connector: A ``DBConnectorProtocol`` implementation providing the
            underlying DB access (connection, type mapping, queries, writes).
        max_hierarchy_depth: Maximum allowed length for ``record_path`` tuples.
            Defaults to 10, matching ``InMemoryArrowDatabase``.
    """

    stores_records = True

    RECORD_ID_COLUMN = "__record_id"
    _ROW_INDEX_COLUMN = "__row_index"

    def __init__(
        self,
        connector: DBConnectorProtocol,
        max_hierarchy_depth: int = 10,
        _path_prefix: tuple[str, ...] = (),
        _shared_pending_batches: dict[str, pa.Table] | None = None,
        _shared_pending_record_ids: dict[str, set[bytes]] | None = None,
        _shared_pending_skip_existing: dict[str, bool] | None = None,
        _shared_pending_table_owners: dict[tuple[str, str], tuple[str, tuple[str, ...]]]
        | None = None,
        _shared_pending_owner_keys: dict[str, tuple[str, str]] | None = None,
        _root: ConnectorArrowDatabase | None = None,
        _scoped_path: tuple[str, ...] = (),
    ) -> None:
        self._connector = connector
        self._sql_store: SQLStoreConnector | None = (
            connector if isinstance(connector, SQLStoreConnector) else None
        )
        # A writable SpiralDB connector; ``None`` for any other (ITL-1840).
        self._spiral_connector: SpiralDBKeyedConnector | None = (
            connector
            if isinstance(connector, SpiralDBKeyedConnector)
            and connector._writable_tables() is not None  # pyright: ignore[reportPrivateUsage]  # the database's one reader and writer
            else None
        )
        self.max_hierarchy_depth = max_hierarchy_depth
        self._path_prefix = _path_prefix
        self._root = _root
        self._scoped_path = _scoped_path
        self._pending_batches: dict[str, pa.Table] = (
            _shared_pending_batches if _shared_pending_batches is not None else {}
        )
        self._pending_record_ids: dict[str, set[bytes]] = (
            _shared_pending_record_ids
            if _shared_pending_record_ids is not None
            else defaultdict(set)
        )
        # The schema each stored table was read with, for the append check
        # (``_refuse_changed_columns``).
        self._stored_schemas: dict[tuple[str | None, str], pa.Schema] = {}
        # Keep the SQL store's existing write-if-missing policy for a batch that
        # includes those writes. Strict-only batches skip ID conflicts at commit.
        self._pending_skip_existing: dict[str, bool] = (
            _shared_pending_skip_existing
            if _shared_pending_skip_existing is not None
            else {}
        )
        self._pending_table_owners: dict[
            tuple[str, str], tuple[str, tuple[str, ...]]
        ] = (
            _shared_pending_table_owners
            if _shared_pending_table_owners is not None
            else {}
        )
        self._pending_owner_keys = (
            _shared_pending_owner_keys if _shared_pending_owner_keys is not None else {}
        )

        self._pending_commits = (
            _root._pending_commits
            if _root is not None
            else PendingCommits(
                self.RECORD_ID_COLUMN,
                self._pending_batches,
                self._pending_record_ids,
                on_empty=self._discard_pending_state,
            )
        )
        self._receipt_peers: _ReceiptPeers | None = None
        if _root is not None:
            self._receipt_peers = _root._receipt_peers
        elif isinstance(connector, PostgreSQLConnector):
            self._receipt_peers = _connect_receipt_queue(
                connector, self._pending_commits
            )

    @property
    def _spiral(self) -> SpiralDBTables | None:
        """The writable SpiralDB database's tables, or ``None`` for any other connector.

        Raises:
            RuntimeError: If the database's connector has been closed.
        """
        if self._spiral_connector is None:
            return None
        return self._spiral_connector._writable_tables()  # pyright: ignore[reportPrivateUsage]  # the database's one reader and writer

    def _discard_pending_state(self, key: str) -> None:
        """Forget indexes when an entire queued batch is discarded."""
        self._pending_skip_existing.pop(key, None)
        owner_key = self._pending_owner_keys.pop(key, None)
        if owner_key is not None:
            self._pending_table_owners.pop(owner_key, None)

    # ── Path helpers ──────────────────────────────────────────────────────────

    def _get_record_key(self, record_path: tuple[str, ...]) -> str:
        full_path = self._plain_path(self._path_prefix + record_path)
        if self._sql_store is None:
            if self._spiral_connector is not None:
                # A path list_table_paths gives a table of another table format,
                # then the one path domain of a writable SpiralDB database (its identity
                # record and manifest apply it too).
                refuse_other_format_path(full_path)
                _ = require_store_path_domain(full_path)
            return "/".join(full_path)
        self._validate_path_components(full_path)
        return f"{self._sql_store.get_current_store_schema()}\0{'/'.join(full_path)}"

    @staticmethod
    def _plain_path(path: tuple[str, ...]) -> tuple[str, ...]:
        """Copy the underlying text of string components to ordinary strings."""
        return tuple(
            str.__str__(part) if isinstance(part, str) else part for part in path
        )

    def _record_path_from_key(self, record_key: str) -> tuple[str, ...]:
        """Decode the path portion of a shared pending key."""
        path_key = (
            record_key.split("\0", 1)[1] if self._sql_store is not None else record_key
        )
        return tuple(path_key.split("/"))

    def _schema_from_record_key(self, record_key: str) -> str | None:
        """Return the store schema encoded in a pending key, if it has one."""
        return record_key.split("\0", 1)[0] if self._sql_store is not None else None

    def _path_to_table_name(self, record_path: tuple[str, ...]) -> str:
        """Map a full record path to a name the connector can store."""
        if (tables := self._spiral) is not None:
            return tables.table_name(self._plain_path(record_path))
        if self._sql_store is not None and record_path:
            return store_table_name(
                self._plain_path(record_path),
                hint_length=_SQL_HINT_LENGTH,
                digest_length=_SQL_DIGEST_LENGTH,
            )
        parts = [re.sub(r"[^a-zA-Z0-9_]", "_", part) for part in record_path]
        name = "__".join(parts)
        if name and name[0].isdigit():
            name = "t_" + name
        return name

    def _validate_record_path(self, record_path: tuple[str, ...]) -> None:
        if not record_path:
            raise ValueError("record_path cannot be empty")
        if self._spiral_connector is not None:
            refuse_other_format_path(record_path)
        self._validate_path_components(record_path)
        self.require_storable_path(record_path)

    def require_storable_path(self, record_path: tuple[str, ...]) -> None:
        """Refuse a record path whose full depth exceeds this database's limit."""
        full_path = self.base_path + record_path
        if len(full_path) > self.max_hierarchy_depth:
            raise ValueError(
                f"record_path depth {len(full_path)} exceeds maximum "
                f"{self.max_hierarchy_depth} for {'/'.join(full_path)!r}"
            )

    @staticmethod
    def _validate_path_components(path: tuple[str, ...]) -> None:
        """Check components before encoding the path as a pending key."""
        for i, component in enumerate(path):
            if not isinstance(component, str) or not component:
                raise ValueError(f"Path component {i} is invalid: {component!r}")
            # "/" is the separator used by _get_record_key; "\0" is a common
            # string-boundary sentinel. Both would corrupt key round-tripping
            # in flush() where record_path is reconstructed via split("/").
            if "/" in component or "\0" in component:
                raise ValueError(
                    f"Path component {component!r} contains an "
                    "invalid character ('/' or '\\0')"
                )

    # ── Record-ID column helpers ──────────────────────────────────────────────

    def _ensure_record_id_column(
        self, arrow_data: pa.Table, record_id: str | bytes
    ) -> pa.Table:
        record_id = coerce_record_id(record_id)
        if self.RECORD_ID_COLUMN not in arrow_data.column_names:
            key_array = pa.array([record_id] * len(arrow_data), type=pa.large_binary())
            arrow_data = arrow_data.add_column(0, self.RECORD_ID_COLUMN, key_array)
        return arrow_data

    def _remove_record_id_column(self, arrow_data: pa.Table) -> pa.Table:
        if self.RECORD_ID_COLUMN in arrow_data.column_names:
            arrow_data = arrow_data.drop([self.RECORD_ID_COLUMN])
        return arrow_data

    def _handle_record_id_column(
        self, arrow_data: pa.Table, record_id_column: str | None
    ) -> pa.Table:
        if not record_id_column:
            return self._remove_record_id_column(arrow_data)
        if self.RECORD_ID_COLUMN in arrow_data.column_names:
            new_names = [
                record_id_column if name == self.RECORD_ID_COLUMN else name
                for name in arrow_data.schema.names
            ]
            return arrow_data.rename_columns(new_names)
        raise ValueError(
            f"Record ID column '{self.RECORD_ID_COLUMN}' not found in table."
        )

    # ── Deduplication ─────────────────────────────────────────────────────────

    def _deduplicate_within_table(self, table: pa.Table) -> pa.Table:
        """Keep the last occurrence of each record ID within a single table."""
        if table.num_rows <= 1:
            return table
        indices = pa.array(range(table.num_rows))
        table_with_idx = table.add_column(0, self._ROW_INDEX_COLUMN, indices)
        grouped = table_with_idx.group_by([self.RECORD_ID_COLUMN]).aggregate(
            [(self._ROW_INDEX_COLUMN, "max")]
        )
        max_indices = grouped[f"{self._ROW_INDEX_COLUMN}_max"].to_pylist()
        mask = pc.is_in(indices, pa.array(max_indices))
        return table.filter(mask)

    # ── Committed data access ─────────────────────────────────────────────────

    def _find_committed_table(
        self, table_name: str, full_path: tuple[str, ...], *, schema: str | None
    ) -> tuple[str | None, str] | None:
        """Return the verified schema and name of a committed table."""
        if (tables := self._spiral) is not None:
            return (None, table_name) if tables.has_table(table_name) else None
        if self._sql_store is None:
            if table_name in self._connector.get_table_names():
                return None, table_name
            return None
        for table_schema, name, path_json in self._sql_store.get_store_table_paths(
            table_name, exact=True, schema=schema
        ):
            require_store_table_owner(
                table_name,
                self._plain_path(full_path),
                stored_path(table_name, path_json),
            )
            return table_schema, name
        return None

    def _get_committed_table(
        self,
        record_path: tuple[str, ...],
        *,
        schema: str | None,
        columns: Collection[str] | None = None,
        project_spiral: bool = False,
    ) -> pa.Table | None:
        """Fetch committed records for a path, with an optional column selection.

        SpiralDB job reads reuse the run's cached whole-table scan. Committed
        publication metadata reads can project at the service to omit the payload.

        Raises:
            OrcapodDatabaseReadError: If the table cannot be found or read, on
                every connector (finding it reads the database too): a lookup that
                cannot read the stored table fails the run rather than one row
                (``job.run``'s contract for an unreadable stored table), as
                ``get_table_schema`` does.
            SpiralTableCollisionError: If the table under the name is not this
                path's database table.
        """
        full_path = self._path_prefix + record_path
        table_name = self._path_to_table_name(full_path)
        # Outside the ``try``: an invalid path is no table, so its refusal must
        # not be reported as a stored table that could not be read.
        self._require_table_name(table_name)
        try:
            # Finding the table reads the database too (a SpiralDB table's metadata, a
            # SQL catalog): a failure there is a read error, as in ``get_table_schema``.
            table = self._find_committed_table(table_name, full_path, schema=schema)
            if table is None:
                return None
            schema, name = table
            if (tables := self._spiral) is not None:
                rows = (
                    tables.scan(name, columns=columns)
                    if project_spiral and columns is not None
                    else tables.scan(name)
                )
                batches = [
                    batch if columns is None else batch.select(columns)
                    for batch in rows
                ]
            else:
                projection = (
                    "*"
                    if columns is None
                    else ", ".join(map(sql_table_identifier, columns))
                )
                batches = list(
                    self._connector.iter_batches(
                        f"SELECT {projection} FROM {sql_table_identifier(name, schema)}"
                    )
                )
        except (OrcapodDatabaseError, SpiralTableCollisionError):
            # A table that is not this path's is refused as such, never as unreadable.
            raise
        except Exception as exc:
            raise OrcapodDatabaseReadError(table_name, full_path) from exc
        return pa.Table.from_batches(batches) if batches else None

    def _stored_conflicts(
        self, table: tuple[str | None, str], input_ids: set[bytes]
    ) -> set[bytes]:
        """Return input IDs found in the committed table."""
        schema, name = table
        column = self.RECORD_ID_COLUMN
        if (tables := self._spiral) is not None:
            return tables.existing_record_ids(name, input_ids)
        if self._sql_store is not None:
            assert schema is not None
            return self._sql_store.existing_record_ids(
                name, column, input_ids, schema=schema
            )
        return self._connector.existing_record_ids(name, column, input_ids)

    def list_exact_table_paths(
        self, prefix: tuple[str, ...] = ()
    ) -> list[tuple[str, ...]]:
        """List the original paths from the connector's table catalog."""
        if self._spiral_connector is None and self._sql_store is None:
            raise TableListingNotSupportedError(
                f"{type(self._connector).__name__} cannot list exact stored table paths."
            )
        return self.list_table_paths(prefix)

    @_one_spiral_operation
    def list_table_paths(self, prefix: tuple[str, ...] = ()) -> list[tuple[str, ...]]:
        """List the paths of the tables stored under ``prefix``.

        SQLite and PostgreSQL match the original path components from the
        catalog and pending batches. Other connectors list by sanitized names.
        No record table is read.

        A writable SpiralDB database lists its tables by the paths their identity
        records hold. A table whose record names another table format is listed with
        the last component ``"<recorded layout>/<format>"``, which no layout and no
        database table path can equal (a component never holds ``/``): stale-layout
        detection reports it as a table of another layout, and opening that path raises
        ``ValueError`` saying what it is. A partial or unreadable record, or a record of
        a path whose table has another name, refuses the whole listing
        (``SpiralTableCollisionError``).

        Args:
            prefix: Leading path components, relative to ``self.base_path``.

        Returns:
            The table paths, relative to ``self.base_path``, sorted.
        """
        full_prefix = self._path_prefix + prefix
        if (tables := self._spiral) is not None:
            full_prefix = self._plain_path(full_prefix)
            pending = [self._record_path_from_key(key) for key in self._pending_batches]
            return sorted(
                {
                    path[len(self._path_prefix) :]
                    for path in tables.table_paths(full_prefix, pending)
                }
            )
        if self._sql_store is not None:
            full_prefix = self._plain_path(full_prefix)
            stem = STORE_TABLE_NAME_PREFIX + table_name_hint(
                full_prefix, hint_length=_SQL_HINT_LENGTH
            )
            owners: dict[str, tuple[str, ...]] = {}
            current_schema = self._sql_store.get_current_store_schema()
            for _, name, path_json in self._sql_store.get_store_table_paths(
                stem, schema=current_schema
            ):
                path = stored_path(name, path_json)
                if self._path_to_table_name(path) != name:
                    raise OrcapodDatabaseError(
                        f"Table {name!r} does not match its stored path {path!r}"
                    )
                owners[name] = path
            for (schema, name), (_, path) in self._pending_table_owners.items():
                if schema != current_schema:
                    continue
                if path[: len(full_prefix)] == full_prefix:
                    require_store_table_owner(name, path, owners.setdefault(name, path))
            return sorted(
                path[len(self._path_prefix) :]
                for path in owners.values()
                if path[: len(full_prefix)] == full_prefix
            )

        names = set(self._connector.get_table_names())
        names.update(
            self._path_to_table_name(self._record_path_from_key(key))
            for key in self._pending_batches
        )
        stem = self._path_to_table_name(full_prefix) if full_prefix else ""
        found: set[tuple[str, ...]] = set()
        for name in names:
            if not stem:
                found.add(tuple(name.split("__")))
            elif name == stem:
                found.add(prefix)
            elif name.startswith(stem + "__"):
                found.add(prefix + tuple(name[len(stem) + 2 :].split("__")))
        return sorted(found)

    @_one_spiral_operation
    def table_exists(self, record_path: tuple[str, ...]) -> bool:
        """Return ``True`` if a table exists at ``record_path``.

        Checks both the in-memory pending batch and the connector's committed
        tables. This is a cheap existence check that does NOT load any records.

        Args:
            record_path: Path components identifying the table, relative to
                ``self.base_path``.

        Returns:
            ``True`` if a table exists at the given path, ``False`` otherwise.
        """
        full_path = self._path_prefix + record_path
        table_name = self._path_to_table_name(full_path)
        self._require_table_name(table_name)
        record_key = self._get_record_key(record_path)
        if self._sql_store is None and record_key in self._pending_batches:
            return True
        schema = self._schema_from_record_key(record_key)
        return self._find_committed_table(
            table_name, full_path, schema=schema
        ) is not None or (record_key in self._pending_batches)

    # ── Storable columns ──────────────────────────────────────────────────────

    @_one_spiral_operation
    def get_table_schema(self, record_path: tuple[str, ...]) -> pa.Schema | None:
        """Read the committed or queued schema without fetching rows.

        Raises:
            ValueError: If a SQL store is given a path that names no table (an
                empty component, or one holding ``/`` or ``\0``), as
                ``table_exists`` and ``get_all_records`` raise for it.
            OrcapodDatabaseReadError: If the connector cannot inspect the schema
                of a table that exists.
        """
        full_path = self._path_prefix + record_path
        table_name = self._path_to_table_name(full_path)
        self._require_table_name(table_name)
        # Outside the ``try``: an invalid path is no table, so its refusal must
        # not be reported as a stored table that could not be read.
        record_key = self._get_record_key(record_path)
        try:
            schema = self._schema_from_record_key(record_key)
            table = self._find_committed_table(table_name, full_path, schema=schema)
            if table is None:
                pending = self._pending_batches.get(record_key)
                return None if pending is None else pending.schema
            schema, name = table
            if (tables := self._spiral) is not None:
                # As recorded: field and schema metadata included, as a read gives.
                return tables.arrow_schema(name)
            return pa.schema(
                pa.field(column.name, column.arrow_type, nullable=column.nullable)
                for column in self._column_info(name, schema)
            )
        except OrcapodDatabaseError:
            raise
        except Exception as exc:
            raise OrcapodDatabaseReadError(table_name, full_path) from exc

    def require_storable(self, schema: pa.Schema) -> None:
        """Refuse a table schema with a column the connector cannot store (ITL-1162).

        The connector states which columns it stores
        (``DBConnectorProtocol.unstorable_column_reason``): a column it would read
        back as another type, or could not write at all, is refused. Called by
        ``add_records`` before anything of the table is buffered, and by a job node
        when the database is attached to it, before anything runs.

        Args:
            schema: The Arrow schema of a table this database is to hold. The
                ``__record_id`` column, when present, is checked as the key.

        Raises:
            UnstorableColumnError: For the first column the connector cannot
                store, naming the connector, the column, its Arrow type and why.
        """
        tables = self._spiral
        for field in schema:
            primary_key = field.name == self.RECORD_ID_COLUMN
            if tables is not None:
                reason = tables.unstorable_column_reason(
                    field.name, field.type, primary_key
                )
            else:
                reason = self._connector.unstorable_column_reason(
                    field.name, field.type, primary_key=primary_key
                )
            if reason is not None:
                raise UnstorableColumnError(
                    database_kind=type(self._connector).__name__,
                    column=field.name,
                    arrow_type=field.type,
                    reason=reason,
                )

    def _require_table_name(self, table_name: str) -> None:
        """Refuse a table name the connector would not keep (ITL-1162).

        Called at every entry that creates, writes, reads or checks a table, so a
        name the backend would change (truncate) is never sent to it.

        Raises:
            UnstorableTableNameError: Naming the connector, the name and why.
        """
        reason = self._connector.unstorable_table_name_reason(table_name)
        if reason is not None:
            raise UnstorableTableNameError(
                database_kind=type(self._connector).__name__,
                table_name=table_name,
                reason=reason,
            )

    # ── Write methods ─────────────────────────────────────────────────────────

    def add_record(
        self,
        record_path: tuple[str, ...],
        record_id: str | bytes,
        record: pa.Table,
        skip_duplicates: bool = False,
        flush: bool = False,
    ) -> None:
        """Add a single record identified by ``record_id``."""
        data_with_id = self._ensure_record_id_column(record, record_id)
        self.add_records(
            record_path=record_path,
            records=data_with_id,
            record_id_column=self.RECORD_ID_COLUMN,
            skip_duplicates=skip_duplicates,
            flush=flush,
        )

    @property
    def keeps_field_metadata(self) -> bool:
        """Whether this database keeps Arrow field metadata: as its connector states.

        A connector without the ``keeps_field_metadata`` member does not keep it
        (ITL-1019).
        """
        from orcapod.protocols.database_protocols import keeps_field_metadata

        return keeps_field_metadata(self._connector)

    def get_publisher_identity(self) -> str | None:
        """Return the connector's authenticated identity when it exposes one."""
        if isinstance(self._connector, PublisherIdentityProtocol):
            return self._connector.get_publisher_identity()
        return None

    def validate_records(self, records: pa.Table) -> None:
        """Raise ``ValueError`` if the connector could not store ``records`` as given.

        The check ``add_records`` applies, without writing anything.

        Args:
            records: The rows (any number, none included) to check.
        """
        if (tables := self._spiral) is not None:
            tables.validate(records, None)
            return
        self._connector.validate_records(records)

    @_one_spiral_operation
    def add_records(
        self,
        record_path: tuple[str, ...],
        records: pa.Table,
        record_id_column: str | None = None,
        skip_duplicates: bool = False,
        flush: bool = False,
    ) -> None:
        """Add multiple records to the pending batch."""
        if self._sql_store is not None:
            record_path = self._plain_path(record_path)
        self._validate_record_path(record_path)
        if records.num_rows == 0:
            return

        if record_id_column is None:
            record_id_column = records.column_names[0]
        if record_id_column not in records.column_names:
            raise ValueError(
                f"record_id_column '{record_id_column}' not found in table columns: "
                f"{records.column_names}"
            )

        # Normalise to internal column name
        if record_id_column != self.RECORD_ID_COLUMN:
            rename_map = {record_id_column: self.RECORD_ID_COLUMN}
            records = records.rename_columns(
                [rename_map.get(c, c) for c in records.column_names]
            )

        # Enforce binary record-id type — string columns are rejected to prevent
        # silent deduplication failures (set[str] & set[bytes] is always empty).
        rid_type = records[self.RECORD_ID_COLUMN].type
        if not pa.types.is_large_binary(rid_type) and not pa.types.is_binary(rid_type):
            raise TypeError(
                f"Record-id column must be pa.large_binary() or pa.binary(), "
                f"got {rid_type}. Encode the column to bytes before calling add_records()."
            )

        # Checked and buffered in the large variants every connector reads back
        # (view types included), so a read that joins buffered and committed rows
        # sees one layout (ITL-1122, ITL-1162).
        self.require_storable(
            normalize_schema_to_large_types(records.schema, keep_null=True)
        )
        full_path = self._path_prefix + record_path
        table_name = self._path_to_table_name(full_path)
        self._require_table_name(table_name)
        records = normalize_table_to_large_types(records, keep_null=True)
        # The schemas a writable SpiralDB database holds for the table, as recorded.
        recorded: list[pa.Schema] = []
        if (tables := self._spiral) is not None:
            from orcapod.contexts import resolve_context

            # The identifier bytes as given, against those held as recorded, before
            # any form is converted (ITL-1371).
            recorded = self._recorded_schemas(record_path)
            self._refuse_changed_columns(
                record_path,
                storage_form_schema(records.schema),
                recorded,
                identity_only=True,
            )
            # A logical type given in its storage form is the same column as one given
            # live: buffered and stored in one form, resolved under the rows' own data
            # context. That context is checked against the one the table records,
            # before the rows are buffered.
            converter = resolve_context(tables.data_context(records)).type_converter
            records = _with_live_logical_types(
                records,
                cast("LogicalTypeConverterProtocol", cast(object, converter)),
            )
            tables.validate(records, table_name)
        else:
            self._connector.validate_records(records)

        record_key = self._get_record_key(record_path)
        if tables is not None:
            # One data context per database table, as its write requires: rows of
            # another one than those pending for the table are refused here, never
            # buffered.
            pending = self._pending_batches.get(record_key)
            if pending is not None:
                from orcapod.contexts.stored import require_same_data_context

                require_same_data_context(
                    tables.data_context(records), tables.data_context(pending)
                )
        committed_table = None
        pending_owner_key: tuple[str, str] | None = None
        if self._sql_store is not None:
            schema = self._schema_from_record_key(record_key)
            assert schema is not None
            committed_table = self._find_committed_table(
                table_name, full_path, schema=schema
            )
            pending_owner_key = (schema, table_name)
            queued = self._pending_table_owners.get(pending_owner_key)
            if queued is not None and queued[0] != record_key:
                require_store_table_owner(
                    table_name, self._plain_path(full_path), queued[1]
                )
        # Columns match by name: rows with the held columns in another order are
        # put in the held order, so the connector always receives the stored order
        # (ITL-1367).
        # A column of another logical type is refused first, on the raw identifier
        # bytes, before the reorder compares types (ITL-1371).
        # The held schemas are gathered once for both checks (one table listing).
        if tables is not None:
            # Compared as recorded: every logical type in its storage form.
            records = in_held_column_order(
                records, self._held_column_order(record_path)
            )
            self._refuse_changed_columns(
                record_path, storage_form_schema(records.schema), recorded
            )
        else:
            held = self._held_schemas(record_path)
            self._refuse_changed_columns(record_path, records, held, identity_only=True)
            records = in_held_column_order(
                records, self._held_column_order(record_path)
            )
            self._refuse_changed_columns(record_path, records, held)

        records = self._deduplicate_within_table(records)
        input_ids = set(cast(list[bytes], records[self.RECORD_ID_COLUMN].to_pylist()))

        if skip_duplicates:
            # Only filter records that conflict with the in-flight pending batch.
            # Committed duplicates are handled at flush time via
            # upsert_records(skip_existing=True), which lets the connector use
            # native INSERT-OR-IGNORE semantics — no full-table read needed here.
            pending_conflicts = input_ids & self._pending_record_ids[record_key]
            if pending_conflicts:
                mask = pc.invert(
                    pc.is_in(
                        records[self.RECORD_ID_COLUMN],
                        pa.array(list(pending_conflicts)),
                    )
                )
                records = records.filter(mask)
            if records.num_rows == 0:
                return
        else:
            conflicts = input_ids.intersection(
                self._pending_record_ids.get(record_key, ())
            )
            if conflicts:
                raise ValueError(
                    f"Records with IDs {conflicts} already exist in the pending batch. "
                    "Use skip_duplicates=True to skip them."
                )
            if self._sql_store is None:
                committed_table = self._find_committed_table(
                    table_name, full_path, schema=None
                )
            if committed_table is not None:
                try:
                    conflicts = self._stored_conflicts(committed_table, input_ids)
                except OrcapodDatabaseError:
                    raise
                except Exception as exc:
                    raise OrcapodDatabaseReadError(table_name, full_path) from exc
                if conflicts:
                    raise ValueError(
                        f"Records with IDs {conflicts} already exist in the stored "
                        "table. Use skip_duplicates=True to skip them."
                    )

        # Buffer in pending batch
        existing_pending = self._pending_batches.get(record_key)
        if existing_pending is None:
            if pending_owner_key is not None:
                self._pending_table_owners[pending_owner_key] = (
                    record_key,
                    self._plain_path(full_path),
                )
                self._pending_owner_keys[record_key] = pending_owner_key
            self._pending_batches[record_key] = records
        else:
            self._pending_batches[record_key] = pa.concat_tables(
                [existing_pending, records]
            )
        added = set(cast(list[bytes], records[self.RECORD_ID_COLUMN].to_pylist()))
        self._pending_record_ids[record_key].update(added)
        if skip_duplicates:
            self._pending_skip_existing[record_key] = True
        self._pending_commits.record_receipts(record_key, added)
        report_records(record_key, added=added)

        if flush:
            self.flush()

    def _held_column_order(
        self, record_path: tuple[str, ...]
    ) -> "list[pa.Field[Any]] | None":
        """The columns of the batch pending for the table, in its order, or ``None``.

        An append is aligned when it is queued only to rows this handle queued
        (ITL-1367): nothing about a stored table is trusted across calls, since
        another connection may rename, add, drop, retype or create again a column
        between two calls. The stored table is looked up fresh where queued and
        stored rows meet, a flush (``_stored_columns``, main's own lookup) and a read
        that combines them (the rows it reads), and the queued rows are matched to it
        there, by name, after the flush's own check. A point lookup of a queued row
        answers from memory, as main does.
        """
        pending = self._pending_batches.get(self._get_record_key(record_path))
        if pending is not None:
            return list(pending.schema)
        return None

    def _column_info(self, table_name: str, schema: str | None) -> list[ColumnInfo]:
        """Inspect the relation selected by the catalog when a schema was verified."""
        if (tables := self._spiral) is not None:
            return tables.column_info(table_name)
        if self._sql_store is not None:
            return self._sql_store.get_column_info(table_name, schema=schema)
        return self._connector.get_column_info(table_name)

    def _stored_columns(
        self, table_name: str, schema: str | None
    ) -> "list[pa.Field[Any]]":
        """Read the columns of an existing table in its order and large types."""
        return [
            pa.field(
                c.name,
                normalize_to_large_types(c.arrow_type, keep_null=True),
                nullable=c.nullable,
            )
            for c in self._column_info(table_name, schema)
        ]

    def _held_schemas(self, record_path: tuple[str, ...]) -> list[pa.Schema] | None:
        """The schemas held for the table, the pending batch's and the stored one's,
        for ``_refuse_changed_columns``; ``None`` when the connector keeps no field
        metadata. The stored table's schema is read once per table
        (``_read_stored_schema``): an append the check accepts does not change it."""
        if not self.keeps_field_metadata:
            return None
        held: list[pa.Schema] = []
        record_key = self._get_record_key(record_path)
        pending = self._pending_batches.get(record_key)
        if pending is not None:
            held.append(pending.schema)
        full_path = self._path_prefix + record_path
        table_name = self._path_to_table_name(full_path)
        schema = self._schema_from_record_key(record_key)
        stored_key = (schema, table_name)
        stored = self._stored_schemas.get(stored_key)
        if stored is None:
            table = self._find_committed_table(table_name, full_path, schema=schema)
            if table is not None:
                schema, name = table
                stored = self._read_stored_schema(name, schema)
                if stored is not None:
                    self._stored_schemas[stored_key] = stored
        if stored is not None:
            held.append(stored)
        return held

    def _recorded_schemas(self, record_path: tuple[str, ...]) -> list[pa.Schema]:
        """The schemas a writable SpiralDB database holds for a table, as recorded: the
        pending batch's and the stored manifest's, every logical type in its storage
        form with the identifier bytes it was given with (``_with_live_logical_types``
        never replaces them). For the identifier check, before any form is converted.

        Args:
            record_path: The table's path, relative to ``base_path``.

        Returns:
            The schemas, pending first.
        """
        tables = self._spiral
        assert tables is not None
        held: list[pa.Schema] = []
        record_key = self._get_record_key(record_path)
        pending = self._pending_batches.get(record_key)
        if pending is not None:
            held.append(storage_form_schema(pending.schema))
        table_name = self._path_to_table_name(self._path_prefix + record_path)
        if tables.has_table(table_name):
            held.append(tables.recorded_schema(table_name))
        return held

    def _refuse_changed_columns(
        self,
        record_path: tuple[str, ...],
        records: pa.Table | pa.Schema,
        held: list[pa.Schema] | None,
        *,
        identity_only: bool = False,
    ) -> None:
        """Refuse rows whose columns would not read back as written (ITL-1334).

        The table holds one type per column, so an appended column must have the held
        column's field metadata and nested field attributes (``appended_field_change``),
        held by the stored table and by a batch pending for it: otherwise one side's
        rows would read back with the other's. A connector that keeps no field
        metadata refuses metadata and nested types itself, so only one that keeps it
        is checked (``held`` is ``None`` for one that keeps none).

        A column of another logical type identifier is refused first
        (``first_logical_identity_change``, ITL-1371); ``identity_only`` checks only
        that, so it can run before the rows are reordered by name.

        Raises:
            InputValidationError: For the first such column, naming it and the path.
        """
        if held is None:
            return
        # A column of another logical type would read back as the held one (ITL-1371).
        changed = first_logical_identity_change(held, records)
        if changed is None and not identity_only:
            schema = records if isinstance(records, pa.Schema) else records.schema
            changed = first_changed_column(held, schema)
        if changed is not None:
            raise InputValidationError(
                f"Cannot append to the table at {record_path!r}: column "
                f"{changed[0]!r}: {changed[1]}. Nothing was written."
            )

    def _read_stored_schema(
        self, table_name: str, schema: str | None
    ) -> pa.Schema | None:
        """The schema a read of the stored table gives, its field metadata included.

        Read without rows from a connector that offers ``get_arrow_schema``
        (``SpiralDBKeyedConnector``); from any other, the schema of its first batch.
        """
        if (tables := self._spiral) is not None:
            return tables.arrow_schema(table_name)
        get_arrow_schema = getattr(self._connector, "get_arrow_schema", None)
        if callable(get_arrow_schema):
            return cast("pa.Schema", get_arrow_schema(table_name))
        first = next(
            iter(
                self._connector.iter_batches(
                    f"SELECT * FROM {sql_table_identifier(table_name, schema)}"
                )
            ),
            None,
        )
        return None if first is None else first.schema

    # ── base_path / at ────────────────────────────────────────────────────────

    @property
    def connector(self) -> DBConnectorProtocol:
        """The connector this database reads and writes through, as given (ITL-2267).

        For inspection: a ``SpiralDBKeyedConnector``'s ``project_id`` and
        ``service_address()``, any connector's ``to_config()``. A view made with
        ``at(...)`` returns the same connector. Writing through the connector directly
        bypasses this database's buffering and checks and is not supported.
        """
        return self._connector

    @property
    def base_path(self) -> tuple[str, ...]:
        """The current relative root of this database view (always () for root instances)."""
        report_queue(self._pending_commits)
        return self._path_prefix

    def at(self, *path_components: str) -> "ConnectorArrowDatabase":
        """Return a new ConnectorArrowDatabase scoped to the given sub-path.

        The returned instance shares the connector and all pending state by reference.
        Calling flush() on any view drains the entire shared pending queue.

        Raises:
            ValueError: If any path component is empty, not a str, or contains
                ``'/'`` or ``'\\0'`` (which would corrupt the ``'/'``-separated
                record key scheme and break ``flush()``'s key reconstruction).
        """
        if self._sql_store is not None:
            path_components = self._plain_path(path_components)
        self._validate_path_components(path_components)
        new_root = self._root if self._root is not None else self
        new_scoped_path = self._scoped_path + path_components
        return ConnectorArrowDatabase(
            connector=self._connector,
            max_hierarchy_depth=self.max_hierarchy_depth,
            _path_prefix=self._path_prefix + path_components,
            _shared_pending_batches=self._pending_batches,
            _shared_pending_record_ids=self._pending_record_ids,
            _shared_pending_skip_existing=self._pending_skip_existing,
            _shared_pending_table_owners=self._pending_table_owners,
            _shared_pending_owner_keys=self._pending_owner_keys,
            _root=new_root,
            _scoped_path=new_scoped_path,
        )

    # ── Flush ─────────────────────────────────────────────────────────────────

    def pending_result(
        self, record_path: tuple[str, ...], record_id: bytes
    ) -> PendingCommit | None:
        """Return a commit dependency for a buffered result, or verify it is stored."""
        key = self._get_record_key(record_path)
        if record_id in self._pending_record_ids.get(key, ()):
            # Each result its own attempt: ``flush_result_batch_in_order`` can commit
            # a batch's results one at a time and release only their records.
            return self._pending_commits.attempt(key, record_id)
        if self.get_record_by_id(record_path, record_id) is None:
            raise ValueError("The referenced result is neither stored nor pending.")
        return None

    def fail_pending_result(self, record_path: tuple[str, ...]) -> None:
        """Withdraw records depending on this table's current commit attempt."""
        self._pending_commits.finish(self._get_record_key(record_path), committed=False)

    def guard_record(
        self,
        record_path: tuple[str, ...],
        record_id: bytes,
        dependency: PendingCommit,
    ) -> AbstractContextManager[None]:
        """Prevent this record's publication until its result commits."""
        return self._pending_commits.guard(
            self._get_record_key(record_path), record_id, dependency
        )

    def guard_table_schema(
        self, record_path: tuple[str, ...], check: Callable[[pa.Schema], None]
    ) -> AbstractContextManager[None]:
        """Check the schema at the connector's commit."""
        return self._pending_commits.guard_schema(
            self._get_record_key(record_path), check
        )

    @_spiral_write_call
    def flush(self) -> None:
        """Insert all ready batches into the connector."""
        for record_key in list(self._pending_batches):
            self._flush_by_key(record_key)

    def refresh_table(self, record_path: tuple[str, ...]) -> None:
        """Nothing to refresh: every read queries the connector's backend (ITL-1408)."""

    def flush_result_batch(
        self, record_path: tuple[str, ...], *, publish_records: bool
    ) -> None:
        """Commit a durable result table even if no pipeline records are stored."""
        self.flush_batch(record_path)

    @_spiral_write_call
    def flush_batch(self, record_path: tuple[str, ...]) -> None:
        """Commit one table's ready records."""
        self._flush_by_key(self._get_record_key(record_path))

    @_spiral_write_call
    def flush_batch_in_order(self, record_path: tuple[str, ...]) -> None:
        """Commit ready pipeline records, retrying a failed append in row order."""
        self._flush_by_key(self._get_record_key(record_path), in_order=True)

    @_spiral_write_call
    def flush_result_batch_in_order(
        self, record_path: tuple[str, ...], *, publish_records: bool
    ) -> None:
        """Commit a result table's ready records, retrying a failed SpiralDB append
        one row at a time, in order, up to the first row that fails.

        A node run that batches its commits (``node_run.batch_node_commits``) uses
        this for its result tables, so a permanent failure keeps the results before
        the failing row durable, and their records publishable, as a node committing
        after every row does. The failing row's and every later row's records are
        withdrawn. A write of one row reads the keys the table holds again, so a
        row the failed batch stored after all is never written twice.

        For a definite failure, the durable rows are those a node committing after
        every row keeps. After an ambiguous reply, every row before the first
        failing row is published, including a row the service had already accepted
        (the retry finds it stored and does not append it again). Only a row the
        service accepted beyond that prefix, from the failing row on, can stay
        stored with no pipeline record pointing to it, which is harmless: results
        are a cache keyed by input hash, a later run reuses it, and no pipeline
        record dangles.

        Args:
            record_path: The result table's path.
            publish_records: As for ``flush_result_batch`` (this store publishes
                every committed result).

        Raises:
            Exception: The first failing row's error, with the batch's error as a
                note, or the original error if the batch failed before an append.
        """
        self._flush_by_key(self._get_record_key(record_path), in_order=True)

    def _flush_by_key(self, record_key: str, *, in_order: bool = False) -> None:
        """Commit the ready records at a key shared by all views.

        Args:
            record_key: The table's record key.
            in_order: After a failed SpiralDB append, write the rows one at a time
                (``flush_result_batch_in_order``).
        """
        queued_schema = self._schema_from_record_key(record_key)
        if self._sql_store is not None:
            active_schema = self._sql_store.get_current_store_schema()
            if queued_schema != active_schema:
                raise OrcapodDatabaseError(
                    f"Pending store batch belongs to schema "
                    f"{queued_schema!r}, not active schema {active_schema!r}; "
                    "switch back to the original schema and retry the flush"
                )
        ready = self._pending_commits.take_ready(record_key)
        if ready is None:
            return
        pending, ids = ready
        append_failed = False

        def note_append_failure() -> None:
            nonlocal append_failed
            append_failed = True

        try:
            self._write_pending(
                record_key,
                pending,
                queued_schema,
                on_append_error=note_append_failure if in_order else None,
            )
        except Exception as batch_error:
            if not append_failed or pending.num_rows < 2:
                self._pending_commits.fail_batch(record_key, pending, ids)
                raise
            # Raises, having failed the rows from the first failing one on.
            self._write_rows_in_order(
                record_key, pending, ids, queued_schema, batch_error
            )
            self._committed(record_key, ids)
        except BaseException:
            self._pending_commits.fail_batch(record_key, pending, ids)
            raise
        else:
            self._committed(record_key, ids)
        finally:
            if record_key not in self._pending_batches:
                self._discard_pending_state(record_key)

    def _committed(self, record_key: str, ids: set[bytes]) -> None:
        """Release committed rows' dependents and tell the receipt peers."""
        self._pending_commits.forget(record_key, ids)
        self._pending_commits.finish(
            record_key,
            committed=True,
            ids=ids if record_key in self._pending_batches else None,
        )
        if self._receipt_peers is not None:
            with _receipt_queue_lock:
                peers = tuple(self._receipt_peers.items())
            for peer, connector in peers:
                if peer is not self._pending_commits:
                    peer.note_peer_receipts(
                        record_key,
                        ids,
                        same_connection=connector is self._connector,
                    )

    def _write_pending(
        self,
        record_key: str,
        pending: pa.Table,
        queued_schema: str | None,
        *,
        on_append_error: Callable[[], None] | None = None,
    ) -> None:
        """Write rows taken from a table's queue, in the table's transaction."""
        skip_duplicates = self._pending_skip_existing.get(record_key, False)
        record_path = self._record_path_from_key(record_key)
        table_name = self._path_to_table_name(record_path)
        self._require_table_name(table_name)
        if (tables := self._spiral) is not None:
            transaction = nullcontext((None, tables.has_table(table_name)))
        elif self._sql_store is None:
            transaction = nullcontext(
                (None, table_name in self._connector.get_table_names())
            )
        else:
            assert queued_schema is not None
            transaction = self._sql_store.store_table_transaction(
                table_name,
                store_table_path_json(record_path).decode(),
                schema=queued_schema,
            )
        with transaction as (schema, table_exists):
            self._write_ready_batch(
                record_key,
                table_name,
                pending,
                skip_duplicates,
                table_exists,
                schema,
                on_append_error=on_append_error,
            )

    def _write_rows_in_order(
        self,
        record_key: str,
        pending: pa.Table,
        ids: set[bytes],
        queued_schema: str | None,
        batch_error: Exception,
    ) -> None:
        """Write a failed batch's rows one at a time, in order, up to the first that
        fails (``flush_result_batch_in_order``); release each committed row's records.

        Args:
            record_key: The table's record key.
            pending: The rows the failed write held.
            ids: Their record ids.
            queued_schema: The store schema they were queued under.
            batch_error: The failed write's error.

        Raises:
            BaseException: The first failing row's error, noted with the batch error's type;
                the rows from it on are failed as the batch would have been.
        """
        row_ids = cast("list[bytes]", pending[self.RECORD_ID_COLUMN].to_pylist())
        for position, record_id in enumerate(row_ids):
            try:
                self._write_pending(
                    record_key, pending.slice(position, 1), queued_schema
                )
            except BaseException as row_error:
                self._pending_commits.fail_batch(
                    record_key,
                    pending.slice(position),
                    ids.difference(row_ids[:position]),
                )
                row_error.add_note(
                    f"Writing the {pending.num_rows} rows as one batch failed first "
                    f"({type(batch_error).__name__}). The "
                    f"{position} rows before this one were written one at a time."
                )
                raise
            self._pending_commits.forget(
                record_key, {record_id}, keep_schema_check=True
            )
            self._pending_commits.finish(record_key, committed=True, ids={record_id})

    def _write_ready_batch(
        self,
        record_key: str,
        table_name: str,
        pending: pa.Table,
        skip_duplicates: bool,
        table_exists: bool,
        schema: str | None,
        *,
        on_append_error: Callable[[], None] | None,
    ) -> None:
        """Check the current schema and write the ready rows."""
        tables = self._spiral
        if tables is not None:
            # The rows against the table as it is now: it may have been made since
            # they were buffered, recording another data context or other identifiers
            # (compared as recorded, before any form is converted: ITL-1371).
            tables.validate(pending, table_name)
            if table_exists:
                self._refuse_changed_columns(
                    self._record_path_from_key(record_key),
                    storage_form_schema(pending.schema),
                    [tables.recorded_schema(table_name)],
                )
        columns = _arrow_schema_to_column_infos(pending.schema)
        # Look up the held schema inside the write transaction (ITL-1367).
        existing = self._stored_columns(table_name, schema) if table_exists else None
        check = self._pending_commits.schema_check(record_key)
        if check is not None:
            if existing is None:
                schema_now = pending.schema
            elif tables is not None:
                # As recorded: field and schema metadata included, as
                # ``get_table_schema`` gives it.
                schema_now = tables.arrow_schema(table_name)
            else:
                schema_now = pa.schema(existing)
            if tables is None:
                check(schema_now)
            else:
                # The caller's check runs outside this operation. Its public calls
                # and the following write each open a fresh snapshot.
                with tables.outside_operation():
                    check(schema_now)
        if existing is not None:
            if self.keeps_field_metadata and tables is None:
                # A different handle may have created the table after this batch
                # was queued. The connector's ColumnInfo omits field metadata.
                held = self._read_stored_schema(table_name, schema)
                if held is not None:
                    self._refuse_changed_columns(
                        self._record_path_from_key(record_key), pending, [held]
                    )
            # A connector reads text and binary back in their large variants,
            # which are the same types (ITL-1162).
            existing_cols = {f.name: cast(pa.DataType, f.type) for f in existing}
            pending_cols = {
                c.name: normalize_to_large_types(c.arrow_type, keep_null=True)
                for c in columns
            }
            if existing_cols != pending_cols:

                def _fmt(cols: Mapping[str, pa.DataType]) -> str:
                    return (
                        "{"
                        + ", ".join(f"{k}: {v}" for k, v in sorted(cols.items()))
                        + "}"
                    )

                raise ValueError(
                    f"Schema mismatch for table {table_name!r}: "
                    f"existing={_fmt(existing_cols)}, "
                    f"pending={_fmt(pending_cols)}. "
                    "Schema evolution is not supported."
                )
            pending = in_held_column_order(pending, existing)

        # Another writer can commit an ID after it was checked at add time.
        # Use the connector's atomic insert-if-missing for both modes.
        if tables is not None:
            # Write only keys that are absent from the scope's key index.
            tables.write(table_name, pending, on_append_error=on_append_error)
        elif self._sql_store is None:
            self._connector.create_table_if_not_exists(
                table_name, columns, pk_column=self.RECORD_ID_COLUMN
            )
            self._connector.upsert_records(
                table_name,
                pending,
                id_column=self.RECORD_ID_COLUMN,
                skip_existing=True,
            )
        else:
            assert schema is not None
            self._sql_store.create_table_if_not_exists(
                table_name, columns, pk_column=self.RECORD_ID_COLUMN, schema=schema
            )
            if table_exists:
                self._sql_store.insert_store_records(
                    table_name,
                    pending,
                    id_column=self.RECORD_ID_COLUMN,
                    skip_duplicates=skip_duplicates,
                    schema=schema,
                )
            else:
                # The store transaction serializes creation with other store writers.
                self._sql_store.upsert_records(
                    table_name,
                    pending,
                    id_column=self.RECORD_ID_COLUMN,
                    skip_existing=skip_duplicates,
                    schema=schema,
                )

    # ── Read methods ──────────────────────────────────────────────────────────

    @_one_spiral_operation
    def spiral_records_match_context(
        self, record_path: tuple[str, ...], current: str
    ) -> bool:
        """Whether a writable SpiralDB path has no rows of another data context."""
        tables = self._spiral
        if tables is None:
            return False
        full_path = self._path_prefix + record_path
        name = self._path_to_table_name(full_path)
        self._require_table_name(name)
        try:
            stored = tables.recorded_data_context(name)
        except (OrcapodDatabaseError, SpiralTableCollisionError):
            raise
        except Exception as exc:
            raise OrcapodDatabaseReadError(name, full_path) from exc
        pending = self._pending_batches.get(self._get_record_key(record_path))
        return (stored is None or stored == current) and (
            pending is None or tables.data_context(pending) == current
        )

    @property
    def spiral_writable(self) -> bool:
        """Whether this database uses writable SpiralDB scopes."""
        return self._spiral_connector is not None

    def spiral_write_scope(self) -> AbstractContextManager[None]:
        """Use this writable database's run scope or open a direct one."""
        tables = self._spiral
        return (
            tables.write_scope(invocation=True) if tables is not None else nullcontext()
        )

    def spiral_acquire_write_lock(self) -> None:
        """Acquire the active write scope's lock for this writable SpiralDB database."""
        if (tables := self._spiral) is not None:
            tables.acquire_write_lock()

    def spiral_completion_lookup(
        self, record_path: tuple[str, ...]
    ) -> Callable[[bytes], bool] | None:
        """Create a completion lookup for one execution of a side-effect node.

        Each lookup consults this database's pending receipts, then the committed
        receipts as the run's shared key index has them. Every connector of the
        dataset in the run's scope updates that index as it commits, so a receipt
        committed during the execution, by any of them, is seen at once. Without a
        write scope the committed ids are read once, at the
        first lookup that needs them.

        Args:
            record_path: The invocation log's path.

        Returns:
            An existence lookup for a writable SpiralDB log, or None for other stores.
        """
        tables = self._spiral
        if tables is None:
            return None
        record_key = self._get_record_key(record_path)
        full_path = self._path_prefix + record_path
        stored_ids: set[bytes] | None = None

        def committed(record_id: bytes) -> bool:
            nonlocal stored_ids
            table_name = self._path_to_table_name(full_path)
            self._require_table_name(table_name)
            try:
                held = tables.holds_record_id(table_name, record_id)
            except (OrcapodDatabaseError, SpiralTableCollisionError):
                raise
            except Exception as exc:
                raise OrcapodDatabaseReadError(table_name, full_path) from exc
            if held is not None:
                return held
            if stored_ids is None:
                with tables.operation():
                    table = self._get_committed_table(record_path, schema=None)
                stored_ids = (
                    set()
                    if table is None
                    else set(
                        cast("list[bytes]", table[self.RECORD_ID_COLUMN].to_pylist())
                    )
                )
            return record_id in stored_ids

        def completed(record_id: bytes) -> bool:
            if record_id in self._pending_record_ids.get(record_key, ()):
                return True
            if committed(record_id):
                report_records(record_key, added=set(), durable={record_id})
                return True
            return False

        return completed

    @_one_spiral_operation
    def get_record_by_id(
        self,
        record_path: tuple[str, ...],
        record_id: str | bytes,
        record_id_column: str | None = None,
        flush: bool = False,
        *,
        committed_only: bool = False,
    ) -> pa.Table | None:
        """Read the record stored under ``record_id``, pending rows included.

        Args:
            record_path: The table's path, relative to this view's ``base_path``.
            record_id: The record's id (text is encoded as UTF-8).
            record_id_column: The name to return the record id under; ``None``
                leaves it out.
            flush: Whether to flush every pending batch before reading.
            committed_only: Whether to read committed rows only, leaving pending
                rows out.

        Returns:
            The record's rows, or ``None`` when no row has that id.
        """
        if flush:
            self.flush()
        record_id = coerce_record_id(record_id)
        record_key = self._get_record_key(record_path)
        schema = self._schema_from_record_key(record_key)

        # Check pending first
        if not committed_only and record_id in self._pending_record_ids.get(
            record_key, set()
        ):
            pending = self._pending_batches[record_key]
            filtered = pending.filter(pc.field(self.RECORD_ID_COLUMN) == record_id)
            if filtered.num_rows > 0:
                table = None
                if self._sql_store is not None:
                    full_path = self._path_prefix + record_path
                    table = self._find_committed_table(
                        self._path_to_table_name(full_path), full_path, schema=schema
                    )
                if table is not None and observing_records():
                    evidence = self._pending_commits.receipt_peer_evidence(
                        record_key, record_id
                    )
                    if evidence is True or (
                        evidence is False
                        and isinstance(self._connector, PostgreSQLConnector)
                        and self._connector._has_committed_record(  # pyright: ignore[reportPrivateUsage]  # confirm peer evidence on the writer session
                            table, self.RECORD_ID_COLUMN, record_id
                        )
                    ):
                        report_records(record_key, added=set(), durable={record_id})
                return self._handle_record_id_column(filtered, record_id_column)

        # Check committed
        committed = self._get_committed_table(record_path, schema=schema)
        if committed is None:
            return None
        filtered = committed.filter(pc.field(self.RECORD_ID_COLUMN) == record_id)
        if filtered.num_rows == 0:
            return None
        # This lookup already read the row from committed storage.
        report_records(record_key, added=set(), durable={record_id})
        return self._handle_record_id_column(filtered, record_id_column)

    @_one_spiral_operation
    def get_all_records(
        self,
        record_path: tuple[str, ...],
        record_id_column: str | None = None,
    ) -> pa.Table | None:
        """Read every record of a table: its committed rows, then its pending rows.

        Args:
            record_path: The table's path, relative to this view's ``base_path``.
            record_id_column: The name to return the record ids under; ``None``
                leaves them out.

        Returns:
            The table's rows, or ``None`` when it holds none.
        """
        record_key = self._get_record_key(record_path)
        parts: list[pa.Table] = []

        committed = self._get_committed_table(
            record_path, schema=self._schema_from_record_key(record_key)
        )
        if committed is not None and committed.num_rows > 0:
            parts.append(committed)
        pending = self._pending_batches.get(record_key)
        if pending is not None and pending.num_rows > 0:
            # Matched to the stored rows just read, by name (ITL-1367).
            if committed is not None:
                pending = in_held_column_order(
                    pending,
                    [
                        f.with_type(normalize_to_large_types(f.type, keep_null=True))
                        for f in committed.schema
                    ],
                )
            parts.append(pending)

        if not parts:
            return None
        table = parts[0] if len(parts) == 1 else pa.concat_tables(_alike(parts))
        return self._handle_record_id_column(table, record_id_column)

    @_one_spiral_operation
    def get_committed_records(
        self, record_path: tuple[str, ...], record_id_column: str | None = None
    ) -> pa.Table | None:
        """Return committed records without reading the pending batch."""
        key = self._get_record_key(record_path)
        table = self._get_committed_table(
            record_path, schema=self._schema_from_record_key(key)
        )
        if table is None or table.num_rows == 0:
            return None
        return self._handle_record_id_column(table, record_id_column)

    @_one_spiral_operation
    def get_records_by_ids(
        self,
        record_path: tuple[str, ...],
        record_ids: Collection[str | bytes],
        record_id_column: str | None = None,
        flush: bool = False,
    ) -> pa.Table | None:
        """Read the records stored under any of ``record_ids``, pending rows included.

        Args:
            record_path: The table's path, relative to this view's ``base_path``.
            record_ids: The records' ids (text is encoded as UTF-8).
            record_id_column: The name to return the record ids under; ``None``
                leaves them out.
            flush: Whether to flush every pending batch before reading.

        Returns:
            The matching rows, or ``None`` when none matches or no id is given.
        """
        if flush:
            self.flush()
        ids_list = [coerce_record_id(r) for r in record_ids]
        if not ids_list:
            return None
        all_records = self.get_all_records(
            record_path, record_id_column=self.RECORD_ID_COLUMN
        )
        if all_records is None:
            return None
        filtered = all_records.filter(
            pc.is_in(all_records[self.RECORD_ID_COLUMN], pa.array(ids_list))
        )
        if filtered.num_rows == 0:
            return None
        return self._handle_record_id_column(filtered, record_id_column)

    @_one_spiral_operation
    def get_records_with_column_value(
        self,
        record_path: tuple[str, ...],
        column_values: Collection[tuple[str, Any]] | Mapping[str, Any],
        record_id_column: str | None = None,
        flush: bool = False,
        *,
        columns: Collection[str] | None = None,
        committed_only: bool = False,
    ) -> pa.Table | None:
        """Read the records whose columns hold all the given values.

        Args:
            record_path: The table's path, relative to this view's ``base_path``.
            column_values: ``(column, value)`` pairs, or a mapping of them, that a
                row must all match; column names are those of the stored schema.
            record_id_column: The name to return the record ids under; ``None``
                leaves them out.
            flush: Whether to flush every pending batch before reading.
            columns: The stored columns to return; ``None`` returns every column.
            committed_only: Whether to read committed rows only, leaving pending
                rows out.

        Returns:
            The matching rows, or ``None`` when none matches.
        """
        if flush:
            self.flush()
        pairs = (
            list(cast(Mapping[str, Any], column_values).items())
            if isinstance(column_values, Mapping)
            else list(cast(Collection[tuple[str, Any]], column_values))
        )

        if columns is None:
            read_records = (
                self.get_committed_records if committed_only else self.get_all_records
            )
            all_records = read_records(
                record_path, record_id_column=self.RECORD_ID_COLUMN
            )
        else:
            # Keep the requested and predicate columns for readback and filtering.
            required = list(dict.fromkeys([*columns, self.RECORD_ID_COLUMN]))
            required.extend(name for name, _ in pairs if name not in required)
            key = self._get_record_key(record_path)
            committed = self._get_committed_table(
                record_path,
                schema=self._schema_from_record_key(key),
                columns=required,
                project_spiral=committed_only,
            )
            pending = None if committed_only else self._pending_batches.get(key)
            parts = [
                part.select(required)
                for part in (committed, pending)
                if part is not None and part.num_rows
            ]
            all_records = pa.concat_tables(_alike(parts)) if parts else None
        if all_records is None:
            return None

        expr = None
        for col, val in pairs:
            e = pc.field(col) == val
            expr = e if expr is None else expr & e  # type: ignore[assignment]

        filtered = all_records.filter(expr)
        if filtered.num_rows == 0:
            return None
        if columns is not None:
            filtered = filtered.select([*columns, self.RECORD_ID_COLUMN])
        return self._handle_record_id_column(filtered, record_id_column)

    # ── Config ────────────────────────────────────────────────────────────────

    def to_config(self, db_registry: Any = None) -> dict[str, Any]:
        """Serialize configuration to a JSON-compatible dict."""
        return {
            "type": CONNECTOR_DATABASE_TYPE,
            "connector": self._connector.to_config(),
            "base_path": list(self._path_prefix),
            "max_hierarchy_depth": self.max_hierarchy_depth,
        }

    @classmethod
    def config_for_resave(cls, config: dict[str, Any]) -> dict[str, Any]:
        """Apply the save policy of the retained connector."""
        from orcapod.pipeline.serialization import connector_owner_config_for_resave

        return connector_owner_config_for_resave(config)

    @classmethod
    def from_config(cls, config: dict[str, Any]) -> ConnectorArrowDatabase:
        """Refuse: a connector is not rebuilt from a saved configuration (ITL-1391).

        The connection is the user's to supply: a loaded job is given its database,
        ``PipelineJob.load(path, database=ConnectorArrowDatabase(<connector>))``.

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError(
            "A connector database is not rebuilt from its saved configuration: build "
            "ConnectorArrowDatabase(<connector>) and pass it."
        )
