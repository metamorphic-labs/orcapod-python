"""ExtensionAwareDatabase — ArrowDatabaseProtocol wrapper that handles extension type registration.

Wraps any ``ArrowDatabaseProtocol`` backend and transparently applies the
register → cast pattern on every read result:

1. Call ``register_discovered_logical_types(converter, table.schema)`` to ensure
   all Arrow extension types found in the returned table's field metadata are
   registered with the converter.
2. Call ``converter.apply_logical_types(table)`` to re-wrap columns that
   were loaded as plain storage types into their correct extension types.
   This operation is zero-copy (``pa.ExtensionArray.from_storage`` per chunk).

Write operations pass through to the underlying database unchanged.

Example::

    db = DeltaTableDatabase("/path/to/store")
    ext_db = ExtensionAwareDatabase(db, converter=type_converter)
    table = ext_db.get_all_records(("results", "my_fn"))
    # table columns have proper extension types applied
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping
from typing import TYPE_CHECKING, Any, cast


from contextlib import nullcontext

from orcapod.logical_types.database_hooks import register_discovered_logical_types
from orcapod.protocols.database_protocols import (
    ArrowDatabaseProtocol,
    PublisherIdentityProtocol,
)
from orcapod.protocols.spiraldb_run import (
    InOrderFlushProtocol,
    SpiralDBRunLookupProtocol,
)

if TYPE_CHECKING:
    from contextlib import AbstractContextManager

    import pyarrow as pa

    from orcapod.databases._pending_commits import PendingCommit
    from orcapod.logical_types.protocols import TypeConverterProtocol


class ExtensionAwareDatabase:
    """``ArrowDatabaseProtocol`` wrapper that auto-registers and applies extension types.

    **Provisional.** This wrapper is expected to be integrated more closely with the
    underlying database classes (ITL-1539), so its public form may change.

    All read methods delegate to the wrapped *db*, then:

    1. Walk the returned table's schema to find any extension types (from
       preserved ``ARROW:extension:*`` field metadata).
    2. Register any newly discovered types with *converter* via
       ``register_discovered_logical_types``.
    3. Re-wrap columns that were loaded as plain storage types into their
       correct Arrow extension types via ``converter.apply_logical_types``
       (zero-copy).

    Write methods and ``flush`` delegate directly without modification.

    Args:
        db: Any ``ArrowDatabaseProtocol`` backend.
        converter: The ``TypeConverterProtocol`` to use for registration and
            lookup.
    """

    def __init__(
        self,
        db: ArrowDatabaseProtocol,
        converter: TypeConverterProtocol,
    ) -> None:
        self._db = db
        self._converter = converter

    # ── Internal helper ───────────────────────────────────────────────────────

    def _process(self, table: pa.Table | None) -> pa.Table | None:
        """Register extension types and re-wrap columns, or return None unchanged."""
        if table is None:
            return None
        register_discovered_logical_types(self._converter, table.schema)
        return self._converter.apply_logical_types(table)

    # ── Read methods ──────────────────────────────────────────────────────────

    def get_table_schema(self, record_path: tuple[str, ...]) -> pa.Schema | None:
        """Read the current stored schema from the wrapped database."""
        return self._db.get_table_schema(record_path)

    def get_publisher_identity(self) -> str | None:
        """Return the wrapped database's authenticated identity when available."""
        if isinstance(self._db, PublisherIdentityProtocol):
            return self._db.get_publisher_identity()
        return None

    def spiral_records_match_context(
        self, record_path: tuple[str, ...], current: str
    ) -> bool:
        """Delegate the metadata check when the wrapped store supports it."""
        return isinstance(
            self._db, SpiralDBRunLookupProtocol
        ) and self._db.spiral_records_match_context(record_path, current)

    def spiral_completion_lookup(
        self, record_path: tuple[str, ...]
    ) -> Callable[[bytes], bool] | None:
        """Delegate the completion lookup when the wrapped store supports it."""
        if isinstance(self._db, SpiralDBRunLookupProtocol):
            return self._db.spiral_completion_lookup(record_path)
        return None

    @property
    def spiral_writable(self) -> bool:
        """Whether the wrapped database uses writable SpiralDB scopes."""
        return (
            isinstance(self._db, SpiralDBRunLookupProtocol) and self._db.spiral_writable
        )

    def spiral_write_scope(self) -> AbstractContextManager[None]:
        """Delegate the write scope when the wrapped store supports it."""
        if isinstance(self._db, SpiralDBRunLookupProtocol):
            return self._db.spiral_write_scope()
        return nullcontext()

    def spiral_acquire_write_lock(self) -> None:
        """Delegate write lock acquisition when the wrapped store supports it."""
        if isinstance(self._db, SpiralDBRunLookupProtocol):
            self._db.spiral_acquire_write_lock()

    def get_record_by_id(
        self,
        record_path: tuple[str, ...],
        record_id: bytes,
        record_id_column: str | None = None,
        flush: bool = False,
        *,
        committed_only: bool = False,
    ) -> pa.Table | None:
        return self._process(
            self._db.get_record_by_id(
                record_path,
                record_id,
                record_id_column=record_id_column,
                flush=flush,
                committed_only=committed_only,
            )
        )

    def get_all_records(
        self,
        record_path: tuple[str, ...],
        record_id_column: str | None = None,
    ) -> pa.Table | None:
        return self._process(
            self._db.get_all_records(record_path, record_id_column=record_id_column)
        )

    def get_committed_records(
        self, record_path: tuple[str, ...], record_id_column: str | None = None
    ) -> pa.Table | None:
        """Process extension types in committed records."""
        return self._process(
            self._db.get_committed_records(record_path, record_id_column)
        )

    def get_records_by_ids(
        self,
        record_path: tuple[str, ...],
        record_ids: Collection[bytes],
        record_id_column: str | None = None,
        flush: bool = False,
    ) -> pa.Table | None:
        return self._process(
            self._db.get_records_by_ids(
                record_path,
                record_ids,
                record_id_column=record_id_column,
                flush=flush,
            )
        )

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
        return self._process(
            self._db.get_records_with_column_value(
                record_path,
                column_values,
                record_id_column=record_id_column,
                flush=flush,
                committed_only=committed_only,
                **({"columns": columns} if columns is not None else {}),
            )
        )

    # ── Write methods (pass-through) ──────────────────────────────────────────

    def add_record(
        self,
        record_path: tuple[str, ...],
        record_id: bytes,
        record: pa.Table,
        skip_duplicates: bool = False,
        flush: bool = False,
    ) -> None:
        self._db.add_record(
            record_path,
            record_id,
            record,
            skip_duplicates=skip_duplicates,
            flush=flush,
        )

    def add_records(
        self,
        record_path: tuple[str, ...],
        records: pa.Table,
        record_id_column: str | None = None,
        skip_duplicates: bool = False,
        flush: bool = False,
    ) -> None:
        self._db.add_records(
            record_path,
            records,
            record_id_column=record_id_column,
            skip_duplicates=skip_duplicates,
            flush=flush,
        )

    @property
    def keeps_field_metadata(self) -> bool:
        """Whether the wrapped database keeps Arrow field metadata (ITL-1019).

        A wrapped database without the member does not keep it, so the wrapper never
        states more than the database it wraps.
        """
        from orcapod.protocols.database_protocols import keeps_field_metadata

        return keeps_field_metadata(self._db)

    def validate_records(self, records: pa.Table) -> None:
        """Raise ``ValueError`` if the wrapped database could not store ``records``.

        Delegates to the wrapped database when it can check rows before writing
        (``RecordValidatingDatabaseProtocol``); otherwise accepts them.
        """
        from orcapod.protocols.database_protocols import (
            RecordValidatingDatabaseProtocol,
        )

        if isinstance(self._db, RecordValidatingDatabaseProtocol):
            self._db.validate_records(records)

    def flush(self) -> None:
        self._db.flush()

    @property
    def batch_size(self) -> int:
        """The wrapped database's ``batch_size``.

        Raises:
            AttributeError: If the wrapped database has none, so this wrapper
                satisfies ``TableCommittingDatabaseProtocol`` only when the
                wrapped database does.
        """
        return getattr(self._db, "batch_size")  # noqa: B009  # AttributeError when absent, by design

    def flush_batch(self, record_path: tuple[str, ...]) -> None:
        """Flush the wrapped pipeline batch."""
        self._db.flush_batch(record_path)

    def flush_batch_in_order(self, record_path: tuple[str, ...]) -> None:
        """Flush the wrapped pipeline batch in order when the wrapped store can."""
        if isinstance(self._db, InOrderFlushProtocol):
            self._db.flush_batch_in_order(record_path)
        else:
            self._db.flush_batch(record_path)

    def flush_result_batch(
        self, record_path: tuple[str, ...], *, publish_records: bool
    ) -> None:
        """Flush the wrapped result batch."""
        self._db.flush_result_batch(record_path, publish_records=publish_records)

    def flush_result_batch_in_order(
        self, record_path: tuple[str, ...], *, publish_records: bool
    ) -> None:
        """Flush the wrapped result batch in order when the wrapped store can."""
        if isinstance(self._db, InOrderFlushProtocol):
            self._db.flush_result_batch_in_order(
                record_path, publish_records=publish_records
            )
        else:
            self._db.flush_result_batch(record_path, publish_records=publish_records)

    def pending_result(
        self, record_path: tuple[str, ...], record_id: bytes
    ) -> PendingCommit | None:
        """Return the wrapped database's pending commit dependency."""
        return self._db.pending_result(record_path, record_id)

    def fail_pending_result(self, record_path: tuple[str, ...]) -> None:
        """Withdraw the wrapped result batch's dependent records."""
        self._db.fail_pending_result(record_path)

    def guard_record(
        self, record_path: tuple[str, ...], record_id: bytes, dependency: PendingCommit
    ) -> AbstractContextManager[None]:
        """Guard a queued record in the wrapped database."""
        return self._db.guard_record(record_path, record_id, dependency)

    def guard_table_schema(
        self, record_path: tuple[str, ...], check: Callable[[pa.Schema], None]
    ) -> AbstractContextManager[None]:
        """Delegate the schema check to the database that commits the batch."""
        return self._db.guard_table_schema(record_path, check)

    @property
    def stores_records(self) -> bool:
        """Return whether the wrapped database retains records."""
        return self._db.stores_records

    @property
    def storage_location(self) -> str:
        """The wrapped database's storage location, if it names one."""
        return getattr(self._db, "storage_location")  # noqa: B009  # optional capability

    def refresh_table(self, record_path: tuple[str, ...]) -> None:
        """Refresh the wrapped database's table (ITL-1408)."""
        self._db.refresh_table(record_path)

    @property
    def require_storable(self) -> Callable[[pa.Schema], None]:
        """The wrapped database's ``require_storable`` (ITL-1162).

        A job node asks it about its stored tables when the database is attached,
        so a wrapped connector database refuses a table it cannot store before
        anything runs. Extension-typed columns are checked as given: a connector
        that cannot store their storage type with its metadata cannot store them.

        Raises:
            AttributeError: If the wrapped database has none, so this wrapper
                checks columns only when the wrapped database does.
        """
        return getattr(self._db, "require_storable")  # noqa: B009  # AttributeError when absent, by design

    @property
    def require_storable_path(self) -> Callable[[tuple[str, ...]], None]:
        """Delegate the optional record-path check to the wrapped database."""
        return getattr(self._db, "require_storable_path")  # noqa: B009  # AttributeError when absent, by design

    # ── Structural delegation ─────────────────────────────────────────────────

    @property
    def base_path(self) -> tuple[str, ...]:
        return self._db.base_path

    def at(self, *path_components: str) -> ExtensionAwareDatabase:
        """Return a scoped view, preserving the extension-aware wrapper."""
        return ExtensionAwareDatabase(
            self._db.at(*path_components),
            converter=self._converter,
        )

    def list_exact_table_paths(
        self, prefix: tuple[str, ...] = ()
    ) -> list[tuple[str, ...]]:
        """List the original paths using the wrapped database."""
        return self._db.list_exact_table_paths(prefix)

    def list_table_paths(self, prefix: tuple[str, ...] = ()) -> list[tuple[str, ...]]:
        """List the paths of the tables stored under ``prefix``.

        Delegates to the wrapped database: what can be listed, and how exactly, is
        what that database can list.

        Args:
            prefix: Leading path components, relative to ``self.base_path``.

        Returns:
            The table paths, relative to ``self.base_path``, sorted.

        Raises:
            TableListingNotSupportedError: If the wrapped database cannot enumerate
                its tables.
        """
        return self._db.list_table_paths(prefix)

    def table_exists(self, record_path: tuple[str, ...]) -> bool:
        """Return ``True`` if a table exists at ``record_path``.

        Delegates directly to the wrapped database without any extension-type
        processing — this is a pure existence check, not a data read.

        Args:
            record_path: Path components identifying the table, relative to
                ``self.base_path``.

        Returns:
            ``True`` if a table exists at the given path, ``False`` otherwise.
        """
        return self._db.table_exists(record_path)

    def to_config(self) -> dict[str, Any]:
        return self._db.to_config()

    @classmethod
    def from_config(cls, config: dict[str, Any]) -> ExtensionAwareDatabase:
        """Rebuild the underlying store and wrap it with the default converter."""
        from orcapod.contexts import get_default_type_converter
        from orcapod.pipeline.serialization import resolve_database_from_config

        database = cast(ArrowDatabaseProtocol, resolve_database_from_config(config))
        converter = cast(
            "TypeConverterProtocol", cast(object, get_default_type_converter())
        )
        return cls(database, converter)


def unwrap_database_views(database: object) -> object:
    """The database under every ``ExtensionAwareDatabase`` wrapping ``database``.

    The one unwrap of the library's database views, for code that must see the
    backend: which SpiralDB connector a database writes through (its write scope) and
    in which mode (a saved job's binding).

    Args:
        database: Any database, wrapped or not.

    Returns:
        The innermost database; ``database`` itself when it is not wrapped.
    """
    while isinstance(database, ExtensionAwareDatabase):
        database = database._db  # pyright: ignore[reportPrivateUsage]  # the wrapper's backend
    return database
