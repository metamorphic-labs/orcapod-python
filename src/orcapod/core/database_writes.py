"""Collect additional database flushes at the node write sites."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING, cast

from orcapod.errors import OrcapodDatabaseError

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from orcapod.protocols.database_protocols import ArrowDatabaseProtocol


def _backend(database: ArrowDatabaseProtocol) -> ArrowDatabaseProtocol:
    """Unwrap library views that forward operations to a backend."""
    from orcapod.databases.extension_aware_database import ExtensionAwareDatabase

    while isinstance(database, ExtensionAwareDatabase):
        database = database._db  # pyright: ignore[reportPrivateUsage]
    return database


def _queue(database: ArrowDatabaseProtocol) -> object:
    """Use the shared queue as the identity of a built-in store and its views."""
    backend = _backend(database)
    return getattr(backend, "_pending_commits", backend)


def _all_durable(
    database: ArrowDatabaseProtocol, path: tuple[str, ...], ids: Sequence[bytes]
) -> bool:
    """Check committed IDs separately from buffered retries and duplicate upserts."""
    # The database modules can reach the node write sites via core protocols.
    from orcapod.databases.connector_arrow_database import ConnectorArrowDatabase
    from orcapod.databases.delta_lake_databases import DeltaTableDatabase
    from orcapod.databases.in_memory_databases import InMemoryArrowDatabase
    from orcapod.databases.utils import sql_table_identifier

    backend = _backend(database)
    unique_ids = set(ids)
    if isinstance(backend, DeltaTableDatabase):
        return unique_ids.issubset(backend._stored_ids(path))  # pyright: ignore[reportPrivateUsage]
    if isinstance(backend, InMemoryArrowDatabase):
        key = backend._get_record_key(path)  # pyright: ignore[reportPrivateUsage]
        return unique_ids.issubset(backend._committed_id_index(key))  # pyright: ignore[reportPrivateUsage]
    if isinstance(backend, ConnectorArrowDatabase):
        key = backend._get_record_key(path)  # pyright: ignore[reportPrivateUsage]
        schema = backend._schema_from_record_key(key)  # pyright: ignore[reportPrivateUsage]
        full_path = backend.base_path + path
        name = backend._path_to_table_name(full_path)  # pyright: ignore[reportPrivateUsage]
        table = backend._find_committed_table(  # pyright: ignore[reportPrivateUsage]
            name, full_path, schema=schema
        )
        if table is None:
            return False
        schema, name = table
        column = backend.RECORD_ID_COLUMN
        batches = backend._connector.iter_batches(  # pyright: ignore[reportPrivateUsage]
            f'SELECT "{column}" FROM {sql_table_identifier(name, schema)}'
        )
        for batch in batches:
            unique_ids.difference_update(cast("list[bytes]", batch[column].to_pylist()))
            if not unique_ids:
                return True
        return False
    rows = database.get_records_by_ids(path, unique_ids)
    return (
        rows is not None
        and rows.num_rows >= len(unique_ids)
        and all(database.pending_result(path, row) is None for row in unique_ids)
    )


@dataclass
class _Write:
    """One write site that still needs its database's final whole flush."""

    database: ArrowDatabaseProtocol
    sample_id: bytes
    function: bool


class DatabaseWrites:
    """A run's writes to objects outside the job's original flush sequence."""

    def __init__(self, owned: tuple[ArrowDatabaseProtocol, ...]) -> None:
        self._owned: tuple[ArrowDatabaseProtocol, ...] = owned
        self._covered: set[int] = {id(_queue(database)) for database in owned}
        self._writes: dict[tuple[int, tuple[str, ...]], _Write] = {}

    def _covered_by_owned_wrapper(
        self,
        database: ArrowDatabaseProtocol,
        path: tuple[str, ...],
        rows: Sequence[bytes],
    ) -> bool:
        """Recognize aliases of an opaque job store by their shared commit token."""
        full_path = database.base_path + path
        opaque = _queue(database) is _backend(database)
        candidates = [
            owned
            for owned in self._owned
            if (opaque or _queue(owned) is _backend(owned))
            and full_path[: len(owned.base_path)] == owned.base_path
        ]
        if not candidates:
            return False
        for row in rows:
            token = database.pending_result(path, row)
            if token is None:
                continue
            for owned in candidates:
                relative = full_path[len(owned.base_path) :]
                try:
                    if owned.pending_result(relative, row) is token:
                        return True
                except (ValueError, OrcapodDatabaseError):
                    # An independent store has no such pending record.
                    continue
            break  # A pending row is enough to check where the table is queued.
        return False

    def databases(self) -> dict[int, ArrowDatabaseProtocol]:
        """Return one view per enrolled store in write order."""
        result: dict[int, ArrowDatabaseProtocol] = {}
        for (queue, _), write in self._writes.items():
            _ = result.setdefault(queue, write.database)
        return result

    def function_databases(self) -> dict[int, ArrowDatabaseProtocol]:
        """Return attachments whose function writes may be durable before job commit."""
        return {
            queue: write.database
            for (queue, _), write in self._writes.items()
            if write.function
        }

    @contextmanager
    def track(
        self,
        database: ArrowDatabaseProtocol,
        path: tuple[str, ...],
        record_ids: Sequence[bytes],
        *,
        skip_duplicates: bool,
        function: bool,
    ) -> Iterator[None]:
        """Enroll a write unless every ID is already committed."""
        key = (id(_queue(database)), database.base_path + path)
        if (
            key[0] in self._covered
            or key in self._writes
            or (skip_duplicates and _all_durable(database, path, record_ids))
        ):
            yield
            return

        try:
            yield
        except Exception:
            # A write can queue records and then fail an automatic table commit.
            # Keep any such attachment eligible for the job's best-effort flush.
            for row in record_ids:
                try:
                    if database.pending_result(path, row) is not None:
                        if not self._covered_by_owned_wrapper(database, path, (row,)):
                            self._writes[key] = _Write(database, row, function)
                        break
                except (ValueError, OrcapodDatabaseError):
                    continue
            raise
        if not self._covered_by_owned_wrapper(database, path, record_ids):
            self._writes[key] = _Write(database, record_ids[0], function)

    def exclude_unpublished_result(
        self, database: ArrowDatabaseProtocol, path: tuple[str, ...]
    ) -> None:
        """Leave dry-run results queued when the table commit kept them there."""
        key = (id(_queue(database)), database.base_path + path)
        write = self._writes.get(key)
        if (
            write is not None
            and database.pending_result(path, write.sample_id) is not None
        ):
            del self._writes[key]


_run_writes: ContextVar[DatabaseWrites | None] = ContextVar("_run_writes", default=None)


@contextmanager
def collect_database_writes(writes: DatabaseWrites) -> Iterator[None]:
    """Share the run's write collection with its synchronous and async nodes."""
    token = _run_writes.set(writes)
    try:
        yield
    finally:
        _run_writes.reset(token)


@contextmanager
def track_database_write(
    database: ArrowDatabaseProtocol,
    path: tuple[str, ...],
    record_ids: Sequence[bytes],
    *,
    skip_duplicates: bool = True,
    function: bool = False,
) -> Iterator[None]:
    """Track a write when the node is running as part of a job."""
    run = _run_writes.get()
    if run is None or not record_ids or not database.stores_records:
        yield
        return
    with run.track(
        database, path, record_ids, skip_duplicates=skip_duplicates, function=function
    ):
        yield


def exclude_unpublished_result(
    database: ArrowDatabaseProtocol, path: tuple[str, ...]
) -> None:
    """Keep a dry-run result queued when the job's store did not publish it."""
    run = _run_writes.get()
    if run is not None:
        run.exclude_unpublished_result(database, path)
