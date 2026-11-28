"""Collect additional database flushes at the node write sites."""

from __future__ import annotations

import logging
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol, cast

from orcapod.errors import OrcapodDatabaseError

if TYPE_CHECKING:
    from collections.abc import (
        Callable,
        Collection,
        Iterator,
        Sequence,
    )
    from contextlib import AbstractContextManager

    import pyarrow as pa
    from orcapod.databases._pending_commits import PendingCommit

logger = logging.getLogger(__name__)

LogTable = tuple[str | None, tuple[str, ...]]


class WriteDatabase(Protocol):
    """The database operations needed at the node write sites."""

    @property
    def base_path(self) -> tuple[str, ...]:
        """Return the scope of this database view."""
        ...

    @property
    def stores_records(self) -> bool:
        """Return whether this database keeps the records it receives."""
        ...

    def get_records_by_ids(
        self,
        record_path: tuple[str, ...],
        record_ids: Collection[bytes],
        record_id_column: str | None = None,
    ) -> pa.Table | None:
        """Look up the given rows, including buffered rows."""
        ...

    def pending_result(
        self, record_path: tuple[str, ...], record_id: bytes
    ) -> PendingCommit | None:
        """Return a commit token for a buffered row, or None for a durable row."""
        ...

    def guard_record(
        self, record_path: tuple[str, ...], record_id: bytes, dependency: PendingCommit
    ) -> AbstractContextManager[None]:
        """Register a record's dependency on a pending commit."""
        ...


@dataclass
class _Write:
    """One write site that still needs its database's final whole flush."""

    database: WriteDatabase
    sample_id: bytes
    function: bool
    log_ids: set[bytes]


class DatabaseWrites:
    """A run's writes to objects outside the job's original flush sequence."""

    def __init__(
        self,
        owned: tuple[WriteDatabase, ...],
        *,
        shared_queue: Callable[[WriteDatabase], object | None],
        all_durable: Callable[
            [WriteDatabase, tuple[str, ...], Collection[bytes], str | None], bool
        ],
        store_schema: Callable[[WriteDatabase, tuple[str, ...]], str | None],
        supports_enrollment: Callable[[WriteDatabase], bool],
    ) -> None:
        self._owned: tuple[WriteDatabase, ...] = owned
        self._shared_queue: Callable[[WriteDatabase], object | None] = shared_queue
        self._queues: dict[int, tuple[WriteDatabase, object | None]] = {}
        self._all_durable: Callable[
            [WriteDatabase, tuple[str, ...], Collection[bytes], str | None], bool
        ] = all_durable
        self._store_schema = store_schema
        self._supports_enrollment = supports_enrollment
        self._covered: set[int] = {self.queue_id(database) for database in owned}
        self._writes: dict[tuple[int, LogTable], _Write] = {}
        self._duplicate_logs: dict[
            tuple[int, LogTable], tuple[WriteDatabase, set[bytes]]
        ] = {}

    def _queue(self, database: WriteDatabase) -> object | None:
        """Resolve each view once and keep it alive while its identity is in use."""
        identity = id(database)
        if identity not in self._queues:
            self._queues[identity] = (database, self._shared_queue(database))
        return self._queues[identity][1]

    def queue_id(self, database: WriteDatabase) -> int:
        """Identify the store by its shared queue when it exposes one."""
        queue = self._queue(database)
        return id(database if queue is None else queue)

    def covers(self, queue: int) -> bool:
        """Return whether the job's existing flush sequence covers this queue."""
        return queue in self._covered

    def _covered_by_owned_wrapper(
        self,
        database: WriteDatabase,
        path: tuple[str, ...],
        rows: Sequence[bytes],
    ) -> bool:
        """Recognize aliases of an opaque job store by their shared commit token."""
        full_path = database.base_path + path
        opaque = self._queue(database) is None
        candidates = [
            owned
            for owned in self._owned
            if (opaque or self._queue(owned) is None)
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

    def databases(self) -> dict[int, WriteDatabase]:
        """Return one view per enrolled store in write order."""
        result: dict[int, WriteDatabase] = {}
        for (queue, _), write in self._writes.items():
            _ = result.setdefault(queue, write.database)
        return result

    def function_databases(self) -> dict[int, WriteDatabase]:
        """Return attachments whose function writes may be durable before job commit."""
        return {
            queue: write.database
            for (queue, _), write in self._writes.items()
            if write.function
        }

    def logs_to_replay(self, queue: int) -> dict[LogTable, set[bytes]] | None:
        """Identify pending logs, or return None when the run wrote no logs here."""
        logs: dict[LogTable, set[bytes]] = {}
        for (identity, table), write in self._writes.items():
            if identity != queue or not write.log_ids:
                continue
            try:
                schema, full_path = table
                path = full_path[len(write.database.base_path) :]
                if self._all_durable(write.database, path, write.log_ids, schema):
                    # The whole flush was owed even with this log already durable.
                    return {}
            except Exception:
                # Preserve the original flush failure if the table cannot be read.
                logger.debug(
                    "Could not check log durability after a flush failure",
                    exc_info=True,
                )
                return {}
            logs[table] = write.log_ids
        return logs or None

    def replayed_durable_logs(
        self,
        queue: int,
        logs: dict[LogTable, set[bytes]],
    ) -> bool:
        """A duplicate-only replay can find the failed logs now durable elsewhere."""
        try:
            for table, ids in logs.items():
                replay = self._duplicate_logs.get((queue, table))
                if replay is None:
                    return False
                database, duplicates = replay
                schema, full_path = table
                path = full_path[len(database.base_path) :]
                if not ids <= duplicates or not self._all_durable(
                    database, path, ids, schema
                ):
                    return False
        except Exception:
            logger.debug("Could not verify replayed log durability", exc_info=True)
            return False
        return bool(logs)

    @contextmanager
    def track(
        self,
        database: WriteDatabase,
        path: tuple[str, ...],
        record_ids: Sequence[bytes],
        *,
        function: bool,
    ) -> Iterator[None]:
        """Enroll a write if it has a record the database did not already hold."""
        # Opaque stores can expose a pending token even for a durable row and
        # their writes return no status. Keep their existing commit behavior.
        if not self._supports_enrollment(database):
            yield
            return
        queue = self.queue_id(database)
        if self.covers(queue):
            yield
            return
        key = (queue, (self._store_schema(database, path), database.base_path + path))
        previous = self._writes.get(key)
        if previous is not None and function:
            yield
            return
        # The native add methods accept every previously absent ID on success,
        # even if the row reaches the auto-commit threshold during the call.
        # A connector can return both durable and buffered copies of an ID.
        id_column = "__record_id"
        rows = database.get_records_by_ids(path, set(record_ids), id_column)
        existing: set[bytes] = (
            set()
            if rows is None
            else set(cast("list[bytes]", rows[id_column].to_pylist()))
        )
        record_ids = [row for row in record_ids if row not in existing]
        if not record_ids:
            yield
            if not function:
                self._duplicate_logs.setdefault(key, (database, set()))[1].update(
                    existing
                )
            return

        log_ids: set[bytes] = set() if function else set(record_ids)
        if previous is not None:
            yield
            previous.log_ids.update(log_ids)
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
                            self._writes[key] = _Write(database, row, function, log_ids)
                        break
                except (ValueError, OrcapodDatabaseError):
                    continue
            raise
        if not self._covered_by_owned_wrapper(database, path, record_ids):
            self._writes[key] = _Write(database, record_ids[0], function, log_ids)

    def exclude_unpublished_result(
        self, database: WriteDatabase, path: tuple[str, ...]
    ) -> None:
        """Leave dry-run results queued when the table commit kept them there."""
        queue = self.queue_id(database)
        if self.covers(queue) or not self._supports_enrollment(database):
            return
        key = (queue, (self._store_schema(database, path), database.base_path + path))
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
    database: WriteDatabase,
    path: tuple[str, ...],
    record_ids: Sequence[bytes],
    *,
    function: bool = False,
) -> Iterator[None]:
    """Track a write when the node is running as part of a job."""
    run = _run_writes.get()
    if run is None or not record_ids or not database.stores_records:
        yield
        return
    with run.track(database, path, record_ids, function=function):
        yield


def exclude_unpublished_result(database: WriteDatabase, path: tuple[str, ...]) -> None:
    """Keep a dry-run result queued when the job's store did not publish it."""
    run = _run_writes.get()
    if run is not None:
        run.exclude_unpublished_result(database, path)
