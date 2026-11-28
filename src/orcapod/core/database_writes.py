"""Collect additional database flushes at the node write sites."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from orcapod.errors import OrcapodDatabaseError

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterator, Sequence

    import pyarrow as pa
    from orcapod.databases._pending_commits import PendingCommit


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
        self, record_path: tuple[str, ...], record_ids: Collection[bytes]
    ) -> pa.Table | None:
        """Look up the given rows, including buffered rows."""
        ...

    def pending_result(
        self, record_path: tuple[str, ...], record_id: bytes
    ) -> PendingCommit | None:
        """Return a commit token for a buffered row, or None for a durable row."""
        ...


@dataclass
class _Write:
    """One write site that still needs its database's final whole flush."""

    database: WriteDatabase
    sample_id: bytes
    function: bool


class DatabaseWrites:
    """A run's writes to objects outside the job's original flush sequence."""

    def __init__(
        self,
        owned: tuple[WriteDatabase, ...],
        *,
        shared_queue: Callable[[WriteDatabase], object | None],
        all_durable: Callable[[WriteDatabase, tuple[str, ...], Sequence[bytes]], bool],
    ) -> None:
        self._owned: tuple[WriteDatabase, ...] = owned
        self._shared_queue: Callable[[WriteDatabase], object | None] = shared_queue
        self._all_durable: Callable[
            [WriteDatabase, tuple[str, ...], Sequence[bytes]], bool
        ] = all_durable
        self._covered: set[int] = {self._queue_id(database) for database in owned}
        self._writes: dict[tuple[int, tuple[str, ...]], _Write] = {}

    def _queue_id(self, database: WriteDatabase) -> int:
        """Identify the store by its shared queue when it exposes one."""
        queue = self._shared_queue(database)
        return id(database if queue is None else queue)

    def _covered_by_owned_wrapper(
        self,
        database: WriteDatabase,
        path: tuple[str, ...],
        rows: Sequence[bytes],
    ) -> bool:
        """Recognize aliases of an opaque job store by their shared commit token."""
        full_path = database.base_path + path
        opaque = self._shared_queue(database) is None
        candidates = [
            owned
            for owned in self._owned
            if (opaque or self._shared_queue(owned) is None)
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

    @contextmanager
    def track(
        self,
        database: WriteDatabase,
        path: tuple[str, ...],
        record_ids: Sequence[bytes],
        *,
        skip_duplicates: bool,
        function: bool,
    ) -> Iterator[None]:
        """Enroll a write unless every ID is already committed."""
        key = (self._queue_id(database), database.base_path + path)
        if (
            key[0] in self._covered
            or key in self._writes
            or (skip_duplicates and self._all_durable(database, path, record_ids))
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
        self, database: WriteDatabase, path: tuple[str, ...]
    ) -> None:
        """Leave dry-run results queued when the table commit kept them there."""
        key = (self._queue_id(database), database.base_path + path)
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


def exclude_unpublished_result(database: WriteDatabase, path: tuple[str, ...]) -> None:
    """Keep a dry-run result queued when the job's store did not publish it."""
    run = _run_writes.get()
    if run is not None:
        run.exclude_unpublished_result(database, path)
