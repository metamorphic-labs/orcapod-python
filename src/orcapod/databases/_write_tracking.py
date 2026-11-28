"""Track the database objects that accept a job's node writes."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from orcapod.databases._pending_commits import PendingCommit, PendingCommits


class WriteDatabase(Protocol):
    """The part of the database interface used to track a node's writes."""

    @property
    def stores_records(self) -> bool:
        """Whether the database stores rows when asked to insert them."""
        ...

    def pending_result(
        self, record_path: tuple[str, ...], record_id: bytes
    ) -> PendingCommit | None:
        """Return a token for a buffered record."""
        ...


WriteKey = tuple[int, tuple[str, ...]]
DatabaseWrites = dict[WriteKey, tuple[object, WriteDatabase]]

_run_writes: ContextVar[DatabaseWrites | None] = ContextVar("_run_writes", default=None)
_current_write: ContextVar[tuple[object, WriteKey, WriteDatabase] | None] = ContextVar(
    "_current_write", default=None
)


def database_queue(database: WriteDatabase) -> object:
    """Identify the pending queue that a whole flush covers, shared by scoped views."""
    queue = getattr(database, "_pending_commits", None)
    return database if queue is None else queue


@contextmanager
def collect_database_writes(
    writes: DatabaseWrites,
) -> Iterator[None]:
    """Collect node writes for one job execution, including its async tasks."""
    run_token = _run_writes.set(writes)
    write_token = _current_write.set(None)
    try:
        yield
    finally:
        _current_write.reset(write_token)
        _run_writes.reset(run_token)


@contextmanager
def track_database_write(
    database: WriteDatabase, path: tuple[str, ...], record_ids: Sequence[bytes]
) -> Iterator[None]:
    """Track an insert that queues rows or retries the same still-pending IDs."""
    writes = _run_writes.get()
    key = (id(database), path)
    if writes is None or key in writes or not record_ids or not database.stores_records:
        yield
        return

    queue = database_queue(database)
    token = _current_write.set((queue, key, database))
    try:
        yield
    finally:
        _current_write.reset(token)

    # A protocol implementation can buffer rows without using a library queue.
    # Its insert methods give no receipt, but the commit protocol identifies
    # buffered IDs, including a retry of a pending row and excluding durable hits.
    if (
        queue is database
        and key not in writes
        and any(
            database.pending_result(path, record_id) is not None
            for record_id in record_ids
        )
    ):
        writes[key] = (queue, database)


def note_queued_write(queue: PendingCommits) -> None:
    """Record new or retried pending rows before automatic publication."""
    active = _current_write.get()
    if active is None:
        return
    expected, key, database = active
    writes = _run_writes.get()
    # A protocol wrapper can forward inserts without exposing the queue.
    if writes is not None and (expected is queue or expected is database):
        writes[key] = (queue, database)


def finish_database_table_write(database: WriteDatabase, path: tuple[str, ...]) -> None:
    """Retire a table handled by the node's own commit, including dry-run results."""
    writes = _run_writes.get()
    if writes is not None:
        _ = writes.pop((id(database), path), None)
