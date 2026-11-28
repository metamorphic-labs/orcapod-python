"""Track the database objects that accept a job's node writes."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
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


@dataclass
class _Write:
    """An insert whose database may forward to a built-in store."""

    queue: object
    key: WriteKey
    database: WriteDatabase
    observed: bool = False


_run_writes: ContextVar[tuple[DatabaseWrites, set[int]] | None] = ContextVar(
    "_run_writes", default=None
)
_current_write: ContextVar[_Write | None] = ContextVar("_current_write", default=None)
_owned_flush_queues: ContextVar[set[int] | None] = ContextVar(
    "_owned_flush_queues", default=None
)


def database_queue(database: WriteDatabase) -> object:
    """Identify the pending queue that a whole flush covers, shared by scoped views."""
    queue = getattr(database, "_pending_commits", None)
    return database if queue is None else queue


@contextmanager
def collect_database_writes(
    writes: DatabaseWrites, covered: set[int]
) -> Iterator[None]:
    """Collect node writes for one job execution, including its async tasks."""
    run_token = _run_writes.set((writes, covered))
    write_token = _current_write.set(None)
    try:
        yield
    finally:
        _current_write.reset(write_token)
        _run_writes.reset(run_token)


@contextmanager
def track_database_write(
    database: WriteDatabase,
    path: tuple[str, ...],
    record_ids: Sequence[bytes],
    *,
    retry: bool = False,
) -> Iterator[None]:
    """Track an insert or check for a receipt that is still pending on retry."""
    run = _run_writes.get()
    if run is None or not record_ids or not database.stores_records:
        yield
        return

    writes, covered = run
    queue = database_queue(database)
    key = (id(database), path)
    if key in writes or id(queue) in covered:
        yield
        return

    active = _Write(queue, key, database)
    token = _current_write.set(active)
    try:
        yield
        # A protocol implementation can buffer rows without using a library queue.
        # Its insert methods give no receipt, but the commit protocol identifies
        # buffered IDs. For a retry, the existing receipt may still be buffered.
        if (
            (retry or queue is database)
            and not active.observed
            and any(
                database.pending_result(path, row) is not None for row in record_ids
            )
            and not active.observed
        ):
            writes[key] = (queue, database)
    finally:
        _current_write.reset(token)


def note_queued_write(
    queue: PendingCommits, *, needs_commit: Callable[[], bool] | None = None
) -> None:
    """Record new or retried pending rows before automatic publication."""
    active = _current_write.get()
    run = _run_writes.get()
    if active is None or run is None:
        return
    writes, covered = run
    # A protocol wrapper can forward inserts without exposing the queue.
    if active.queue is queue or active.queue is active.database:
        active.observed = True
        if id(queue) not in covered and (needs_commit is None or needs_commit()):
            writes[active.key] = (queue, active.database)


def discard_dry_run_write(database: WriteDatabase, path: tuple[str, ...]) -> None:
    """Keep a dry-run result from introducing a whole-database commit."""
    run = _run_writes.get()
    if run is not None:
        _ = run[0].pop((id(database), path), None)


@contextmanager
def collect_owned_flush_queues(covered: set[int]) -> Iterator[None]:
    """Observe the queues reached by the job's original end-of-run flushes."""
    token = _owned_flush_queues.set(covered)
    try:
        yield
    finally:
        _owned_flush_queues.reset(token)


def note_whole_flush(queue: PendingCommits) -> None:
    """Identify the queue reached by a whole flush, even through an opaque view."""
    covered = _owned_flush_queues.get()
    if covered is not None:
        covered.add(id(queue))


def finish_whole_flush(queue: PendingCommits) -> None:
    """Retire additional writes already handled by a whole flush during execution."""
    run = _run_writes.get()
    if run is not None:
        writes, _ = run
        for key, (written_queue, _) in list(writes.items()):
            if written_queue is queue:
                del writes[key]
