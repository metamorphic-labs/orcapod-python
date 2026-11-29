"""Collect additional database flushes at the node write sites."""

from __future__ import annotations

import logging
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Protocol

from orcapod.databases._pending_commits import observe_records

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterator, Set

    from orcapod.databases._pending_commits import PendingCommits, VerifyIDs

logger = logging.getLogger(__name__)

LogTable = tuple[str, tuple[str, ...]]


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


@dataclass
class _Write:
    """One write site that still needs its database's final whole flush."""

    database: WriteDatabase
    pending: PendingCommits
    ids: set[bytes]
    function: bool


@dataclass
class _Replay:
    """Evidence of duplicate rows observed through the existing run."""

    durable: set[bytes] = field(default_factory=set)
    candidates: set[bytes] = field(default_factory=set)
    verify: VerifyIDs | None = None


class DatabaseWrites:
    """A run's writes to objects outside the job's original flush sequence."""

    def __init__(
        self,
        owned: tuple[WriteDatabase, ...],
        *,
        shared_queue: Callable[[WriteDatabase], PendingCommits | None],
        supports_enrollment: Callable[[WriteDatabase], bool],
        retry_log_queues: Collection[int],
    ) -> None:
        """Create a collector for one run."""
        self._shared_queue = shared_queue
        self._queues: dict[int, tuple[WriteDatabase, PendingCommits | None]] = {}
        self._supports_enrollment = supports_enrollment
        self._retry_log_queues = retry_log_queues
        self._covered = {self.queue_id(database) for database in owned}
        self._writes: dict[tuple[int, LogTable], _Write] = {}
        self._duplicate_logs: dict[tuple[int, LogTable], _Replay] = {}

    def _queue(self, database: WriteDatabase) -> PendingCommits | None:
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
        """Keep the IDs from pending logs without querying the store after failure."""
        logs: dict[LogTable, set[bytes]] = {}
        for (identity, table), write in self._writes.items():
            if identity != queue or write.function:
                continue
            key, _ = table
            if not write.pending.has_pending(key, write.ids):
                # Even though its rows committed, the whole flush remains owed.
                return {}
            logs[table] = write.ids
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
                remaining = ids - replay.durable
                if remaining and (
                    not remaining <= replay.candidates
                    or replay.verify is None
                    or not replay.verify(remaining)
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
        *,
        function: bool = False,
        receipt: bool = False,
        completion: bool = False,
    ) -> Iterator[None]:
        """Track the outcome of the existing native store operation."""
        if not self._supports_enrollment(database):
            yield
            return
        pending = self._queue(database)
        queue = id(pending)
        if pending is None or self.covers(queue):
            yield
            return
        retry = queue in self._retry_log_queues
        if completion and not retry:
            yield
            return

        def record(
            key: str,
            added: set[bytes],
            duplicates: set[bytes],
            durable: Set[bytes],
            verify: VerifyIDs | None,
        ) -> None:
            table = key, database.base_path + path
            if added:
                if verify is not None and not (function or receipt or completion):
                    # Connectors deduplicate committed IDs in the upsert. Check an
                    # attached operator batch by ID before letting it flush unrelated
                    # pending rows. Receipts already followed the delivery path.
                    try:
                        if verify(added):
                            durable = durable | added
                            added = set()
                    except Exception:
                        logger.debug("Could not verify operator log IDs", exc_info=True)
                if added:
                    write = self._writes.setdefault(
                        (queue, table), _Write(database, pending, set(), function)
                    )
                    write.ids.update(added)
            if retry and not function and (durable or (duplicates and verify)):
                replay = self._duplicate_logs.setdefault((queue, table), _Replay())
                replay.durable.update(durable)
                if verify is not None:
                    replay.candidates.update(duplicates)
                    replay.verify = verify

        with observe_records(record):
            yield

    def exclude_unpublished_result(
        self, database: WriteDatabase, path: tuple[str, ...]
    ) -> None:
        """Keep an unpublished result from enrolling a queue on its own."""
        queue = self.queue_id(database)
        full_path = database.base_path + path
        for identity, table in tuple(self._writes):
            key, tracked_path = table
            write = self._writes[identity, table]
            if (
                identity == queue
                and tracked_path == full_path
                and write.pending.has_pending(key, write.ids)
            ):
                del self._writes[identity, table]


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
    *,
    function: bool = False,
    receipt: bool = False,
) -> Iterator[None]:
    """Track a write when the node is running as part of a job."""
    run = _run_writes.get()
    if run is None or not database.stores_records:
        yield
        return
    with run.track(database, path, function=function, receipt=receipt):
        yield


@contextmanager
def track_completion_lookup(
    database: WriteDatabase, path: tuple[str, ...]
) -> Iterator[None]:
    """Share the completion lookup's table key with the enclosing job run."""
    run = _run_writes.get()
    if run is None:
        yield
        return
    with run.track(database, path, completion=True):
        yield


def exclude_unpublished_result(database: WriteDatabase, path: tuple[str, ...]) -> None:
    """Keep a dry-run result from independently triggering a whole flush."""
    run = _run_writes.get()
    if run is not None:
        run.exclude_unpublished_result(database, path)
