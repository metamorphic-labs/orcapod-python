"""Dependencies between buffered rows, kept outside their stored Arrow schemas."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Set
from contextlib import contextmanager
from contextvars import ContextVar
from threading import Lock

import pyarrow as pa


class PendingCommit:
    """The outcome of the current attempt to commit a table's pending rows."""

    def __init__(self, *, committed: bool = False) -> None:
        self.committed = committed
        self._dependents: dict[tuple[PendingCommits, str], set[bytes]] = {}

    def add_dependent(self, queue: PendingCommits, key: str, record_id: bytes) -> None:
        """Withdraw this dependent record if the attempt fails."""
        self._dependents.setdefault((queue, key), set()).add(record_id)

    def finish(self, *, committed: bool) -> None:
        """Release the guarded rows on success or withdraw them on failure."""
        self.committed = committed
        if not committed:
            for (queue, key), ids in self._dependents.items():
                queue.discard(key, ids, self)
        self._dependents.clear()


class PendingCommits:
    """Track table commit attempts and dependencies for a database's shared queue."""

    def __init__(
        self,
        record_id_column: str,
        batches: dict[str, pa.Table],
        ids: dict[str, set[bytes]],
        *,
        on_empty: Callable[[str], None] | None = None,
    ) -> None:
        self._record_id_column = record_id_column
        self._batches = batches
        self._ids = ids
        self._on_empty = on_empty
        self._attempts: dict[str, PendingCommit] = {}
        self._row_attempts: dict[str, dict[bytes, PendingCommit]] = {}
        self._guards: dict[str, dict[bytes, PendingCommit]] = {}
        self._schema_checks: dict[str, Callable[[pa.Schema], None]] = {}
        self._receipts: dict[str, set[bytes]] = {}
        self._peer_receipts: dict[str, dict[bytes, bool]] = {}
        self._receipt_lock = Lock()

    def record_receipts(self, key: str, ids: set[bytes]) -> None:
        """Keep completed deliveries queued until their records commit."""
        if _recording_receipt.get():
            with self._receipt_lock:
                self._receipts.setdefault(key, set()).update(ids)

    def note_peer_receipts(
        self, key: str, ids: set[bytes], *, same_connection: bool
    ) -> None:
        """Remember peer commits for queued receipts, preferring the same connection."""
        with self._receipt_lock:
            matching = ids & self._receipts.get(key, set())
            if matching:
                evidence = self._peer_receipts.setdefault(key, {})
                for record_id in matching:
                    evidence[record_id] = same_connection or evidence.get(
                        record_id, False
                    )

    def receipt_peer_evidence(self, key: str, record_id: bytes) -> bool | None:
        """Return whether the peer used our connection, or None without evidence."""
        with self._receipt_lock:
            return self._peer_receipts.get(key, {}).get(record_id)

    def has_receipts(self, key: str, ids: set[bytes]) -> bool:
        """Return whether this batch contains completed deliveries."""
        with self._receipt_lock:
            return not ids.isdisjoint(self._receipts.get(key, ()))

    def fail_batch(self, key: str, batch: pa.Table, ids: set[bytes]) -> None:
        """Keep failed receipts and withdraw records depending on this commit."""
        with self._receipt_lock:
            receipts = ids & self._receipts.get(key, set())
        if receipts:
            self.restore(
                key,
                batch if receipts == ids else self._select(batch, receipts, keep=True),
                receipts,
            )
        self.forget(key, ids - receipts)
        self.finish(key, committed=False)

    @contextmanager
    def guard_schema(
        self, key: str, check: Callable[[pa.Schema], None]
    ) -> Iterator[None]:
        """Keep a schema check with the batch through buffering and retries."""
        self._schema_checks.setdefault(key, check)
        try:
            yield
        finally:
            if key not in self._batches:
                self._schema_checks.pop(key, None)

    def schema_check(self, key: str) -> Callable[[pa.Schema], None] | None:
        """Get the check for a batch being committed."""
        return self._schema_checks.get(key)

    def has_pending(self, key: str, ids: set[bytes]) -> bool:
        """Return whether any of the given IDs are still queued."""
        return not ids.isdisjoint(self._ids.get(key, ()))

    def attempt(self, key: str, record_id: bytes | None = None) -> PendingCommit:
        """Get the attempt to commit a table's pending rows.

        Args:
            key: The table's record key.
            record_id: A pending row whose own commit the attempt follows: a database
                that can commit a batch's rows one at a time (``finish`` with ``ids``)
                gives each row its own attempt. ``None`` for the attempt shared by
                every row pending for the table.
        """
        if record_id is not None:
            rows = self._row_attempts.setdefault(key, {})
            attempt = rows.get(record_id)
            if attempt is None:
                attempt = rows[record_id] = PendingCommit()
            return attempt
        attempt = self._attempts.get(key)
        if attempt is None:
            attempt = self._attempts[key] = PendingCommit()
        return attempt

    def finish(
        self, key: str, *, committed: bool, ids: Set[bytes] | None = None
    ) -> None:
        """Resolve an attempt before another flush can consider its dependents.

        Args:
            key: The table's record key.
            committed: Whether the rows committed.
            ids: Resolve only these rows' own attempts (``attempt`` with a record id);
                ``None`` resolves every attempt of the table.
        """
        rows = self._row_attempts.get(key, {})
        if ids is not None:
            for record_id in ids:
                row = rows.pop(record_id, None)
                if row is not None:
                    row.finish(committed=committed)
            if not rows:
                _ = self._row_attempts.pop(key, None)
            return
        attempt = self._attempts.pop(key, None)
        if attempt is not None:
            attempt.finish(committed=committed)
        for row in self._row_attempts.pop(key, {}).values():
            row.finish(committed=committed)

    @contextmanager
    def guard(
        self, key: str, record_id: bytes, attempt: PendingCommit
    ) -> Iterator[None]:
        """Guard a record before enqueueing it, which can trigger auto-flush."""
        if record_id in self._ids.get(key, ()):
            yield  # The queued duplicate already has its original dependency.
            return
        self._guards.setdefault(key, {})[record_id] = attempt
        attempt.add_dependent(self, key, record_id)
        try:
            yield
        finally:
            if record_id not in self._ids.get(key, ()):
                self.forget(key, {record_id})

    def discard(self, key: str, ids: set[bytes], attempt: PendingCommit) -> None:
        """Withdraw the records still guarded by the failed attempt."""
        guards = self._guards.get(key, {})
        ids = {record_id for record_id in ids if guards.get(record_id) is attempt}
        self.forget(key, ids)
        self._remove_pending(key, ids)

    def withdraw_pending(self, key: str, ids: set[bytes]) -> None:
        """Withdraw still-pending rows enqueued by an interrupted caller."""
        pending = ids.intersection(self._ids.get(key, ()))
        if not pending:
            return
        self.forget(key, pending)
        self._remove_pending(key, pending)
        self.finish(key, committed=False, ids=pending if key in self._batches else None)

    def _remove_pending(self, key: str, ids: set[bytes]) -> None:
        """Remove queued rows and clear table-level state if the queue is empty."""
        held_ids = self._ids.get(key)
        if held_ids is None or not held_ids.intersection(ids):
            return
        held_ids.difference_update(ids)
        if held_ids:
            self._batches[key] = self._select(self._batches[key], ids, keep=False)
        else:
            self._batches.pop(key)
            self._ids.pop(key)
            self._schema_checks.pop(key, None)
            if self._on_empty is not None:
                self._on_empty(key)

    def take_ready(self, key: str) -> tuple[pa.Table, set[bytes]] | None:
        """Take the records ready to commit, leaving blocked records readable."""
        batch = self._batches.get(key)
        if batch is None or not batch.num_rows:
            return None
        blocked = {
            record_id
            for record_id, attempt in self._guards.get(key, {}).items()
            if not attempt.committed
        }
        if not blocked:
            return self._batches.pop(key), self._ids.pop(key, set())
        ids = self._ids[key] - blocked
        if not ids:
            return None
        self._batches[key] = self._select(batch, blocked, keep=True)
        self._ids[key] = blocked
        return self._select(batch, blocked, keep=False), ids

    def restore(self, key: str, batch: pa.Table, ids: set[bytes]) -> None:
        """Restore a retryable write ahead of rows that were held back."""
        held = self._batches.get(key)
        self._batches[key] = batch if held is None else pa.concat_tables([batch, held])
        self._ids.setdefault(key, set()).update(ids)

    def forget(
        self, key: str, ids: set[bytes], *, keep_schema_check: bool = False
    ) -> None:
        """Forget dependencies for records leaving the queue.

        Args:
            key: The table's record key.
            ids: The rows leaving the queue.
            keep_schema_check: Keep the check while more rows from a taken batch
                are still being retried.
        """
        with self._receipt_lock:
            receipts = self._receipts.get(key)
            if receipts is not None:
                receipts.difference_update(ids)
                if not receipts:
                    del self._receipts[key]
            evidence = self._peer_receipts.get(key)
            if evidence is not None:
                for record_id in ids:
                    _ = evidence.pop(record_id, None)
                if not evidence:
                    del self._peer_receipts[key]
        if not keep_schema_check and key not in self._batches:
            self._schema_checks.pop(key, None)
        guards = self._guards.get(key)
        if guards is not None:
            for record_id in ids:
                guards.pop(record_id, None)
            if not guards:
                self._guards.pop(key)

    def _select(self, batch: pa.Table, ids: set[bytes], *, keep: bool) -> pa.Table:
        """Keep or remove the given rows, preserving their order and schema."""
        mask = [
            (record_id in ids) == keep
            for record_id in batch[self._record_id_column].to_pylist()
        ]
        return batch.filter(pa.array(mask, type=pa.bool_()))


_queue_lookup: ContextVar[list[PendingCommits] | None] = ContextVar(
    "_queue_lookup", default=None
)
RecordObserver = Callable[[str, set[bytes], Set[bytes]], None]
_recording_receipt: ContextVar[bool] = ContextVar("recording_receipt", default=False)

_record_observer: ContextVar[RecordObserver | None] = ContextVar(
    "_record_observer", default=None
)


def observing_records() -> bool:
    """Return whether the caller needs record acceptance or durability evidence."""
    return _record_observer.get() is not None


@contextmanager
def record_completion_receipt(tracked: bool) -> Iterator[None]:
    """Keep a delivery receipt in its store queue if its flush fails."""
    token = _recording_receipt.set(tracked)
    try:
        yield
    finally:
        _recording_receipt.reset(token)


@contextmanager
def observe_queue() -> Iterator[list[PendingCommits]]:
    """Identify a forwarding view's native queue during a path lookup."""
    queues: list[PendingCommits] = []
    token = _queue_lookup.set(queues)
    try:
        yield queues
    finally:
        _queue_lookup.reset(token)


def report_queue(queue: PendingCommits) -> None:
    """Report the native queue to a caller observing a view's path."""
    queues = _queue_lookup.get()
    if queues is not None:
        queues.append(queue)


@contextmanager
def observe_records(
    observer: RecordObserver,
) -> Iterator[None]:
    """Observe the IDs resolved by an existing write or completion lookup."""
    token = _record_observer.set(observer)
    try:
        yield
    finally:
        _record_observer.reset(token)


def report_records(
    key: str,
    *,
    added: set[bytes],
    durable: Set[bytes] = frozenset(),
) -> None:
    """Report accepted and already durable IDs using the resolved table key."""
    observer = _record_observer.get()
    if observer is not None:
        observer(key, added, durable)
