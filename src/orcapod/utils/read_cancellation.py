"""A read run on a worker thread for an async caller, stopped when the caller is cancelled.

A thread cannot be interrupted. The async orchestrator runs a source's whole read on a
reader thread (ITL-1800) and marks the read cancelled when the run is cancelled; a read
that pulls its rows in batches calls ``raise_if_read_cancelled`` between them, so it
asks for no batch after the one in flight, as the row route's batch-by-batch read did.
"""

from __future__ import annotations

import threading
from contextvars import ContextVar

_CANCELLED: ContextVar[threading.Event | None] = ContextVar(
    "orcapod_read_cancelled", default=None
)


class ReadCancelledError(Exception):
    """A read stopped because the run that asked for it was cancelled.

    Nobody receives the read's result: the run stopped waiting for it.
    """


def watch_for_cancellation(event: threading.Event) -> None:
    """Make ``event`` the cancellation mark of reads in the current context.

    Called inside the context the read runs in (a copy of the caller's).

    Args:
        event: Set when the caller is cancelled.
    """
    _ = _CANCELLED.set(event)


def raise_if_read_cancelled() -> None:
    """Stop a read whose caller was cancelled.

    Raises:
        ReadCancelledError: If the current context's read was marked cancelled.
    """
    event = _CANCELLED.get()
    if event is not None and event.is_set():
        raise ReadCancelledError("the run that asked for this read was cancelled")
