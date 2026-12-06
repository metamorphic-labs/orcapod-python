"""The optional write lock for a writable SpiralDB dataset."""

from __future__ import annotations

from typing import Protocol


class WriteLockHandle(Protocol):
    """The acquisition of a write lock for one scope."""

    def release(self) -> None:
        """Release the lock acquired for this scope."""
        ...


class WriteLock(Protocol):
    """Acquire a lock before the scope's first write or side effect.

    An acquisition error propagates to the caller. The scope releases a returned
    handle once when it ends, including on failure.
    """

    def acquire(self, project_id: str, dataset: str) -> WriteLockHandle:
        """Acquire a lock on the given project and dataset."""
        ...


class NoWriteLock:
    """The default provider, which assumes one writer process per dataset."""

    def acquire(self, project_id: str, dataset: str) -> WriteLockHandle:
        """Return a handle that has no lock to release."""
        return _NoWriteLockHandle()


class _NoWriteLockHandle:
    def release(self) -> None:
        """Finish a no-op acquisition."""
