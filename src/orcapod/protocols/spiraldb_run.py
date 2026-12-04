"""Run capabilities of writable SpiralDB stores and their database views."""

from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager, nullcontext
from contextvars import ContextVar
from typing import Protocol, runtime_checkable


@runtime_checkable
class SpiralDBRunLookupProtocol(Protocol):
    """Optional metadata and completion lookups for a run."""

    @property
    def spiral_writable(self) -> bool:
        """Whether the database has writable SpiralDB scopes."""
        ...

    def spiral_records_match_context(
        self, record_path: tuple[str, ...], current: str
    ) -> bool:
        """Whether recorded metadata and pending rows rule out another data context."""
        ...

    def spiral_completion_lookup(
        self, record_path: tuple[str, ...]
    ) -> Callable[[bytes], bool] | None:
        """Return an execution-scoped lookup for a writable SpiralDB invocation log."""
        ...

    def spiral_write_scope(self) -> AbstractContextManager[None]:
        """Use the current scope or open one for a direct invocation."""
        ...

    def spiral_acquire_write_lock(self) -> None:
        """Acquire the run's write lock before delivering effects or calling a
        context-taking function."""
        ...


_invocation_databases: ContextVar[tuple[SpiralDBRunLookupProtocol, ...]] = ContextVar(
    "spiraldb_invocation_databases", default=()
)


@contextmanager
def invocation_boundary() -> Iterator[None]:
    """Start an independent execution without inheriting registered stores."""
    token = _invocation_databases.set(())
    try:
        yield
    finally:
        _invocation_databases.reset(token)


def invocation_write_scope(database: object) -> AbstractContextManager[None]:
    """Keep the write scope open through a delivery or cached invocation."""
    if isinstance(database, SpiralDBRunLookupProtocol):
        return database.spiral_write_scope()
    return nullcontext()


@contextmanager
def invocation_write_database(database: object) -> Iterator[None]:
    """Register a store the enclosing invocation may need to write after a call."""
    if (
        not isinstance(database, SpiralDBRunLookupProtocol)
        or not database.spiral_writable
    ):
        yield
        return
    with database.spiral_write_scope():
        token = _invocation_databases.set((*_invocation_databases.get(), database))
        try:
            yield
        finally:
            _invocation_databases.reset(token)


def acquire_invocation_write_locks() -> None:
    """Acquire the registered stores' write locks before calling the user function."""
    for database in _invocation_databases.get():
        database.spiral_acquire_write_lock()


def has_invocation_write_scope() -> bool:
    """Whether the current invocation has registered a writable SpiralDB store."""
    return bool(_invocation_databases.get())


@runtime_checkable
class InOrderFlushProtocol(Protocol):
    """A store that can commit a failed batch's rows one at a time."""

    def flush_batch_in_order(self, record_path: tuple[str, ...]) -> None:
        """Commit ready pipeline records, retrying a failed append in row order."""
        ...

    def flush_result_batch_in_order(
        self, record_path: tuple[str, ...], *, publish_records: bool
    ) -> None:
        """Commit a result table's ready rows; after a failed batch, one row at a
        time, in order, up to the first that fails."""
        ...
