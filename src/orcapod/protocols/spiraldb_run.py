"""Run capabilities of writable SpiralDB stores and their database views."""

from collections.abc import Callable
from typing import Protocol, runtime_checkable


@runtime_checkable
class SpiralDBRunLookupProtocol(Protocol):
    """Optional metadata and completion lookups for a run."""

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

    def spiral_acquire_write_lock(self) -> None:
        """Acquire the run's write lock before delivering effects or calling a
        context-taking function. Do nothing outside a write scope."""
        ...


@runtime_checkable
class InOrderResultFlushProtocol(Protocol):
    """A store that can commit a failed result batch's rows one at a time."""

    def flush_result_batch_in_order(
        self, record_path: tuple[str, ...], *, publish_records: bool
    ) -> None:
        """Commit a result table's ready rows; after a failed batch, one row at a
        time, in order, up to the first that fails."""
        ...
