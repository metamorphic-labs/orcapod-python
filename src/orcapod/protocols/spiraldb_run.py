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

    def spiral_claim_writer_lease(self) -> None:
        """Claim the writer lease a run attached to this database now, as its first
        write would (ITL-1900): a node that delivers side effects claims before it
        decides what to deliver. Nothing without an attached lease."""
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
