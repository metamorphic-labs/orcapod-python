"""Lookup capabilities of writable SpiralDB stores and their database views."""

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
