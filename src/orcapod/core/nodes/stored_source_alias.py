"""The deprecated ``as_source()`` alias of ``stored_source()`` (ITL-2219).

``node.as_source()`` was renamed ``node.stored_source()``. The old name is kept as a
deliberate deprecated alias for existing users (developer, December 10, 2026); its
removal is ITL-2220.
"""

from __future__ import annotations

import warnings
from collections.abc import Mapping
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from orcapod.core.sources.derived_source import DerivedSource


AS_SOURCE_DEPRECATION_MESSAGE = (
    "node.as_source() is deprecated; use node.stored_source() (same result)."
)
ENTRY_AS_SOURCE_DEPRECATION_MESSAGE = (
    "entry.as_source() is deprecated; use entry.stored_source() (same result)."
)


class StoredSourceAlias:
    """Mixin of the job nodes that offer ``stored_source()``: function and operator."""

    def stored_source(
        self,
        tags_as_data: Mapping[str, str] | None = None,
        *,
        source_id: str | None = None,
    ) -> DerivedSource:
        """Return everything stored for this node as a new root source."""
        raise NotImplementedError

    def as_source(
        self,
        tags_as_data: Mapping[str, str] | None = None,
        *,
        source_id: str | None = None,
    ) -> DerivedSource:
        """Deprecated alias of ``stored_source()``, with the same arguments and result.

        Issues a ``FutureWarning`` on every call. Removal is ITL-2220.

        Args:
            tags_as_data: As for ``stored_source()``.
            source_id: As for ``stored_source()``.
        """
        warnings.warn(AS_SOURCE_DEPRECATION_MESSAGE, FutureWarning, stacklevel=2)
        return self.stored_source(tags_as_data, source_id=source_id)
