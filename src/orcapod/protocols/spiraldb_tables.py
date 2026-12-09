"""What a SpiralDB table handle offers a reader, whichever backend made it (ITL-1904).

Both ``spiraldb_keyed.connector.SpiralDBTable`` (keyed tables) and
``spiraldb_arbor.table.SpiralDBArborTable`` (arbor tables) satisfy it. How a version is named
and chosen differs between the two (a keyed version is a microsecond timestamp, an arbor
version an id), so it is not part of this protocol.
"""

from collections.abc import Iterator, Sequence
from typing import Protocol

import pyarrow as pa

from orcapod.types import Condition


class SpiralDBTableReaderProtocol(Protocol):
    """One looked-up version of a SpiralDB table, read in batches."""

    @property
    def table_id(self) -> str:
        """SpiralDB's own id of the table: a table created again under one name has
        another."""
        ...

    def arrow_schema(self) -> pa.Schema:
        """The schema of the batches ``scan_batches`` yields."""
        ...

    def scan_batches(
        self,
        *,
        where: Condition | None = None,
        limit: int | None = None,
        columns: Sequence[str] | None = None,
    ) -> Iterator[pa.RecordBatch]:
        """Yield the rows that meet ``where``, at most ``limit`` of them, with ``columns``."""
        ...

    def count_rows(self, *, at_most: int | None = None) -> int:
        """Count the rows, stopping at ``at_most``."""
        ...
