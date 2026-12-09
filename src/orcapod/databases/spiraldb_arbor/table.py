"""One exact version of an arbor table, read through ``SpiralDBArborConnector`` (ITL-1904).

An arbor ``Table`` from spiral-sdk is an exact, immutable version: the handle's schema,
rows and counts are those of that version, whatever happens to the table's name after the
lookup. Look the table up again to see a newer version.

A read applies a ``Condition`` the way the keyed backend does (``spiral_scan_terms``): what a
scan can filter exactly is pushed down, with literals of the stored type; the rest is compared
on the rows read, with SpiralDB's rules. An arbor scan returns the stored order, which is
append order; nothing here sorts.
"""

from __future__ import annotations

import copy
from collections.abc import Iterator, Sequence
from contextlib import AbstractContextManager
from typing import TYPE_CHECKING, Any, Protocol

import pyarrow as pa

from orcapod.databases.spiral_scan_terms import (
    COMPARE,
    MAX_SCAN_COMPARISONS,
    balanced_predicate,
    equals_as_spiraldb,
    membership_mask,
    membership_values,
    scan_terms,
)
from orcapod.databases.spiraldb_arbor import codec
from orcapod.errors import SpiralDBArborSchemaError
from orcapod.types import Condition

if TYPE_CHECKING:
    import spiral as sp  # pyright: ignore[reportMissingImports]  # spiral is an optional extra
else:
    from orcapod.utils.lazy_module import LazyModule

    sp = LazyModule("spiral")

SCAN_BATCH_ROWS = 8_192
"""The most rows a scan of an arbor table hands out at once."""


class ArborServiceCalls(Protocol):
    """What a table handle needs of the connector that looked it up."""

    def describe(self, table_name: str) -> str:
        """Return the table as errors name it."""
        ...

    def service_call(self, doing: str, table_name: str) -> AbstractContextManager[None]:
        """Note on a failing SDK call what was being done, and to which table."""
        ...


def _require_no_asof(asof: int | None) -> None:
    """Refuse a version other than the handle's own (decision ARBOR-Q4)."""
    if asof is not None:
        raise ValueError(
            "an arbor table handle reads the version it was looked up at; asof is not "
            f"offered for arbor tables, got {asof!r}"
        )


class SpiralDBArborTable:
    """One arbor table version, looked up once (``SpiralDBArborConnector.lookup_table``).

    Its id, version, stored and presented schemas come with the lookup and never change.

    Attributes:
        table_name: The name the table was looked up by.
    """

    def __init__(
        self, connector: ArborServiceCalls, table: Any, table_name: str
    ) -> None:  # pyright: ignore[reportExplicitAny]  # spiral-sdk's Table, untyped
        """Wrap the arbor ``table`` that ``connector`` looked up as ``table_name``.

        Raises:
            SpiralDBArborSchemaError: If a column's stored type has no presented form.
        """
        self._connector = connector
        self._table = table
        self.table_name = table_name
        with connector.service_call("read the schema of", table_name):
            found: pa.Schema = table.schema()
        try:
            self._stored = codec.stored_schema(found)
        except SpiralDBArborSchemaError as exc:
            raise SpiralDBArborSchemaError(
                exc.reason, table=connector.describe(table_name)
            ) from exc
        self._presented = codec.presented_schema(self._stored)
        self._counts: dict[int | None, int] = {}

    @property
    def table_id(self) -> str:
        """SpiralDB's id of the table (its resource id): a table dropped and created again
        under the same name has another."""
        return str(self._table.resource_id)

    @property
    def version(self) -> str:
        """The id of the exact version this handle reads."""
        return str(self._table.version_id)

    @property
    def key_columns(self) -> list[str]:
        """An arbor table has no primary key: always empty."""
        return []

    def with_connector(self, connector: ArborServiceCalls) -> SpiralDBArborTable:
        """Return this version read through ``connector``, which shares its SDK client.

        Args:
            connector: The connector the new handle reports its calls through.
        """
        duplicate = copy.copy(self)
        duplicate._connector = connector
        duplicate._counts = self._counts  # a version's counts never change
        return duplicate

    def stored_schema(self) -> pa.Schema:
        """Return the version's columns as SpiralDB stores them, without metadata."""
        return self._stored

    def arrow_schema(self) -> pa.Schema:
        """Return the version's columns as Orcapod presents them (``codec``)."""
        return self._presented

    def scan_batches(
        self,
        *,
        where: Condition | None = None,
        limit: int | None = None,
        asof: int | None = None,
        columns: Sequence[str] | None = None,
    ) -> Iterator[pa.RecordBatch]:
        """Yield the version's rows that meet ``where``, presented, in stored order.

        Args:
            where: Equalities, memberships and ranges of columns, all of which must hold.
            limit: Read at most this many matching rows, the first in stored order.
            asof: Must be ``None``: the handle reads its own version only.
            columns: The columns to read, each batch holding them in the version's
                order; ``None`` reads every column. The columns of ``where`` are scanned
                too and removed after any comparison made here.

        Raises:
            ValueError: If ``asof`` is given, ``where`` holds anything else, or a range
                of a column whose type takes none.
            TypeError: If a literal does not fit its stored type exactly, or a membership
                holds NaN or negative zero.
            SpiralDBArborSchemaError: If a batch's columns are not the version's.
        """
        _require_no_asof(asof)
        stored = self._stored
        terms = scan_terms(where, stored)
        predicates: list[Any] = []  # pyright: ignore[reportExplicitAny]  # SDK expressions
        budget = max(0, MAX_SCAN_COMPARISONS - 2 * len(terms))
        local: list[tuple[str, object]] = []
        local_memberships: list[tuple[str, pa.Array[Any]]] = []
        for term in terms:
            column, values, literals = term.column, term.values, term.literals
            if term.operator == "is_in":
                if len(values) <= budget and all(
                    literal is not None for literal in literals
                ):
                    field = sp.column(column)
                    predicates.append(
                        balanced_predicate(
                            [sp.eq(field, literal) for literal in literals], sp.or_
                        )
                    )
                    budget -= len(values)
                    continue
                local_memberships.append(
                    (
                        column,
                        membership_values(values, self._presented.field(column).type),
                    )
                )
                continue
            (literal,) = literals
            if term.operator in COMPARE:
                predicates.append(
                    getattr(sp, COMPARE[term.operator])(sp.column(column), literal)
                )
            elif literal is None:
                local.append((column, values[0]))
            else:
                predicates.append(sp.eq(sp.column(column), literal))
        predicate = balanced_predicate(predicates, sp.and_)
        has_local = bool(local or local_memberships)
        wanted: list[str] = stored.names
        if columns is not None:
            keep = set(columns)
            if unknown := sorted(keep - set(stored.names)):
                raise ValueError(
                    f"{self._connector.describe(self.table_name)} has no column(s) "
                    f"{unknown}"
                )
            wanted = [name for name in stored.names if name in keep]
        needed = set(wanted) | {term.column for term in terms}
        scanned = [name for name in stored.names if name in needed]
        scanned_stored = pa.schema([stored.field(name) for name in scanned])
        scanned_presented = pa.schema([self._presented.field(name) for name in scanned])
        about = self.table_name
        with self._connector.service_call("read", about):
            reader = self._table.scan(
                scanned,
                filter=predicate,
                # A limit counts rows that match every condition.
                limit=None if has_local else limit,
                batch_rows=SCAN_BATCH_ROWS,
            ).to_reader()
        left = limit
        try:
            while left is None or left > 0:
                with self._connector.service_call("read", about):
                    batch = next(reader, None)
                if batch is None:
                    return
                try:
                    batch = codec.present_batch(
                        batch, scanned_stored, scanned_presented
                    )
                except SpiralDBArborSchemaError as exc:
                    raise SpiralDBArborSchemaError(
                        exc.reason, table=self._connector.describe(about)
                    ) from exc
                for column, value_set in local_memberships:
                    batch = batch.filter(
                        membership_mask(batch.column(column), value_set)
                    )
                for column, value in local:
                    batch = batch.filter(
                        equals_as_spiraldb(batch.column(column), value)
                    )
                if has_local and left is not None:
                    batch = batch.slice(0, left)
                    left -= batch.num_rows
                if wanted != scanned:
                    batch = batch.select(wanted)
                if batch.num_rows or not has_local:
                    yield batch
        finally:
            reader.close()

    def count_rows(self, *, asof: int | None = None, at_most: int | None = None) -> int:
        """Count the version's rows with a scan of its first column.

        A count is remembered by the handle: the version never changes.

        Args:
            asof: Must be ``None``: the handle reads its own version only.
            at_most: Stop at this many rows; ``None`` counts them all.

        Returns:
            The number of rows, or ``at_most`` when there are at least that many.

        Raises:
            ValueError: If ``asof`` is given.
        """
        _require_no_asof(asof)
        if (known := self._counts.get(None)) is not None:
            return known if at_most is None else min(known, at_most)
        if at_most is not None and (bounded := self._counts.get(at_most)) is not None:
            return bounded
        with self._connector.service_call("count the rows of", self.table_name):
            reader = self._table.scan(
                self._stored.names[:1], limit=at_most, batch_rows=SCAN_BATCH_ROWS
            ).to_reader()
            try:
                counted = sum(batch.num_rows for batch in reader)
            finally:
                reader.close()
        exact = at_most is None or counted < at_most
        self._counts[None if exact else at_most] = counted
        return counted if at_most is None else min(counted, at_most)
