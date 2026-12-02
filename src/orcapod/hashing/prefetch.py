"""Fetching many cells' values together before they are hashed one by one (ITL-1789).

Some value hashes need something fetched from elsewhere first: a ``SpiralDBEntry``'s hash
is the hash of its entry's content, read from SpiralDB. Hashing rows one by one would
fetch one value per row. A value handler that can fetch many values together implements
``PrefetchingHandlerProtocol``; before rows are hashed one by one, ``prefetch_rows``
(rows) or ``prefetch_table`` (a table) hands it every value of its columns at once.
Prefetching changes no hash: it only fills the handler's own cache.

Only top-level columns are looked at: a column of such a logical type, or a native
container (``list[T]``, ``set[T]``) of one, at any depth. A value anywhere else (inside a
struct) is fetched on its own when hashed.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Sequence
from typing import TYPE_CHECKING, Any, Protocol, cast, runtime_checkable

import pyarrow as pa

from orcapod.logical_types.identifier import (
    arrow_type_identifier,
    container_element_identifier,
)

if TYPE_CHECKING:
    from orcapod.protocols.core_protocols import DataProtocol
    from orcapod.protocols.hashing_protocols import SemanticHasherProtocol
    from orcapod.logical_types.protocols import LogicalTypeProtocol


class ExtensionLookupProtocol(Protocol):
    """What prefetching needs of a type converter: its logical types by extension name."""

    def get_logical_type_by_arrow_extension_name(
        self, arrow_extension_name: str
    ) -> LogicalTypeProtocol | None:
        """Return the registered logical type for ``arrow_extension_name``, or ``None``."""
        ...


@runtime_checkable
class PrefetchingHandlerProtocol(Protocol):
    """A value handler that can fetch many values' inputs together (``prefetch``)."""

    def prefetch(self, values: Sequence[object]) -> None:
        """Fetch what hashing ``values`` needs, together, into the handler's cache.

        Args:
            values: Python values of the handler's type; a value it does not fetch
                for is ignored.
        """
        ...


class _Prefetching:
    """A column whose values a handler prefetches: the handler and how to reach them."""

    __slots__ = ("handler", "logical_type", "depth")

    def __init__(
        self, handler: PrefetchingHandlerProtocol, logical_type: Any, depth: int
    ) -> None:
        self.handler = handler
        self.logical_type = logical_type  # pyright: ignore[reportAny]
        # How many native container levels hold the values.
        self.depth = depth


def _prefetching_handler(
    extension_name: str,
    type_converter: ExtensionLookupProtocol,
    semantic_hasher: SemanticHasherProtocol,
) -> tuple[PrefetchingHandlerProtocol, Any] | None:
    """Return the prefetching handler of the logical type ``extension_name`` and the
    logical type, or ``None`` when its values are not prefetched."""
    logical_type = type_converter.get_logical_type_by_arrow_extension_name(
        extension_name
    )
    if logical_type is None or not isinstance(logical_type.python_type, type):
        return None
    handler = semantic_hasher.type_handler_registry.get_handler_for_type(
        logical_type.python_type
    )
    if not isinstance(handler, PrefetchingHandlerProtocol):
        return None
    return handler, logical_type


def _prefetching(
    arrow_type: pa.DataType,
    type_converter: ExtensionLookupProtocol,
    semantic_hasher: SemanticHasherProtocol,
) -> _Prefetching | None:
    """Return how a column of ``arrow_type`` is prefetched, or ``None`` if it is not.

    Anything this cannot resolve is not prefetched: hashing the column then resolves it
    and raises what it raises.
    """
    if not isinstance(arrow_type, pa.ExtensionType):
        return None
    try:
        element = arrow_type_identifier(arrow_type)
        depth = 0
        while (inner := container_element_identifier(element)) is not None:
            element = inner
            depth += 1
        found = _prefetching_handler(element.name, type_converter, semantic_hasher)
    except Exception:
        return None
    if found is None:
        return None
    return _Prefetching(found[0], found[1], depth)


def _record_logical_names(arrow_type: pa.ExtensionType) -> Iterator[str]:
    """Yield the extension names of the logical types an extension's metadata names in
    an identity record (``{"logical": "<name>;<metadata hex>"}``, as a user class
    records a field of a logical type), at any depth."""
    try:
        record: object = json.loads(arrow_type.__arrow_ext_serialize__())
    except (ValueError, UnicodeDecodeError):
        return
    pending: list[object] = [record]
    while pending:
        item = pending.pop()
        if isinstance(item, dict):
            for key, value in cast("dict[str, object]", item).items():
                if key == "logical" and isinstance(value, str):
                    yield value.split(";", 1)[0]
                else:
                    pending.append(value)
        elif isinstance(item, list):
            pending.extend(cast("list[object]", item))


def _fetches(
    arrow_type: pa.DataType,
    type_converter: ExtensionLookupProtocol,
    semantic_hasher: SemanticHasherProtocol,
) -> bool:
    """Whether hashing a value of ``arrow_type`` fetches something, at any depth: the
    type itself, a struct field, a list item, a map key or item, the storage of a
    logical type, or a field a user class records in its identity."""
    if _prefetching(arrow_type, type_converter, semantic_hasher) is not None:
        return True
    if isinstance(arrow_type, pa.ExtensionType):
        for name in _record_logical_names(arrow_type):
            try:
                if _prefetching_handler(name, type_converter, semantic_hasher):
                    return True
            except Exception:
                continue
        return _fetches(arrow_type.storage_type, type_converter, semantic_hasher)
    if isinstance(arrow_type, pa.MapType):
        return _fetches(
            arrow_type.key_type, type_converter, semantic_hasher
        ) or _fetches(arrow_type.item_type, type_converter, semantic_hasher)
    return any(
        _fetches(arrow_type.field(index).type, type_converter, semantic_hasher)
        for index in range(arrow_type.num_fields)
    )


class _Batches:
    """The values to prefetch, gathered per handler over every column, so that each
    handler is called once for all its columns (one fetch per table version, not per
    column)."""

    def __init__(self) -> None:
        self._values: dict[int, tuple[PrefetchingHandlerProtocol, list[object]]] = {}

    def add(self, handler: PrefetchingHandlerProtocol, values: list[object]) -> None:
        self._values.setdefault(id(handler), (handler, []))[1].extend(values)

    def prefetch(self) -> None:
        for handler, values in self._values.values():
            if values:
                handler.prefetch(values)


def _flatten(values: list[Any], depth: int) -> list[Any]:
    """Return the values ``depth`` list levels inside ``values``, nulls left out."""
    for _ in range(depth):
        values = [item for value in values if value is not None for item in value]  # pyright: ignore[reportAny]
    return [value for value in values if value is not None]  # pyright: ignore[reportAny]


def prefetch_table(
    table: pa.Table | pa.RecordBatch,
    type_converter: ExtensionLookupProtocol,
    semantic_hasher: SemanticHasherProtocol,
) -> None:
    """Hand every prefetching handler all the values of its columns of ``table``.

    Args:
        table: The table about to be hashed.
        type_converter: The data context's type converter.
        semantic_hasher: The data context's semantic hasher (its handler registry).
    """
    if table.num_rows == 0:
        return
    batches = _Batches()
    for index, field in enumerate(table.schema):
        found = _prefetching(field.type, type_converter, semantic_hasher)
        if found is None:
            continue
        stored = _flatten(table.column(index).to_pylist(), found.depth)
        batches.add(
            found.handler,
            [found.logical_type.storage_to_python(value) for value in stored],  # pyright: ignore[reportAny]
        )
    batches.prefetch()


def prefetch_rows(
    rows: Sequence[DataProtocol],
    type_converter: ExtensionLookupProtocol,
    semantic_hasher: SemanticHasherProtocol,
) -> None:
    """Hand every prefetching handler all the values of its columns in ``rows``.

    The columns are found from the first row's Arrow schema (the rows of one stream
    share it).

    Args:
        rows: The data rows about to be hashed one by one, each holding its payload
            (the caller leaves out a placeholder of a result that is gone).
        type_converter: The data context's type converter.
        semantic_hasher: The data context's semantic hasher (its handler registry).
    """
    payloads = list(rows)
    if not payloads:
        return
    batches = _Batches()
    for field in payloads[0].arrow_schema():
        found = _prefetching(field.type, type_converter, semantic_hasher)
        if found is None:
            continue
        batches.add(
            found.handler,
            _flatten(
                [row[field.name] for row in payloads if field.name in row], found.depth
            ),
        )
    batches.prefetch()


def fetching_columns(
    schema: pa.Schema,
    type_converter: ExtensionLookupProtocol,
    semantic_hasher: SemanticHasherProtocol,
) -> list[str]:
    """Return the top-level columns whose values' hash fetches something, in name order.

    Hashing a table with such a column reads every value it names from elsewhere (a
    SpiralDB entry's content). A column counts when such a value is anywhere inside
    it (``_fetches``), though only top-level columns are prefetched.

    Args:
        schema: The table's schema.
        type_converter: The data context's type converter.
        semantic_hasher: The data context's semantic hasher (its handler registry).
    """
    return sorted(
        field.name
        for field in schema
        if _fetches(field.type, type_converter, semantic_hasher)
    )
