"""The name and identity record of a SpiralDB store table (ITL-1837).

A store table's full path (the store's base path plus the record path) is too long for a
SpiralDB table name, so the table is named by the rule every connector store shares,
``store_table_names.store_table_name``, with SpiralDB's budget: a hint of at most
``SPIRAL_HINT_LENGTH`` characters and the whole 64-digit digest. The full path is written
into the table's own metadata, with the store format, the layout and the data context of
the writer that created it. A store computes the name to find a table and never lists to
find one; the record says which path a table holds, and a table recording another path is
refused (``SpiralStoreTableCollisionError``).

The store format is provisional: it is outside the 0.4.0 freeze, and no public way to
open a store exists yet. Its marker (``STORE_FORMAT``) says so, so a table written in it
is told apart from one written in the format that is eventually fixed.

The module is pure: it imports no SpiralDB client.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import cast

from orcapod.databases.store_table_names import (
    STORE_TABLE_NAME_PREFIX,
    require_store_path_domain,
    store_table_name,
    store_table_path_json,
    table_name_hint,
)


class SpiralStoreTableCollisionError(ValueError):
    """A SpiralDB table under a store table's name is not that store table.

    A store table's name is computed from its full path; its metadata records the path,
    the store format, the layout and the data context. A table whose record names another
    path or format, or is incomplete or unreadable, is refused: never read, written or
    adopted. Internal while the store is not offered (it moves to ``orcapod.errors`` when
    a store can be opened).

    Attributes:
        reason: What is wrong.
        table: The table, as ``"<project>/<dataset>/<table>"``, added by the caller that
            knows it; ``None`` otherwise.
    """

    def __init__(self, reason: str, *, table: str | None = None) -> None:
        self.reason = reason
        self.table = table
        where = "" if table is None else f"table {table}: "
        super().__init__(f"{where}not this store's table: {reason}")


SPIRAL_HINT_LENGTH = 96
"""The most characters of a SpiralDB store table name's hint."""

SPIRAL_DIGEST_LENGTH = 64
"""The hex digits of the path digest a SpiralDB store table name keeps: all of them."""

STORE_FORMAT = "orcapod.spiral_store.draft"
"""The format of a store table, recorded in its metadata. Provisional: fixed (and renamed)
when the store is switched on."""

MAX_METADATA_ENTRY_BYTES = 8192
"""The most UTF-8 bytes of a metadata entry's key and value together that SpiralDB accepts
(measured with spiral-sdk 0.16.78)."""

STORE_KEY = "orcapod.store"
PATH_KEY = "orcapod.path"
LAYOUT_KEY = "orcapod.layout"
DATA_CONTEXT_KEY = "orcapod.data_context"
_RECORD_KEYS = (STORE_KEY, PATH_KEY, LAYOUT_KEY, DATA_CONTEXT_KEY)


def spiral_store_table_name(path: Sequence[str]) -> str:
    """Return the SpiralDB name of the store table at ``path``.

    Args:
        path: The full path components: the store's base path, then the record path.

    Returns:
        ``o1_<hint>_<digest>``, at most 164 characters, all in ``[a-z0-9_]``.

    Raises:
        ValueError: If the path cannot be named (``store_table_path_json``).
    """
    return store_table_name(
        path, hint_length=SPIRAL_HINT_LENGTH, digest_length=SPIRAL_DIGEST_LENGTH
    )


def spiral_store_table_name_prefix(prefix: Sequence[str]) -> str:
    """Return the start of the name of every store table whose path starts with ``prefix``.

    Tables of other paths can share it: a listing narrowed by it is a superset, and each
    table's recorded path decides.

    Args:
        prefix: Leading full path components; empty for every store table.
    """
    if not prefix:
        return STORE_TABLE_NAME_PREFIX
    return STORE_TABLE_NAME_PREFIX + table_name_hint(
        prefix, hint_length=SPIRAL_HINT_LENGTH
    )


@dataclass(frozen=True)
class StoreTableRecord:
    """What a store table's metadata records.

    Attributes:
        path: The full path components.
        layout: The table's layout, the path's last component.
        data_context_key: The data context of the writer that created the table.
    """

    path: tuple[str, ...]
    layout: str
    data_context_key: str


def store_table_metadata(
    path: Sequence[str], data_context_key: str
) -> dict[str, bytes]:
    """Return the metadata a new store table at ``path`` is given.

    Args:
        path: The full path components.
        data_context_key: The data context of the writer creating the table.

    Raises:
        ValueError: If the path is outside the store path domain
            (``store_table_names.require_store_path_domain``), the data context key is
            empty, or an entry is over SpiralDB's entry limit
            (``MAX_METADATA_ENTRY_BYTES``).
    """
    components = require_store_path_domain(path)  # one read of ``path``, kept
    path_json = store_table_path_json(components)
    if not data_context_key:
        raise ValueError("a store table records the data context that created it")
    record = {
        STORE_KEY: STORE_FORMAT.encode(),
        PATH_KEY: path_json,
        LAYOUT_KEY: components[-1].encode(),
        DATA_CONTEXT_KEY: data_context_key.encode(),
    }
    for key, value in record.items():
        size = len(key.encode()) + len(value)
        if size > MAX_METADATA_ENTRY_BYTES:
            limit = MAX_METADATA_ENTRY_BYTES
            raise ValueError(
                f"the metadata entry {key!r} is {size} bytes, over SpiralDB's {limit}"
            )
    return record


def read_store_table_metadata(metadata: Mapping[str, bytes]) -> StoreTableRecord | None:
    """Return the store table record in a table's metadata.

    Args:
        metadata: The table's metadata, as SpiralDB returns it.

    Returns:
        The record, or ``None`` when the table holds none of its entries: a table whose
        creation stopped before its metadata, or another program's.

    Raises:
        SpiralStoreTableCollisionError: If the record is partial, of another format, or
            unreadable.
    """
    if not any(k in metadata for k in _RECORD_KEYS):
        return None
    _require_complete(metadata)
    if metadata[STORE_KEY] != STORE_FORMAT.encode():
        raise SpiralStoreTableCollisionError(
            f"its format is {metadata[STORE_KEY]!r}, not {STORE_FORMAT!r}"
        )
    return _read_record(metadata)


def read_store_table_record_of_any_format(
    metadata: Mapping[str, bytes],
) -> tuple[StoreTableRecord, str] | None:
    """Return a table's record and the store format it names, whatever the format.

    For a listing only: it places a table of another store format by its recorded
    path, so the listing can report it without reading it. Every check
    ``read_store_table_metadata`` makes is made, except that the format must be this
    store's; a table is never opened through what this returns.

    Args:
        metadata: The table's metadata, as SpiralDB returns it.

    Returns:
        The record and its format, or ``None`` when the table holds none of its
        entries.

    Raises:
        SpiralStoreTableCollisionError: If the record is partial or unreadable (its
            format included, or empty).
    """
    if not any(k in metadata for k in _RECORD_KEYS):
        return None
    _require_complete(metadata)
    try:
        store_format = metadata[STORE_KEY].decode()
    except UnicodeDecodeError as exc:
        raise SpiralStoreTableCollisionError(
            f"its record cannot be read: {exc}"
        ) from exc
    if not store_format:
        raise SpiralStoreTableCollisionError("its record names no store format")
    return _read_record(metadata), store_format


def _require_complete(metadata: Mapping[str, bytes]) -> None:
    """Refuse a record that lacks one of its entries."""
    missing = [k for k in _RECORD_KEYS if k not in metadata]
    if missing:
        raise SpiralStoreTableCollisionError(f"its record lacks {missing}")


def _read_record(metadata: Mapping[str, bytes]) -> StoreTableRecord:
    """The record of complete metadata, its format aside.

    Raises:
        SpiralStoreTableCollisionError: If the record cannot be read, or its path,
            layout or data context is not one a store table records.
    """
    try:
        path: object = json.loads(metadata[PATH_KEY].decode())  # pyright: ignore[reportAny]  # checked below
        layout = metadata[LAYOUT_KEY].decode()
        data_context_key = metadata[DATA_CONTEXT_KEY].decode()
    except (ValueError, RecursionError) as exc:  # JSON, UTF-8, the integer limit, depth
        raise SpiralStoreTableCollisionError(
            f"its record cannot be read: {exc}"
        ) from exc
    items = cast("list[object]", path) if isinstance(path, list) else []
    if not items or not all(isinstance(c, str) for c in items):
        raise SpiralStoreTableCollisionError(
            f"its path is not a list of names: {path!r}"
        )
    components = tuple(cast("list[str]", items))
    try:
        # What a writer refuses, a reader refuses.
        _ = require_store_path_domain(components)
    except ValueError as exc:
        raise SpiralStoreTableCollisionError(
            f"its path cannot be named: {exc}"
        ) from exc
    if layout != components[-1]:
        raise SpiralStoreTableCollisionError(
            f"its layout {layout!r} is not its path's last component {components[-1]!r}"
        )
    if not data_context_key:
        raise SpiralStoreTableCollisionError("it records no data context")
    return StoreTableRecord(components, layout, data_context_key)


OTHER_FORMAT_SEPARATOR = "/"
"""Joins a recorded layout and a store format in the last component a listing gives a
table of another store format. No store path component holds it
(``require_store_path_domain``), so that component never names a layout or a path."""


def other_format_last_component(record: StoreTableRecord, store_format: str) -> str:
    """The last component a listing gives a table of another store format.

    Args:
        record: The table's record.
        store_format: The store format the record names.

    Returns:
        ``"<recorded layout>/<format>"``.
    """
    return f"{record.layout}{OTHER_FORMAT_SEPARATOR}{store_format}"


def refuse_other_format_path(path: Sequence[str]) -> None:
    """Refuse a path a listing gives a table of another store format.

    Args:
        path: A record path to open.

    Raises:
        ValueError: If the path's last component is of the form
            ``"<recorded layout>/<format>"`` (``other_format_last_component``).
    """
    if not path or not isinstance(path[-1], str):
        return
    layout, separator, store_format = path[-1].partition(OTHER_FORMAT_SEPARATOR)
    if separator and layout and store_format:
        raise ValueError(
            f"{list(path)} is how list_table_paths shows a table of another store "
            f"format ({store_format!r}): it is not this store's table and cannot be "
            "opened"
        )


def require_store_table_path(record: StoreTableRecord, path: Sequence[str]) -> None:
    """Refuse a store table whose record is of another path than ``path``.

    Args:
        record: The table's record (``read_store_table_metadata``).
        path: The full path the table was looked up for.

    Raises:
        SpiralStoreTableCollisionError: If the record is of another path.
    """
    if record.path != tuple(path):
        raise SpiralStoreTableCollisionError(
            f"it records path {list(record.path)}, not {list(path)}"
        )
