"""The name and identity record of a writable SpiralDB database table (ITL-1837).

A database table's full path (the database's base path plus the record path) is too long
for a SpiralDB table name, so the table is named by the rule every connector database
shares,
``store_table_names.store_table_name``, with SpiralDB's budget: a hint of at most
``SPIRAL_HINT_LENGTH`` characters and the whole 64-digit digest. The full path is
written into the table's own metadata, with the table format, the layout and the data
context of the writer that created it. The database computes the name to find a table
and never lists to find one; the record says which path a table holds, and a table
recording another path is refused (``SpiralTableCollisionError``).

The table format is provisional: it is outside the 0.4.0 freeze. Its marker
(``TABLE_FORMAT``) says so, so a table written in it is told apart from one written in
the format that is eventually fixed.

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


class SpiralTableCollisionError(ValueError):
    """A SpiralDB table under a database table's name is not that database table.

    A database table's name is computed from its full path; its metadata records the
    path, the table format, the layout and the data context. A table whose record names
    another path or format, or is incomplete or unreadable, is refused: never read,
    written or adopted. Internal: not part of ``orcapod.errors``.

    Attributes:
        reason: What is wrong.
        table: The table, as ``"<project>/<dataset>/<table>"``, added by the caller that
            knows it; ``None`` otherwise.
    """

    def __init__(self, reason: str, *, table: str | None = None) -> None:
        self.reason = reason
        self.table = table
        where = "" if table is None else f"table {table}: "
        super().__init__(f"{where}not this database's table: {reason}")


SPIRAL_HINT_LENGTH = 96
"""The most characters of a writable SpiralDB database table name's hint."""

SPIRAL_DIGEST_LENGTH = 64
"""The hex digits of the path digest a writable SpiralDB database table name keeps: all
of them.
"""

TABLE_FORMAT = "orcapod.spiral_database.draft"
"""The format of a database table, recorded in its metadata. Provisional: fixed in a later
version."""

MAX_METADATA_ENTRY_BYTES = 8192
"""The most UTF-8 bytes of a metadata entry's key and value together that SpiralDB accepts
(measured with spiral-sdk 0.16.78)."""

FORMAT_KEY = "orcapod.table_format"
PATH_KEY = "orcapod.path"
LAYOUT_KEY = "orcapod.layout"
DATA_CONTEXT_KEY = "orcapod.data_context"
_RECORD_KEYS = (FORMAT_KEY, PATH_KEY, LAYOUT_KEY, DATA_CONTEXT_KEY)
EARLIER_DRAFT_FORMAT_KEY = "orcapod.store"
"""The key an earlier draft of the format recorded its format under (before 0.4.0)."""

EARLIER_DRAFT_FORMAT = "orcapod.spiral_store.draft"
"""The format value an earlier draft recorded (before 0.4.0)."""


def _with_format_entry(metadata: Mapping[str, bytes]) -> Mapping[str, bytes]:
    """The metadata, with the format of an earlier draft's table under ``FORMAT_KEY``.

    A table whose metadata holds ``EARLIER_DRAFT_FORMAT_KEY`` (with any value, beside
    ``FORMAT_KEY`` or not), or ``EARLIER_DRAFT_FORMAT`` under ``FORMAT_KEY``, is of the
    earlier draft's format, whatever else it records: a listing reports it as that
    format, and it is never read or written. No value of the old key is taken as this
    format.
    """
    earlier = EARLIER_DRAFT_FORMAT.encode()
    if EARLIER_DRAFT_FORMAT_KEY not in metadata and metadata.get(FORMAT_KEY) != earlier:
        return metadata
    return {**metadata, FORMAT_KEY: earlier}


def spiral_table_name(path: Sequence[str]) -> str:
    """Return the SpiralDB name of the database table at ``path``.

    Args:
        path: The full path components: the database's base path, then the record path.

    Returns:
        ``o1_<hint>_<digest>``, at most 164 characters, all in ``[a-z0-9_]``.

    Raises:
        ValueError: If the path cannot be named (``store_table_path_json``).
    """
    return store_table_name(
        path, hint_length=SPIRAL_HINT_LENGTH, digest_length=SPIRAL_DIGEST_LENGTH
    )


def spiral_table_name_prefix(prefix: Sequence[str]) -> str:
    """Return the start of the name of every database table whose path starts with
    ``prefix``.

    Tables of other paths can share it: a listing narrowed by it is a superset, and each
    table's recorded path decides.

    Args:
        prefix: Leading full path components; empty for every database table.
    """
    if not prefix:
        return STORE_TABLE_NAME_PREFIX
    return STORE_TABLE_NAME_PREFIX + table_name_hint(
        prefix, hint_length=SPIRAL_HINT_LENGTH
    )


@dataclass(frozen=True)
class TableRecord:
    """What a database table's metadata records.

    Attributes:
        path: The full path components.
        layout: The table's layout, the path's last component.
        data_context_key: The data context of the writer that created the table.
    """

    path: tuple[str, ...]
    layout: str
    data_context_key: str


def table_identity_metadata(
    path: Sequence[str], data_context_key: str
) -> dict[str, bytes]:
    """Return the metadata a new database table at ``path`` is given.

    Args:
        path: The full path components.
        data_context_key: The data context of the writer creating the table.

    Raises:
        ValueError: If the path is outside the database table path domain
            (``store_table_names.require_store_path_domain``), the data context key is
            empty, or an entry is over SpiralDB's entry limit
            (``MAX_METADATA_ENTRY_BYTES``).
    """
    components = require_store_path_domain(path)  # one read of ``path``, kept
    path_json = store_table_path_json(components)
    if not data_context_key:
        raise ValueError("a database table records the data context that created it")
    record = {
        FORMAT_KEY: TABLE_FORMAT.encode(),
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


def read_table_identity_metadata(metadata: Mapping[str, bytes]) -> TableRecord | None:
    """Return the database table record in a table's metadata.

    Args:
        metadata: The table's metadata, as SpiralDB returns it.

    Returns:
        The record, or ``None`` when the table holds none of its entries: a table whose
        creation stopped before its metadata, or another program's.

    Raises:
        SpiralTableCollisionError: If the record is partial, of another format, or
            unreadable.
    """
    metadata = _with_format_entry(metadata)
    if not any(k in metadata for k in _RECORD_KEYS):
        return None
    _require_complete(metadata)
    if metadata[FORMAT_KEY] != TABLE_FORMAT.encode():
        raise SpiralTableCollisionError(
            f"its format is {metadata[FORMAT_KEY]!r}, not {TABLE_FORMAT!r}"
        )
    return _read_record(metadata)


def read_table_record_of_any_format(
    metadata: Mapping[str, bytes],
) -> tuple[TableRecord, str] | None:
    """Return a table's record and the table format it names, whatever the format.

    For a listing only: it places a table of another table format by its recorded
    path, so the listing can report it without reading it. Every check
    ``read_table_identity_metadata`` makes is made, except that the format must be this
    database's; a table is never opened through what this returns.

    Args:
        metadata: The table's metadata, as SpiralDB returns it.

    Returns:
        The record and its format, or ``None`` when the table holds none of its
        entries.

    Raises:
        SpiralTableCollisionError: If the record is partial or unreadable (its
            format included, or empty).
    """
    metadata = _with_format_entry(metadata)
    if not any(k in metadata for k in _RECORD_KEYS):
        return None
    _require_complete(metadata)
    try:
        table_format = metadata[FORMAT_KEY].decode()
    except UnicodeDecodeError as exc:
        raise SpiralTableCollisionError(f"its record cannot be read: {exc}") from exc
    if not table_format:
        raise SpiralTableCollisionError("its record names no table format")
    return _read_record(metadata), table_format


def _require_complete(metadata: Mapping[str, bytes]) -> None:
    """Refuse a record that lacks one of its entries."""
    missing = [k for k in _RECORD_KEYS if k not in metadata]
    if missing:
        raise SpiralTableCollisionError(f"its record lacks {missing}")


def _read_record(metadata: Mapping[str, bytes]) -> TableRecord:
    """The record of complete metadata, its format aside.

    Raises:
        SpiralTableCollisionError: If the record cannot be read, or its path,
            layout or data context is not one a database table records.
    """
    try:
        path: object = json.loads(metadata[PATH_KEY].decode())  # pyright: ignore[reportAny]  # checked below
        layout = metadata[LAYOUT_KEY].decode()
        data_context_key = metadata[DATA_CONTEXT_KEY].decode()
    except (ValueError, RecursionError) as exc:  # JSON, UTF-8, the integer limit, depth
        raise SpiralTableCollisionError(f"its record cannot be read: {exc}") from exc
    items = cast("list[object]", path) if isinstance(path, list) else []
    if not items or not all(isinstance(c, str) for c in items):
        raise SpiralTableCollisionError(f"its path is not a list of names: {path!r}")
    components = tuple(cast("list[str]", items))
    try:
        # What a writer refuses, a reader refuses.
        _ = require_store_path_domain(components)
    except ValueError as exc:
        raise SpiralTableCollisionError(f"its path cannot be named: {exc}") from exc
    if layout != components[-1]:
        raise SpiralTableCollisionError(
            f"its layout {layout!r} is not its path's last component {components[-1]!r}"
        )
    if not data_context_key:
        raise SpiralTableCollisionError("it records no data context")
    return TableRecord(components, layout, data_context_key)


OTHER_FORMAT_SEPARATOR = "/"
"""Joins a recorded layout and a table format in the last component a listing gives a
table of another table format. No database table path component holds it
(``require_store_path_domain``), so that component never names a layout or a path."""


def other_format_last_component(record: TableRecord, table_format: str) -> str:
    """The last component a listing gives a table of another table format.

    Args:
        record: The table's record.
        table_format: The table format the record names.

    Returns:
        ``"<recorded layout>/<format>"``.
    """
    return f"{record.layout}{OTHER_FORMAT_SEPARATOR}{table_format}"


def refuse_other_format_path(path: Sequence[str]) -> None:
    """Refuse a path a listing gives a table of another table format.

    Args:
        path: A record path to open.

    Raises:
        ValueError: If the path's last component is of the form
            ``"<recorded layout>/<format>"`` (``other_format_last_component``).
    """
    if not path or not isinstance(path[-1], str):
        return
    layout, separator, table_format = path[-1].partition(OTHER_FORMAT_SEPARATOR)
    if separator and layout and table_format:
        raise ValueError(
            f"{list(path)} is how list_table_paths shows a table of another table "
            f"format ({table_format!r}): it is not this database's table and cannot be "
            "opened"
        )


def require_table_path(record: TableRecord, path: Sequence[str]) -> None:
    """Refuse a database table whose record is of another path than ``path``.

    Args:
        record: The table's record (``read_table_identity_metadata``).
        path: The full path the table was looked up for.

    Raises:
        SpiralTableCollisionError: If the record is of another path.
    """
    if record.path != tuple(path):
        raise SpiralTableCollisionError(
            f"it records path {list(record.path)}, not {list(path)}"
        )
