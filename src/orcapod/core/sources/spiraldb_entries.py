"""SpiralDB entry references: which columns become references, and reading one (ITL-1789).

A SpiralDB table can store a column in a Vortex encoding (``vortex.turboquant``, a lossy
quantized vector, at the top level or as a field of a struct column). Orcapod neither
decodes nor copies such a value. ``SpiralDBTableSource`` presents the column as a
column of ``SpiralDBEntry`` references (``encoded_columns`` decides which columns,
``reference_column`` builds the references), and ``SpiralDBEntry.read`` reads the value
through spiral-sdk (``read_entry``).

A reference's value hash is the hash of its entry's content. The entries are fetched
together (``prefetch_entries``: one scan per service, table and version, with one key
range per entry) into a process-wide cache (``_CACHE``), which keeps every entry's
content hash, or that it is missing, and the fetched values up to a byte budget
(``ENTRY_CACHE_BYTES``), so ``read`` after hashing returns the bytes that were hashed
without another fetch.
"""

from __future__ import annotations

import datetime
import json
from collections import OrderedDict
from collections.abc import Iterable, Iterator, Sequence
from threading import Lock
from typing import Any, NamedTuple, cast

import pyarrow as pa

from orcapod.core.sources.stream_builder import (
    require_live_logical_types,
    row_identifiers,
)
from orcapod.databases.spiraldb_connector import (
    client_for_service,
    open_table_version,
    scan_keys,
    scan_one_key,
)
from orcapod.errors import SpiralDBEntryMissingError
from orcapod.logical_types.spiraldb_entry_type import (
    SPIRALDB_ENTRY_STORAGE,
    LogicalSpiralDBEntry,
    SpiralDBEntry,
    entry_content_hash,
)
from orcapod.types import ContentHash

ENCODING_PREFIX = "vortex."
"""The extension names of the encodings presented as references: Vortex's own."""

_EXTENSION_NAME_KEY = b"ARROW:extension:name"

_FRACTION_DIGITS = {"s": 0, "ms": 3, "us": 6, "ns": 9}


def _encodings(field: pa.Field[Any]) -> Iterator[str]:
    """Yield the Vortex encoding names on ``field`` and on its children, at any depth."""
    name = (field.metadata or {}).get(_EXTENSION_NAME_KEY)
    if name is not None:
        text = name.decode("utf-8", errors="backslashreplace")
        if text.startswith(ENCODING_PREFIX):
            yield text
    arrow_type = field.type
    if isinstance(arrow_type, pa.DictionaryType):
        yield from _encodings(pa.field(field.name, arrow_type.value_type))
    for index in range(arrow_type.num_fields):
        yield from _encodings(arrow_type.field(index))


def encoded_columns(schema: pa.Schema) -> dict[str, tuple[str, ...]]:
    """Return the top-level columns that hold a Vortex encoding, with their encodings.

    A column holds one when its field, or any field inside it (a struct field, a list
    item), carries an Arrow extension name starting with ``vortex.``. Such a column is
    presented whole as references: Orcapod puts no logical type inside a struct field.

    Args:
        schema: The table's schema as SpiralDB reports it.

    Returns:
        Column name to its sorted, distinct encoding names, in schema order.
    """
    found: dict[str, tuple[str, ...]] = {}
    for field in schema:
        names = sorted(set(_encodings(field)))
        if names:
            found[field.name] = tuple(names)
    return found


def _without_encodings(field: pa.Field[Any]) -> pa.Field[Any]:
    """Return ``field`` with the Vortex encodings' extension metadata removed, at any
    depth; every other field, type and metadata unchanged."""
    metadata = dict(field.metadata or {})
    name = metadata.get(_EXTENSION_NAME_KEY)
    if name is not None and name.decode("utf-8", errors="replace").startswith(
        ENCODING_PREFIX
    ):
        metadata = {k: v for k, v in metadata.items() if not k.startswith(b"ARROW:")}
    arrow_type = field.type
    if pa.types.is_struct(arrow_type):
        arrow_type = pa.struct(
            [
                _without_encodings(arrow_type.field(i))
                for i in range(arrow_type.num_fields)
            ]
        )
    elif pa.types.is_large_list(arrow_type):
        arrow_type = pa.large_list(_without_encodings(arrow_type.value_field))
    elif pa.types.is_list(arrow_type):
        arrow_type = pa.list_(_without_encodings(arrow_type.value_field))
    elif pa.types.is_fixed_size_list(arrow_type):
        arrow_type = pa.list_(
            _without_encodings(arrow_type.value_field), arrow_type.list_size
        )
    return pa.field(field.name, arrow_type, field.nullable, metadata or None)


def require_only_encodings(schema: pa.Schema, columns: Sequence[str]) -> None:
    """Refuse an encoded column that also holds another stored logical type.

    Such a column is presented whole as references, so what else it holds is never
    read; a stored logical type that is not a Vortex encoding is still refused, as in
    any other column.

    Args:
        schema: The table's schema as SpiralDB reports it.
        columns: The encoded columns (``encoded_columns``).

    Raises:
        InputValidationError: If one of ``columns`` holds a stored logical type other
            than a Vortex encoding.
    """
    require_live_logical_types(
        pa.schema([_without_encodings(schema.field(c)) for c in columns])
    )


def reference_field(name: str) -> pa.Field[Any]:
    """Return the field a reference column has: ``orcapod.spiraldb.entry``, non-null.

    Args:
        name: The column's name, the encoded column's own.
    """
    return pa.field(
        name, LogicalSpiralDBEntry().get_arrow_extension_type(), nullable=False
    )


def presented_schema(schema: pa.Schema, columns: Sequence[str]) -> pa.Schema:
    """Return ``schema`` with each of ``columns`` replaced by its reference field.

    Every column keeps its name and position; every other field is unchanged.

    Args:
        schema: The table's schema as SpiralDB reports it.
        columns: The encoded columns (``encoded_columns``).
    """
    replaced = set(columns)
    return pa.schema(
        [reference_field(f.name) if f.name in replaced else f for f in schema],
        metadata=cast("dict[bytes | str, bytes | str] | None", schema.metadata),
    )


def reference_column(
    keys: pa.Table,
    primary_key: Sequence[str],
    *,
    table_id: str,
    version: int,
    column: str,
    service: str,
) -> pa.ExtensionArray[Any]:
    """Return one reference per row of ``keys`` to its entry of ``column``.

    Args:
        keys: The rows read, with the primary-key columns.
        primary_key: The table's primary-key columns, in key order.
        table_id: SpiralDB's id of the table.
        version: The table version the rows were read at.
        column: The encoded column.
        service: The address of the SpiralDB service the rows were read from.

    Returns:
        The references, of the type ``reference_field`` gives, none null.

    Raises:
        RowIdentifierError: If a key value is null or of a type that cannot name a row.
    """
    tokens = row_identifiers(keys, primary_key)
    storage = pa.StructArray.from_arrays(
        [
            pa.array([table_id] * len(tokens), pa.large_string()),
            pa.array([version] * len(tokens), pa.int64()),
            pa.array(tokens, pa.large_string()),
            pa.array([column] * len(tokens), pa.large_string()),
            pa.array([service] * len(tokens), pa.large_string()),
        ],
        fields=[
            SPIRALDB_ENTRY_STORAGE.field(i)
            for i in range(SPIRALDB_ENTRY_STORAGE.num_fields)
        ],
    )
    return pa.ExtensionArray.from_storage(
        LogicalSpiralDBEntry().get_arrow_extension_type(), storage
    )


def _key_value(value: object, arrow_type: pa.DataType) -> pa.Array[Any]:
    """Return a key value of an entry's key text as a one-element array of its type.

    The inverse of the key text's form (``row_identifiers``): a timestamp from its
    ISO-8601 text as a count of its unit, a date from ``YYYY-MM-DD``, anything else as
    it is. The caller checks the result gives the same text again.

    Raises:
        ValueError: If the value is not of the form a key of that type has.
    """
    if pa.types.is_timestamp(arrow_type) and isinstance(value, str):
        unit = arrow_type.unit  # pyright: ignore[reportAttributeAccessIssue]
        text = value[:-1] if value.endswith("Z") else value
        whole, _, fraction = text.partition(".")
        moment = datetime.datetime.fromisoformat(whole)
        seconds = (moment - datetime.datetime(1970, 1, 1)) // datetime.timedelta(
            seconds=1
        )
        count = seconds * 10 ** _FRACTION_DIGITS[unit] + int(fraction or "0")
        return pa.array([count], pa.int64()).cast(arrow_type)
    if (
        pa.types.is_date32(arrow_type) or pa.types.is_date64(arrow_type)
    ) and isinstance(value, str):
        return pa.array([datetime.date.fromisoformat(value)], arrow_type)
    return pa.array([value], arrow_type)


def _key_arrays(
    entry: SpiralDBEntry, key_columns: Sequence[str], schema: pa.Schema
) -> list[pa.Array[Any]]:
    """Return ``entry``'s key values as arrays of the table's key column types.

    Args:
        entry: The reference.
        key_columns: The table's primary-key columns, in key order.
        schema: The table's schema at the entry's version.

    Raises:
        ValueError: If the key text does not name the table's primary-key columns in
            order, a value is not of its column's form, or the values do not give the
            key text again (the key would not be exact).
    """
    values = json.loads(entry.key)  # pyright: ignore[reportAny]
    if not isinstance(values, dict) or list(values) != list(key_columns):  # pyright: ignore[reportUnknownArgumentType]
        raise ValueError(
            f"SpiralDB entry {entry!r}: the key does not name the table's primary-key "
            f"columns {list(key_columns)} in order"
        )
    arrays: list[pa.Array[Any]] = []
    for name in key_columns:
        value: object = values[name]  # pyright: ignore[reportUnknownVariableType]
        try:
            arrays.append(_key_value(value, schema.field(name).type))
        except (ValueError, TypeError, pa.ArrowException) as exc:
            raise ValueError(
                f"SpiralDB entry {entry!r}: key column {name!r} cannot hold {value!r}"
            ) from exc
    # The key is exact only if its values give the key text again.
    rebuilt = row_identifiers(pa.table(dict(zip(key_columns, arrays))), key_columns)
    if rebuilt != [entry.key]:
        raise ValueError(
            f"SpiralDB entry {entry!r}: the key reads back as {rebuilt[0]!r}, not as "
            "given"
        )
    return arrays


def _table_of(entry: SpiralDBEntry, client: Any) -> Any:  # pyright: ignore[reportExplicitAny, reportAny]  # SDK objects, untyped
    """Open ``entry``'s table at its version, through ``client`` or its own service."""
    if client is None:
        client = client_for_service(entry.service)  # pyright: ignore[reportAny]
    return open_table_version(client, entry.table_id, entry.version)  # pyright: ignore[reportAny]


def scan_entry(entry: SpiralDBEntry, client: Any = None) -> Any:  # pyright: ignore[reportExplicitAny, reportAny]  # SDK objects, untyped
    """Return spiral-sdk's scan of ``entry``: its one key and its one column.

    Args:
        entry: The reference.
        client: A ``spiral.Client``; ``None`` uses a client of the entry's service
            (``client_for_service``).

    Raises:
        SpiralDBSignInError: If ``client`` is ``None`` and spiral-sdk would have to
            ask a person to sign in.
        ValueError: If the key does not fit the table's primary key.
    """
    table = _table_of(entry, client)  # pyright: ignore[reportAny]
    key_columns = [str(c) for c in table.key_columns]  # pyright: ignore[reportAny]
    schema: pa.Schema = table.schema()  # pyright: ignore[reportAny]
    return scan_one_key(table, entry.column, _key_arrays(entry, key_columns, schema))  # pyright: ignore[reportAny]


ENTRY_CACHE_BYTES = 512 * 1024 * 1024
"""How many bytes of fetched entry values the process keeps for ``read`` (512 MiB).

Content hashes, and which entries are missing, are kept for the life of the process
whatever this budget: they are small.
"""


class _EntryKey(NamedTuple):
    """What names one entry in the cache: every field of its reference."""

    service: str
    table_id: str
    version: int
    key: str
    column: str


def _entry_key(entry: SpiralDBEntry) -> _EntryKey:
    return _EntryKey(
        entry.service, entry.table_id, entry.version, entry.key, entry.column
    )


class _EntryCache:
    """The process-wide cache of fetched entries (``_CACHE``).

    ``hashes`` holds each fetched entry's content hash, or ``None`` for an entry its
    version does not hold; ``values`` the fetched values, least recently used first,
    within ``ENTRY_CACHE_BYTES``. A table version never changes, so neither ever goes
    stale.
    """

    def __init__(self) -> None:
        self.lock = Lock()
        self.hashes: dict[_EntryKey, ContentHash | None] = {}
        self.values: OrderedDict[_EntryKey, pa.Table] = OrderedDict()
        self.value_bytes = 0

    def keep(self, key: _EntryKey, value: pa.Table | None) -> None:
        """Record what was fetched for ``key`` (``None``: no such entry)."""
        with self.lock:
            if value is None:
                self.hashes[key] = None
                return
            self.hashes[key] = entry_content_hash(value)
            size = value.nbytes
            if size > ENTRY_CACHE_BYTES or key in self.values:
                return
            self.values[key] = value
            self.value_bytes += size
            while self.value_bytes > ENTRY_CACHE_BYTES:
                _, dropped = self.values.popitem(last=False)
                self.value_bytes -= dropped.nbytes

    def value(self, key: _EntryKey) -> pa.Table | None:
        """Return the held value of ``key``, if any, as the most recently used."""
        with self.lock:
            value = self.values.get(key)
            if value is not None:
                self.values.move_to_end(key)
            return value

    def clear(self) -> None:
        """Forget everything."""
        with self.lock:
            self.hashes.clear()
            self.values.clear()
            self.value_bytes = 0


_CACHE = _EntryCache()


def clear_entry_cache() -> None:
    """Forget every fetched entry of this process: its hash and its value."""
    _CACHE.clear()


def _fetch(
    entries: Sequence[SpiralDBEntry],
    client: Any,
    *,
    skip_malformed: bool,  # pyright: ignore[reportExplicitAny]  # an SDK client, untyped
) -> dict[_EntryKey, pa.Table | None]:
    """Fetch ``entries`` with one scan per (service, table, version) and cache them.

    Each scan reads the key columns and every column asked for in that table version,
    over one key range per distinct key; the rows are matched to the entries by their
    key text.

    Args:
        entries: The references, all fetched (the cache is not consulted).
        client: A ``spiral.Client`` for every group; ``None`` uses one per service.
        skip_malformed: Leave out an entry whose key does not fit its table's primary
            key (hashing it raises later) instead of raising.

    Returns:
        What was fetched for each entry: its value, or ``None`` when its version holds
        no row with its key.

    Raises:
        ValueError: If ``skip_malformed`` is false and a key does not fit its table.
    """
    groups: dict[tuple[str, str, int], list[SpiralDBEntry]] = {}
    for entry in entries:
        groups.setdefault((entry.service, entry.table_id, entry.version), []).append(
            entry
        )
    fetched: dict[_EntryKey, pa.Table | None] = {}
    for group in groups.values():
        table = _table_of(group[0], client)  # pyright: ignore[reportAny]
        key_columns = [str(c) for c in table.key_columns]  # pyright: ignore[reportAny]
        schema: pa.Schema = table.schema()  # pyright: ignore[reportAny]
        keys: dict[str, list[pa.Array[Any]]] = {}
        wanted: list[SpiralDBEntry] = []
        for entry in group:
            if entry.key not in keys:
                try:
                    keys[entry.key] = _key_arrays(entry, key_columns, schema)
                except ValueError:
                    if skip_malformed:
                        continue
                    raise
            wanted.append(entry)
        if not wanted:
            continue
        columns = sorted({entry.column for entry in wanted})
        rows = scan_keys(table, key_columns + columns, list(keys.values()))
        row_of = {
            text: index
            for index, text in enumerate(
                row_identifiers(rows.select(key_columns), key_columns)
            )
        }
        for entry in wanted:
            index = row_of.get(entry.key)
            value = (
                None
                if index is None
                else pa.Table.from_arrays(
                    [rows.column(entry.column).slice(index, 1)],
                    schema=pa.schema([rows.schema.field(entry.column)]),
                )
            )
            _CACHE.keep(_entry_key(entry), value)
            fetched[_entry_key(entry)] = value
    return fetched


def prefetch_entries(entries: Iterable[SpiralDBEntry]) -> None:
    """Fetch, together, the entries this process has not fetched yet.

    One scan per (service, table, version), never one per entry. An entry whose key
    does not fit its table is left for its own hash to refuse.

    Args:
        entries: The references; repeats are fetched once.
    """
    with _CACHE.lock:
        todo = {
            _entry_key(entry): entry
            for entry in entries
            if _entry_key(entry) not in _CACHE.hashes
        }
    if todo:
        _ = _fetch(list(todo.values()), None, skip_malformed=True)


def _missing(entry: SpiralDBEntry) -> SpiralDBEntryMissingError:
    return SpiralDBEntryMissingError(
        entry, f"the table at version {entry.version} holds no row with this key"
    )


def cached_content_hash(entry: SpiralDBEntry) -> ContentHash:
    """Return the content hash of ``entry``, fetching it if this process has not.

    Raises:
        SpiralDBEntryMissingError: If its version holds no row with its key.
        ValueError: If its key does not fit the table's primary key.
    """
    key = _entry_key(entry)
    with _CACHE.lock:
        known = key in _CACHE.hashes
        found = _CACHE.hashes.get(key)
    if not known:
        _ = _fetch([entry], None, skip_malformed=False)
        with _CACHE.lock:
            found = _CACHE.hashes.get(key)
    if found is None:
        raise _missing(entry)
    return found


def read_entry(entry: SpiralDBEntry, client: Any = None) -> pa.Table:  # pyright: ignore[reportExplicitAny]  # an SDK client, untyped
    """Read ``entry``: one row, one column, as SpiralDB stores it at its version.

    The value comes from the process cache when it holds it (the bytes that were
    hashed), else from SpiralDB at the entry's version, never another.

    Args:
        entry: The reference.
        client: A ``spiral.Client``; ``None`` uses a client of the entry's service.

    Raises:
        SpiralDBEntryMissingError: If its version holds no row with its key.
        ValueError: If the key does not fit the table's primary key.
    """
    key = _entry_key(entry)
    value = _CACHE.value(key)
    with _CACHE.lock:
        known_missing = key in _CACHE.hashes and _CACHE.hashes[key] is None
    if value is None and not known_missing:
        value = _fetch([entry], client, skip_malformed=False)[key]
    if value is None:
        raise _missing(entry)
    return value
