"""SpiralDB entry references: which columns become references, and reading one (ITL-1789).

A SpiralDB table can store a column in a Vortex encoding (``vortex.turboquant``, a lossy
quantized vector, at the top level or as a field of a struct column). Orcapod neither
decodes nor copies such a value. ``SpiralDBTableSource`` presents the column as a
column of ``SpiralDBEntry`` references (``encoded_columns`` decides which columns,
``reference_column`` builds the references), and ``SpiralDBEntry.read`` reads the value
through spiral-sdk (``read_entry``).

A reference's value hash is the hash of its entry's content. The entries of a batch are
fetched together (``prefetched_entries``: one scan per service, table and version, with
one key range per entry); the batch keeps its own outcomes while it is hashed, and a
process-wide cache (``_CACHE``), kept per sign-in, keeps entries' content hashes, or that
they are missing (``ENTRY_CACHE_HASHES``, ``ENTRY_CACHE_HASH_BYTES``), and the fetched
values as immutable bytes up to a byte budget (``ENTRY_CACHE_BYTES``), so ``read`` after
hashing returns the bytes that were hashed without another fetch while they are held.
A reference's own service address is signed in to only when this process reached it
through a connector or source it built (``client_for_service``).
"""

from __future__ import annotations

import copy
import datetime
import json
import logging
import os
from collections import OrderedDict
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from threading import Lock
from typing import Any, NamedTuple, cast

import pyarrow as pa

from orcapod.core.sources.stream_builder import (
    require_live_logical_types,
    row_identifiers,
)
from orcapod.databases.spiraldb_keyed.connector import (
    TableVersionNotFoundError,
    client_for_service,
    open_table_version,
    require_trusted_service,
    scan_keys,
    scan_one_key,
    sign_in_scope,
)
from orcapod.databases.spiraldb_keyed.schema_table import (
    VORTEX_EXTENSION_PREFIX,
    vortex_encodings,
)
from orcapod.errors import (
    RowIdentifierError,
    SpiralDBEntryMissingError,
    TableSchemaError,
)
from orcapod.logical_types.spiraldb_entry_type import (
    SPIRALDB_ENTRY_STORAGE,
    LogicalSpiralDBEntry,
    SpiralDBEntry,
    entry_content_hash,
)
from orcapod.types import ContentHash

_EXTENSION_NAME_KEY = b"ARROW:extension:name"

_FRACTION_DIGITS = {"s": 0, "ms": 3, "us": 6, "ns": 9}
_MILLISECONDS_PER_DAY = 86_400_000
logger = logging.getLogger(__name__)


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
        names = sorted(
            {
                name.decode("utf-8", errors="backslashreplace")
                for _, name, _ in vortex_encodings(field)
            }
        )
        if names:
            found[field.name] = tuple(names)
    return found


def _without_encodings(field: pa.Field[Any]) -> pa.Field[Any]:
    """Return ``field`` with the Vortex encodings' extension metadata removed, at any
    depth; every other field, type and metadata unchanged."""
    metadata = dict(field.metadata or {})
    name = metadata.get(_EXTENSION_NAME_KEY)
    if name is not None and name.startswith(VORTEX_EXTENSION_PREFIX):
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
        TableSchemaError: If a Vortex encoding is wrapped by a dictionary.
        InputValidationError: If one of ``columns`` holds a stored logical type other
            than a Vortex encoding.
    """
    fields = [schema.field(column) for column in columns]
    for field in fields:
        # A -1 path step denotes a dictionary's value type.
        if any(-1 in path for path, _, _ in vortex_encodings(field)):
            raise TableSchemaError(
                f"Column {field.name!r} uses a dictionary-wrapped Vortex encoding, "
                "which is not supported yet"
            )
    require_live_logical_types(
        pa.schema([_without_encodings(field) for field in fields])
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


def reference_keys(
    keys: pa.Table,
    primary_key: Sequence[str],
) -> pa.Array[Any]:
    """Encode the exact physical keys of a batch for its reference columns."""
    for name in primary_key:
        values = keys.column(name)
        if pa.types.is_date64(values.type) and any(
            count is not None and count % _MILLISECONDS_PER_DAY
            for count in values.cast(pa.int64()).to_pylist()
        ):
            raise RowIdentifierError(
                f"SpiralDB entry reference key column {name!r} has a date64 value "
                "with a sub-day component; date64 keys must be at midnight"
            )
    return pa.array(row_identifiers(keys, primary_key), pa.large_string())


def reference_column(
    tokens: pa.Array[Any],
    *,
    table_id: str,
    version: int,
    column: str,
    service: str,
) -> pa.ExtensionArray[Any]:
    """Return one reference per key token to its entry of ``column``.

    Args:
        tokens: The batch's encoded primary-key values from ``reference_keys``.
        table_id: SpiralDB's id of the table.
        version: The table version the rows were read at.
        column: The encoded column.
        service: The address of the SpiralDB service the rows were read from.

    Returns:
        The references, of the type ``reference_field`` gives, none null.

    """
    storage = pa.StructArray.from_arrays(
        [
            pa.array([table_id] * len(tokens), pa.large_string()),
            pa.array([version] * len(tokens), pa.int64()),
            tokens,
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
        SpiralDBEntryMissingError: If the table or the entry's version does
            not exist. (For a key the version does not hold, the scan yields no row.)
    """
    try:
        table = _table_of(entry, client)  # pyright: ignore[reportAny]
    except TableVersionNotFoundError as exc:
        raise _missing(entry, str(exc)) from exc
    key_columns = [str(c) for c in table.key_columns]  # pyright: ignore[reportAny]
    schema: pa.Schema = table.schema()  # pyright: ignore[reportAny]
    return scan_one_key(table, entry.column, _key_arrays(entry, key_columns, schema))  # pyright: ignore[reportAny]


ENTRY_CACHE_BYTES = 512 * 1024 * 1024
"""How many bytes of fetched entry values the process keeps for ``read`` (512 MiB)."""

ENTRY_VALUE_OVERHEAD = 1024
"""What each held value is charged beyond its bytes and its key's text (its objects in
the cache), so that many small values do not exceed the budget unseen."""

ENTRY_CACHE_HASHES = 1_000_000
"""How many entries' content hashes (or that they are missing) the process keeps.

An entry evicted is fetched again at its exact version when it is next hashed outside a
batch (``prefetched_entries`` keeps a batch's own outcomes).
"""

ENTRY_CACHE_HASH_BYTES = 256 * 1024 * 1024
"""How many bytes the kept hashes may be charged (256 MiB): each its key's text, the
reason it is missing, and ``ENTRY_HASH_OVERHEAD``."""

ENTRY_HASH_OVERHEAD = 256
"""What each kept hash is charged beyond its key's text and reason (its digest and the
cache's objects)."""

_NO_ROW = "the table at version {version} holds no row with this key"

_NO_COLUMN = (
    "SpiralDBEntry names column {column!r}, which the table at version {version} "
    "does not have"
)


class _EntryKey(NamedTuple):
    """What names one entry in the cache: the sign-in it was read with, and every field
    of its reference."""

    sign_in: object
    service: str
    table_id: str
    version: int
    key: str
    column: str


def _entry_key(entry: SpiralDBEntry, sign_in: object) -> _EntryKey:
    return _EntryKey(
        sign_in, entry.service, entry.table_id, entry.version, entry.key, entry.column
    )


def _key_bytes(key: _EntryKey) -> int:
    """The bytes of a cache key's variable-size text: the reference's text fields and
    the sign-in's description."""
    return sum(
        len(text.encode("utf-8", errors="replace"))
        for text in (key.service, key.table_id, key.key, key.column, repr(key.sign_in))
    )


class _Fetched(NamedTuple):
    """What a fetch found for one entry: its value and content hash, or why there is
    none."""

    value: pa.Table | None
    missing: str | None
    content_hash: ContentHash | None = None

    @property
    def known(self) -> ContentHash | str:
        """The content hash, or the reason the entry is missing."""
        return (
            cast(ContentHash, self.content_hash)
            if self.value is not None
            else cast(str, self.missing)
        )


def _publisher(sign_in: object) -> Callable[[SpiralDBEntry, _Fetched], object]:
    """Return how a fetch made under ``sign_in`` is kept: only while that sign-in is
    still the current one, so a value read after the sign-in changed is never kept
    under the earlier one (the client was taken under whichever was current)."""

    def publish(entry: SpiralDBEntry, found: _Fetched) -> object:
        if sign_in_scope() != sign_in:
            return None
        try:
            return _CACHE.keep(_entry_key(entry, sign_in), found)
        except Exception:  # noqa: BLE001  # publishing a valid fetch is best-effort
            logger.warning("Could not cache a fetched SpiralDB entry", exc_info=True)
            return found.known

    return publish


def _freeze(value: pa.Table) -> bytes:
    """Return ``value`` as Arrow IPC stream bytes: schema (with every field's metadata)
    and buffers, in one immutable ``bytes``."""
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, value.schema) as writer:
        writer.write_table(value)
    return sink.getvalue().to_pybytes()


def _thaw(frozen: bytes) -> pa.Table:
    """Return the table ``_freeze`` gave ``frozen`` for. Its buffers are read-only
    views of ``frozen`` (or new copies): writing to them cannot change what is held."""
    return pa.ipc.open_stream(pa.py_buffer(frozen)).read_all()


def _charge(frozen: bytes, key: _EntryKey) -> int:
    """The bytes a held value is charged: its IPC bytes (schema and field metadata
    included), its key's text and ``ENTRY_VALUE_OVERHEAD``."""
    return len(frozen) + _key_bytes(key) + ENTRY_VALUE_OVERHEAD


def _hash_charge(key: _EntryKey, known: ContentHash | str) -> int:
    """The bytes a kept hash is charged: its key's text, the reason it is missing (if
    so) and ``ENTRY_HASH_OVERHEAD``."""
    reason = (
        len(known.encode("utf-8", errors="replace")) if isinstance(known, str) else 0
    )
    return _key_bytes(key) + reason + ENTRY_HASH_OVERHEAD


class _EntryCache:
    """The process-wide cache of fetched entries (``_CACHE``).

    Entries are kept per sign-in (``sign_in_scope``): what one sign-in read is never
    given to another. ``hashes`` holds each fetched entry's content hash, or the reason
    it is missing, least recently used first, at most ``ENTRY_CACHE_HASHES`` and within
    ``ENTRY_CACHE_HASH_BYTES``; ``values`` the fetched values as immutable IPC bytes
    (``_freeze``), least recently used first, within ``ENTRY_CACHE_BYTES``. A table
    version never changes, so neither goes stale.
    """

    def __init__(self) -> None:
        self.lock = Lock()
        self.hashes: OrderedDict[_EntryKey, tuple[ContentHash | str, int]] = (
            OrderedDict()
        )
        self.hash_bytes = 0
        self.values: OrderedDict[_EntryKey, tuple[bytes, int]] = OrderedDict()
        self.value_bytes = 0

    def keep(self, key: _EntryKey, fetched: _Fetched) -> ContentHash | str:
        """Record what was fetched for ``key``; return its content hash, or the reason
        it is missing."""
        value = fetched.value
        known = fetched.known
        charge = _hash_charge(key, known)
        frozen = None
        if value is not None:
            # Frozen outside the lock; the value itself is never held.
            frozen = _freeze(value)
        with self.lock:
            previous = self.hashes.pop(key, None)
            if previous is not None:
                self.hash_bytes -= previous[1]
            if charge <= ENTRY_CACHE_HASH_BYTES:
                self.hashes[key] = (known, charge)
                self.hash_bytes += charge
            while self.hashes and (
                len(self.hashes) > ENTRY_CACHE_HASHES
                or self.hash_bytes > ENTRY_CACHE_HASH_BYTES
            ):
                _, (_, dropped) = self.hashes.popitem(last=False)
                self.hash_bytes -= dropped
            if frozen is None or key in self.values:
                return known
            size = _charge(frozen, key)
            if size > ENTRY_CACHE_BYTES:
                return known
            self.values[key] = (frozen, size)
            self.value_bytes += size
            while self.value_bytes > ENTRY_CACHE_BYTES:
                _, (_, dropped) = self.values.popitem(last=False)
                self.value_bytes -= dropped
        return known

    def known(self, key: _EntryKey) -> ContentHash | str | None:
        """Return the held content hash of ``key``, the reason it is missing, or
        ``None`` when nothing is held."""
        with self.lock:
            found = self.hashes.get(key)
            if found is None:
                return None
            self.hashes.move_to_end(key)
            return found[0]

    def value(self, key: _EntryKey) -> pa.Table | None:
        """Return a new table of the held value of ``key``, if any, as the most
        recently used; the caller cannot change what is held (``_thaw``)."""
        with self.lock:
            held = self.values.get(key)
            if held is None:
                return None
            self.values.move_to_end(key)
        return _thaw(held[0])

    def clear(self) -> None:
        """Forget everything."""
        with self.lock:
            self.hashes.clear()
            self.hash_bytes = 0
            self.values.clear()
            self.value_bytes = 0


_CACHE = _EntryCache()


def _forget_in_child() -> None:
    """In a forked child: start with an empty entry cache, under a new lock (a thread
    of the parent may have held the old one)."""
    _CACHE.lock = Lock()
    _CACHE.clear()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_forget_in_child)


def clear_entry_cache() -> None:
    """Forget every fetched entry of this process: its hash and its value."""
    _CACHE.clear()


def _one_row(rows: pa.Table, column: str, index: int) -> pa.Table:
    """Return row ``index`` of ``column`` as a one-row table with its own buffers.

    ``take`` copies the value, so a fetched entry never holds the whole scan's buffers;
    the field (name, type, metadata) is the scan's.
    """
    return pa.Table.from_arrays(
        [rows.column(column).take([index])],
        schema=pa.schema([rows.schema.field(column)]),
    )


def _fetch(
    entries: Sequence[SpiralDBEntry],
    client: Any,  # pyright: ignore[reportExplicitAny]  # an SDK client, untyped
    found: Callable[[SpiralDBEntry, _Fetched], object],
    *,
    digest: bool = True,
    failed: Callable[[SpiralDBEntry, Exception], object] | None = None,
) -> None:
    """Fetch ``entries`` with one scan per (service, table, version).

    Each scan reads the key columns and every column asked for in that table version,
    over one key range per distinct key; the rows are matched to the entries by their
    key text. A table that is gone, or that holds no snapshot of exactly the version,
    makes each entry of its group missing; the other groups are still fetched.

    Args:
        entries: The references, all fetched (the cache is not consulted).
        client: A ``spiral.Client`` for every group; ``None`` uses one per service
            (``client_for_service``).
        found: Called with each entry and what was found, as soon as its group is
            fetched, so a later group's error does not lose an earlier group's.
        digest: Whether to compute each value's content hash.
        failed: Called with each entry and the error that fetching it raised (its
            key does not fit its table or its column is not one of the table's,
            or its group's client, table or scan failed); the other entries are
            still fetched. ``None`` raises the first.

    Raises:
        Exception: Without ``failed``, what fetching raised: ``ValueError`` if a key
            does not fit its table or a column is not one of its columns,
            ``SpiralDBUntrustedServiceError`` or
            ``SpiralDBSignInError`` from the client, or the scan's own error.
    """
    groups: dict[tuple[str, str, int], list[SpiralDBEntry]] = {}
    for entry in entries:
        groups.setdefault((entry.service, entry.table_id, entry.version), []).append(
            entry
        )
    for group in groups.values():
        try:
            _fetch_group(group, client, found, digest=digest, failed=failed)
        except Exception as exc:
            if failed is None:
                raise
            for entry in group:
                _ = failed(entry, exc)


def _fetch_group(
    group: Sequence[SpiralDBEntry],
    client: Any,  # pyright: ignore[reportExplicitAny]  # an SDK client, untyped
    found: Callable[[SpiralDBEntry, _Fetched], object],
    *,
    digest: bool,
    failed: Callable[[SpiralDBEntry, Exception], object] | None,
) -> None:
    """Fetch the entries of one (service, table, version) with one scan (``_fetch``)."""
    try:
        table = _table_of(group[0], client)  # pyright: ignore[reportAny]
    except TableVersionNotFoundError as exc:
        for entry in group:
            _ = found(entry, _Fetched(None, str(exc)))
        return
    key_columns = [str(c) for c in table.key_columns]  # pyright: ignore[reportAny]
    schema: pa.Schema = table.schema()  # pyright: ignore[reportAny]
    keys: dict[str, list[pa.Array[Any]]] = {}
    wanted: list[SpiralDBEntry] = []
    for entry in group:
        if entry.column not in schema.names:
            # Checked before the shared scan, so it fails this reference only.
            exc = ValueError(
                _NO_COLUMN.format(column=entry.column, version=entry.version)
            )
            if failed is None:
                raise exc
            _ = failed(entry, exc)
            continue
        if entry.key not in keys:
            try:
                keys[entry.key] = _key_arrays(entry, key_columns, schema)
            except ValueError as exc:
                if failed is None:
                    raise
                _ = failed(entry, exc)
                continue
        wanted.append(entry)
    if not wanted:
        return
    columns = sorted({entry.column for entry in wanted})
    projection = list(dict.fromkeys([*key_columns, *columns]))
    rows = scan_keys(table, projection, list(keys.values()))
    read_keys = rows.select(key_columns)
    key_arrays = read_keys.columns
    row_of = {}
    for index, text in enumerate(row_identifiers(read_keys, key_columns)):
        decoded = keys.get(text)
        if decoded is not None and all(
            column.slice(index, 1).combine_chunks().equals(value)
            for column, value in zip(key_arrays, decoded, strict=True)
        ):
            row_of[text] = index
    for entry in wanted:
        index = row_of.get(entry.key)
        if index is None:
            _ = found(entry, _Fetched(None, _NO_ROW.format(version=entry.version)))
            continue
        try:
            value = _one_row(rows, entry.column, index)
            fetched = _Fetched(
                value, None, entry_content_hash(value) if digest else None
            )
        except Exception as exc:
            # This entry's own value: the other entries of the scan are unaffected.
            if failed is None:
                raise
            _ = failed(entry, exc)
            continue
        _ = found(entry, fetched)


def prefetch_entries(entries: Iterable[SpiralDBEntry]) -> None:
    """Fetch, together, the entries this process has not fetched yet, into the process
    cache.

    One scan per (service, table, version), never one per entry. An entry whose key
    does not fit its table, or whose fetch fails, is left for its own hash to raise.
    Nothing is fetched when the current sign-in cannot be told apart
    (``sign_in_scope``): nothing could be kept for it.

    Args:
        entries: The references; repeats are fetched once.

    Raises:
        SpiralDBUntrustedServiceError: If a reference names a service this process
            did not reach, as ``read`` raises it: before any client is made.
    """
    entries = list(entries)
    for service in dict.fromkeys(entry.service for entry in entries):
        require_trusted_service(service)
    sign_in = sign_in_scope()
    if sign_in is None:
        return
    todo = [
        entry
        for entry in dict.fromkeys(entries)
        if _CACHE.known(_entry_key(entry, sign_in)) is None
    ]
    if todo:
        _fetch(todo, None, _publisher(sign_in), failed=lambda entry, exc: None)


_Outcome = ContentHash | str | Exception
"""What a batch knows of one entry: its content hash, the reason it is missing, or the
error fetching it raised."""


class RetainedOutputHashes:
    """Keep output entry hash outcomes available to a node's failure recovery."""

    def __init__(self) -> None:
        self.pid = os.getpid()
        self.outcomes: dict[_EntryKey, _Outcome] = {}

    def remember(self, key: _EntryKey, outcome: _Outcome) -> None:
        """Keep a successful outcome across later transient read errors."""
        previous = self.outcomes.get(key)
        if previous is None or isinstance(previous, Exception):
            self.outcomes[key] = outcome

    def clear(self) -> None:
        """Release the settled batch's outcomes to the bounded process cache."""
        self.outcomes.clear()

    @contextmanager
    def active(self, *, recovering: bool = False) -> Iterator[None]:
        """Capture and reuse digests, limiting recovery reads to grouped prefetches."""
        opened = [True]
        token = _OUTPUT_HASHES.set(_OutputHashContext(self, recovering, opened))
        try:
            yield
        finally:
            opened[0] = False
            _OUTPUT_HASHES.reset(token)


class _OutputHashContext(NamedTuple):
    """The node's retained output hashes and the current operation's read policy."""

    retained: RetainedOutputHashes
    recovering: bool
    opened: list[bool]

    def known(self, key: _EntryKey, batch_outcome: _Outcome | None) -> _Outcome | None:
        """Use retained digests in either mode and retain failed reads for recovery."""
        if batch_outcome is not None and not isinstance(batch_outcome, Exception):
            return batch_outcome
        saved = self.retained.outcomes.get(key)
        if saved is not None and (self.recovering or isinstance(saved, ContentHash)):
            return saved
        return batch_outcome


_OUTPUT_HASHES: ContextVar[_OutputHashContext | None] = ContextVar(
    "orcapod_retained_output_hashes", default=None
)


@contextmanager
def without_retained_output_hashes() -> Iterator[None]:
    """Let an observer hash entries independently of pending record recovery."""
    token = _OUTPUT_HASHES.set(None)
    try:
        yield
    finally:
        _OUTPUT_HASHES.reset(token)


def _output_hash_context() -> _OutputHashContext | None:
    """Return a live retention scope belonging to this process."""
    active = _OUTPUT_HASHES.get()
    if active is not None and active.opened[0] and active.retained.pid == os.getpid():
        return active
    return None


class _Batch(NamedTuple):
    """The outcomes fetched for a batch, and what they hold for: the sign-in they were
    fetched under, the process that fetched them, and whether the block is still open
    (one flag shared by every copy of the context, so a task that outlives the block
    sees it closed)."""

    sign_in: object
    outcomes: dict[SpiralDBEntry, _Outcome]
    pid: int
    open: list[bool]


def _batch_outcomes(sign_in: object) -> dict[SpiralDBEntry, _Outcome]:
    """The outcomes of the batch being hashed, if they hold for ``sign_in`` in this
    process now (``_Batch``); none otherwise."""
    batch = _BATCH.get()
    if (
        batch is None
        or not batch.open[0]
        or batch.pid != os.getpid()
        or batch.sign_in != sign_in
    ):
        return {}
    return batch.outcomes


_BATCH: ContextVar[_Batch | None] = ContextVar(
    "orcapod_spiraldb_entry_batch", default=None
)
"""The outcomes fetched for the batch being hashed (``prefetched_entries``)."""


def _detached(exc: Exception) -> Exception:
    """Return ``exc`` without the tracebacks of it and of the errors it chains, so a
    held error keeps no fetch's frames (and with them its scan) alive."""
    seen: set[int] = set()
    todo: list[BaseException | None] = [exc]
    while todo:
        current = todo.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        current.__traceback__ = None
        todo += [current.__cause__, current.__context__]
    return exc


def _fresh(exc: Exception) -> Exception:
    """A new raise of a held error: a copy with its chain, so raising it at every row
    that hashes it never grows or changes the held one; the held one itself when it
    cannot be copied."""
    try:
        fresh = copy.copy(exc)
    except Exception:  # an error class that cannot be rebuilt from its state
        return exc.with_traceback(None)
    if type(fresh) is not type(exc) or fresh.args != exc.args:
        return exc.with_traceback(None)
    fresh.__cause__ = exc.__cause__
    fresh.__suppress_context__ = exc.__suppress_context__
    return fresh.with_traceback(None)


@contextmanager
def prefetched_entries(entries: Iterable[SpiralDBEntry]) -> Iterator[None]:
    """Fetch ``entries`` together, and hash them from what was fetched while inside.

    One scan per (service, table, version) for every entry the process cache does not
    hold. Inside the block, hashing one of ``entries`` takes its outcome from this
    batch: its content hash, the reason it is missing (``SpiralDBEntryMissingError``),
    or the error fetching it raised, raised where it is hashed, as hashing it alone
    would raise it. An entry fetched before its group failed keeps what was found.
    The batch keeps only outcomes, never values: it holds whatever the process cache
    evicts meanwhile, and works when the sign-in cannot be told apart. Its outcomes
    serve only the sign-in they were fetched under, in this process, while the block
    is open: after a change of sign-in inside the block, in a forked child, or in a
    task that hashes after the block closed, an entry is hashed as outside it, and a
    nested batch inherits nothing.
    Values are kept in the process cache (``read``) as ``prefetch_entries`` keeps them.

    Args:
        entries: The references; repeats are fetched once.
    """
    # The batch belongs to the process that starts preparing it: a fork while
    # ``entries`` is consumed leaves the child a batch that serves it nothing.
    pid = os.getpid()
    sign_in = sign_in_scope()
    retained = _output_hash_context()
    batch: dict[SpiralDBEntry, _Outcome] = dict(_batch_outcomes(sign_in))
    todo: list[SpiralDBEntry] = []
    requested = dict.fromkeys(entries)
    for entry in requested:
        key = _entry_key(entry, sign_in)
        known = batch.get(entry)
        if retained is not None:
            known = retained.known(key, known)
        if known is None and sign_in is not None:
            known = _CACHE.known(key)
        if known is None:
            todo.append(entry)
        else:
            batch[entry] = known
    try:
        if todo:
            publish = None if sign_in is None else _publisher(sign_in)

            def found(entry: SpiralDBEntry, fetched: _Fetched) -> None:
                batch[entry] = fetched.known
                if publish is not None:
                    _ = publish(entry, fetched)

            def failed(entry: SpiralDBEntry, exc: Exception) -> None:
                _ = batch.setdefault(entry, _detached(exc))

            try:
                _fetch(todo, None, found, failed=failed)
            except Exception as exc:
                if retained is None:
                    raise
                for entry in todo:
                    failed(entry, exc)
                if not retained.recovering:
                    raise
    finally:
        if retained is not None:
            for entry in requested:
                if entry in batch:
                    retained.retained.remember(_entry_key(entry, sign_in), batch[entry])
    is_open = [True]
    token = _BATCH.set(_Batch(sign_in, batch, pid, is_open))
    try:
        yield
    finally:
        is_open[0] = False
        _BATCH.reset(token)


def _missing(entry: SpiralDBEntry, reason: str) -> SpiralDBEntryMissingError:
    return SpiralDBEntryMissingError(entry, reason)


def _one(
    entry: SpiralDBEntry,
    client: Any,  # pyright: ignore[reportExplicitAny]  # an SDK client, untyped
    *,
    digest: bool,
    publish: Callable[[SpiralDBEntry, _Fetched], object] | None,
) -> _Fetched:
    """Fetch ``entry`` alone; raise what fetching it raised."""
    result: list[_Fetched] = []

    def found(fetched_entry: SpiralDBEntry, fetched: _Fetched) -> None:
        result.append(fetched)
        if publish is not None:
            _ = publish(fetched_entry, fetched)

    _fetch([entry], client, found, digest=digest)
    return result[0]


def cached_content_hash(entry: SpiralDBEntry) -> ContentHash:
    """Return the content hash of ``entry``, fetching it if this process has not.

    Inside ``prefetched_entries`` of ``entry``, the batch's outcome is used while the
    sign-in is the one it was fetched under.

    Raises:
        SpiralDBEntryMissingError: If its version holds no row with its key, or the
            table or that version does not exist.
        SpiralDBUntrustedServiceError: If its service is not one this process reached.
        ValueError: If its key does not fit the table's primary key, or the table
            has no column of its name.
    """
    sign_in = sign_in_scope()
    retained = _output_hash_context()
    key = _entry_key(entry, sign_in)
    known: _Outcome | None = _batch_outcomes(sign_in).get(entry)
    if retained is not None:
        known = retained.known(key, known)
    if known is None:
        known = None if sign_in is None else _CACHE.known(key)
        if known is None:
            if retained is not None and retained.recovering:
                raise RuntimeError(
                    "The SpiralDB entry hash is unavailable during recovery"
                )
            known = _one(
                entry,
                None,
                digest=True,
                publish=None if sign_in is None else _publisher(sign_in),
            ).known
    if retained is not None:
        retained.retained.remember(key, known)
    if isinstance(known, Exception):
        raise _fresh(known)
    if isinstance(known, str):
        raise _missing(entry, known)
    return known


def read_entry(entry: SpiralDBEntry, client: Any = None) -> pa.Table:  # pyright: ignore[reportExplicitAny]  # an SDK client, untyped
    """Read ``entry``: one row, one column, as SpiralDB stores it at its version.

    Without ``client``, the value comes from the process cache while it holds it for the
    current sign-in (the bytes that were hashed), else from SpiralDB at the entry's
    version, never another. The table returned is the caller's own: changing it changes
    nothing held. With ``client``, it is always read through that client; nothing is
    taken from the cache or kept in it, and no content hash is computed.

    Args:
        entry: The reference.
        client: A ``spiral.Client``; ``None`` uses a client of the entry's service.

    Raises:
        SpiralDBEntryMissingError: If its version holds no row with its key, or the
            table or that version does not exist.
        SpiralDBUntrustedServiceError: If ``client`` is ``None`` and the entry's service
            is not one this process reached.
        ValueError: If the key does not fit the table's primary key, or the table
            has no column of its name.
    """
    if client is not None:
        found = _one(entry, client, digest=False, publish=None)
    else:
        sign_in = sign_in_scope()
        key = None if sign_in is None else _entry_key(entry, sign_in)
        value = None if key is None else _CACHE.value(key)
        if value is not None:
            return value
        known = None if key is None else _CACHE.known(key)
        if isinstance(known, str):
            raise _missing(entry, known)
        found = _one(
            entry,
            None,
            digest=sign_in is not None,
            publish=None if sign_in is None else _publisher(sign_in),
        )
    if found.value is None:
        raise _missing(entry, cast(str, found.missing))
    # A fetched value: the cache holds its own frozen copy, never this table.
    return found.value
