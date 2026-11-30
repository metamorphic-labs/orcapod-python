"""SpiralDB entry references: which columns become references, and reading one (ITL-1789).

A SpiralDB table can store a column in a Vortex encoding (``vortex.turboquant``, a lossy
quantized vector, at the top level or as a field of a struct column). Orcapod neither
decodes nor copies such a value. ``SpiralDBTableSource`` presents the column as a
column of ``SpiralDBEntry`` references (``encoded_columns`` decides which columns,
``reference_column`` builds the references), and ``SpiralDBEntry.read`` reads the value
through spiral-sdk (``read_entry``).
"""

from __future__ import annotations

import datetime
import json
from collections.abc import Iterator, Sequence
from typing import Any, cast

import pyarrow as pa

from orcapod.core.sources.stream_builder import (
    require_live_logical_types,
    row_identifiers,
)
from orcapod.databases.spiraldb_connector import open_table_version, scan_one_key
from orcapod.logical_types.spiraldb_entry_type import (
    SPIRALDB_ENTRY_STORAGE,
    LogicalSpiralDBEntry,
    SpiralDBEntry,
)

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
) -> pa.ExtensionArray[Any]:
    """Return one reference per row of ``keys`` to its entry of ``column``.

    Args:
        keys: The rows read, with the primary-key columns.
        primary_key: The table's primary-key columns, in key order.
        table_id: SpiralDB's id of the table.
        version: The table version the rows were read at.
        column: The encoded column.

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


def _key_arrays(entry: SpiralDBEntry, table: Any) -> list[pa.Array[Any]]:  # pyright: ignore[reportExplicitAny]  # an SDK table, untyped
    """Return ``entry``'s key values as arrays of ``table``'s key column types.

    Raises:
        ValueError: If the key text does not name the table's primary-key columns in
            order, a value is not of its column's form, or the values do not give the
            key text again (the key would not be exact).
    """
    key_columns = [str(c) for c in table.key_columns]  # pyright: ignore[reportAny]
    values = json.loads(entry.key)  # pyright: ignore[reportAny]
    if not isinstance(values, dict) or list(values) != key_columns:  # pyright: ignore[reportUnknownArgumentType]
        raise ValueError(
            f"SpiralDB entry {entry!r}: the key does not name the table's primary-key "
            f"columns {key_columns} in order"
        )
    schema: pa.Schema = table.schema()  # pyright: ignore[reportAny]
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


def scan_entry(entry: SpiralDBEntry, client: Any = None) -> Any:  # pyright: ignore[reportExplicitAny, reportAny]  # SDK objects, untyped
    """Return spiral-sdk's scan of ``entry``: its one key and its one column.

    Args:
        entry: The reference.
        client: A ``spiral.Client``; ``None`` makes one with spiral-sdk's own sign-in.

    Raises:
        SpiralDBSignInError: If ``client`` is ``None`` and spiral-sdk would have to
            ask a person to sign in.
        ValueError: If the key does not fit the table's primary key.
    """
    table = open_table_version(client, entry.table_id, entry.version)  # pyright: ignore[reportAny]
    return scan_one_key(table, entry.column, _key_arrays(entry, table))  # pyright: ignore[reportAny]


def read_entry(entry: SpiralDBEntry, client: Any = None) -> pa.Table:  # pyright: ignore[reportExplicitAny]  # an SDK client, untyped
    """Read ``entry`` through spiral-sdk: one row, one column, as SpiralDB stores it.

    Args:
        entry: The reference.
        client: As for ``scan_entry``.

    Raises:
        LookupError: If the table at the entry's version has no row with its key.
        ValueError: If the key does not fit the table's primary key.
    """
    table: pa.Table = scan_entry(entry, client).to_table()  # pyright: ignore[reportAny]
    if table.num_rows != 1:
        raise LookupError(
            f"SpiralDB entry {entry!r}: the table at version {entry.version} holds "
            f"{table.num_rows} rows with this key, not one"
        )
    return table
