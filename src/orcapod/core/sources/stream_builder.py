"""Compositional builder for enriching raw Arrow tables into source streams.

Extracts the enrichment pipeline that was previously embedded in
``ArrowTableSource.__init__``: validating input columns and tags,
computing schema/table hashes, adding source-info provenance, adding system
tag columns, and wrapping the result in an ``ArrowTableStream``.
"""

from __future__ import annotations

import datetime
import json
from collections.abc import Callable, Collection, Iterator, Sequence
from dataclasses import dataclass, field as dataclass_field
from functools import cached_property
from typing import TYPE_CHECKING, Any, cast

import pyarrow as pa
import pyarrow.compute as pc

from orcapod.core.sources import dict_keys
from orcapod.core.sources.source_ids import (
    build_source_id,
    hash_source_name,
    parse_kind_part,
    require_source_name,
)
from orcapod.core.streams.arrow_table_stream import ArrowTableStream
from orcapod.errors import (
    InputValidationError,
    RepeatedDictKeyError,
    RowIdentifierError,
)
from orcapod.logical_types.canonical_form import (
    EXTENSION_METADATA_KEY,
    EXTENSION_NAME_KEY,
)
from orcapod.hashing.prefetch import fetching_columns, prefetched_columns
from orcapod.logical_types.identifier import LogicalTypeIdentifierError
from orcapod.system_constants import constants
from orcapod.types import ContentHash
from orcapod.utils import arrow_utils, schema_utils
from orcapod.utils.schema_utils import ReservedColumnNameError, compute_schema_hash

if TYPE_CHECKING:
    from polars._typing import (
        ArrowArrayExportable,
        ArrowStreamExportable,
        FrameInitTypes,
    )

    from orcapod.contexts import DataContext
    from orcapod.core.streams.arrow_table_stream import ArrowTableStream
    from orcapod.protocols.hashing_protocols import ArrowHasherProtocol
    from orcapod.protocols.semantic_types_protocols import TypeConverterProtocol


def _stored_logical_fields(field: pa.Field[Any]) -> Iterator[tuple[str, str]]:
    """Yield the field paths and identifiers of logical types in storage form."""
    arrow_type: pa.DataType = field.type
    if isinstance(arrow_type, pa.BaseExtensionType):
        # The live extension owns its storage layout.
        return
    metadata = field.metadata or {}
    name = metadata.get(EXTENSION_NAME_KEY)
    payload = metadata.get(EXTENSION_METADATA_KEY)
    if name is not None:
        decoded = name.decode("utf-8", errors="backslashreplace")
        yield repr(field.name), f"{decoded!r} ({payload or b''!r})"
    elif payload is not None:
        yield repr(field.name), f"<missing extension name> ({payload!r})"
    # PyArrow exposes the dictionary's value type separately from its fields.
    if isinstance(arrow_type, pa.DictionaryType):
        yield from _stored_logical_fields(pa.field(field.name, arrow_type.value_type))
    for index in range(arrow_type.num_fields):
        for path, identifier in _stored_logical_fields(arrow_type.field(index)):
            yield f"{field.name!r}.{path}", identifier


def require_live_logical_types(schema: pa.Schema) -> None:
    """Refuse stored logical fields in external Arrow inputs, at any depth."""
    columns = sorted(
        f"{path} ({identifier})"
        for field in schema
        for path, identifier in _stored_logical_fields(field)
    )
    if columns:
        raise InputValidationError(
            f"Source column(s) {', '.join(columns)} carry logical types in stored form. "
            "Pass each column as its logical Arrow extension type, or drop the "
            "annotation if the column is meant as plain data."
        )


def read_arrow_frame_input(data: FrameInitTypes) -> tuple[pa.Table, pa.Schema] | None:
    """Read Arrow frame inputs and validate annotations before Polars can drop them."""
    import pandas as pd
    import polars as pl

    if isinstance(data, pd.DataFrame):
        require_source_column_names([str(name) for name in data.columns])
        # Arrow-backed dtypes retain nested field metadata. Check them before
        # Polars reads the frame, while keeping its normal conversion for pandas.
        require_live_logical_types(
            pa.schema(
                pa.field(str(name), dtype.pyarrow_dtype)
                for name, dtype in data.dtypes.items()
                if isinstance(dtype, pd.ArrowDtype)
            )
        )
        return None
    if isinstance(data, (pl.DataFrame, pl.Series)):
        return None
    # C import can rehydrate stored fields or turn live extensions into storage.
    # The original PyArrow fields are authoritative for native inputs.
    input_schema = None
    if isinstance(data, (pa.Table, pa.RecordBatch, pa.RecordBatchReader)):
        input_schema = data.schema
    elif isinstance(data, (pa.Array, pa.ChunkedArray)) and pa.types.is_struct(
        data.type
    ):
        # Passing the StructType directly to pa.schema would also use C import.
        input_schema = pa.schema(list(data.type))
    if input_schema is not None:
        require_source_column_names(input_schema.names)
        require_live_logical_types(input_schema)
    # Like Polars, prefer the array export when both are available.
    if hasattr(data, "__arrow_c_array__"):
        batch = pa.record_batch(cast("ArrowArrayExportable", data))
        table = pa.Table.from_batches([batch])
    elif hasattr(data, "__arrow_c_stream__"):
        table = pa.table(cast("ArrowStreamExportable", data))
    else:
        return None
    require_source_column_names(table.column_names)
    if input_schema is None:
        # C exporters describe live and stored extensions the same way. Validate
        # the imported field types and any annotations that remain on storage.
        input_schema = table.schema
        require_live_logical_types(input_schema)
    return table, input_schema


def require_supported_nullable_types(schema: pa.Schema) -> None:
    """Refuse source columns containing the Arrow Null type, even with zero rows."""
    columns = sorted(
        (field.name, str(field.type))
        for field in schema
        if arrow_utils.contains_null_type(field.type)
    )
    if columns:
        names = ", ".join(f"{name!r} ({arrow_type})" for name, arrow_type in columns)
        raise InputValidationError(
            f"Source column(s) {names} contain Arrow type null. "
            "Please declare a supported nullable type."
        )


def require_source_column_names(names: Collection[str]) -> None:
    """Refuse raw source columns in Orcapod's reserved namespace."""
    try:
        schema_utils.require_names_not_system(names)
    except ReservedColumnNameError as exc:
        raise ReservedColumnNameError(
            f"{exc} To build the source, rename the reserved columns or drop them first."
        ) from exc


def require_system_tag_without_field_metadata(
    field: pa.Field[Any], *, stored_cache: bool = False
) -> None:
    """Refuse field metadata on a system tag before it can reach source rows."""
    # Stopgap (ITL-1561): re-evaluate what metadata a system-tag field may carry.
    # Extension metadata reaches the row hash now that rows use stream fields.
    if not field.metadata:
        return
    if stored_cache:
        raise InputValidationError(
            f"System-tag column {field.name!r}: the source cache was written with "
            "Arrow field metadata on a system tag. Rebuild the cache."
        )
    raise InputValidationError(
        f"System-tag column {field.name!r} has Arrow field metadata. "
        "Remove the field metadata before building the source."
    )


def validate_source_table(table: pa.Table, *, stored_cache: bool = False) -> pa.Table:
    """Validate an enriched table presented by a source without the source builder.

    Args:
        table: Source fields and values, with system tags already named as such.
        stored_cache: Report the rebuild remedy for a persisted source cache.

    Returns:
        The same table, with fields and values unchanged.
    """
    require_supported_nullable_types(table.schema)
    for index, field in enumerate(table.schema):
        if not field.name.startswith(constants.SYSTEM_TAG_PREFIX):
            continue
        require_system_tag_without_field_metadata(field, stored_cache=stored_cache)
        if (
            field.nullable
            or table.column(index).null_count
            or not (
                pa.types.is_string(field.type)
                or pa.types.is_large_string(field.type)
                or pa.types.is_string_view(field.type)
            )
        ):
            raise InputValidationError(
                f"System-tag column {field.name!r} must be a non-nullable string "
                "column with no null values."
            )
    return table


def normalize_record_id_columns(
    record_id_columns: str | Collection[str] | None,
) -> tuple[str, ...] | None:
    """Normalize a source's ``record_id_columns`` argument (ITL-1154).

    Args:
        record_id_columns: ``None`` for the source's default (the primary key of a
            database table, the position otherwise), a column name or several key
            columns in key order, or ``()`` for the position.

    Returns:
        ``None``, or the key columns as a tuple (empty for the position).

    Raises:
        TypeError: If several key columns are given in a collection without an
            order (a set or a mapping): the key order is part of every row
            identifier, so it must be stated.
    """
    if record_id_columns is None:
        return None
    if isinstance(record_id_columns, str):
        return (record_id_columns,)
    if not isinstance(record_id_columns, Sequence):
        raise TypeError(
            "record_id_columns must list the key columns in key order (a list or "
            f"a tuple), not a {type(record_id_columns).__name__}: the order is part "
            "of every row identifier."
        )
    return tuple(record_id_columns)


def positional_row_identifier(row_index: int) -> str:
    """Return the row identifier of a row named by its position: ``row_<n>``.

    The identifier names a row position, not a row: rows supplied in another order
    under the same source id get other identifiers. Name key columns
    (``record_id_columns``) when row order is not fixed.

    Args:
        row_index: The row's position, from 0.

    Returns:
        ``"row_<n>"``.
    """
    return f"row_{row_index}"


_FRACTION_DIGITS = {"s": 0, "ms": 3, "us": 6, "ns": 9}
"""Fractional-second digits of a timestamp key value, fixed by the column's unit."""


def _timestamp_text(value: int, unit: str, *, utc: bool) -> str:
    """Return a timestamp key value as ISO-8601 text, from its stored integer.

    Formatted from the integer, never from a float or a library object, so it is
    exact at every unit. A time-zone-aware timestamp is written in UTC with ``Z``; a
    naive one without an offset, so the two never share a form.

    Args:
        value: The stored integer: units since the epoch (UTC for a zoned column).
        unit: The column's unit, ``s``, ``ms``, ``us`` or ``ns``.
        utc: Whether the column has a time zone.

    Returns:
        ``YYYY-MM-DDTHH:MM:SS[.fraction][Z]``, the year always four digits.

    Raises:
        OverflowError: If the moment lies outside years 1 to 9999.
    """
    digits = _FRACTION_DIGITS[unit]
    seconds, fraction = divmod(value, 10**digits)
    moment = datetime.datetime(1970, 1, 1) + datetime.timedelta(seconds=seconds)
    # ``isoformat`` always writes four year digits; ``strftime("%Y")`` does not on
    # every platform.
    text = moment.isoformat(timespec="seconds")
    if digits:
        text += "." + str(fraction).zfill(digits)
    return text + ("Z" if utc else "")


def _key_values(column: "pa.ChunkedArray[Any]") -> list[object]:
    """Return a key column's values as JSON values (ITL-1154).

    Strings, integers and booleans as they are. A timestamp is ISO-8601 text
    (``_timestamp_text``) and a date ``YYYY-MM-DD``, both formatted from the stored
    integers. A null stays ``None`` (``row_identifiers`` refuses it).

    Args:
        column: A key column of an allowed type (``key_column_type_allowed``).

    Returns:
        One value per row.

    Raises:
        OverflowError: If a timestamp or date lies outside years 1 to 9999, which
            Arrow can store and ISO-8601 text here cannot write.
    """
    arrow_type = column.type
    if pa.types.is_timestamp(arrow_type):
        unit, utc = arrow_type.unit, arrow_type.tz is not None
        ints = column.cast(pa.int64()).to_pylist()
        return [None if v is None else _timestamp_text(v, unit, utc=utc) for v in ints]
    if pa.types.is_date32(arrow_type):
        days = column.cast(pa.int32()).to_pylist()
        epoch = datetime.date(1970, 1, 1)
        return [
            None if d is None else (epoch + datetime.timedelta(days=d)).isoformat()
            for d in days
        ]
    if pa.types.is_date64(arrow_type):
        millis = column.cast(pa.int64()).to_pylist()
        epoch = datetime.date(1970, 1, 1)
        return [
            None
            if m is None
            else (epoch + datetime.timedelta(milliseconds=m)).isoformat()
            for m in millis
        ]
    return cast("list[object]", column.to_pylist())


def key_row_identifier(key: Sequence[tuple[str, object]]) -> str:
    """Return the row identifier of a row named by its key columns.

    The canonical JSON object of the key columns in the declared key order, with no
    spaces: ``{"unit":"u1","time":1700000000}``. It handles composite keys and keeps
    value types apart (``17`` and ``"17"`` differ). This function defines the canonical
    key text (ITL-1154). ``row_identifiers`` writes the same text for whole columns
    (ITL-1790). The ``TestByteIdentity`` property tests in
    ``test_record_ids_in_arrow.py`` check byte-for-byte agreement over generated keys
    in CI.

    Args:
        key: ``(column, value)`` pairs in the declared key order; each value a
            ``str``, ``int`` or ``bool`` (``key_columns_problem`` checks the types).

    Returns:
        The JSON text.
    """
    return json.dumps(dict(key), separators=(",", ":"), ensure_ascii=False)


def key_column_type_allowed(arrow_type: pa.DataType) -> bool:
    """Whether a column of ``arrow_type`` may be a key column (ITL-1154).

    Allowed: strings, integers, booleans, timestamps and dates (written as ISO-8601
    text, ``_key_values``). Everything else (floats, bytes, times of day, durations,
    UUIDs, containers, logical types) is refused; more types can be added later
    without moving an existing identifier.

    Args:
        arrow_type: The column's Arrow type.

    Returns:
        True for a string, integer or boolean type.
    """
    return (
        pa.types.is_string(arrow_type)
        or pa.types.is_large_string(arrow_type)
        or pa.types.is_integer(arrow_type)
        or pa.types.is_boolean(arrow_type)
        or pa.types.is_timestamp(arrow_type)
        or pa.types.is_date32(arrow_type)
        or pa.types.is_date64(arrow_type)
    )


RECORD_ID_POLICY_ROW_VALUES = "row_values"
"""The identity marker of record ids built from each row's values (ITL-2213).

A source whose record ids are ``value_row_identifiers`` carries
``("record_id_policy", RECORD_ID_POLICY_ROW_VALUES)`` in its content hash, so a cache
kept under that hash never holds rows of another record-id policy. It is a policy name,
not a hash label.
"""


def value_row_identifiers(table: pa.Table, hasher: ArrowHasherProtocol) -> list[str]:
    """Return each row's identifier derived from its values.

    The identifier of a row is the labelled text form (``<label>:<hex>``,
    ``ContentHash.to_string``) of the Arrow hasher's hash of that row alone, as a
    one-row table (column names, Arrow types and values; the hash does not depend on
    column order). Like every record id it is an opaque identifier, never treated as a
    hash. Two rows hold one identifier exactly when the hasher gives their values and
    types one hash (``-0.0`` as ``0.0``, every NaN as one NaN).
    ``Constant`` names its one row this way (ITL-2213).

    Args:
        table: The source's rows, before any provenance column is added.
        hasher: The data context's Arrow hasher.

    Returns:
        One identifier per row, in row order.
    """
    return [
        hasher.hash_table(table.slice(index, 1)).to_string()
        for index in range(table.num_rows)
    ]


def row_identifiers(
    table: pa.Table, record_id_columns: Sequence[str], *, require_unique: bool = True
) -> list[str]:
    """Return each row's identifier: its key, or its position when no key is named.

    A key identifier is written over whole columns with Arrow compute (ITL-1790),
    byte for byte the text ``key_row_identifier`` writes for the row: each key
    column's values as JSON text, joined after their names in key order. A row
    holding a string that JSON escapes is written again with ``key_row_identifier``
    itself, and a null or repeated key is found and worded row by row
    (``_row_identifiers_per_row``), so the errors are those of the per-row form.

    Args:
        table: The source's rows.
        record_id_columns: The key columns, in key order; empty for position.
        require_unique: Refuse repeated keys. A SpiralDB insert compares the contents
            of repeated keys before deciding whether to refuse them.

    Returns:
        One identifier per row, in row order.

    Raises:
        RowIdentifierError: If a key column is missing or of a type that is not allowed, a
            key value is null, a timestamp or date key lies outside years 1 to 9999,
            or two rows have the same key. The message names the column or the key.
    """
    if not record_id_columns:
        return [positional_row_identifier(i) for i in range(table.num_rows)]
    missing = [c for c in record_id_columns if c not in table.column_names]
    if missing:
        raise RowIdentifierError(
            f"record_id_columns {missing} not found in table columns: "
            f"{table.column_names}"
        )
    for column in record_id_columns:
        arrow_type = table.schema.field(column).type
        if not key_column_type_allowed(arrow_type):
            raise RowIdentifierError(
                f"key column {column!r} has type {arrow_type}, which cannot identify "
                "a row: a key column must hold strings, integers, booleans, "
                "timestamps or dates. Name a string or integer key column in "
                "record_id_columns, or pass record_id_columns=() to identify rows by "
                "position."
            )
    if table.num_rows == 0:
        return []
    if any(table.column(c).null_count for c in record_id_columns):
        # A null key: the per-row form finds the first one in row order and words
        # the error.
        return _row_identifiers_per_row(table, record_id_columns)
    keys = _wide_key_columns(table, record_id_columns)
    texts: dict[str, pa.Array[Any]] = {}
    needs_escape: pa.Array[Any] | None = None
    for column in keys.column_names:
        try:
            text, escape = _key_value_texts(keys.column(column))
        except OverflowError as exc:
            raise _key_out_of_range_error(table, column) from exc
        texts[column] = text
        if escape is not None:
            needs_escape = (
                escape if needs_escape is None else pc.or_(needs_escape, escape)
            )
    identifiers = _joined_key_texts(texts)
    if needs_escape is not None and pc.any(needs_escape).as_py():
        identifiers = _with_escaped_rows(
            identifiers, needs_escape, keys, record_id_columns
        )
    if require_unique and pc.count_distinct(identifiers).as_py() != table.num_rows:
        # A repeated key: the per-row form finds the first one in row order and
        # words the error.
        return _row_identifiers_per_row(table, record_id_columns)
    # Through NumPy: the same ``str`` values, without a pyarrow scalar per row.
    return cast("list[str]", identifiers.to_numpy(zero_copy_only=False).tolist())


_JSON_ESCAPED = r'[\x00-\x1f"\\]'
"""RE2 class of the characters ``json.dumps`` escapes in a string.

With ``ensure_ascii=False`` it escapes exactly the quote, the backslash and the
control characters U+0000 to U+001F (``json.encoder.ESCAPE``); every other character,
U+007F and U+2028 included, is written as it is.
"""

_SECONDS_YEAR_1 = -62_135_596_800
"""Seconds from the epoch to 0001-01-01T00:00:00, the first writable moment."""

_SECONDS_YEAR_10000 = 253_402_300_800
"""Seconds from the epoch to 10000-01-01T00:00:00, the first moment past year 9999."""

_DAYS_YEAR_1 = -719_162
"""Days from the epoch to 0001-01-01, the first writable date."""

_DAYS_YEAR_10000 = 2_932_897
"""Days from the epoch to 10000-01-01, the first date past year 9999."""

_MILLIS_PER_DAY = 86_400_000


def require_midnight_date64_keys(table: pa.Table, key: Sequence[str]) -> None:
    """Refuse a date64 key whose physical value differs from its calendar day."""
    for name in key:
        values = table.column(name)
        if pa.types.is_date64(values.type) and any(
            count is not None and count % _MILLIS_PER_DAY
            for count in values.cast(pa.int64()).to_pylist()
        ):
            raise RowIdentifierError(
                f"key column {name!r} has a date64 value with a sub-day component. "
                "Date64 keys must be at midnight."
            )


def _require_iso_years(values: pa.Array[Any], start: int, stop: int) -> None:
    """Raise ``OverflowError`` if a valid value of ``values`` is outside ``[start, stop)``.

    Args:
        values: Integers (units since the epoch); nulls are ignored.
        start: The smallest value whose moment lies in year 1.
        stop: The smallest value whose moment lies past year 9999.

    Raises:
        OverflowError: If a value lies outside years 1 to 9999, as the per-row
            formatting raises (``_key_values``).
    """
    bounds = pc.min_max(values)
    low, high = bounds["min"].as_py(), bounds["max"].as_py()
    if low is not None and (low < start or high >= stop):
        raise OverflowError("key value outside years 1 to 9999")


def _wide_key_columns(table: pa.Table, record_id_columns: Sequence[str]) -> pa.Table:
    """Return the key columns, each once, with a ``string`` column as ``large_string``.

    A ``string`` column may hold more than 2 GiB across its chunks, which one
    ``string`` array cannot (its offsets are 32-bit): concatenating or taking from
    it raises. The cast is made chunk by chunk, before anything concatenates the
    chunks, so every array built from the keys has 64-bit offsets. The values are
    unchanged.

    Args:
        table: The source's rows.
        record_id_columns: The key columns, in key order.

    Returns:
        A table of the key columns in key order, each named once.
    """
    keys = table.select(list(dict.fromkeys(record_id_columns)))
    for i, field in enumerate(keys.schema):
        if pa.types.is_string(field.type):
            keys = keys.set_column(
                i,
                field.with_type(pa.large_string()),
                keys.column(i).cast(pa.large_string()),
            )
    return keys


def _key_value_texts(
    column: "pa.ChunkedArray[Any]",
) -> tuple[pa.Array[Any], pa.Array[Any] | None]:
    """Return a key column's values as JSON text, computed over the whole column.

    The vectorized form of ``_key_values`` followed by ``key_row_identifier``'s JSON
    writing of each value: an integer as its decimal digits, a boolean as ``true``
    or ``false``, a string, a timestamp (``_timestamp_text``) and a date
    (``YYYY-MM-DD``) as a quoted JSON string. A string holding a character that
    JSON escapes is written here without its escapes; the second array marks those
    values, which the caller writes again row by row.

    Args:
        column: A key column of an allowed type (``key_column_type_allowed``), a
            string column as ``large_string`` (``_wide_key_columns``), so that its
            chunks combine into one array whatever their total size.

    Returns:
        One ``large_string`` text per row (null for a null value), and for a string
        column the mask of values that need escaping (``None`` for other types).

    Raises:
        OverflowError: If a timestamp or date lies outside years 1 to 9999.
    """
    values = column.combine_chunks()
    arrow_type = values.type
    escape: pa.Array[Any] | None = None
    if pa.types.is_timestamp(arrow_type):
        unit = arrow_type.unit
        scale = 10 ** _FRACTION_DIGITS[unit]
        ints = values.cast(pa.int64())
        _require_iso_years(ints, _SECONDS_YEAR_1 * scale, _SECONDS_YEAR_10000 * scale)
        # Arrow writes ``YYYY-MM-DD HH:MM:SS[.fraction]`` with the unit's digits, as
        # ``_timestamp_text`` does after the ``T``; a zoned value is written as its
        # UTC moment, from the stored integer.
        text = pc.replace_substring(
            ints.cast(pa.timestamp(unit)).cast(pa.large_string()),
            " ",
            "T",
            max_replacements=1,
        )
        if arrow_type.tz is not None:
            text = pc.binary_join_element_wise(text, _large("Z"), _large(""))  # pyright: ignore[reportCallIssue, reportArgumentType]  # pyarrow joins arrays and scalars; the stubs type scalars only
    elif pa.types.is_date32(arrow_type):
        days = values.cast(pa.int32())
        _require_iso_years(days, _DAYS_YEAR_1, _DAYS_YEAR_10000)
        text = values.cast(pa.large_string())
    elif pa.types.is_date64(arrow_type):
        millis = values.cast(pa.int64())
        _require_iso_years(
            millis, _DAYS_YEAR_1 * _MILLIS_PER_DAY, _DAYS_YEAR_10000 * _MILLIS_PER_DAY
        )
        # The day holding the moment (floored, as ``date + timedelta`` does): the
        # date part of the moment's text, always ten characters in years 1 to 9999.
        text = pc.utf8_slice_codeunits(
            millis.cast(pa.timestamp("ms")).cast(pa.large_string()), 0, 10
        )
    elif pa.types.is_boolean(arrow_type) or pa.types.is_integer(arrow_type):
        return values.cast(pa.large_string()), None
    else:
        text = values.cast(pa.large_string())
        escape = cast(
            "pa.Array[Any]",
            pc.fill_null(
                pc.match_substring_regex(text, _JSON_ESCAPED), pa.scalar(False)
            ),
        )
    quote = _large('"')
    joined = pc.binary_join_element_wise(quote, text, quote, _large(""))  # pyright: ignore[reportCallIssue, reportArgumentType]  # pyarrow joins arrays and scalars; the stubs type scalars only
    return joined, escape


def _large(text: str) -> pa.Scalar[Any]:
    """Return ``text`` as a ``large_string`` scalar, for Arrow's string kernels."""
    return pa.scalar(text, pa.large_string())


def _joined_key_texts(texts: dict[str, pa.Array[Any]]) -> pa.Array[Any]:
    """Join each row's key value texts into the row's JSON object, in key order.

    Each value follows its column name written as JSON (``json.dumps`` of the name,
    as ``key_row_identifier`` writes a dictionary key), with no spaces.

    Args:
        texts: Each key column's value texts (``_key_value_texts``), in key order,
            each column once.

    Returns:
        One identifier per row; null where a value is null.
    """
    parts: list[pa.Scalar[Any] | pa.Array[Any]] = []
    for position, (name, text) in enumerate(texts.items()):
        lead = "{" if position == 0 else ","
        parts += [_large(f"{lead}{json.dumps(name, ensure_ascii=False)}:"), text]
    parts.append(_large("}"))
    return pc.binary_join_element_wise(*parts, _large(""))  # pyright: ignore[reportCallIssue, reportArgumentType]  # pyarrow joins arrays and scalars; the stubs type scalars only


def _with_escaped_rows(
    identifiers: pa.Array[Any],
    rows: pa.Array[Any],
    keys: pa.Table,
    record_id_columns: Sequence[str],
) -> pa.Array[Any]:
    """Write the identifiers of the marked rows again with ``key_row_identifier``.

    Args:
        identifiers: The joined identifiers, wrong at the marked rows.
        rows: Marks the rows holding a string key value that JSON escapes.
        keys: The key columns (``_wide_key_columns``), so that taking rows from a
            string column never concatenates it with 32-bit offsets.
        record_id_columns: The key columns, in key order.

    Returns:
        ``identifiers`` with each marked row's identifier replaced.
    """
    marked = keys.take(pc.indices_nonzero(rows))
    columns = {
        c: _key_values(marked.column(c)) for c in dict.fromkeys(record_id_columns)
    }
    replacements = [
        key_row_identifier([(c, columns[c][i]) for c in record_id_columns])
        for i in range(marked.num_rows)
    ]
    return pc.replace_with_mask(
        identifiers, rows, pa.array(replacements, pa.large_string())
    )


def _key_out_of_range_error(table: pa.Table, column: str) -> RowIdentifierError:
    """Return the error for a timestamp or date key outside years 1 to 9999."""
    return RowIdentifierError(
        f"key column {column!r} holds a {table.schema.field(column).type} "
        "value outside years 1 to 9999, which a row identifier cannot write"
    )


def _row_identifiers_per_row(
    table: pa.Table, record_id_columns: Sequence[str]
) -> list[str]:
    """Return each row's key identifier, written row by row with ``key_row_identifier``.

    The per-row form of ``row_identifiers``: ``row_identifiers`` uses it to find and
    word the first null or repeated key in row order.

    Args:
        table: The source's rows; its key columns are present and of allowed types.
        record_id_columns: The key columns, in key order (at least one).

    Returns:
        One identifier per row, in row order.

    Raises:
        RowIdentifierError: If a timestamp or date key lies outside years 1 to 9999,
            a key value is null, or two rows have the same key.
    """
    columns: dict[str, list[object]] = {}
    for column in record_id_columns:
        try:
            columns[column] = _key_values(table.column(column))
        except OverflowError as exc:
            raise _key_out_of_range_error(table, column) from exc
    identifiers: list[str] = []
    seen: dict[str, int] = {}
    for i in range(table.num_rows):
        key = [(c, columns[c][i]) for c in record_id_columns]
        nulls = [c for c, value in key if value is None]
        if nulls:
            raise RowIdentifierError(
                f"key column {nulls[0]!r} is null in row {i}: a key value identifies "
                "the row and cannot be null"
            )
        identifier = key_row_identifier(key)
        if identifier in seen:
            raise RowIdentifierError(
                f"key {identifier} appears in rows {seen[identifier]} and {i}: key "
                "values must be unique, so each row has its own identifier"
            )
        seen[identifier] = i
        identifiers.append(identifier)
    return identifiers


def require_hash_in_key_order_usable(
    hash_in_key_order: bool, *, source_name: str | None, key_columns: Sequence[str]
) -> None:
    """Refuse ``hash_in_key_order=True`` where it would mean nothing (ITL-1272).

    It orders the rows of the table a default source name is hashed from, so it needs
    key columns (there is no key order without them) and no given ``source_id``: the
    table hash does not determine a given name and enters no identity, so the argument
    would change nothing. Whole-argument checks, made before the table is read.

    Args:
        hash_in_key_order: The argument as given.
        source_name: The given source name (the ``source_id`` argument), or ``None``.
        key_columns: The resolved key columns, in key order; empty for the position.

    Raises:
        ValueError: If ``hash_in_key_order`` is true with a ``source_id`` or with no
            key columns.
    """
    if not hash_in_key_order:
        return
    if source_name is not None:
        raise ValueError(
            "hash_in_key_order=True orders the rows hashed into a default source id, "
            f"but a source_id ({source_name!r}) is given, which the table hash does "
            "not determine; pass one or the other"
        )
    if not key_columns:
        raise ValueError(
            "hash_in_key_order=True needs key columns: name them in "
            "record_id_columns (rows identified by position have no key order)"
        )


def _unhashable_table_error(
    check: Callable[[pa.Table], object], table: pa.Table, exc: ValueError
) -> ValueError | None:
    """Return the error for a table the Arrow hasher refused, naming every column.

    The hasher (starfix) raises ``ValueError`` for a type it does not hash, at the
    table or at its schema, and names the first such column only.

    Args:
        check: The hash or input validation to repeat for each column.
        table: The table whose hash, or whose schema's hash, failed.
        exc: The hasher's error.

    Returns:
        A ``ValueError`` naming every column the hasher refuses with its type, or
        ``None`` when no single column is refused, or when ``exc`` is a logical type
        identifier this installation cannot read, which names its column already
        (the caller re-raises ``exc``).
    """
    if isinstance(exc, LogicalTypeIdentifierError):
        return None
    unhashable: list[str] = []
    for index, column in enumerate(table.schema):
        try:
            check(table.select([index]))
        except ValueError:
            unhashable.append(f"{column.name!r} of type {column.type}")
    if not unhashable:
        return None
    described = ", ".join(unhashable)
    noun = "column" if len(unhashable) == 1 else "columns"
    return ValueError(
        f"cannot hash {noun} {described}: the Arrow hasher refused "
        f"({exc}). Drop or convert before building the source."
    )


@dataclass(frozen=True)
class SourceStreamResult:
    """Artifacts produced by ``SourceStreamBuilder.build()``."""

    stream: ArrowTableStream
    schema_hash: str
    source_id: str
    source_name: str
    tag_columns: tuple[str, ...]
    _table_digest: ContentHash | Callable[[], ContentHash] | None = dataclass_field(
        repr=False, compare=False
    )
    data_tags: tuple[str, ...] = ()

    @cached_property
    def table_hash(self) -> ContentHash | None:
        """Return the hash of the inputs at construction.

        A given source name defers the final digest over the validated inputs.
        Returns ``None`` for a table whose hash would require prefetching (ITL-1789).
        """
        digest = self._table_digest
        return digest() if callable(digest) else digest


class SourceStreamBuilder:
    """Builds an enriched ``ArrowTableStream`` from a raw Arrow table.

    Args:
        data_context: Provides type_converter, semantic_hasher, arrow_hasher.
    """

    def __init__(self, data_context: DataContext) -> None:
        self._data_context = data_context

    def build(
        self,
        table: pa.Table,
        tag_columns: Collection[str],
        source_name: str | None = None,
        record_id_columns: str | Collection[str] | None = (),
        kind_part: str | None = None,
        data_tags: Collection[str] = (),
        *,
        hash_in_key_order: bool = False,
        from_origin: bool = False,
        input_schema: pa.Schema | None = None,
        record_ids_from_values: bool = False,
    ) -> SourceStreamResult:
        """Run the full enrichment pipeline.

        The builder trusts the incoming table's nullable flags as-is.
        Callers are responsible for setting nullable correctly before calling
        this method — use ``arrow_utils.infer_schema_nullable(table)`` when
        receiving a raw Arrow table whose schema has not been set deliberately
        (e.g. from Polars or plain ``pa.table({})``, which default all fields
        to ``nullable=True`` regardless of content).

        Args:
            table: Arrow table with nullable flags already set correctly.
            tag_columns: Column names forming the tag for each row.
            source_name: The source's name, the part of its source id after the
                kind part (ITL-1425). When not given, the default is
                ``<algorithm label>:<hex>`` of the table hash (``hash_source_name``),
                which changes when rows are reordered unless ``hash_in_key_order`` is
                given; pass an explicit value when the source id must survive
                reordering.
            record_id_columns: The key columns whose values identify a row, in key
                order: the row identifier is their canonical JSON
                (``key_row_identifier``), which follows the row regardless of its
                position (given a stable ``source_id``). Empty: the row's position,
                ``row_<n>``, stable only while row order is.
            kind_part: The kind part of the source id, ``<kind>_v<N>``, for example
                ``dict_v1`` (``source_ids.kind_part``). Required: the source id is
                ``<kind part>:<name>`` (``source_ids.build_source_id``).
            data_tags: The tag columns that are data-tags: also data columns
                of the same name, stored once (ITL-1023). Empty (the builder's
                default) gives plain tags, exactly as in v0.3; sources pass their
                declared tags minus ``tag_only_columns``.
            hash_in_key_order: Hash the table with its rows sorted by the key
                columns, in key order (``arrow_utils.key_row_order``), so the same
                rows in any order give one table hash and one default source id
                (ITL-1272). The stream keeps the rows in the order given. Off by
                default: the rows are hashed in the order given, which the user may
                have chosen on purpose. Needs key columns and no ``source_id``.
            from_origin: The table came from an existing Orcapod source or job
                node, after that origin's own validation and decoding.
            input_schema: The Arrow schema to validate for stored logical types
                when a conversion may have changed the fields in the table.
            record_ids_from_values: Name each row by its values: its record id is
                the labelled hash of the row as a one-row table
                (``value_row_identifiers``), not its position or key. Needs no key
                columns. The source carries ``RECORD_ID_POLICY_ROW_VALUES`` in its
                content hash.

        Returns:
            SourceStreamResult with enriched stream and metadata.

        Raises:
            ValueError: If the table has no columns ("Table is empty"), if
                tag_columns or a key column are not in the table, a key column's
                type is not allowed, a key value is null or repeated, or if
                ``kind_part`` is not given or is not ``<kind>_v<N>``, or if the
                source id it builds is not valid, or if ``hash_in_key_order`` is given with
                a ``source_name`` or without key columns.
            InputValidationError: If a raw column has a reserved name, carries
                a stored logical type, or has a type that is or contains a
                dictionary (ITL-1264, ITL-1277).
        """
        # Whole-argument checks first, before the table is read.
        key_columns = normalize_record_id_columns(record_id_columns) or ()
        if source_name is not None:
            require_source_name(source_name)
        require_hash_in_key_order_usable(
            hash_in_key_order, source_name=source_name, key_columns=key_columns
        )
        tag_columns_tuple = tuple(tag_columns)
        require_source_column_names(
            (*table.column_names, *tag_columns_tuple, *data_tags)
        )
        if input_schema is not None:
            require_source_column_names(input_schema.names)
        require_supported_nullable_types(table.schema)
        data_tags_tuple = tuple(c for c in tag_columns_tuple if c in data_tags)
        if unknown := set(data_tags) - set(tag_columns_tuple):
            raise ValueError(
                f"data_tags {sorted(unknown)} are not in tag_columns "
                f"{list(tag_columns_tuple)}"
            )
        # Tag-only columns: the tags that are not also data.
        tag_only_tuple = tuple(c for c in tag_columns_tuple if c not in data_tags_tuple)

        if not from_origin:
            require_live_logical_types(
                table.schema if input_schema is None else input_schema,
            )

        # Dictionary-encoded columns are not currently supported (ITL-1264,
        # ITL-1277). The stream refuses them too; checking first reports the
        # dictionary, not a key column error, and before anything is hashed.
        if found := schema_utils.dictionary_columns(table.schema):
            raise schema_utils.dictionary_columns_error(
                found, tag_columns_tuple, data_tags_tuple
            )
        # Nor are columns of a type the schema hash rejects (a union, a list view, a
        # run-end-encoded type; ITL-640): refused here first, as the stream refuses
        # them, with the same message.
        if found := schema_utils.schema_hash_rejected_columns(table.schema):
            raise schema_utils.schema_hash_rejected_columns_error(
                found, tag_columns_tuple, data_tags_tuple
            )

        # 2. Validate tag_columns. A table with no columns at all (e.g. a
        # DictSource built from no rows and no schema) gets its own error, since
        # "tag column not found" would point at the wrong problem.
        if not table.column_names:
            raise ValueError(
                "Table is empty: the input has no columns, so its tag and data "
                "columns cannot be found. To build a source with no rows, give it "
                "an explicit schema (for example data_schema= on DictSource)."
            )
        missing_tags = set(tag_columns_tuple) - set(table.column_names)
        if missing_tags:
            raise ValueError(
                f"tag_columns not found in table: {missing_tags}. "
                f"Available columns: {list(table.column_names)}"
            )

        # 3. The row identifiers (validates the key columns: a missing, null or
        # repeated key is refused here, before anything is hashed).
        if record_ids_from_values:
            if key_columns:
                raise ValueError(
                    "record_ids_from_values names each row by its values: it takes no "
                    f"key columns, got {list(key_columns)}"
                )
            identifiers = value_row_identifiers(table, self._data_context.arrow_hasher)
        else:
            identifiers = row_identifiers(table, key_columns)

        # 4. Compute schema hash from the tag/data Arrow schemas (ITL-640).
        # Nullable flags in the incoming table are trusted as-is — callers must
        # set them correctly before calling build().
        tag_schema = table.select(list(tag_columns_tuple)).schema
        data_schema = table.drop(list(tag_only_tuple)).schema
        hasher = self._data_context.arrow_hasher
        try:
            schema_hash = compute_schema_hash(
                tag_schema,
                data_schema,
                self._data_context,
            )
        except ValueError as exc:
            error = _unhashable_table_error(
                hasher.validate_table_for_hashing, table.slice(0, 0), exc
            )
            if error is not None:
                raise error from exc
            raise

        # 5. A table whose hash would fetch values (ITL-1789) needs a given name.
        fetching = fetching_columns(
            table.schema,
            self._data_context.type_converter,
            self._data_context.semantic_hasher,
        )
        nested = sorted(
            set(fetching)
            - set(
                prefetched_columns(
                    table.schema,
                    self._data_context.type_converter,
                    self._data_context.semantic_hasher,
                )
            )
        )
        if nested:
            raise InputValidationError(
                f"column(s) {nested} hold SpiralDB entry references inside a struct, "
                "a map or a user class: a reference is supported only as a column's "
                "own type, or inside a list there (its hash is its entry's content, "
                "which is fetched for a column's references). Hold the references in "
                "a column of their own."
            )

        # 6. A default name uses the table hash in the requested row order. A given
        # name needs only the hash input checks. Tables whose hashing would fetch
        # skip these checks, as they skip the table hash itself.
        table_digest: ContentHash | Callable[[], ContentHash] | None
        if source_name is None:
            if fetching:
                raise ValueError(
                    f"column(s) {fetching} hold SpiralDB entry references, whose hash "
                    "is their entries' content, read from SpiralDB: a source over them "
                    "has no default source id, so building it fetches nothing. Give "
                    "the source a source_id."
                )
            hashed = (
                arrow_utils.key_row_order(table, key_columns)
                if hash_in_key_order
                else table
            )
            try:
                table_digest = hasher.hash_table(hashed)
            except ValueError as exc:
                error = _unhashable_table_error(hasher.hash_table, table, exc)
                if error is None:
                    raise
                raise error from exc
            source_name = hash_source_name(table_digest)
        elif fetching:
            table_digest = None
        else:
            check = hasher.validate_table_for_hashing
            try:
                table_digest = check(table)
            except ValueError as exc:
                error = _unhashable_table_error(check, table, exc)
                if error is None:
                    raise
                raise error from exc
        if kind_part is None:
            raise ValueError(
                "build() needs the kind part of the source id (kind_part, "
                "'<kind>_v<N>'): every source id is '<kind part>:<name>'"
            )
        kind, version = parse_kind_part(kind_part)
        source_id = build_source_id(kind, version, source_name)

        # 7. Attach the source-info tokens and the system tags.
        stream = self._attach_provenance(
            table,
            tag_columns=tag_columns_tuple,
            schema_hash=schema_hash,
            source_id=source_id,
            row_identifiers=identifiers,
            data_tags=data_tags_tuple,
        )

        return SourceStreamResult(
            stream=stream,
            schema_hash=schema_hash,
            _table_digest=table_digest,
            source_id=source_id,
            source_name=source_name,
            tag_columns=tag_columns_tuple,
            data_tags=data_tags_tuple,
        )

    def _attach_provenance(
        self,
        table: pa.Table,
        *,
        tag_columns: Sequence[str],
        schema_hash: str,
        source_id: str,
        row_identifiers: Sequence[str],
        data_tags: Sequence[str] = (),
        with_source_info: bool = True,
    ) -> ArrowTableStream:
        """Add source-info and system-tag columns to ``table`` and wrap it as a stream.

        A row's record id is its row identifier itself, as text (``row_<n>`` or the
        key's canonical JSON), and its source id is the source's name: the two
        system-tag columns. Each source-info value is
        ``<source_id>::<record id>::<column>`` (for example ``_source_amplitude``
        holds ``<source_id>::row_3::amplitude``). A row keeps its record id wherever
        and however often it is read, as long as its identifier is the same
        (ITL-1154).

        Args:
            table: The rows, with nullable flags already set correctly.
            tag_columns: Column names forming the tag for each row.
            schema_hash: The source's schema hash, which names its system-tag columns.
            source_id: The canonical source name.
            row_identifiers: One identifier per row, identifying the row within the
                source.
            data_tags: The tag columns that are also data columns (data-tags);
                they get source info like any data column.
            with_source_info: Whether to build the source-info tokens. ``False`` only
                for a read whose caller keeps no source-info column and hashes no row
                (ITL-1464): the tokens are one string per row and data column, many
                times the size of the rows. The stream then holds null tokens and
                must not be handed on.

        Returns:
            The stream over the enriched table.
        """
        if with_source_info:
            source_info = [
                f"{source_id}{constants.BLOCK_SEPARATOR}{identifier}"
                for identifier in row_identifiers
            ]
            table = arrow_utils.add_source_info(
                table,
                source_info,
                exclude_columns=[c for c in tag_columns if c not in data_tags],
            )
        table = arrow_utils.add_system_tag_columns(
            table,
            schema_hash,
            source_id,
            row_identifiers,
        )
        _, record_id_column = arrow_utils.system_tag_column_names(schema_hash)
        # Nullable flags are already correct — the caller set them.
        return _source_stream(
            table,
            self._data_context.type_converter,
            tag_columns=tag_columns,
            data_tags=data_tags,
            generated_record_id_column=record_id_column,
            data_context=self._data_context,
        )


def _source_stream(
    table: pa.Table,
    converter: TypeConverterProtocol,
    *,
    tag_columns: Collection[str],
    data_tags: Collection[str] = (),
    data_context: DataContext | None = None,
    generated_record_id_column: str | None = None,
) -> ArrowTableStream:
    """Validate and wrap a source's rows, including batches and stored records.

    Only columns whose type contains a dict need a value scan. Raw streams and
    operator results check dicts on Python reads.
    """
    if table.num_rows:
        # Name the first offending column consistently across table layouts.
        for index, field in sorted(
            enumerate(table.schema), key=lambda item: item[1].name
        ):
            if dict_keys.holds_dict_type(field.type, converter):
                try:
                    dict_keys.refuse_repeated_dict_keys(table.column(index), converter)
                except RepeatedDictKeyError as exc:
                    raise exc.in_column(field.name) from exc
    return ArrowTableStream._from_derived_table(
        table,
        tag_columns=tag_columns,
        data_tags=data_tags,
        data_context=data_context,
        generated_record_id_column=generated_record_id_column,
    )
