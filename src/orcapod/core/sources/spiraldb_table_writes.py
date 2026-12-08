"""Validate and compare Arrow rows for a writable SpiralDB table source."""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from typing import Any

import pyarrow as pa

from orcapod.core.sources.stream_builder import (
    key_column_type_allowed,
    require_midnight_date64_keys,
    row_identifiers,
)
from orcapod.databases.spiraldb_keyed.nullability import check_no_nulls, schema_paths
from orcapod.errors import InputValidationError
from orcapod.hashing.schema_cleaner import has_extension_metadata, has_extension_type
from orcapod.hashing.starfix_digest import digest_library_value


def require_primary_key(schema: pa.Schema, key: Sequence[str]) -> None:
    """Require a nonempty, ordered list of distinct, usable key columns."""
    if not key:
        raise InputValidationError("primary_key must contain at least one column")
    _require_unique_names(key)
    for name in key:
        if name not in schema.names:
            raise InputValidationError(f"primary key column {name!r} is missing")
        field = schema.field(name)
        if not key_column_type_allowed(field.type):
            raise InputValidationError(
                f"primary key column {name!r} has unsupported Arrow type {field.type}"
            )
        if field.nullable:
            raise InputValidationError(
                f"primary key column {name!r} must be non-nullable"
            )


def _require_unique_names(names: Sequence[str]) -> None:
    if repeated := [name for name, count in Counter(names).items() if count > 1]:
        raise InputValidationError(f"duplicate column names: {repeated}")


def checked_rows(rows: pa.Table, schema: pa.Schema, key: Sequence[str]) -> pa.Table:
    """Validate names, types and nullability, then put the rows in schema order."""
    if not isinstance(rows, pa.Table):
        raise TypeError("rows must be a pyarrow.Table built with the declared schema")
    _require_unique_names(schema.names)
    _require_unique_names(rows.column_names)
    missing = sorted(set(schema.names) - set(rows.column_names))
    extra = sorted(set(rows.column_names) - set(schema.names))
    if missing or extra:
        raise InputValidationError(
            f"missing columns {missing}, unexpected columns {extra}"
        )
    for expected in schema:
        found = rows.schema.field(expected.name)
        for field in (expected, found):
            column = pa.schema([field])
            if has_extension_type(column) or has_extension_metadata(column):
                raise InputValidationError(
                    f"column {field.name!r} uses an unsupported Arrow extension"
                )
        if not _same_field_type(found.type, expected.type):
            raise InputValidationError(
                f"column {found.name!r} has Arrow type {found.type}, expected {expected.type}"
            )
        if found.nullable != expected.nullable:
            raise InputValidationError(
                f"column {found.name!r} has nullable={found.nullable}, "
                f"expected nullable={expected.nullable}"
            )
    require_midnight_date64_keys(rows, key)
    rows.validate(full=True)
    columns = [
        column if column.type == field.type else column.cast(field.type)
        for field, column in zip(schema, rows.select(schema.names).columns, strict=True)
    ]
    ordered = pa.Table.from_arrays(columns, schema=schema)
    check_no_nulls(ordered, schema_paths(schema))
    return ordered


def _same_field_type(found: pa.DataType, expected: pa.DataType) -> bool:
    """Match nested struct fields by name, preserving every declared type and flag."""
    if isinstance(found, pa.StructType) and isinstance(expected, pa.StructType):
        _require_unique_names([field.name for field in found])
        _require_unique_names([field.name for field in expected])
        if len(found) != len(expected):
            return False
        names = {field.name for field in found}
        return all(
            field.name in names and _same_nested_field(found.field(field.name), field)
            for field in expected
        )
    list_types = (pa.ListType, pa.LargeListType, pa.FixedSizeListType)
    if isinstance(found, list_types) and isinstance(expected, list_types):
        return (
            found.id == expected.id
            and getattr(found, "list_size", None)
            == getattr(expected, "list_size", None)
            and found.value_field.nullable == expected.value_field.nullable
            and _same_field_type(found.value_type, expected.value_type)
        )
    return found == expected


def _same_nested_field(found: pa.Field[Any], expected: pa.Field[Any]) -> bool:
    return (
        found.name == expected.name
        and found.nullable == expected.nullable
        and _same_field_type(found.type, expected.type)
    )


def _same_row(left: pa.Table, i: int, right: pa.Table, j: int) -> bool:
    """Compare exact Arrow values, including float bits and temporal precision."""
    return digest_library_value(
        left.slice(i, 1),
        include_metadata=False,
        ordered_columns=True,
        ordered_struct_fields=True,
    ) == digest_library_value(
        right.slice(j, 1),
        include_metadata=False,
        ordered_columns=True,
        ordered_struct_fields=True,
    )


def distinct_rows(rows: pa.Table, key: Sequence[str]) -> dict[str, int]:
    """Find each unique key's first row and refuse conflicting repetitions."""
    distinct: dict[str, int] = {}
    for i, token in enumerate(row_identifiers(rows, key, require_unique=False)):
        previous = distinct.setdefault(token, i)
        if previous != i and not _same_row(rows, previous, rows, i):
            raise InputValidationError(
                f"key {token} has conflicting rows in the insert"
            )
    return distinct


def new_row_indices(
    rows: pa.Table, distinct: dict[str, int], held: pa.Table, key: Sequence[str]
) -> list[int]:
    """Refuse any changed key and return the positions of rows yet to be inserted."""
    # A date64 key is identified by its calendar day. Compare the remaining
    # columns exactly, including any date64 values that are not keys.
    date_keys = [
        name for name in key if pa.types.is_date64(rows.schema.field(name).type)
    ]
    incoming_values = rows.drop_columns(date_keys)
    held_values = held.drop_columns(date_keys)
    existing = row_identifiers(held, key, require_unique=not date_keys)
    held_keys = set()
    for i, token in enumerate(existing):
        if token not in distinct:
            continue  # A day range may contain other composite keys.
        if not _same_row(incoming_values, distinct[token], held_values, i):
            raise InputValidationError(f"key {token} already holds different content")
        held_keys.add(token)
    return [index for token, index in distinct.items() if token not in held_keys]


def key_arrays(
    rows: pa.Table, key: Sequence[str], indices: Sequence[int]
) -> list[list[pa.Array[Any]]]:
    """Produce full point-range keys as Arrow arrays, without Python conversion."""
    columns = [rows.column(name).combine_chunks() for name in key]
    return [[column.slice(i, 1) for column in columns] for i in indices]
