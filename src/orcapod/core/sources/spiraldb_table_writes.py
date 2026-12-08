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
        if found.type != expected.type:
            raise InputValidationError(
                f"column {found.name!r} has Arrow type {found.type}, expected {expected.type}"
            )
        if found.nullable != expected.nullable:
            raise InputValidationError(
                f"column {found.name!r} has nullable={found.nullable}, "
                f"expected nullable={expected.nullable}"
            )
    ordered = rows.select(schema.names)
    require_midnight_date64_keys(ordered, key)
    ordered.validate(full=True)
    check_no_nulls(ordered, schema_paths(schema))
    return pa.Table.from_arrays(ordered.columns, schema=schema)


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
    existing = row_identifiers(held, key)
    for i, token in enumerate(existing):
        if not _same_row(rows, distinct[token], held, i):
            raise InputValidationError(f"key {token} already holds different content")
    held_keys = set(existing)
    return [index for token, index in distinct.items() if token not in held_keys]


def key_arrays(
    rows: pa.Table, key: Sequence[str], indices: Sequence[int]
) -> list[list[pa.Array[Any]]]:
    """Produce full point-range keys as Arrow arrays, without Python conversion."""
    columns = [rows.column(name).combine_chunks() for name in key]
    return [[column.slice(i, 1) for column in columns] for i in indices]
