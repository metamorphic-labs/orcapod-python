"""Convert schemas already obtained from a declaration, Arrow, or inference."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable

    import pyarrow as pa

    from orcapod.protocols.semantic_types_protocols import TypeConverterProtocol
    from orcapod.types import SchemaLike


def arrow_schema_for_types(
    converter: TypeConverterProtocol, schema: SchemaLike
) -> pa.Schema:
    """Convert existing Python types to Arrow fields."""
    convert: Callable[[SchemaLike], pa.Schema] = getattr(
        converter,
        "_python_schema_to_arrow_schema",
        converter.python_schema_to_arrow_schema,
    )
    return convert(schema)


def struct_dicts_for_rows(
    converter: TypeConverterProtocol,
    rows: list[dict[str, Any]],
    python_schema: SchemaLike | None = None,
) -> list[dict[str, Any]]:
    """Convert rows under an existing or inferred schema."""
    convert: Callable[
        [list[dict[str, Any]], SchemaLike | None], list[dict[str, Any]]
    ] = getattr(
        converter,
        "_python_dicts_to_struct_dicts",
        converter.python_dicts_to_struct_dicts,
    )
    return convert(rows, python_schema)


def arrow_table_for_rows(
    converter: TypeConverterProtocol,
    rows: list[dict[str, Any]],
    python_schema: SchemaLike | None = None,
    arrow_schema: pa.Schema | None = None,
) -> pa.Table:
    """Materialize rows under an existing or inferred schema."""
    convert: Callable[
        [list[dict[str, Any]], SchemaLike | None, pa.Schema | None], pa.Table
    ] = getattr(
        converter, "_python_dicts_to_arrow_table", converter.python_dicts_to_arrow_table
    )
    return convert(rows, python_schema, arrow_schema)
