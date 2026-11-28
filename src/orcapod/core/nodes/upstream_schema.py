"""Schema validation for node upstream setters."""

from orcapod.core.schema_read import SchemaWorkRequired, declared_schema_only
from orcapod.core.streams.base import StreamBase, temporary_output_schema_memos
from orcapod.errors import InputValidationError
from orcapod.logical_types.user_class_identity import equivalent_hints
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.system_constants import constants
from orcapod.types import ColumnConfig, Schema

_SCHEMA_COLUMNS = ColumnConfig(system_tags=True)
_SchemaPair = tuple[Schema, Schema]


def _available_schema(stream: StreamProtocol | None) -> _SchemaPair | None:
    """Read the tag and data declarations, omitting data-only meta fields."""
    if stream is None:
        return None
    try:
        with declared_schema_only(), temporary_output_schema_memos():
            tag, data = stream.output_schema(columns=_SCHEMA_COLUMNS)
    except (SchemaWorkRequired, InputValidationError, TypeError, ValueError):
        return None
    meta = [
        name
        for name in data
        if name.startswith(constants.META_PREFIX) and name not in tag
    ]
    return tag, data.drop(*meta) if meta else data


def _describe(schemas: tuple[_SchemaPair | None, ...]) -> tuple[_SchemaPair | str, ...]:
    """Describe schemas for a setter error without consulting the input streams."""
    return tuple(
        schema if schema is not None else "<unavailable without work>"
        for schema in schemas
    )


def _same_fields(old: Schema, new: Schema) -> bool:
    """Compare column names and type hints, including nullability, in any order."""
    return set(old) == set(new) and all(
        equivalent_hints(old[name], new[name]) for name in old
    )


def require_same_upstream_schemas(
    node: StreamBase,
    replacements: tuple[StreamProtocol, ...],
    *,
    fixed_arity: bool = False,
) -> None:
    """Require a wired node to keep its input count and multiset of known schemas.

    Args:
        node: The wired node.
        replacements: The proposed upstreams.
        fixed_arity: Whether the node already requires a fixed input count even
            when some schemas are unavailable.

    Raises:
        ValueError: If all schemas are available and their counts or schema pairs
            differ, or if the node has fixed arity and the count changes.
    """
    current = tuple(_available_schema(stream) for stream in node.upstreams)
    proposed = tuple(_available_schema(stream) for stream in replacements)
    available = all(schema is not None for schema in (*current, *proposed))
    if len(current) != len(proposed) and (available or fixed_arity):
        raise ValueError(
            f"Cannot rewire node {node.label!r} with a different upstream count: "
            + f"current schemas {_describe(current)!r}, "
            + f"replacement schemas {_describe(proposed)!r}"
        )

    if not available:
        return
    remaining = [schema for schema in proposed if schema is not None]
    for old in current:
        assert old is not None
        for index, new in enumerate(remaining):
            if _same_fields(old[0], new[0]) and _same_fields(old[1], new[1]):
                _ = remaining.pop(index)
                break
        else:
            raise ValueError(
                f"Cannot rewire node {node.label!r} with a different schema multiset "
                + "(tags including system-tag columns, and data): "
                + f"current schemas {current!r}, replacement schemas {proposed!r}"
            )
