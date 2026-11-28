"""Schema validation for node upstream setters."""

from typing import cast

import pyarrow as pa

from orcapod.core.streams.arrow_table_stream import ArrowTableStream
from orcapod.core.streams.base import (
    StreamBase,
    schema_requires_io,
    shared_zero_row_memo,
    typed_arrow_schemas,
    typed_zero_row_table,
)
from orcapod.logical_types.user_class_identity import equivalent_hints
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.protocols.core_protocols.operator_pod import OperatorPodProtocol
from orcapod.protocols.semantic_types_protocols import TypeConverterProtocol
from orcapod.system_constants import constants
from orcapod.types import ColumnConfig, DataType, Schema
from orcapod.utils.schema_utils import declared_arrow_schema

_SCHEMA_COLUMNS = ColumnConfig(system_tags=True)


def _user_schemas(stream: StreamProtocol) -> tuple[Schema, Schema]:
    """Return tag and data schemas without data-only meta fields."""
    tag, data = stream.output_schema()
    meta = [
        name
        for name in data
        if name.startswith(constants.META_PREFIX) and name not in tag
    ]
    return tag, data.drop(*meta) if meta else data


def _schema_for_diagnostic(
    stream: StreamProtocol | None,
) -> tuple[Schema, Schema] | str:
    """Describe an input schema without reading, computing or polling a row."""
    if stream is None or schema_requires_io(stream, _SCHEMA_COLUMNS):
        return "<unavailable without reading rows>"
    return stream.output_schema(columns=_SCHEMA_COLUMNS)


@shared_zero_row_memo()
def require_same_upstream_schemas(
    node: StreamBase,
    replacements: tuple[StreamProtocol, ...],
    *,
    commutative_operator: OperatorPodProtocol | None = None,
) -> None:
    """Require replacements to preserve schemas that are known without reading rows.

    Args:
        node: The wired node.
        replacements: The proposed upstreams, in input order.
        commutative_operator: The operator when its input order is interchangeable.

    Raises:
        ValueError: If the upstream count changes or two known schemas disagree in
            tag, data, or system-tag fields.
    """
    # A read-only function blueprint loaded without its pod has a missing input.
    upstreams = cast("tuple[StreamProtocol | None, ...]", node.upstreams)
    if len(upstreams) != len(replacements):
        current = tuple(_schema_for_diagnostic(stream) for stream in upstreams)
        proposed = tuple(_schema_for_diagnostic(stream) for stream in replacements)
        raise ValueError(
            f"Cannot rewire node {node.label!r} with a different upstream count: "
            + f"current schemas {current!r}, replacement schemas {proposed!r}"
        )

    if commutative_operator is not None and sorted(map(id, upstreams)) == sorted(
        map(id, replacements)
    ):
        return

    for index, (upstream, replacement) in enumerate(zip(upstreams, replacements)):
        if upstream is None or upstream is replacement:
            continue
        if schema_requires_io(upstream, _SCHEMA_COLUMNS) or schema_requires_io(
            replacement, _SCHEMA_COLUMNS
        ):
            continue
        difference = _schema_difference(node, upstream, replacement)
        if difference is None:
            continue
        if commutative_operator is not None and _matches_after_permutation(
            node, commutative_operator, node.upstreams, replacements
        ):
            return
        raise ValueError(
            f"Cannot rewire node {node.label!r}: upstream {index} has a different "
            + difference
        )


def _matches_after_permutation(
    node: StreamBase,
    operator: OperatorPodProtocol,
    upstreams: tuple[StreamProtocol, ...],
    replacements: tuple[StreamProtocol, ...],
) -> bool:
    """Match each input schema once, then check the predicted output when available."""
    remaining = list(replacements)
    for upstream in upstreams:
        for index, replacement in enumerate(remaining):
            if upstream is replacement or (
                not schema_requires_io(upstream, _SCHEMA_COLUMNS)
                and not schema_requires_io(replacement, _SCHEMA_COLUMNS)
                and _schema_difference(node, upstream, replacement) is None
            ):
                _ = remaining.pop(index)
                break
        else:
            return False

    inputs = (*upstreams, *replacements)
    if any(schema_requires_io(s, _SCHEMA_COLUMNS) for s in inputs) or (
        _has_nested_raw_arrow(inputs)
    ):
        return True

    old_tag, old_data = operator.output_schema(*upstreams)
    new_tag, new_data = operator.output_schema(*replacements)
    old_with_system, _ = operator.output_schema(*upstreams, columns=_SCHEMA_COLUMNS)
    new_with_system, _ = operator.output_schema(*replacements, columns=_SCHEMA_COLUMNS)
    return (
        _same_fields(old_tag, new_tag)
        and _same_fields(old_data, new_data)
        and set(old_with_system) - set(old_tag) == set(new_with_system) - set(new_tag)
    )


def _has_nested_raw_arrow(inputs: tuple[StreamProtocol, ...]) -> bool:
    """Find raw tables that an input's pipeline hash may hash by contents.

    A direct raw input's pipeline hash uses only its schema. A nested Join builds
    a frozenset of its operands, which can hash raw Arrow rows before computing
    the pipeline hash. Treat a prediction above nested raw inputs as unavailable.
    """
    pending = [child for stream in inputs for child in stream.upstreams]
    seen: set[int] = set()
    while pending:
        stream = pending.pop()
        if id(stream) in seen:
            continue
        seen.add(id(stream))
        if isinstance(stream, ArrowTableStream) and stream.producer is None:
            return True
        pending.extend(stream.upstreams)
    return False


def _same_fields(old: Schema, new: Schema) -> bool:
    """Compare field names and types without regard to column order."""
    return set(old) == set(new) and all(
        equivalent_hints(old[name], new[name]) for name in old
    )


def _schema_difference(
    node: StreamBase, upstream: StreamProtocol, replacement: StreamProtocol
) -> str | None:
    """Describe a mismatch between two inputs with row-free schemas."""
    current = _user_schemas(upstream)
    proposed = _user_schemas(replacement)
    if any(not _same_fields(old, new) for old, new in zip(current, proposed)):
        return (
            f"schema: current (tag={current[0]!r}, data={current[1]!r}), "
            + f"replacement (tag={proposed[0]!r}, data={proposed[1]!r})"
        )

    current_arrow = typed_arrow_schemas(upstream, data_fields=tuple(current[1]))
    proposed_arrow = typed_arrow_schemas(replacement, data_fields=tuple(proposed[1]))
    hasher = node.data_context.arrow_hasher
    # Canonical Arrow schema digests compare fields by name, independent of order.
    if any(
        hasher.hash_schema(old) != hasher.hash_schema(new)
        for old, new in zip(current_arrow, proposed_arrow)
    ):
        return (
            f"Arrow schema: current (tag={current_arrow[0]}, data={current_arrow[1]}), "
            + f"replacement (tag={proposed_arrow[0]}, data={proposed_arrow[1]})"
        )

    current_system_tags = {
        name: hint
        for name, hint in upstream.output_schema(columns=_SCHEMA_COLUMNS)[0].items()
        if name not in current[0]
    }
    proposed_system_tags = {
        name: hint
        for name, hint in replacement.output_schema(columns=_SCHEMA_COLUMNS)[0].items()
        if name not in proposed[0]
    }
    if current_system_tags != proposed_system_tags:
        return (
            f"system-tag schema: current {current_system_tags!r}, "
            + f"replacement {proposed_system_tags!r}"
        )
    if current_system_tags:
        converter = node.data_context.type_converter
        old_system_arrow = _system_tag_arrow_schema(
            typed_zero_row_table(upstream), current_system_tags, converter
        )
        new_system_arrow = _system_tag_arrow_schema(
            typed_zero_row_table(replacement), proposed_system_tags, converter
        )
        if hasher.hash_schema(old_system_arrow) != hasher.hash_schema(new_system_arrow):
            return (
                f"system-tag Arrow schema: current {old_system_arrow}, "
                + f"replacement {new_system_arrow}"
            )
    return None


def _system_tag_arrow_schema(
    table: pa.Table | None,
    system_tags: dict[str, DataType],
    converter: TypeConverterProtocol,
) -> pa.Schema:
    """Use the system-tag Arrow fields when known, or their declared types."""
    if table is None:
        return declared_arrow_schema(system_tags, converter)
    schema = table.schema
    available = set(schema.names)
    missing = {
        name: hint for name, hint in system_tags.items() if name not in available
    }
    fields = [schema.field(name) for name in system_tags if name in available]
    if missing:
        fields.extend(declared_arrow_schema(missing, converter))
    return pa.schema(fields)
