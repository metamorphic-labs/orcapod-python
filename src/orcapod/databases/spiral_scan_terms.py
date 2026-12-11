"""How an Orcapod ``Condition`` becomes a SpiralDB scan (ITL-1904).

Shared by the two SpiralDB backends, keyed tables (``spiraldb_keyed``) and arbor tables
(``spiraldb_arbor``): both scan through spiral-sdk's expressions, which take a literal only
of the stored type, and both compare floats in a total order (``0.0`` is not ``-0.0``, NaN
equals NaN), as measured for arbor in ``docs/dev/specs/itl-1904-arbor-design-delta.md``.
What a scan cannot filter as Orcapod does is compared here, on the rows read
(``equals_as_spiraldb``, ``membership_mask``), with SpiralDB's own rules. Key ranges belong to
keyed tables and stay in ``spiraldb_keyed.connector``.
"""

from __future__ import annotations

import math
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, NamedTuple, cast

import pyarrow as pa
import pyarrow.compute as pc

from orcapod.types.condition import (
    EQUALS,
    ColumnOperand,
    Condition,
    Operator,
    Term,
    check_float_equality,
    check_value_for_column,
    is_range_type,
    timestamp_count,
)

if TYPE_CHECKING:
    from datetime import datetime

    import spiral as sp  # pyright: ignore[reportMissingImports]  # spiral is an optional extra
else:
    from orcapod.utils.lazy_module import LazyModule

    sp = LazyModule("spiral")

# ScanDAL accepts up to 4,096 expression nodes. One equality leaf and its OR
# consume five nodes. Reserve additional space for regular and fallback predicates.
MAX_SCAN_COMPARISONS = 512


def scan_literal(value: Any, arrow_type: pa.DataType) -> Any:
    """Return ``value`` as a scan literal of exactly ``arrow_type`` (the service refuses
    another type), or ``None`` when the SDK has no literal that filters as Orcapod does.

    Args:
        value: A condition value checked against the column.
        arrow_type: The column's type as SpiralDB stores it.
    """
    if pa.types.is_large_string(arrow_type):
        arrow_type = pa.string()
    elif pa.types.is_large_binary(arrow_type):
        arrow_type = pa.binary()
    if pa.types.is_float32(arrow_type) or pa.types.is_float64(arrow_type):
        return sp.literal(value, arrow_type)
    if pa.types.is_timestamp(arrow_type):
        # As a count of the unit: the SDK takes no datetime between two of them.
        return sp.literal(timestamp_count(value, arrow_type), arrow_type)
    if (
        pa.types.is_string(arrow_type)
        or pa.types.is_binary(arrow_type)
        or pa.types.is_boolean(arrow_type)
        or pa.types.is_integer(arrow_type)
        or pa.types.is_date(arrow_type)
    ):
        return sp.literal(value, arrow_type)
    return None


COMPARE = {"<": "lt", "<=": "lte", ">": "gt", ">=": "gte"}
"""The SDK function of each order comparison."""


class ScanTerm(NamedTuple):
    """A scan requirement with validated values and its available SDK literals."""

    column: str
    operator: Operator
    values: tuple[object, ...]
    literals: tuple[Any, ...]


def scan_terms(where: Condition | None, schema: pa.Schema) -> list[ScanTerm]:
    """Validate and encode all scan literals before deciding how to read."""
    terms: list[ScanTerm] = []
    for node in () if where is None else where.root.children:
        if not (
            isinstance(node, Term)
            and not node.path.fields
            and not isinstance(node.value, ColumnOperand)
            and (node.operator in (EQUALS, "is_in") or node.operator in COMPARE)
        ):
            raise ValueError(
                f"a scan applies equalities, memberships and ranges of a column only; got {where}"
            )
        column = node.path.column
        field = schema.field(column)
        if node.operator in COMPARE and not is_range_type(field.type):
            raise ValueError(
                f"column {column!r} holds {field.type}, which takes no range in a scan"
            )
        values: tuple[object, ...] = (node.value,)
        if node.operator == "is_in":
            assert isinstance(node.value, tuple) and node.value
            values = node.value

        literals: list[Any] = []
        for value in values:
            if node.operator == "is_in":
                check_float_equality(column, value)
            try:
                check_value_for_column(value, field, require_exact=True)
                literals.append(scan_literal(value, field.type))
            except (TypeError, ValueError, OverflowError) as exc:
                raise TypeError(f"column {column!r} {exc}") from exc
        terms.append(ScanTerm(column, node.operator, values, tuple(literals)))
    return terms


def balanced_predicate(
    predicates: list[Any], combine: Callable[[Any, Any], Any]
) -> Any:
    """Combine scan predicates in a tree of logarithmic depth."""
    while len(predicates) > 1:
        combined = [
            combine(predicates[i], predicates[i + 1])
            for i in range(0, len(predicates) - 1, 2)
        ]
        if len(predicates) % 2:
            combined.append(predicates[-1])
        predicates = combined
    return predicates[0] if predicates else None


def membership_mask(array: Any, values: pa.Array[Any]) -> Any:
    """Compare membership locally, using the same signed-zero rule as SpiralDB."""
    compute: Any = pc
    if pa.types.is_floating(array.type):
        array = array.cast(pa.float64()).view(pa.uint64())
    return compute.is_in(array, value_set=values)


def membership_values(
    values: tuple[object, ...], arrow_type: pa.DataType
) -> pa.Array[Any]:
    """Build a local membership lookup using floating-point bits when needed."""
    if pa.types.is_floating(arrow_type):
        floats = [float(value) if isinstance(value, int) else value for value in values]
        return pa.array(floats, type=pa.float64()).view(pa.uint64())
    if isinstance(arrow_type, pa.TimestampType):
        counts = [
            timestamp_count(cast("datetime", value), arrow_type) for value in values
        ]
        return pa.array(counts, type=arrow_type)
    return pa.array(values, type=arrow_type)


def equals_as_spiraldb(array: Any, value: Any) -> Any:
    """Return where ``array`` equals ``value``, as SpiralDB compares: floats as 64-bit
    numbers, ``0.0`` not equal to ``-0.0`` and NaN equal to NaN; a null is no match.

    Args:
        array: The column.
        value: A condition value checked against the column.
    """
    compute: Any = pc  # pyarrow's stubs take no plain Python scalar
    if not pa.types.is_floating(array.type):
        mask = compute.equal(array, pa.scalar(value, type=array.type))
        return compute.fill_null(mask, False)
    doubles = array.cast(pa.float64())
    if math.isnan(value):
        return compute.fill_null(compute.is_nan(doubles), False)
    scalar = pa.scalar(float(value) if type(value) is int else value, pa.float64())
    mask = compute.equal(doubles, scalar)
    if value == 0.0:
        negative = compute.less(compute.divide(1.0, doubles), 0.0)
        wanted = math.copysign(1.0, value) < 0
        mask = compute.and_(mask, compute.equal(negative, wanted))
    return compute.fill_null(mask, False)
