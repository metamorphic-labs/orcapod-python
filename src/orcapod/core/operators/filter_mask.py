"""The mask kernel of ``Filter`` (ITL-1378): a ``Condition`` to an Arrow boolean mask.

``check_filter_condition`` checks a condition against a table's Arrow schema (the one rule,
``orcapod.types.condition.check_condition``); ``condition_mask`` then evaluates it and
returns one boolean per row: ``True`` keeps the row, ``False`` or null drops it
(``table.filter(mask, null_selection_behavior="drop")``). Every path of the operator (sync,
async) uses them, so they keep the same rows.

The rules (docs/dev/specs/itl-1374-filter.md, sections 2.3 to 2.6):

- Nulls follow Kleene logic: a comparison with a null is null (unknown), ``&`` / ``|`` /
  ``~`` are ``and_kleene`` / ``or_kleene`` / ``invert``. Null tests are never null.
- Floats follow Orcapod's matching rule, not IEEE: ``0.0`` equals ``-0.0``, NaN equals NaN,
  and NaN is greater than every number (Polars' total order, the order ``GroupBy`` uses).
- A literal is compared in its column's type: an integer at the column's width, a float
  rounded to the column's width, a timestamp as a count of the column's unit.
- A struct field is read with ``pc.struct_field`` (a null struct gives a null field); a
  user class column through its storage struct.

Only the mask is computed here: no value of the table is converted or rewritten. A column
may be cast for the comparison only (``float16`` to ``float32``, a layout to its large
variant), which changes no row the filter keeps.
"""

from __future__ import annotations

import math
import struct
from collections.abc import Sequence
from datetime import date, datetime, timezone
from typing import Any, TypeAlias

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from orcapod.errors import InputValidationError
from orcapod.types.condition import (
    AllOf,
    ColumnOperand,
    Condition,
    FieldPath,
    Negation,
    Node,
    RangeMembership,
    Term,
    TupleMembership,
    check_condition,
)
from orcapod.utils import arrow_utils, range_windows
from orcapod.utils.datetime_utils import instant_microseconds


EQ, NE, LT, LE, GT, GE = "==", "!=", "<", "<=", ">", ">="
IS_IN, IS_NULL, IS_NOT_NULL = "is_in", "is_null", "is_not_null"

_Values: TypeAlias = Any  # pyright: ignore[reportExplicitAny]  # a column, a mask or a scalar: pyarrow's stubs type each compute kernel per argument kind, and these flow between chunked arrays, arrays and scalars
"""What the kernel passes between Arrow compute calls."""

# The comparison ``a <op> b`` is ``b <swapped op> a``.
_SWAPPED = {LT: GT, LE: GE, GT: LT, GE: LE, EQ: EQ, NE: NE}

_EPOCH_MICROSECONDS = (date(1970, 1, 1).toordinal() - 1) * 86_400_000_000
_MICROSECONDS_PER_UNIT = {"s": 1_000_000, "ms": 1_000, "us": 1}


def check_filter_condition(condition: Condition, schema: pa.Schema) -> None:
    """Check ``condition`` against the Arrow types of a table's user columns.

    Args:
        condition: The condition.
        schema: The user tag and data columns (no system, source-info or meta column).

    Raises:
        InputValidationError: If a column or field is missing, a value does not fit its
            column, or an operator does not apply to a column's type
            (``check_condition``'s rule).
    """
    try:
        check_condition(condition, schema)
    except (TypeError, ValueError) as error:
        raise InputValidationError(f"Filter: {error}") from error


def _compute_form(values: _Values) -> _Values:
    """Return ``values`` as Arrow compute compares them: ``float16`` as ``float32``.

    An exact widening, for the mask only.
    """
    if pa.types.is_float16(values.type):
        return values.cast(pa.float32())
    return values


def _resolve(table: pa.Table, path: FieldPath) -> _Values:
    """Return the values ``path`` names in ``table`` (checked by ``check_condition``)."""
    values = table.column(path.column)
    for name in path.fields:
        if isinstance(values.type, pa.ExtensionType):
            # A user class column: its storage struct holds its declared fields.
            storage_type = values.type.storage_type
            values = pa.chunked_array(
                [chunk.storage for chunk in values.chunks],  # pyright: ignore[reportAttributeAccessIssue]  # chunks of an extension column are extension arrays
                type=storage_type,
            )
        values = pc.struct_field(values, [values.type.get_field_index(name)])
    return values


def _literal_scalar(arrow_type: pa.DataType, value: object) -> _Values:
    """Return a checked literal as a scalar compared in its column's type.

    ``check_condition`` has checked that ``value`` is of the column's Python type and
    that the column holds it (a float: within its range). A float is rounded to the
    column's width (``float16`` columns are compared as ``float32``, an exact widening);
    a timestamp is the count of the column's unit since the epoch.
    """
    if pa.types.is_floating(arrow_type):
        if type(value) is int:
            # A source's restriction takes an int for a float column when the column
            # holds it exactly (``check_restriction``).
            value = float(value)
        assert isinstance(value, float)
        if pa.types.is_float64(arrow_type):
            return pa.scalar(value, type=pa.float64())
        if pa.types.is_float16(arrow_type) and math.isfinite(value):
            (value,) = struct.unpack("e", struct.pack("e", value))
        return pa.scalar(value, type=pa.float32())
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
        return pa.scalar(value, type=pa.large_string())
    if pa.types.is_binary(arrow_type) or pa.types.is_large_binary(arrow_type):
        return pa.scalar(value, type=pa.large_binary())
    if pa.types.is_timestamp(arrow_type):
        assert isinstance(value, datetime)
        instant = instant_microseconds(value)
        if instant is None:
            # A naive value against a naive column: its wall time, read as UTC.
            instant = instant_microseconds(value.replace(tzinfo=timezone.utc))
            assert instant is not None
        micros = instant - _EPOCH_MICROSECONDS
        unit = arrow_type.unit
        count = (
            micros * 1_000 if unit == "ns" else micros // _MICROSECONDS_PER_UNIT[unit]
        )
        return pa.scalar(count, type=arrow_type)
    return pa.scalar(value, type=arrow_type)


def _null_where_any_null(result: _Values, *operands: _Values) -> _Values:
    """Return ``result`` with a null wherever an operand is null (unknown)."""
    valid = pc.is_valid(operands[0])
    for operand in operands[1:]:
        valid = pc.and_(valid, pc.is_valid(operand))
    return pc.if_else(valid, result, pa.scalar(None, type=pa.bool_()))


def _float_compare(op: str, left: _Values, right: _Values) -> _Values:
    """Compare two float operands (arrays or scalars) by Orcapod's float rule.

    ``0.0`` equals ``-0.0``, NaN equals NaN, NaN is greater than every number. The
    result is not yet null where an operand is null; the caller sets those.
    """
    left_nan = pc.is_nan(left)
    right_nan = pc.is_nan(right)
    if op in (EQ, NE):
        equal = pc.or_(pc.equal(left, right), pc.and_(left_nan, right_nan))
        return equal if op == EQ else pc.invert(equal)
    if op in (GT, GE):
        return _float_compare(_SWAPPED[op], right, left)
    if op == LT:
        # left < right: numbers by IEEE, or a number below a NaN.
        return pc.or_(pc.less(left, right), pc.and_(pc.invert(left_nan), right_nan))
    # LE: numbers by IEEE, or anything (NaN included) below a NaN.
    return pc.or_(pc.less_equal(left, right), right_nan)


_ARROW_COMPARE = {
    EQ: pc.equal,
    NE: pc.not_equal,
    LT: pc.less,
    LE: pc.less_equal,
    GT: pc.greater,
    GE: pc.greater_equal,
}


def _compare(op: str, left: _Values, right: _Values, floats: bool) -> _Values:
    """Compare ``left`` with ``right`` (an array or a scalar) by ``op``, Kleene nulls."""
    if floats:
        # Nulls in the result are set below, whatever the float rule gives them.
        result = _float_compare(op, left, right)
    else:
        result = _ARROW_COMPARE[op](left, right)
    if isinstance(right, pa.Scalar):
        return _null_where_any_null(result, left)
    return _null_where_any_null(result, left, right)


def _term_mask(table: pa.Table, term: Term) -> _Values:
    """Return the mask of one checked term over ``table``."""
    values = _resolve(table, term.path)
    if term.operator == IS_NULL:
        return pc.is_null(values)
    if term.operator == IS_NOT_NULL:
        return pc.is_valid(values)
    arrow_type = values.type
    floats = pa.types.is_floating(arrow_type)
    computed = _compute_form(values)
    if term.operator == IS_IN:
        assert isinstance(term.value, tuple)
        scalars = [_literal_scalar(arrow_type, v) for v in term.value]
        if floats:
            # Arrow's is_in does not equate 0.0 with -0.0: one equality per value.
            result = _float_compare(EQ, computed, scalars[0])
            for scalar in scalars[1:]:
                result = pc.or_(result, _float_compare(EQ, computed, scalar))
        else:
            set_type = scalars[0].type
            value_set = pa.array([s.as_py() for s in scalars], type=set_type)
            result = pc.is_in(computed.cast(set_type), value_set=value_set)
        return _null_where_any_null(result, values)
    if isinstance(term.value, ColumnOperand):
        other = _compute_form(_resolve(table, term.value.path))
        # One type after large normalization (checked): compared in the large layout.
        large = arrow_utils.normalize_to_large_types(computed.type, keep_null=True)
        return _compare(term.operator, computed.cast(large), other.cast(large), floats)
    scalar = _literal_scalar(arrow_type, term.value)
    return _compare(term.operator, computed.cast(scalar.type), scalar, floats)


def _tuple_membership_key(
    values: _Values, scalars: Sequence[_Values]
) -> tuple[_Values, _Values]:
    """Return ``values`` and the wanted ``scalars`` as one comparable type: a float as
    a ``float64`` with ``-0.0`` read as ``0.0`` (Orcapod's float rule), any other
    value in its literal's type (a string as a large string)."""
    if pa.types.is_floating(values.type):
        zero = pa.scalar(0.0, type=pa.float64())  # -0.0 + 0.0 is 0.0
        column = pc.add(values.cast(pa.float64()), zero)
        wanted = pc.add(pa.array([s.as_py() for s in scalars], type=pa.float64()), zero)
        return column, wanted
    set_type = scalars[0].type
    wanted = pa.array([s.as_py() for s in scalars], type=set_type)
    return values.cast(set_type), wanted


def _prefix_codes(
    table: pa.Table,
    paths: Sequence[FieldPath],
    rows: Sequence[Sequence[object]],
) -> tuple[_Values, _Values]:
    """Return each table row's code for its values of ``paths``, and each wanted row's.

    Each row's values are coded column by column (the index among the wanted values of
    each column, folded into one code per column prefix, renumbered at each step so a
    code never outgrows the number of wanted rows); a null, or a value no wanted row
    holds, gives a null code. Values compare as ``Filter`` compares them (``0.0`` equals
    ``-0.0``).
    """
    code: _Values = None
    wanted_code: _Values = None
    for index, path in enumerate(paths):
        values = _compute_form(_resolve(table, path))
        scalars = [_literal_scalar(values.type, row[index]) for row in rows]
        column, wanted = _tuple_membership_key(values, scalars)
        distinct = pc.unique(wanted)
        row_index = pc.index_in(column, value_set=distinct).cast(pa.int64())
        wanted_index = pc.index_in(wanted, value_set=distinct).cast(pa.int64())
        if code is None:
            code, wanted_code = row_index, wanted_index
            continue
        width = pa.scalar(len(distinct), type=pa.int64())
        wanted_combined = pc.add(pc.multiply(wanted_code, width), wanted_index)
        stage = pc.unique(wanted_combined)
        wanted_code = pc.index_in(wanted_combined, value_set=stage).cast(pa.int64())
        combined = pc.add(pc.multiply(code, width), row_index)
        code = pc.index_in(combined, value_set=stage).cast(pa.int64())
    return code, wanted_code


def _range_membership_mask(table: pa.Table, node: RangeMembership) -> _Values:
    """Return where a row's value lies in a window of its prefix (ITL-2245).

    The prefix is coded as a tuple membership codes its tuples
    (``_prefix_codes``); the ranged column is compared by its stored order value (an
    integer, a date or timestamp count: ``range_windows``). A null is in no window
    (``False``).
    """
    groups = range_windows.windows_by_prefix(node)
    values = _resolve(table, node.path)
    if isinstance(values, pa.ChunkedArray):
        values = values.combine_chunks()
    arrow_type = values.type
    ordered, valid = range_windows.order_values(values)
    windows = [
        (
            range_windows.bound_values(lows, arrow_type),
            range_windows.bound_values(highs, arrow_type),
        )
        for _, lows, highs in groups
    ]
    if node.by:
        code, wanted_code = _prefix_codes(
            table, node.by, [prefix for prefix, _, _ in groups]
        )
        # The prefixes are distinct, so a wanted code's index is its prefix's.
        found: _Values = pc.fill_null(
            pc.index_in(code, value_set=wanted_code).cast(pa.int64()),
            pa.scalar(-1, type=pa.int64()),
        )
        prefix = found.to_numpy(zero_copy_only=False)
    else:
        prefix = np.zeros(len(ordered), dtype=np.int64)
    mask = range_windows.window_mask(
        np.asarray(prefix, dtype=np.int64), ordered, valid, windows, node.closed
    )
    return pa.chunked_array([pa.array(mask, type=pa.bool_())])


def _tuple_membership_mask(table: pa.Table, node: TupleMembership) -> _Values:
    """Return where the columns of ``node`` together are one of its tuples (ITL-2254).

    Never a combination of one tuple's value in a column with another's in the next:
    each row's values are coded column by column (the index among the wanted values of
    each column, folded into one code per column prefix, renumbered at each step so a
    code never outgrows the number of wanted tuples) and the code looked up among the
    wanted tuples' codes. Values compare as ``Filter`` compares them (``0.0`` equals
    ``-0.0``); a null in any of the columns is no match (``False``).
    """
    code, wanted_code = _prefix_codes(table, node.paths, node.rows)
    return pc.fill_null(
        pc.is_in(code, value_set=wanted_code), pa.scalar(False, type=pa.bool_())
    )


def _node_mask(table: pa.Table, node: Node) -> _Values:
    if isinstance(node, Term):
        return _term_mask(table, node)
    if isinstance(node, Negation):
        return pc.invert(_node_mask(table, node.child))
    if isinstance(node, TupleMembership):
        # Only a source's restriction reaches here: check_filter_condition refuses a
        # tuple membership first (ITL-2242).
        return _tuple_membership_mask(table, node)
    if isinstance(node, RangeMembership):
        # Only a source's restriction reaches here: check_filter_condition refuses it.
        return _range_membership_mask(table, node)
    if not node.children:
        # An empty AND holds everywhere; an empty OR nowhere.
        return pa.chunked_array(
            [pa.array([isinstance(node, AllOf)] * table.num_rows, type=pa.bool_())]
        )
    combine = pc.and_kleene if isinstance(node, AllOf) else pc.or_kleene
    result = _node_mask(table, node.children[0])
    for child in node.children[1:]:
        result = combine(result, _node_mask(table, child))
    return result


def condition_mask(table: pa.Table, condition: Condition) -> _Values:
    """Return the mask of ``condition`` over ``table``: ``True`` keeps a row, ``False``
    or null (unknown) drops it.

    The condition must have passed ``check_filter_condition`` against ``table``'s user
    columns; nothing is checked here.

    Args:
        table: The rows; the condition's columns are columns of it.
        condition: The checked condition.

    Returns:
        One boolean (or null) per row of ``table``.
    """
    return _node_mask(table, condition.root)


def filter_table(table: pa.Table, condition: Condition) -> pa.Table:
    """Return the rows of ``table`` whose checked condition holds, every value as it is."""
    return table.filter(
        condition_mask(table, condition), null_selection_behavior="drop"
    )


__all__: Sequence[str] = ("check_filter_condition", "condition_mask", "filter_table")
