"""The exact check of ``col(c).in_ranges`` after a read (ITL-2245).

A ``RangeMembership`` keeps a row when its prefix (its values of the ``by`` columns) is
one of the node's prefixes and its value of the ranged column lies in one of that
prefix's windows. Both the SpiralDB scan (``connector._RangeCheck``) and the mask of a
``PollingSource``'s restriction (``filter_mask``) apply it with ``window_mask``. Each
works out the prefix of every row its own way, and compares the ranged column by its
stored order value (``order_values``, ``bound_values``): an integer as it is, a date or
timestamp as its stored count, never as a Python value.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date, datetime
from typing import Any

import numpy as np
import numpy.typing as npt
import pyarrow as pa
import pyarrow.compute as pc

from orcapod.types.condition import RangeClosed, RangeMembership, timestamp_count

_EPOCH = date(1970, 1, 1)
_MILLISECONDS_PER_DAY = 86_400_000


def _order_type(arrow_type: pa.DataType) -> pa.DataType:
    """Return the integer type whose values order a column of ``arrow_type`` as stored."""
    if pa.types.is_integer(arrow_type):
        return arrow_type
    if pa.types.is_date32(arrow_type):
        return pa.int32()
    if pa.types.is_date64(arrow_type) or pa.types.is_timestamp(arrow_type):
        return pa.int64()
    raise TypeError(f"no window order for {arrow_type}")  # pragma: no cover


def order_values(
    values: pa.Array[Any] | pa.ChunkedArray[Any],
) -> tuple[npt.NDArray[Any], npt.NDArray[np.bool_]]:
    """Return a column's values in their stored order, and where they are not null.

    Args:
        values: An integer, date or timestamp column.

    Returns:
        The values as integers (a null as 0) and the validity of each.
    """
    if isinstance(values, pa.ChunkedArray):
        values = values.combine_chunks()
    compute: Any = pc
    valid = np.asarray(compute.is_valid(values).to_numpy(zero_copy_only=False))
    integers = values.cast(_order_type(values.type))
    filled = compute.fill_null(integers, 0)
    return np.asarray(filled.to_numpy(zero_copy_only=False)), valid


def bound_values(bounds: Sequence[object], arrow_type: pa.DataType) -> npt.NDArray[Any]:
    """Return window ends in the stored order of a column of ``arrow_type``.

    Each end has passed the restriction's check against the column
    (``check_value_for_column``, exactly), so the column holds it exactly.

    Args:
        bounds: The ends: ``int``, ``datetime.date`` or ``datetime.datetime`` values.
        arrow_type: The column's type: an integer, date or timestamp.
    """
    order = _order_type(arrow_type)
    if pa.types.is_timestamp(arrow_type):
        assert isinstance(arrow_type, pa.TimestampType)
        counts: list[object] = [
            timestamp_count(bound, arrow_type)
            for bound in bounds
            if isinstance(bound, datetime)
        ]
    elif pa.types.is_date(arrow_type):
        days = [(bound - _EPOCH).days for bound in bounds if isinstance(bound, date)]
        counts = (
            [day * _MILLISECONDS_PER_DAY for day in days]
            if pa.types.is_date64(arrow_type)
            else list(days)
        )
    else:
        counts = list(bounds)
    if len(counts) != len(bounds):  # pragma: no cover - checked before
        raise TypeError(f"window ends {list(bounds)!r} do not fit {arrow_type}")
    return np.asarray(pa.array(counts, type=order).to_numpy(zero_copy_only=False))


def windows_by_prefix(
    node: RangeMembership,
) -> list[tuple[tuple[object, ...], list[object], list[object]]]:
    """Return each prefix of ``node`` with the low and high ends of its windows.

    The node holds its rows sorted by prefix, then by low end, the windows of one
    prefix merged, so each prefix's windows are consecutive, sorted and disjoint.

    Returns:
        Per prefix, in the node's order: its ``by`` values, its lows and its highs.
    """
    width = len(node.by)
    groups: list[tuple[tuple[object, ...], list[object], list[object]]] = []
    for row in node.rows:
        prefix = tuple(row[:width])
        if not groups or groups[-1][0] != prefix:
            groups.append((prefix, [], []))
        groups[-1][1].append(row[width])
        groups[-1][2].append(row[width + 1])
    return groups


def window_positions(
    prefix: npt.NDArray[np.int64],
    values: npt.NDArray[Any],
    valid: npt.NDArray[np.bool_],
    windows: Sequence[tuple[npt.NDArray[Any], npt.NDArray[Any]]],
    closed: RangeClosed,
) -> npt.NDArray[np.int64]:
    """Return the window each row's value lies in, or -1 for none.

    Windows are numbered in order, prefix after prefix: the first window of prefix
    ``p`` is the sum of the windows of the prefixes before it.

    Args:
        prefix: Each row's prefix, an index into ``windows``; negative for a row whose
            prefix has no window (or whose prefix holds a null).
        values: Each row's value of the ranged column, in stored order
            (``order_values``).
        valid: Where ``values`` is not null; a null is in no window.
        windows: Per prefix, the low and high ends of its windows (``bound_values``),
            sorted by low end, disjoint (as ``in_ranges`` merges them).
        closed: Which ends a window includes.

    Returns:
        One window number per row, -1 where the row is in no window.
    """
    result = np.full(len(values), -1, dtype=np.int64)
    rows = np.nonzero(valid & (prefix >= 0))[0]
    if not len(rows):
        return result
    offsets = np.cumsum([0, *(len(lows) for lows, _ in windows)])
    groups = prefix[rows]
    order = np.argsort(groups, kind="stable")
    rows, groups = rows[order], groups[order]
    starts = np.flatnonzero(np.r_[True, groups[1:] != groups[:-1]])
    ends = np.r_[starts[1:], len(rows)]
    # A row is in the last window whose low end it reaches, if below its high end.
    side = "right" if closed in ("left", "both") else "left"
    for start, end in zip(starts.tolist(), ends.tolist(), strict=True):
        group = int(groups[start])
        lows, highs = windows[group]
        at = rows[start:end]
        value = values[at]
        index = np.searchsorted(lows, value, side=side) - 1
        inside = index >= 0
        high = highs[np.where(inside, index, 0)]
        below = value <= high if closed in ("both", "right") else value < high
        result[at] = np.where(inside & below, offsets[group] + index, -1)
    return result


def window_mask(
    prefix: npt.NDArray[np.int64],
    values: npt.NDArray[Any],
    valid: npt.NDArray[np.bool_],
    windows: Sequence[tuple[npt.NDArray[Any], npt.NDArray[Any]]],
    closed: RangeClosed,
) -> npt.NDArray[np.bool_]:
    """Return where each row's value lies in a window of its prefix
    (``window_positions`` is not -1)."""
    return window_positions(prefix, values, valid, windows, closed) >= 0
