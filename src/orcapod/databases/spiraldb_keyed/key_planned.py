"""Reading a SpiralDB keyed table in key-planned pieces (ITL-2026).

SpiralDB answers each read request within a memory budget. A keyed table written in
many writes over overlapping keys can need more than that budget for one scan of its
wide columns: SpiralDB then refuses the read (``Scandal:BudgetExceeded``), often after
handing out some rows, or before any row while it plans a scan of many key ranges
(ITL-2319). A read of the key columns alone stays far below the budget, and so does a
read of a few keys' full rows.

``SpiralDBTable.scan_batches`` reads a table with one scan first. When SpiralDB refuses
it for its budget, the table is marked here, and that read and every later read of the
table in this process (but a read of key columns only) take the key-planned path: one scan of the key columns that match
the restriction's key-column conditions, then the full rows read piece by piece, each
piece a key range of matching keys, in key order. A refused piece is halved, and a
refused key scan is split by its key ranges (ITL-2319). The mark
holds the piece size last known to read, so a later read starts at it.

The mark is about how the table is stored, so it is kept by SpiralDB table id (stable
across versions) and shared by every connector and source over the table in this
process. It is in no hash, identity, config or saved job.
"""

from __future__ import annotations

import os
import re
from threading import Lock
from typing import Any, cast

import pyarrow as pa
import pyarrow.compute as pc

INITIAL_PIECE_ROWS = 1_024
"""The most keys a piece holds before any piece of its table was refused."""

_READ_REFUSAL_PREFIX = "External error: "
"""How the text of SpiralDB's refusal during a read starts: Arrow's stream reader
raises it (``ArrowInvalid``) for the producer's error (ITL-2319)."""

_REFUSAL_ENVELOPE = re.compile(r"\bScandal:BudgetExceeded \(message: ")
"""SpiralDB's refusal envelope, searched anywhere in the text: a refusal during a read
can be nested in another envelope (``External error: Scandal:Internal (message: ...
Producer error: External error: Scandal:BudgetExceeded (message: ...))``), and the
refusal at planning is the envelope itself (``Scandal:BudgetExceeded (message: the
Keyed scan work needs more than the request's memory budget of ...)``, spiral-sdk
0.16.82)."""

_lock = Lock()
_piece_rows: dict[str, int] = {}


def _forget_in_child() -> None:
    """In a forked child: start unmarked, under a new lock.

    The parent's lock is never taken: another thread of the parent may have held it at
    the fork, and nothing in the child would release it.
    """
    global _lock, _piece_rows
    _lock = Lock()
    _piece_rows = {}


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_forget_in_child)


def is_budget_refusal(error: BaseException, sdk_error: type[BaseException]) -> bool:
    """Return whether ``error``, or an error it was raised from, is SpiralDB's refusal of
    a read request above its memory budget.

    The refusal reaches the client in one of two shapes (ITL-2319), and nothing else is
    one, whatever its text quotes (a cast error on a value that holds the refusal's
    text is not):

    - during the read, an Arrow stream error (``pyarrow.ArrowInvalid``) whose text
      starts ``External error: `` and holds ``Scandal:BudgetExceeded (message: ``;
    - while SpiralDB plans the scan, before any batch, spiral-sdk's own error
      (``sdk_error``), raised by the scan call itself, whose text holds
      ``Scandal:BudgetExceeded (message: ``.

    An error whose text cannot be formed (its ``__str__`` raises) is not a refusal: the
    question never replaces the error being handled.

    Args:
        error: The error a read raised.
        sdk_error: spiral-sdk's error class (``spiral.SpiralError``).
    """
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, (pa.ArrowInvalid, sdk_error)):
            try:
                text = str(current)
            except Exception:  # noqa: BLE001  # an unprintable error is not a refusal
                text = ""
            if _REFUSAL_ENVELOPE.search(text) is not None and (
                isinstance(current, sdk_error) or text.startswith(_READ_REFUSAL_PREFIX)
            ):
                return True
        current = current.__cause__ or current.__context__
    return False


def mark_key_planned(table_id: str, piece_rows: int = INITIAL_PIECE_ROWS) -> None:
    """Mark the table ``table_id`` as read in key-planned pieces from now on.

    A table already marked keeps the smaller of its piece size and ``piece_rows``.

    Args:
        table_id: SpiralDB's id of the table.
        piece_rows: The most keys a piece of it is known to read.
    """
    with _lock:
        known = _piece_rows.get(table_id)
        _piece_rows[table_id] = piece_rows if known is None else min(known, piece_rows)


def key_planned_piece_rows(table_id: str) -> int | None:
    """Return the piece size of a table marked as read in key-planned pieces, or
    ``None`` for a table not marked.

    Args:
        table_id: SpiralDB's id of the table.
    """
    with _lock:
        return _piece_rows.get(table_id)


def forget_key_planned_tables() -> None:
    """Forget every mark: each table is read with one scan first again."""
    with _lock:
        _piece_rows.clear()


def piece_bounds(
    leading: pa.Array[Any] | pa.ChunkedArray[Any], start: int, stop: int, size: int
) -> list[tuple[int, int]]:
    """Split the keys ``start`` to ``stop`` into pieces, in key order.

    A piece holds at most ``size`` keys and one value of the leading key column, so its
    key range never spans the keys between two leading values.

    Args:
        leading: The leading key column of the matching keys, in key order.
        start: The first key split.
        stop: One past the last key split.
        size: The most keys a piece holds (at least 1).

    Returns:
        Each piece's first key and one past its last.
    """
    if stop <= start:
        return []
    values = leading.slice(start, stop - start)
    if isinstance(values, pa.ChunkedArray):
        values = values.combine_chunks()
    edges = [start]
    if len(values) > 1:
        compute: Any = pc
        changed = compute.not_equal(values.slice(1), values.slice(0, len(values) - 1))
        positions = compute.indices_nonzero(compute.fill_null(changed, True))
        edges.extend(
            start + 1 + position
            for position in cast("list[int]", positions.to_pylist())
        )
    edges.append(stop)
    pieces: list[tuple[int, int]] = []
    for first, end in zip(edges, edges[1:]):
        pieces.extend(
            (piece, min(piece + size, end)) for piece in range(first, end, size)
        )
    return pieces
