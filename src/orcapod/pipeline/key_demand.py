"""The join keys a source node's successor reads, for a key-restricted read (ITL-2256).

A job joins a large keyed table with a small input (a node's stored results, a short
list of units) by reading every row of the table, although only the rows whose join
keys the small input holds can be matched. The orchestrators decide here, from the
run's graph, which source nodes may instead be read after the join's other input is
complete, restricted to the key tuples that input holds
(``SourceProtocol.restricted_to_keys``).

The rule is deliberately narrow:

- the node is a ``SourceJobNode`` the run does not hold, whose bound source's class
  opts in to key restriction (a SpiralDB table whose record IDs are guaranteed unique,
  without ``limit`` or ``max_rows``, today);
- its one successor in the run's graph is a job operator node of exactly ``Join`` with
  two inputs, the other of which does not depend on this node (it is read first) and
  is not itself such a node (neither would be read first);
- the two inputs share at least one tag column, and every shared tag column has a type
  whose values SpiralDB matches exactly as Orcapod's join does (an integer, a string, a
  binary, a boolean, a date or a microsecond timestamp; never a float, whose ``0.0`` and
  ``-0.0`` the join matches, a logical type, a list or a struct).

When the join's other input is complete, its key tuples decide (``key_tuples``): at
most ``MAX_KEY_ROWS`` rows and ``MAX_KEY_TUPLES`` distinct tuples without a null (a
null key matches nothing) push the restriction; anything else reads the table whole,
as before. Only the join's edge gets the restricted rows: the source node's own output
is still its whole read, made from the same snapshot when first read.

The restricted read is an execution detail: the join's rows, record ids, system tags,
hashes and stored rows are those of the whole read, and no hash, saved config, source
``condition`` or ``RunSummary`` holds the restriction. Polars orders a join's rows by
its inputs' sizes, so the order the join's rows come out in can differ; a join promises
no row order. ``SyncPipelineOrchestrator(join_key_pushdown=False)`` and
``AsyncPipelineOrchestrator(join_key_pushdown=False)`` turn it off.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, NamedTuple

import pyarrow as pa

from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.core.operators.join import Join
from orcapod.core.streams.base import reads_as_its_class, typed_zero_row_table
from orcapod.utils import arrow_utils

if TYPE_CHECKING:
    from orcapod.pipeline.dag import GraphProtocol

MAX_KEY_TUPLES = 256
"""A conservative tuple cap below the measured sync break-even (ITL-2256, see
``docs/dev/specs/itl-2256-incremental-operator-views.md``, "Measurement"). Each
additional tuple may add a point range to the scan plan."""

MAX_KEY_ROWS = 65536
"""The most rows of the join's other input whose keys are pushed. The async route
holds that input's rows until it decides, so this bounds what it holds; more rows
read the source whole, as before, the rows passed on as they come."""


class KeyPushdown(NamedTuple):
    """A source node that may be read restricted to its join's key tuples.

    Attributes:
        join: The ``Join`` job node, the source node's one successor.
        other: The join's other input node, read before the source node.
        columns: The shared tag columns, in name order.
    """

    join: Any  # pyright: ignore[reportExplicitAny]  # a graph node
    other: Any  # pyright: ignore[reportExplicitAny]  # a graph node
    columns: tuple[str, ...]


def exact_key_type(arrow_type: pa.DataType) -> bool:
    """Whether SpiralDB matches values of ``arrow_type`` as a join matches them.

    An integer, a string, a binary, a boolean, a date or a microsecond timestamp: a
    value equals another exactly when their bits do. A float (``0.0`` and ``-0.0``,
    the NaNs), a logical (extension) type and a nested type are never pushed.
    """
    if isinstance(arrow_type, pa.ExtensionType):
        return False
    if pa.types.is_timestamp(arrow_type):
        return arrow_type.unit == "us"
    return (
        pa.types.is_integer(arrow_type)
        or pa.types.is_string(arrow_type)
        or pa.types.is_large_string(arrow_type)
        or pa.types.is_binary(arrow_type)
        or pa.types.is_large_binary(arrow_type)
        or pa.types.is_boolean(arrow_type)
        or pa.types.is_date32(arrow_type)
    )


def _candidate(
    node: Any,  # pyright: ignore[reportExplicitAny]  # a graph node
    graph: GraphProtocol[Any],
    held_ids: set[int],
) -> tuple[Any, Any] | None:  # pyright: ignore[reportExplicitAny]  # graph nodes
    """The join and its other input, when ``node`` is a source node that may be
    restricted (every rule but the keys'); otherwise ``None``."""
    if id(node) in held_ids or not reads_as_its_class(node, SourceJobNode):
        return None
    source = node.bound_source
    if source is None:
        return None
    can_restrict = type(source).__dict__.get("_can_restrict_to_keys")
    if (
        can_restrict is None
        or not reads_as_its_class(source, type(source))
        or not can_restrict(source)
    ):
        return None
    successors = list(graph.successors(node))
    if len(successors) != 1:
        return None
    join = successors[0]
    if (
        id(join) in held_ids
        or not reads_as_its_class(join, OperatorJobNode)
        or type(join.producer) is not Join
    ):
        return None
    upstreams = tuple(join.upstreams)
    # By identity: a stream's ``==`` compares hashes, which a plan never computes.
    if len(upstreams) != 2 or sum(u is node for u in upstreams) != 1:
        return None
    other = upstreams[1] if upstreams[0] is node else upstreams[0]
    if other not in graph or node in graph.ancestors(other):
        return None
    return join, other


def _shared_exact_keys(node: Any, other: Any) -> tuple[str, ...] | None:  # pyright: ignore[reportExplicitAny]  # graph nodes
    """The tag columns ``node`` and ``other`` share, in name order, when each has a
    type ``exact_key_type`` accepts in ``node``'s rows; otherwise ``None``."""
    shared = sorted(set(node.keys()[0]) & set(other.keys()[0]))
    if not shared:
        return None
    zero_rows = typed_zero_row_table(node)
    if zero_rows is None:
        return None
    for name in shared:
        if name not in zero_rows.column_names:
            return None
        if not exact_key_type(zero_rows.schema.field(name).type):
            return None
    return tuple(shared)


def plan_key_pushdowns(
    graph: GraphProtocol[Any],
    held: Iterable[Any] = (),  # pyright: ignore[reportExplicitAny]  # graph nodes
) -> dict[Any, KeyPushdown]:  # pyright: ignore[reportExplicitAny]  # graph nodes
    """The source nodes of ``graph`` that may be read restricted to their join's keys.

    Decided from the graph, the classes and the declared types alone, never from rows.

    Args:
        graph: The run's graph.
        held: The nodes the run holds rather than runs.

    Returns:
        Each such source node, with its join, the join's other input and the keys.
    """
    held_ids = {id(node) for node in held}
    candidates: dict[Any, tuple[Any, Any]] = {}  # pyright: ignore[reportExplicitAny]  # graph nodes
    for node in graph.topological_sort():
        found = _candidate(node, graph, held_ids)
        if found is not None:
            candidates[node] = found
    plan: dict[Any, KeyPushdown] = {}  # pyright: ignore[reportExplicitAny]  # graph nodes
    for node, (join, other) in candidates.items():
        if other in candidates:
            # Both inputs of the join could be restricted: neither is read first.
            continue
        try:
            columns = _shared_exact_keys(node, other)
        except Exception:  # noqa: BLE001  # the run's own read raises it, in the node's turn
            columns = None
        if columns is not None:
            plan[node] = KeyPushdown(join, other, columns)
    return plan


def key_tuples(
    table: pa.Table, columns: tuple[str, ...], source_types: pa.Schema
) -> list[tuple[object, ...]] | None:
    """The distinct key tuples of the join's other input, when they may be pushed.

    Args:
        table: The other input's table (its user columns at least).
        columns: The join's shared tag columns, in name order.
        source_types: The source node's schema, which holds each column's type.

    Returns:
        The distinct tuples without a null, in no particular order; ``None`` (read the
        source whole) when the input holds more than ``MAX_KEY_ROWS`` rows, more than
        ``MAX_KEY_TUPLES`` distinct tuples, no tuple without a null, or a column whose
        type is not the source's (the join itself then decides, as before). Also
        returns ``None`` when a value cannot be represented in the restriction.
    """
    if table.num_rows > MAX_KEY_ROWS:
        return None
    for name in columns:
        if name not in table.column_names:
            return None
        mine = arrow_utils.normalize_to_large_types(table.schema.field(name).type)
        theirs = arrow_utils.normalize_to_large_types(source_types.field(name).type)
        if mine != theirs:
            return None
    try:
        keys = table.select(list(columns)).drop_null()
        if keys.num_rows == 0:
            return None
        distinct = keys.group_by(list(columns), use_threads=False).aggregate([])
        if distinct.num_rows > MAX_KEY_TUPLES:
            return None
        lists = [distinct.column(name).to_pylist() for name in columns]
    except (pa.ArrowException, OverflowError, ValueError, TypeError, KeyError):
        # Arrow can hold dates and timestamps that Python cannot represent.
        return None
    return list(zip(*lists, strict=True))
