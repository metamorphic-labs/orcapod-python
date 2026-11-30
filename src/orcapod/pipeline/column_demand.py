"""The data columns a source node's successors read, for a narrower read (ITL-1798).

A job reads each source node before any successor runs, so a column selection on the
source (ITL-1776) never reaches the source. The orchestrators compute here, from the
run's graph, which data columns a source node's successors read, and give them to the
node (``execute(read_columns=...)``), which reads only those when its source can.

The rule is deliberately narrow: the node must be a ``SourceJobNode`` whose bound
source's class reads fewer columns (``PROJECTS_COLUMNS``), and every successor in the run's graph must be a job
operator node over this one source node whose operator is exactly a
``SelectDataColumns`` or ``SelectColumns``; the node then reads the union of the data
columns they keep. Any other successor (a drop, a function node, a join, a side
effect, a subclass), or none at all, means a whole read. The projection is an
execution detail: no hash, stored path, schema, record id or stored row depends on it.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.core.operators.column_selection import SelectColumns, SelectDataColumns
from orcapod.core.streams.base import reads_as_its_class

if TYPE_CHECKING:
    from orcapod.pipeline.dag import GraphProtocol


def _kept_data_columns(successor: Any, node: Any) -> frozenset[str] | None:  # pyright: ignore[reportExplicitAny]  # any graph node
    """The data columns of ``node`` that ``successor`` keeps, or ``None`` if unknown.

    Args:
        successor: A successor of ``node`` in the run's graph.
        node: The source node.

    Returns:
        The kept data columns of a column selection directly on ``node``; ``None``
        for any other successor.
    """
    if not reads_as_its_class(successor, OperatorJobNode):
        return None
    upstreams = tuple(successor.upstreams)
    # By identity: a stream's ``==`` compares hashes, which a plan never computes.
    if len(upstreams) != 1 or upstreams[0] is not node:
        return None
    operator = successor.producer
    if type(operator) not in (SelectDataColumns, SelectColumns):
        return None
    _, data_keys = node.keys()
    return frozenset(c for c in data_keys if c in operator.columns)


def read_columns(node: Any, graph: GraphProtocol[Any]) -> frozenset[str] | None:  # pyright: ignore[reportExplicitAny]  # any graph node
    """The data columns ``node``'s successors read, or ``None``: read every column.

    Args:
        node: A source node of ``graph``.
        graph: The run's graph.

    Returns:
        The union of the data columns its successors keep, when every successor is a
        column selection directly on it; otherwise ``None``.
    """
    if not reads_as_its_class(node, SourceJobNode):
        return None
    source = node.bound_source
    if not getattr(type(source), "PROJECTS_COLUMNS", False):
        # A source that cannot read fewer columns: the run is exactly as before.
        return None
    successors = list(graph.successors(node))
    if not successors:
        return None
    demand: set[str] = set()
    for successor in successors:
        kept = _kept_data_columns(successor, node)
        if kept is None:
            return None
        demand |= kept
    tag_keys, data_keys = node.keys()
    if all(c in demand or c in tag_keys for c in data_keys):
        return None  # every data column is read
    return frozenset(demand)
