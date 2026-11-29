"""Resolve operator argument positions from the dependency graph."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, TypeVar

_T = TypeVar("_T")


def operator_inputs(node: Any, predecessors: Sequence[_T]) -> list[_T]:
    """Read a Join's positional operands, including repeated uses of one edge.

    The graph keeps a single dependency edge between two nodes. The node keeps
    their argument positions, which also align with the input pipeline hashes
    that Join uses to assign canonical positions.
    """
    from orcapod.core.operators.join import Join

    positions = {id(upstream): i for i, upstream in enumerate(node.upstreams)}
    if isinstance(getattr(node, "producer", None), Join):
        by_id = {id(predecessor): predecessor for predecessor in predecessors}
        if by_id.keys() == positions.keys():
            return [by_id[id(upstream)] for upstream in node.upstreams]
    return sorted(
        predecessors, key=lambda predecessor: positions.get(id(predecessor), 0)
    )
