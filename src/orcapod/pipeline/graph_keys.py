"""Keys of a compiled pipeline graph (ITL-1848).

A pipeline or job records its captures under capture keys (the content hash of a
bound capture, the name-based hash of an unbound one), as before. Its compiled
graph holds each node under the node's node hash instead, or, for a node that has
none (a custom operator, and anything downstream of one), under ``legacy:`` and its
capture key. A graph loaded from a file keys every node by ``legacy:`` and its saved
key until saved files record node hashes (ITL-1864).

The two keys are one to one: one capture key is one node, and a node hash is unique
within a pipeline. Two distinct nodes with one node hash are refused, never told
apart by a tie-break.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any, TypeVar

from orcapod.core.identity_chains import noting_undefined_identity
from orcapod.errors import InconsistentSourceError

LEGACY_KEY_PREFIX = "legacy:"

_V = TypeVar("_V")


def legacy_graph_key(capture_key: str) -> str:
    """The graph key of a node that has no node hash, or of a loaded node."""
    return f"{LEGACY_KEY_PREFIX}{capture_key}"


def is_legacy_graph_key(graph_key: str) -> bool:
    """Whether *graph_key* is a capture key under ``legacy:``, not a node hash."""
    return graph_key.startswith(LEGACY_KEY_PREFIX)


def compiled_graph_key(node: Any, capture_key: str) -> str:
    """The key a compiled graph holds *node* under.

    Args:
        node: A compiled node.
        capture_key: The key its capture was recorded under.

    Returns:
        The node's node hash as text, or ``legacy:<capture key>`` when the node has
        no node hash in this step.
    """
    with noting_undefined_identity() as undefined:
        try:
            return node.node_hash().to_string()
        except ValueError:
            if not undefined:
                raise
    return legacy_graph_key(capture_key)


def defined_node_hash(node: Any) -> str | None:
    """A node's node hash, where it is defined.

    Used where nodes are compared by node hash (a loaded file, a compiled DAG).

    Returns:
        The node hash as text, or ``None`` for a node whose identity cannot be read
        (a read-only loaded node without its pod, a custom operator).
    """
    try:
        return node.node_hash().to_string()
    except (ValueError, TypeError, KeyError, AttributeError, RuntimeError):
        return None


def shared_graph_keys(
    keys: Mapping[str, str | None],
) -> list[tuple[str, str, str]]:
    """Find distinct capture keys that share one graph key.

    Args:
        keys: Capture key to graph key (``None`` for a node without one, never
            shared).

    Returns:
        ``(graph key, first capture key, second capture key)`` for each capture key
        whose graph key an earlier one already holds, in the mapping's order.
    """
    holder: dict[str, str] = {}
    shared: list[tuple[str, str, str]] = []
    for capture_key, graph_key in keys.items():
        if graph_key is None:
            continue
        first = holder.setdefault(graph_key, capture_key)
        if first != capture_key:
            shared.append((graph_key, first, capture_key))
    return shared


def rekeyed(mapping: Mapping[str, _V], keys: Mapping[str, str]) -> dict[str, _V]:
    """Re-key *mapping* through *keys*, keeping its order; unknown keys stay as given."""
    return {keys.get(key, key): value for key, value in mapping.items()}


def rekeyed_edges(
    edges: Iterable[tuple[str, str]], keys: Mapping[str, str]
) -> list[tuple[str, str]]:
    """Re-key an edge list through *keys*, keeping its order."""
    return [(keys.get(up, up), keys.get(down, down)) for up, down in edges]


def shared_node_hash_error(first: Any, second: Any) -> InconsistentSourceError:
    """The refusal of two distinct nodes with one node hash (rule iii).

    Args:
        first: The node already held.
        second: The other node.
    """
    return InconsistentSourceError(
        f"Nodes {getattr(first, 'label', first)!r} and "
        f"{getattr(second, 'label', second)!r} are two distinct nodes with one node "
        "hash. A node hash is unique within a pipeline (ITL-1559): give the slots "
        "different names, or build the pipeline again with this version of Orcapod."
    )
