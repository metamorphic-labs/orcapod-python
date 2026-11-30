"""Lean directed acyclic graph for Orcapod pipeline topology.

Replaces `networkx.DiGraph` with a minimal, zero-dependency implementation
covering exactly the nine API shapes Orcapod requires. Backed by plain dicts
and `graphlib.TopologicalSorter` from the Python standard library.

See docs/dev/specs/2026-05-21-networkx-replacement-design.md for the full
rationale and migration map.

Example:
    >>> dag: OrcaDAG[str] = OrcaDAG()
    >>> dag.add_edge("a", "b")
    >>> dag.add_edge("b", "c")
    >>> dag.topological_sort()
    ['a', 'b', 'c']
"""

from __future__ import annotations

import heapq
import operator
from collections.abc import Callable, Collection, Hashable, Mapping, MutableMapping, Set
from graphlib import CycleError, TopologicalSorter
from inspect import getattr_static
from types import MappingProxyType
from typing import (
    Any,
    Generic,
    Iterable,
    Iterator,
    Protocol,
    TypeVar,
    cast,
    runtime_checkable,
)

from orcapod.core.identity_chains import IdentityChainsMixin, graph_key
from orcapod.errors import UndefinedGraphMembershipError

__all__ = ["Comparable", "GraphProtocol", "OrcaDAG", "CycleError"]


class Comparable(Hashable, Protocol):
    """Protocol for node types that support both hashing and ordering.

    Nodes must be hashable to serve as dict keys and must support `<`
    for deterministic topological sort via `heapq`.

    Any type that implements `__hash__` (or inherits it from `object`)
    and `__lt__` satisfies this protocol — e.g. `str`, `int`, or a
    custom dataclass with those methods defined.
    """

    def __lt__(self, other: Any) -> bool: ...


# Class-level TypeVar: only requires hashability (usable as a dict key).
NodeT = TypeVar("NodeT", bound=Hashable)
KeyT = TypeVar("KeyT", bound=Hashable)

# Method-level TypeVar for topological_sort_deterministic: additionally
# requires ordering so heapq operations are type-safe.
ComparableNodeT = TypeVar("ComparableNodeT", bound=Comparable)


@runtime_checkable
class GraphProtocol(Protocol[NodeT]):
    """Structural protocol for DAG backend implementations.

    Both ``OrcaDAG`` and ``NetworkxBackend`` satisfy this protocol, enabling
    callers to switch graph implementations via a config flag (ENG-494).

    NodeT must be ``Hashable``.  The ``topological_sort_deterministic`` method
    is not part of this protocol because it additionally requires NodeT to
    satisfy ``Comparable``; callers that need deterministic ordering should
    use ``OrcaDAG`` or ``NetworkxBackend`` directly with a comparable node type
    (e.g. ``OrcaDAG[str]``).
    """

    def add_node(self, node: NodeT, **attrs: Any) -> None: ...

    def add_edge(self, u: NodeT, v: NodeT) -> None: ...

    def node_attrs(self, node: NodeT) -> dict[str, Any]: ...

    def __contains__(self, node: object) -> bool: ...

    def __len__(self) -> int: ...

    def __iter__(self) -> Iterator[NodeT]: ...

    def nodes(self) -> Iterable[NodeT]: ...

    def edges(self) -> Iterable[tuple[NodeT, NodeT]]: ...

    def successors(self, node: NodeT) -> frozenset[NodeT]: ...

    def predecessors(self, node: NodeT) -> frozenset[NodeT]: ...

    def in_degree(self, node: NodeT) -> int: ...

    def topological_sort(self) -> list[NodeT]: ...

    def ancestors(self, node: NodeT) -> frozenset[NodeT]: ...


def node_key_in(graph: GraphProtocol[NodeT], node: NodeT) -> Hashable:
    """Use the graph's chosen key when it has one."""
    return graph._key_for(node) if isinstance(graph, OrcaDAG) else node


def operand_key_in(graph: GraphProtocol[NodeT], node: NodeT) -> Hashable:
    """Resolve a declared operand, including aliases in a projected execution DAG."""
    if isinstance(graph, OrcaDAG):
        return node if graph._key is None else graph._key(node)
    return node


def default_node_key(node: Hashable) -> Hashable:
    """Resolve explicit keys for pipeline-owned graphs."""
    return graph_key(node) if isinstance(node, IdentityChainsMixin) else node


def require_membership_key(node: object) -> None:
    """Refuse a stream, node, or invocation as a public membership operand."""
    if isinstance(node, str):
        return
    # Use static lookup to cover transparent stream wrappers without evaluating
    # any properties or asking the stream to compute an identity.
    if getattr_static(node, "_identity_chains", None) is not None:
        raise UndefinedGraphMembershipError(
            "Graph object membership is not defined yet. Access the node by label "
            "with job.nodes[label] or pipeline.nodes[label]."
        )


def keyed_dag(key: Callable[[NodeT], Hashable]) -> OrcaDAG[NodeT]:
    """Build a DAG with a caller-supplied key."""
    dag: OrcaDAG[NodeT] = OrcaDAG()
    dag._key = key
    return dag


def empty_dag_like(graph: OrcaDAG[NodeT]) -> OrcaDAG[NodeT]:
    """Build an empty subgraph with the parent graph's key resolution."""
    if graph._key is None:
        return OrcaDAG()
    return keyed_dag(graph._key_for)


def public_dag(dag: OrcaDAG[NodeT]) -> OrcaDAG[NodeT]:
    """Publish a compiled DAG with read-only topology."""
    dag._public = True
    return dag


def project_legacy_graph(
    nodes: Mapping[KeyT, NodeT],
    edges: Iterable[tuple[KeyT, KeyT]],
    legacy_key: Callable[[KeyT, NodeT], Hashable],
    *,
    prefer: Callable[[KeyT, KeyT], bool] | None = None,
) -> tuple[dict[KeyT, KeyT], dict[KeyT, None], dict[tuple[KeyT, KeyT], None]]:
    """Select legacy representatives and unique edges for execution or saving.

    Return each key's representative, the representatives in insertion order, and
    the projected edges. These are boundary data and never update the public DAG.
    """
    representatives: dict[Hashable, KeyT] = {}
    aliases: dict[KeyT, Hashable] = {}
    for key, node in nodes.items():
        identity = legacy_key(key, node)
        aliases[key] = identity
        previous = representatives.setdefault(identity, key)
        if prefer is not None and prefer(key, previous):
            representatives[identity] = key
    projected = {key: representatives[identity] for key, identity in aliases.items()}
    return (
        projected,
        dict.fromkeys(representatives.values()),
        dict.fromkeys((projected[up], projected[down]) for up, down in edges),
    )


def nodes_of(graph: GraphProtocol[NodeT]) -> Iterable[NodeT]:
    """Read every vertex of a keyed graph, including content-equal vertices."""
    if isinstance(graph, OrcaDAG):
        return graph._nodes.values()
    return graph.nodes()


def predecessors_of(graph: GraphProtocol[NodeT], node: NodeT) -> Collection[NodeT]:
    """Read adjacency without collapsing distinct keyed endpoints."""
    if isinstance(graph, OrcaDAG) and graph._key is not None:
        return graph._nodes_at(graph._predecessors[graph._key_for(node)])
    return graph.predecessors(node)


def successors_of(graph: GraphProtocol[NodeT], node: NodeT) -> Collection[NodeT]:
    """Read adjacency without collapsing distinct keyed endpoints."""
    if isinstance(graph, OrcaDAG) and graph._key is not None:
        return graph._nodes_at(graph._successors[graph._key_for(node)])
    return graph.successors(node)


def ancestors_of(graph: OrcaDAG[NodeT], node: NodeT) -> Iterable[NodeT]:
    """Read transitive adjacency without collapsing distinct keyed endpoints."""
    if graph._key is None:
        return graph.ancestors(node)
    return graph._nodes_at(graph._ancestor_keys(node))


ValueT = TypeVar("ValueT")


class NodeMap(MutableMapping[NodeT, ValueT]):
    """A mapping indexed by nodes that uses the graph's identity internally."""

    def __init__(self, graph: GraphProtocol[NodeT]) -> None:
        self._graph = graph
        self._entries: dict[Hashable, tuple[NodeT, ValueT]] = {}

    def __getitem__(self, node: NodeT) -> ValueT:
        return self._entries[node_key_in(self._graph, node)][1]

    def __setitem__(self, node: NodeT, value: ValueT) -> None:
        self._entries[node_key_in(self._graph, node)] = (node, value)

    def __delitem__(self, node: NodeT) -> None:
        del self._entries[node_key_in(self._graph, node)]

    def __iter__(self) -> Iterator[NodeT]:
        return (node for node, _ in self._entries.values())

    def __len__(self) -> int:
        return len(self._entries)


class NodeSet(Set[NodeT]):
    """Read-only set of nodes with membership determined by graph keys."""

    def __init__(
        self,
        nodes: Mapping[Hashable, NodeT],
        key: Callable[[NodeT], Hashable],
    ) -> None:
        self._nodes = nodes
        self._key = key

    def __contains__(self, node: object) -> bool:
        return self._contains_node(node)

    def _contains_node(self, node: object) -> bool:
        try:
            return self._key(cast(NodeT, node)) in self._nodes
        except (KeyError, TypeError):
            return False

    def __iter__(self) -> Iterator[NodeT]:
        return iter(self._nodes.values())

    def __len__(self) -> int:
        return len(self._nodes)

    def __le__(self, other: Set[object]) -> bool:
        if not isinstance(other, Set):
            return NotImplemented
        return len(self) <= len(other) and sum(
            self._contains_node(node) for node in other
        ) == len(self)

    def __ge__(self, other: Set[object]) -> bool:
        if not isinstance(other, Set):
            return NotImplemented
        return all(self._contains_node(node) for node in other)

    def __lt__(self, other: Set[object]) -> bool:
        if not isinstance(other, Set):
            return NotImplemented
        return len(self) < len(other) and self <= other

    def __gt__(self, other: Set[object]) -> bool:
        if not isinstance(other, Set):
            return NotImplemented
        return len(self) > len(other) and self >= other

    @classmethod
    def _from_iterable(cls, it: Iterable[NodeT]) -> NodeSet[NodeT]:
        def key(node: NodeT) -> Hashable:
            return (
                (IdentityChainsMixin, id(node))
                if isinstance(node, IdentityChainsMixin)
                else node
            )

        return cls({key(node): node for node in it}, key)


class PublicNodeView(Set[NodeT]):
    """Expose dict-key collection operations over the compiled vertices."""

    def __init__(
        self,
        nodes: dict[Hashable, NodeT],
        attrs: Mapping[Hashable, dict[str, Any]],
        contains: Callable[[object], bool],
    ) -> None:
        self._nodes = nodes
        self._attrs = attrs
        self._contains = contains

    def __contains__(self, node: object) -> bool:
        return self._contains(node)

    def __iter__(self) -> Iterator[NodeT]:
        return iter(self._nodes.values())

    def __len__(self) -> int:
        return len(self._nodes)

    def __reversed__(self) -> Iterator[NodeT]:
        return (self._nodes[key] for key in reversed(self._nodes))

    def __repr__(self) -> str:
        return f"dict_keys({list(self)!r})"

    def _node_attrs(self) -> dict[NodeT, dict[str, Any]]:
        # Hash vertices only for public operations that used dict keys on main.
        return {node: self._attrs[key] for key, node in self._nodes.items()}

    @property
    def mapping(self) -> Mapping[NodeT, dict[str, Any]]:
        """Return a read-only mapping from vertices to their attribute dictionaries."""
        return MappingProxyType(self._node_attrs())

    @staticmethod
    def _operand(other: object) -> object:
        if isinstance(other, PublicNodeView):
            return other._node_attrs().keys()
        return other

    def __and__(self, other: Iterable[object]) -> set[NodeT]:
        return operator.and_(self._node_attrs().keys(), self._operand(other))

    __rand__ = __and__

    def __or__(self, other: Iterable[object]) -> set[object]:
        return operator.or_(self._node_attrs().keys(), self._operand(other))

    __ror__ = __or__

    def __sub__(self, other: Iterable[object]) -> set[NodeT]:
        return operator.sub(self._node_attrs().keys(), self._operand(other))

    def __rsub__(self, other: Iterable[object]) -> set[object]:
        return operator.sub(self._operand(other), self._node_attrs().keys())

    def __xor__(self, other: Iterable[object]) -> set[object]:
        return operator.xor(self._node_attrs().keys(), self._operand(other))

    __rxor__ = __xor__

    def __eq__(self, other: object) -> bool:
        return operator.eq(self._node_attrs().keys(), self._operand(other))

    def __le__(self, other: Set[object]) -> bool:
        return self._node_attrs().keys() <= cast("Set[object]", self._operand(other))

    def __lt__(self, other: Set[object]) -> bool:
        return self._node_attrs().keys() < cast("Set[object]", self._operand(other))

    def __ge__(self, other: Set[object]) -> bool:
        return self._node_attrs().keys() >= cast("Set[object]", self._operand(other))

    def __gt__(self, other: Set[object]) -> bool:
        return self._node_attrs().keys() > cast("Set[object]", self._operand(other))

    def isdisjoint(self, other: Iterable[object]) -> bool:
        return self._node_attrs().keys().isdisjoint(other)


class OrcaDAG(Generic[NodeT]):
    """Minimal directed acyclic graph for Orcapod pipeline topology.

    Covers exactly the operations Orcapod needs — DAG construction, node
    attribute storage, basic traversal, and topological sort.  No external
    dependencies; backed entirely by plain dicts and stdlib `graphlib`.

    Satisfies ``GraphProtocol[NodeT]`` for any hashable NodeT.

    Args:
        NodeT: The node type.  Must be hashable (used as a dict key).
            To call `topological_sort_deterministic`, NodeT must additionally
            satisfy `Comparable` (support `<` ordering).
    """

    def __init__(self) -> None:
        self._key: Callable[[NodeT], Hashable] | None = None
        self._public = False
        self._nodes: dict[Hashable, NodeT] = {}
        self._pipeline_node_keys: dict[int, Hashable] = {}
        self._attrs: dict[Hashable, dict[str, Any]] = {}
        self._successors: dict[Hashable, dict[Hashable, None]] = {}
        self._predecessors: dict[Hashable, dict[Hashable, None]] = {}
        self._in_degree: dict[Hashable, int] = {}

    def _key_for(self, node: NodeT) -> Hashable:
        """Return the identity used for this node in the graph."""
        if self._key is None:
            return node
        if self._public and isinstance(node, str):
            raise KeyError("Pass a DAG vertex object. Look up nodes by label first.")
        if self._public or isinstance(node, IdentityChainsMixin):
            return self._pipeline_node_keys[id(node)]
        return self._key(node)

    def _nodes_at(self, keys: Iterable[Hashable]) -> tuple[NodeT, ...]:
        return tuple(self._nodes[key] for key in keys)

    # ------------------------------------------------------------------
    # Construction
    # ------------------------------------------------------------------

    def add_node(self, node: NodeT, **attrs: Any) -> None:
        """Add *node* if not already present, optionally setting attributes.

        Safe to call multiple times; subsequent calls with the same node do
        not overwrite existing attributes unless new ones are passed.

        Args:
            node: The node to add.
            **attrs: Attribute key/value pairs to store on the node.

        Raises:
            TypeError: If the DAG has been published by a pipeline.
        """
        if self._public:
            raise TypeError("Pipeline DAG topology is read-only. Use the pipeline API.")
        key = node if self._key is None else self._key(node)
        if key not in self._attrs:
            self._nodes[key] = node
            if self._key is not None:
                self._pipeline_node_keys[id(node)] = key
            self._attrs[key] = {}
            self._successors[key] = {}
            self._predecessors[key] = {}
            self._in_degree[key] = 0
        if attrs:
            self._attrs[key].update(attrs)

    def add_edge(self, u: NodeT, v: NodeT) -> None:
        """Add a directed edge from *u* to *v*.

        Both nodes are implicitly added if not already present.  Adding an
        edge that already exists is a no-op (idempotent).

        Args:
            u: Source node.
            v: Target node.

        Raises:
            TypeError: If the DAG has been published by a pipeline.
        """
        self.add_node(u)
        self.add_node(v)
        upstream, downstream = self._key_for(u), self._key_for(v)
        if downstream not in self._successors[upstream]:
            self._successors[upstream][downstream] = None
            self._predecessors[downstream][upstream] = None
            self._in_degree[downstream] += 1

    # ------------------------------------------------------------------
    # Node attribute access
    # ------------------------------------------------------------------

    def node_attrs(self, node: NodeT) -> dict[str, Any]:
        """Return the mutable attribute dict for *node*.

        The returned dict is live — mutations are reflected in the graph.

        Args:
            node: The node whose attributes to access.

        Returns:
            Mutable attribute dict for the node.

        Raises:
            KeyError: If *node* is not in the graph.
        """
        return self._attrs[self._key_for(node)]

    # ------------------------------------------------------------------
    # Membership and sizing
    # ------------------------------------------------------------------

    def __contains__(self, node: object) -> bool:
        if self._key is None:
            return node in self._attrs
        if self._contains_node(node):
            return True
        if self._public:
            require_membership_key(node)
        return False

    def _contains_node(self, node: object) -> bool:
        """Test internal membership without calling the public API."""
        try:
            return self._key_for(cast(NodeT, node)) in self._attrs
        except (KeyError, TypeError):
            return False

    def __len__(self) -> int:
        return len(self._attrs)

    def __iter__(self) -> Iterator[NodeT]:
        """Iterate over all nodes (insertion order)."""
        return iter(self._nodes.values())

    # ------------------------------------------------------------------
    # Traversal
    # ------------------------------------------------------------------

    def nodes(self) -> Iterable[NodeT]:
        """Return an iterable over all nodes in insertion order.

        Returns:
            Iterable of all nodes.
        """
        if self._public:
            return PublicNodeView(self._nodes, self._attrs, self.__contains__)
        if self._key is None:
            return cast("Iterable[NodeT]", self._nodes.keys())
        return NodeSet(self._nodes, self._key_for)

    def _snapshot(self, keys: Iterable[Hashable]) -> frozenset[NodeT]:
        if self._key is None:
            return frozenset(cast("Iterable[NodeT]", keys))
        return frozenset(self._nodes[key] for key in keys)

    def edges(self) -> Iterator[tuple[NodeT, NodeT]]:
        """Iterate over all (source, target) edge pairs.

        Yields:
            The source and target objects for each directed edge.
        """
        if self._key is None:
            # The source comes from vertex registration, and the target from
            # the first insertion of this edge, as in an object-keyed DAG.
            for up, successors in self._successors.items():
                for down in successors:
                    yield cast(NodeT, up), cast(NodeT, down)
            return
        for up, successors in self._successors.items():
            for down in successors:
                yield self._nodes[up], self._nodes[down]

    def successors(self, node: NodeT) -> frozenset[NodeT]:
        """Return the immediate successors (outgoing neighbours) of *node*.

        Returns a read-only snapshot so callers cannot mutate internal
        graph state through the returned value.

        Args:
            node: The source node.

        Returns:
            Read-only set of nodes that *node* has a directed edge to.

        Raises:
            KeyError: If *node* is not in the graph.
        """
        return self._snapshot(self._successors[self._key_for(node)])

    def predecessors(self, node: NodeT) -> frozenset[NodeT]:
        """Return the immediate predecessors (incoming neighbours) of *node*.

        Returns a read-only snapshot so callers cannot mutate internal
        graph state through the returned value.

        Args:
            node: The target node.

        Returns:
            Read-only set of nodes that have a directed edge to *node*.

        Raises:
            KeyError: If *node* is not in the graph.
        """
        return self._snapshot(self._predecessors[self._key_for(node)])

    def in_degree(self, node: NodeT) -> int:
        """Return the number of incoming edges for *node*.

        Args:
            node: The node to query.

        Returns:
            Count of edges pointing into *node*.

        Raises:
            KeyError: If *node* is not in the graph.
        """
        return self._in_degree[self._key_for(node)]

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _build_predecessor_dict(self) -> dict[Hashable, tuple[Hashable, ...]]:
        """Build the predecessor mapping required by TopologicalSorter.

        Returns:
            Mapping of each node to its predecessors in edge insertion order.
        """
        return {node: tuple(preds) for node, preds in self._predecessors.items()}

    # ------------------------------------------------------------------
    # Ordering
    # ------------------------------------------------------------------

    def topological_sort(self) -> list[NodeT]:
        """Return nodes in a valid topological order.

        Uses `graphlib.TopologicalSorter` (Python stdlib), whose order follows
        node and edge insertion. Use `topological_sort_deterministic` for an
        order independent of how the graph was built.

        Returns:
            List of nodes in topological order (sources before dependents).

        Raises:
            graphlib.CycleError: If the graph contains a cycle.
        """
        ts = TopologicalSorter(self._build_predecessor_dict())
        if self._key is None:
            return list(cast("Iterator[NodeT]", ts.static_order()))
        return [self._nodes[key] for key in ts.static_order()]

    def topological_sort_deterministic(
        self: "OrcaDAG[ComparableNodeT]",
    ) -> list[ComparableNodeT]:
        """Return nodes in a deterministic topological order.

        Implements Kahn's algorithm with a min-heap frontier so that the
        output ordering is stable across runs and Python versions.

        This method is type-gated: it is only callable on an `OrcaDAG`
        whose node type satisfies `Comparable` (supports `<`).  Graphs
        whose nodes are only `Hashable` — e.g. `OrcaDAG[GraphNode]` —
        must use `topological_sort` instead.

        This is a direct port of the existing Kahn's implementation already
        present in `graph.py` (`_compute_pipeline_snapshot_hash`), moved
        here so it lives alongside the graph abstraction it operates on.

        Returns:
            List of nodes in deterministic topological order.

        Raises:
            graphlib.CycleError: If the graph contains a cycle.
        """
        in_deg = dict(self._in_degree)
        frontier = [cast(Comparable, key) for key, d in in_deg.items() if d == 0]
        heapq.heapify(frontier)
        ordered: list[ComparableNodeT] = []

        while frontier:
            key = heapq.heappop(frontier)
            successors = self._successors[key]
            if self._key is None:
                ordered.append(cast(ComparableNodeT, key))
                next_keys = sorted(cast("Iterable[Comparable]", successors))
            else:
                ordered.append(self._nodes[key])
                next_keys = cast("Iterable[Comparable]", successors)
            for successor in next_keys:
                in_deg[successor] -= 1
                if in_deg[successor] == 0:
                    heapq.heappush(frontier, successor)

        if len(ordered) != len(self._attrs):
            # Kahn's detected a cycle (unprocessed nodes remain). Delegate to
            # TopologicalSorter so the raised CycleError has its .cycle
            # attribute (args[1]) populated with the offending nodes — the
            # same information callers get from topological_sort().
            list(
                TopologicalSorter(self._build_predecessor_dict()).static_order()
            )  # raises CycleError
            raise AssertionError("unreachable")  # pragma: no cover

        return ordered

    def ancestors(self, node: NodeT) -> frozenset[NodeT]:
        """Return all transitive predecessors of *node* via BFS.

        Args:
            node: The node whose ancestors to find.

        Returns:
            Read-only set of all nodes from which there is a directed path to
            *node*. Empty if *node* is a source (no incoming edges).

        Raises:
            KeyError: If *node* is not in the graph.
        """
        return self._snapshot(self._ancestor_keys(node))

    def _ancestor_keys(self, node: NodeT) -> set[Hashable]:
        key = self._key_for(node)
        if key not in self._predecessors:
            raise KeyError(node)
        visited: set[Hashable] = set()
        queue = list(self._predecessors[key])
        while queue:
            n = queue.pop()
            if n not in visited:
                visited.add(n)
                queue.extend(self._predecessors[n])
        return visited
