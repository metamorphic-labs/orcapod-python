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
from contextlib import contextmanager
from collections.abc import Hashable, KeysView
from graphlib import CycleError, TopologicalSorter
from inspect import getattr_static
from typing import (
    Any,
    Generic,
    Iterable,
    Iterator,
    Protocol,
    TypeVar,
    runtime_checkable,
)

from orcapod.errors import UndefinedGraphMembershipError
from orcapod.pipeline.graph_keys import defined_node_hash, shared_node_hash_error

__all__ = ["Comparable", "CompiledDAG", "GraphProtocol", "OrcaDAG", "CycleError"]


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
        # node → mutable attribute dict
        self._attrs: dict[NodeT, dict[str, Any]] = {}
        # node → immediate neighbours in edge insertion order
        self._successors: dict[NodeT, dict[NodeT, None]] = {}
        self._predecessors: dict[NodeT, dict[NodeT, None]] = {}
        # node → number of incoming edges (kept in sync with _predecessors)
        self._in_degree: dict[NodeT, int] = {}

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
        """
        self._store_node(node, attrs)

    def _store_node(self, node: NodeT, attrs: dict[str, Any]) -> None:
        """Store *node* and its attributes; the storage under ``add_node``."""
        if node not in self._attrs:
            self._attrs[node] = {}
            self._successors[node] = {}
            self._predecessors[node] = {}
            self._in_degree[node] = 0
        if attrs:
            self._attrs[node].update(attrs)

    def add_edge(self, u: NodeT, v: NodeT) -> None:
        """Add a directed edge from *u* to *v*.

        Both nodes are implicitly added if not already present.  Adding an
        edge that already exists is a no-op (idempotent).

        Args:
            u: Source node.
            v: Target node.
        """
        self.add_node(u)
        self.add_node(v)
        self._store_edge(u, v)

    def _store_edge(self, u: NodeT, v: NodeT) -> None:
        """Store the edge between two stored nodes; the storage under ``add_edge``."""
        if v not in self._successors[u]:
            self._successors[u][v] = None
            self._predecessors[v][u] = None
            self._in_degree[v] += 1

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
        return self._attrs[node]

    # ------------------------------------------------------------------
    # Membership and sizing
    # ------------------------------------------------------------------

    def __contains__(self, node: object) -> bool:
        return node in self._attrs

    def __len__(self) -> int:
        return len(self._attrs)

    def __iter__(self) -> Iterator[NodeT]:
        """Iterate over all nodes (insertion order)."""
        return iter(self._attrs)

    # ------------------------------------------------------------------
    # Traversal
    # ------------------------------------------------------------------

    def nodes(self) -> Iterable[NodeT]:
        """Return an iterable over all nodes in insertion order.

        Returns:
            Iterable of all nodes.
        """
        return self._attrs.keys()

    def edges(self) -> Iterable[tuple[NodeT, NodeT]]:
        """Return an iterable over all (source, target) edge pairs.

        Returns:
            Iterable of (u, v) tuples for every directed edge in the graph.
        """
        for u, successors in self._successors.items():
            for v in successors:
                yield u, v

    def successors(self, node: NodeT) -> frozenset[NodeT]:
        """Return the immediate successors (outgoing neighbours) of *node*.

        Returns a snapshot `frozenset` so callers cannot mutate internal
        graph state through the returned value.

        Args:
            node: The source node.

        Returns:
            Frozen set of nodes that *node* has a directed edge to.

        Raises:
            KeyError: If *node* is not in the graph.
        """
        return frozenset(self._successors[node])

    def predecessors(self, node: NodeT) -> frozenset[NodeT]:
        """Return the immediate predecessors (incoming neighbours) of *node*.

        Returns a snapshot `frozenset` so callers cannot mutate internal
        graph state through the returned value.

        Args:
            node: The target node.

        Returns:
            Frozen set of nodes that have a directed edge to *node*.

        Raises:
            KeyError: If *node* is not in the graph.
        """
        return frozenset(self._predecessors[node])

    def in_degree(self, node: NodeT) -> int:
        """Return the number of incoming edges for *node*.

        Args:
            node: The node to query.

        Returns:
            Count of edges pointing into *node*.

        Raises:
            KeyError: If *node* is not in the graph.
        """
        return self._in_degree[node]

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _build_predecessor_dict(self) -> dict[NodeT, tuple[NodeT, ...]]:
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
        ts: TopologicalSorter[NodeT] = TopologicalSorter(self._build_predecessor_dict())
        return list(ts.static_order())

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
        in_deg: dict[ComparableNodeT, int] = dict(self._in_degree)
        frontier: list[ComparableNodeT] = [n for n, d in in_deg.items() if d == 0]
        heapq.heapify(frontier)
        ordered: list[ComparableNodeT] = []

        while frontier:
            node: ComparableNodeT = heapq.heappop(frontier)
            ordered.append(node)
            for successor in sorted(self._successors[node]):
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
            Frozen set of all nodes from which there is a directed path to
            *node*. Empty if *node* is a source (no incoming edges).

        Raises:
            KeyError: If *node* is not in the graph.
        """
        if node not in self._predecessors:
            raise KeyError(node)
        visited: set[NodeT] = set()
        queue: list[NodeT] = list(self._predecessors[node])
        while queue:
            n = queue.pop()
            if n not in visited:
                visited.add(n)
                queue.extend(self._predecessors[n])
        return frozenset(visited)


def _is_graph_object(node: object) -> bool:
    """Whether *node* is a node, stream or pod invocation (anything with identity chains).

    Read statically, so a stream is never asked to compute anything.
    """
    return getattr_static(node, "_identity_chains", None) is not None


def _require_held(dag: CompiledDAG[Any], node: object) -> bool:
    """Answer ``in`` for a compiled DAG: a held object, or refuse any other graph object."""
    if not _is_graph_object(node):
        return node in dag._attrs  # pyright: ignore[reportPrivateUsage]  # the DAG's own vertices
    if any(vertex is node for vertex in dag._attrs):  # pyright: ignore[reportPrivateUsage]  # the DAG's own vertices
        return True
    raise UndefinedGraphMembershipError(
        "Graph object membership is not defined yet (ITL-1559): this object is not "
        "one of the DAG's own nodes. Access the node by label with job.nodes[label] "
        "or pipeline.nodes[label]."
    )


class CompiledNodeView(KeysView[NodeT]):
    """The vertices of a compiled DAG, as ``OrcaDAG.nodes()`` gives them.

    Everything is the plain ``dict_keys`` view's, delegated to it (set operations,
    comparisons, ``repr``, ``mapping``), except ``in`` with a node, stream or
    invocation that is not one of the DAG's own objects: that raises
    ``UndefinedGraphMembershipError``, as ``in`` on the DAG does.
    """

    def __init__(self, dag: CompiledDAG[NodeT]) -> None:
        super().__init__(dag._attrs)  # pyright: ignore[reportPrivateUsage]  # the DAG's own vertices
        self._dag = dag
        self._keys = dag._attrs.keys()  # pyright: ignore[reportPrivateUsage]  # the DAG's own vertices

    def __contains__(self, node: object) -> bool:
        return _require_held(self._dag, node)

    def __iter__(self) -> Iterator[NodeT]:
        return iter(self._keys)

    def __reversed__(self) -> Iterator[NodeT]:
        return reversed(self._keys)

    def __len__(self) -> int:
        return len(self._keys)

    def __repr__(self) -> str:
        return repr(self._keys)

    @property
    def mapping(self) -> Any:
        """The attribute mapping behind the view, as ``dict_keys.mapping`` gives it."""
        return self._keys.mapping

    @staticmethod
    def _plain(other: object) -> Any:
        return other._keys if isinstance(other, CompiledNodeView) else other

    def __eq__(self, other: object) -> bool:
        return self._keys == self._plain(other)

    def __ne__(self, other: object) -> bool:
        return self._keys != self._plain(other)

    def __le__(self, other: Any) -> bool:
        return self._keys <= self._plain(other)

    def __lt__(self, other: Any) -> bool:
        return self._keys < self._plain(other)

    def __ge__(self, other: Any) -> bool:
        return self._keys >= self._plain(other)

    def __gt__(self, other: Any) -> bool:
        return self._keys > self._plain(other)

    def __and__(self, other: Any) -> Any:
        return self._keys & self._plain(other)

    def __rand__(self, other: Any) -> Any:
        return self._plain(other) & self._keys

    def __or__(self, other: Any) -> Any:
        return self._keys | self._plain(other)

    def __ror__(self, other: Any) -> Any:
        return self._plain(other) | self._keys

    def __sub__(self, other: Any) -> Any:
        return self._keys - self._plain(other)

    def __rsub__(self, other: Any) -> Any:
        return self._plain(other) - self._keys

    def __xor__(self, other: Any) -> Any:
        return self._keys ^ self._plain(other)

    def __rxor__(self, other: Any) -> Any:
        return self._plain(other) ^ self._keys

    def isdisjoint(self, other: Iterable[Any]) -> bool:
        return self._keys.isdisjoint(other)

    __hash__ = None  # pyright: ignore[reportAssignmentType]  # unhashable, as dict_keys


class CompiledDAG(OrcaDAG[NodeT]):
    """The DAG a pipeline or job publishes as ``dag`` after compiling.

    The same structure and answers as ``OrcaDAG``, except membership (ITL-1559):
    ``node in dag`` and ``node in dag.nodes()`` answer ``True`` for the DAG's own
    node objects and raise ``UndefinedGraphMembershipError`` for any other node,
    stream or pod invocation, even one that compares equal. Other operands (a
    string, a number) answer as on ``OrcaDAG``.
    """

    @classmethod
    def _from_checked(
        cls, nodes: Iterable[NodeT], edges: Iterable[tuple[NodeT, NodeT]]
    ) -> CompiledDAG[NodeT]:
        """Build a compiled DAG from nodes whose node hashes the caller checked.

        For a compile (``_require_one_node_per_graph_key``) and a load (LOAD-DUP),
        which refuse two nodes with one node hash before they build the DAG. It
        inserts through the storage without reading node hashes, and takes no edge
        endpoint that is not among *nodes*.

        Args:
            nodes: The vertices, in insertion order.
            edges: The edges, as pairs of vertices among *nodes*.

        Raises:
            ValueError: If an edge names a vertex that is not among *nodes*.
        """
        dag = cls()
        for node in nodes:
            dag._store_node(node, {})
        for up, down in edges:
            # As the storage finds a vertex (an edge never adds one here).
            if up not in dag._attrs or down not in dag._attrs:
                raise ValueError("an edge of a checked DAG names a vertex it lacks")
            dag._store_edge(up, down)
        return dag

    def add_node(self, node: NodeT, **attrs: Any) -> None:
        """Add *node* as ``OrcaDAG.add_node`` does, keeping node hashes unique.

        Raises:
            InconsistentSourceError: If another vertex already holds the node's node
                hash: a node hash names one node within a pipeline (ITL-1848).
            RuntimeError: If called while another change of this DAG is in progress.
        """
        with self._mutation("add_node"):
            self._require_unique_node_hashes(node)
            self._store_node(node, attrs)

    def add_edge(self, u: NodeT, v: NodeT) -> None:
        """Add an edge as ``OrcaDAG.add_edge`` does, keeping node hashes unique.

        Both ends are checked before either is inserted, so a refused edge leaves
        the DAG as it was.

        Raises:
            InconsistentSourceError: If either end is a new vertex whose node hash
                another vertex already holds, or the two ends are distinct new
                vertices with one node hash (ITL-1848).
            RuntimeError: If called while another change of this DAG is in progress.
        """
        with self._mutation("add_edge"):
            self._require_unique_node_hashes(u, v)
            self._store_node(u, {})
            self._store_node(v, {})
            self._store_edge(u, v)

    _mutating: bool = False

    @contextmanager
    def _mutation(self, call: str) -> Iterator[None]:
        """Refuse a change of this DAG made while another is in progress.

        Storing a vertex calls its ``__hash__`` and ``__eq__``; a change of the DAG
        made from there (re-entrantly) is not supported, like an observer that
        changes what it observes. It is refused before it writes anything.
        """
        if self._mutating:
            raise RuntimeError(
                f"CompiledDAG.{call} was called while another change of this DAG was "
                "in progress (from a vertex's __hash__ or __eq__). A compiled DAG "
                "cannot be changed re-entrantly."
            )
        self._mutating = True
        try:
            yield
        finally:
            self._mutating = False

    def _require_unique_node_hashes(self, *candidates: NodeT) -> None:
        """Refuse a candidate whose node hash another vertex holds now.

        The node hashes are read at the call, never remembered: a compiled step's
        setter can move a vertex's node hash after it was inserted (Q-B). A manual
        add is rare, so reading every vertex's node hash (O(n)) is accepted.
        """
        vertices = tuple(self._attrs)
        new: list[NodeT] = []
        for candidate in candidates:
            # By identity: a vertex's Python hash can move after insertion (ITL-1873).
            if not any(node is candidate for node in (*vertices, *new)):
                new.append(candidate)
        if not new:
            return
        holders: dict[str, NodeT] = {}
        for vertex in vertices:
            node_hash = defined_node_hash(vertex)
            if node_hash is not None:
                holders.setdefault(node_hash, vertex)
        for candidate in new:
            node_hash = defined_node_hash(candidate)
            if node_hash is None:
                continue
            held = holders.setdefault(node_hash, candidate)
            if held is not candidate:
                raise shared_node_hash_error(held, candidate)

    def __contains__(self, node: object) -> bool:
        return _require_held(self, node)

    def nodes(self) -> CompiledNodeView[NodeT]:
        """Return the vertices in insertion order (see the class docstring)."""
        return CompiledNodeView(self)
