"""A live NetworkX view of the public pipeline graph."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from copy import deepcopy
from functools import cached_property
from typing import TYPE_CHECKING, Any, Generic, Never, TypeVar

import networkx as nx
from networkx.classes.coreviews import AdjacencyView, AtlasView
from networkx.classes.reportviews import EdgeView, InEdgeView, NodeView, OutEdgeView

from orcapod.pipeline.dag import require_membership_key

if TYPE_CHECKING:
    _AtlasView = AtlasView[str, str, Any]
    _AdjacencyView = AdjacencyView[str, str, Any]
    _NodeView = NodeView[str]
    _EdgeView = EdgeView[str]
    _InEdgeView = InEdgeView[str]
    _OutEdgeView = OutEdgeView[str]
    _Graph = nx.Graph[str]
    _DiGraph = nx.DiGraph[str]
else:
    _AtlasView = AtlasView
    _AdjacencyView = AdjacencyView
    _NodeView = NodeView
    _EdgeView = EdgeView
    _InEdgeView = InEdgeView
    _OutEdgeView = OutEdgeView
    _Graph = nx.Graph
    _DiGraph = nx.DiGraph

_Key = TypeVar("_Key")
_Value = TypeVar("_Value")
_View = TypeVar("_View")
_EDIT_ERROR = "Pipeline graph is read-only. Use the pipeline API to make changes."


_PUBLIC_MAPPINGS = frozenset(
    {"graph", "nodes", "edges", "adj", "succ", "pred", "in_edges", "out_edges"}
)


def _refuse_structure(*_args: object, **_kwargs: object) -> Never:
    raise nx.NetworkXError(_EDIT_ERROR)


def _refuse_attributes(*_args: object, **_kwargs: object) -> Never:
    raise TypeError(_EDIT_ERROR)


class _ReadOnlyMapping:
    """Reject edits to a NetworkX mapping view."""

    __setitem__ = __delitem__ = __ior__ = _refuse_attributes
    clear = pop = popitem = setdefault = update = _refuse_attributes


class _ReadOnlyAttributes(dict[str, Any]):
    """Immutable attribute snapshot that NetworkX can copy."""

    __setitem__ = __delitem__ = __ior__ = _refuse_attributes
    clear = pop = popitem = _refuse_attributes
    setdefault = update = _refuse_attributes  # pyright: ignore[reportAssignmentType]  # every overload raises

    def __copy__(self) -> dict[str, Any]:
        return self.copy()

    def __deepcopy__(self, memo: dict[int, Any]) -> dict[str, Any]:
        return deepcopy(dict(self), memo)


class _GraphAttributes(_ReadOnlyAttributes):
    """Accommodate NetworkX's GraphML writer looking up its optional graph ID."""

    def pop(self, key: str, *default: Any) -> Any:
        # GraphML uses pop("id", None), even if the graph has no metadata.
        # Permit this lookup only when it cannot delete anything.
        if key == "id" and len(default) == 1 and default[0] is None and key not in self:
            return None
        _refuse_attributes()


class _ReadOnlyValues(
    _ReadOnlyMapping, Mapping[_Key, _View], Generic[_Key, _Value, _View]
):
    """Expose a live mapping whose values are read-only views too."""

    def __init__(
        self, mapping: Mapping[_Key, _Value], view: Callable[[_Value], _View]
    ) -> None:
        self._mapping = mapping
        self._view = view

    def __getitem__(self, key: _Key) -> _View:
        return self._view(self._mapping[key])

    def __iter__(self) -> Iterator[_Key]:
        return iter(self._mapping)

    def __len__(self) -> int:
        return len(self._mapping)

    def __repr__(self) -> str:
        return repr(self._mapping)

    def copy(self) -> dict[_Key, _View]:
        """Return a shallow dictionary copy, as NetworkX's adjacency export expects."""
        return dict(self)


def _read_only_neighbors(
    edges: Mapping[str, dict[str, Any]],
) -> _ReadOnlyValues[str, dict[str, Any], _ReadOnlyAttributes]:
    return _ReadOnlyValues(edges, _ReadOnlyAttributes)


class _ReadOnlyAtlas(_ReadOnlyMapping, _AtlasView):
    """Expose an adjacency dictionary without permitting edits."""


class _ReadOnlyAdjacency(_ReadOnlyMapping, _AdjacencyView):
    """Expose neighbor mappings with the same edit protection as the graph."""

    def __getitem__(self, node: str) -> _AtlasView:  # pyright: ignore[reportIncompatibleMethodOverride]  # NetworkX returns an AtlasView here, despite the stub
        return _ReadOnlyAtlas(self._atlas[node])  # pyright: ignore[reportPrivateUsage]  # NetworkX backs AdjacencyView with this map


class _ReadOnlyNodes(_ReadOnlyMapping, _NodeView):
    """Protect node attributes and refuse object membership."""

    def __contains__(self, node: object) -> bool:
        require_membership_key(node)
        return super().__contains__(node)


class _ReadOnlyOutEdges(_ReadOnlyMapping, _OutEdgeView):
    """Protect outgoing edge attribute mappings from replacement."""


class _ReadOnlyInEdges(_ReadOnlyMapping, _InEdgeView):
    """Protect incoming edge attribute mappings from replacement."""


class _ReadOnlyEdges(_ReadOnlyMapping, _EdgeView):
    """Protect undirected edge attribute mappings from replacement."""


class _PipelineGraph(_Graph):
    """Keep NetworkX-derived views read-only and leave ordinary copies editable."""

    def __setattr__(self, name: str, value: Any) -> None:
        # A newly created NetworkX derived view still needs its initial
        # assignment from the parent. Further replacements are edits.
        if name in _PUBLIC_MAPPINGS and isinstance(
            getattr(self, "graph", None), _GraphAttributes
        ):
            _refuse_attributes()
        # NetworkX installs these methods on each new view via freeze().
        if value is nx.classes.function.frozen:  # pyright: ignore[reportAttributeAccessIssue]  # the function installed by NetworkX freeze()
            value = _refuse_structure
        super().__setattr__(name, value)

    def __delattr__(self, name: str) -> None:
        if name in _PUBLIC_MAPPINGS and isinstance(
            getattr(self, "graph", None), _GraphAttributes
        ):
            _refuse_attributes()
        super().__delattr__(name)

    __setitem__ = __delitem__ = _refuse_attributes

    def __contains__(self, node: object) -> bool:
        if isinstance(self.graph, _GraphAttributes):
            require_membership_key(node)
        return super().__contains__(node)

    def __ior__(self, _other: object) -> Any:
        if nx.is_frozen(self):
            _refuse_structure()
        return NotImplemented

    def update(self, edges: Any = None, nodes: Any = None) -> None:
        if nx.is_frozen(self):
            _refuse_structure()
        super().update(edges, nodes)

    def clear_edges(self) -> None:
        # NetworkX 2.6 does not freeze this method on views.
        if nx.is_frozen(self):
            _refuse_structure()
        super().clear_edges()

    def __str__(self) -> str:
        # Match the display of the corresponding built-in NetworkX graph.
        summary = super().__str__().removeprefix(type(self).__name__)
        return ("DiGraph" if self.is_directed() else "Graph") + summary


class _PipelineUndirectedView(_PipelineGraph):
    @cached_property
    def adj(self) -> _AdjacencyView:
        return (
            _ReadOnlyAdjacency(self._adj)  # pyright: ignore[reportAttributeAccessIssue]  # NetworkX stores the backing adjacency here
            if nx.is_frozen(self)
            else AdjacencyView(self._adj)  # pyright: ignore[reportAttributeAccessIssue]  # NetworkX stores the backing adjacency here
        )

    @cached_property
    def nodes(self) -> _NodeView:
        return _ReadOnlyNodes(self) if nx.is_frozen(self) else NodeView(self)

    @cached_property
    def edges(self) -> _EdgeView:
        return _ReadOnlyEdges(self) if nx.is_frozen(self) else EdgeView(self)

    def to_directed_class(self) -> type[nx.DiGraph[str]]:
        return _PipelineDiGraph


class _PipelineDiGraph(_PipelineGraph, _DiGraph):  # pyright: ignore[reportUnsafeMultipleInheritance]  # _PipelineGraph has no constructor and delegates to DiGraph
    @cached_property
    def adj(self) -> _AdjacencyView:
        return (
            _ReadOnlyAdjacency(self._succ)  # pyright: ignore[reportAttributeAccessIssue]  # NetworkX stores the backing adjacency here
            if nx.is_frozen(self)
            else AdjacencyView(self._succ)  # pyright: ignore[reportAttributeAccessIssue]  # NetworkX stores the backing adjacency here
        )

    @cached_property
    def succ(self) -> _AdjacencyView:
        return self.adj

    @cached_property
    def pred(self) -> _AdjacencyView:
        return (
            _ReadOnlyAdjacency(self._pred)  # pyright: ignore[reportAttributeAccessIssue]  # NetworkX stores the backing adjacency here
            if nx.is_frozen(self)
            else AdjacencyView(self._pred)  # pyright: ignore[reportAttributeAccessIssue]  # NetworkX stores the backing adjacency here
        )

    @cached_property
    def nodes(self) -> _NodeView:
        return _ReadOnlyNodes(self) if nx.is_frozen(self) else NodeView(self)

    @cached_property
    def edges(self) -> _OutEdgeView:
        return _ReadOnlyOutEdges(self) if nx.is_frozen(self) else OutEdgeView(self)

    @cached_property
    def out_edges(self) -> _OutEdgeView:
        return self.edges

    @cached_property
    def in_edges(self) -> _InEdgeView:
        return _ReadOnlyInEdges(self) if nx.is_frozen(self) else InEdgeView(self)

    def to_directed_class(self) -> type[nx.DiGraph[str]]:
        return _PipelineDiGraph

    def to_undirected_class(self) -> type[nx.Graph[str]]:
        return _PipelineUndirectedView


def public_graph_view(graph: nx.DiGraph[str]) -> nx.DiGraph[str]:
    """Expose live topology through NetworkX and protect the backing mappings."""
    view = _PipelineDiGraph()
    view._node = _ReadOnlyValues(graph._node, _ReadOnlyAttributes)  # pyright: ignore[reportAttributeAccessIssue]  # NetworkX node backing map
    view._adj = view._succ = _ReadOnlyValues(graph._succ, _read_only_neighbors)  # pyright: ignore[reportAttributeAccessIssue]  # NetworkX 2.6 needs both aliases
    view._pred = _ReadOnlyValues(graph._pred, _read_only_neighbors)  # pyright: ignore[reportAttributeAccessIssue]  # NetworkX predecessor backing map
    view.graph = _GraphAttributes(graph.graph)
    return nx.freeze(view)
