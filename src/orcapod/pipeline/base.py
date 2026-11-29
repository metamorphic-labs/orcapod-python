"""AbstractPipelineBase — shared recording mechanism for Pipeline and PipelineJob."""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from collections import ChainMap
from collections.abc import Callable, Hashable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from functools import partial
from itertools import chain
from typing import TYPE_CHECKING, Any, Generic, Literal, TypeVar
from weakref import ReferenceType, ref

from orcapod.core.base import ContentIdentifiableBase
from orcapod.core.nodes.function_node import FunctionNodeBase
from orcapod.core.tracker import AutoRegisteringContextBasedTracker
from orcapod.pipeline.dag import OrcaDAG
from orcapod.pipeline.pod_invocation import (
    FunctionInvocation,
    OperatorInvocation,
    PodInvocation,
    SideEffectInvocation,
)
from orcapod.pipeline.source_consistency import (
    invocation_source_uses,
    require_consistent_sources,
    require_live_source_bindings,
)
from orcapod.side_effects import SideEffectNode
from orcapod.protocols import core_protocols as cp
from orcapod.utils.lazy_module import LazyModule

if TYPE_CHECKING:
    import networkx as nx
    from orcapod.pipeline.diagram import PipelineDiagram
    from orcapod.types.provenance import Highlight
    from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
    from orcapod.pipeline.source_consistency import SourceUse
    from orcapod.pipeline.pod_invocation import CaptureStreamKeys
    from orcapod.protocols.core_protocols import StreamProtocol
    from orcapod.types import ContentHash
else:
    nx = LazyModule("networkx")

logger = logging.getLogger(__name__)

NodeT = TypeVar("NodeT", bound=Hashable)


def _refuse_sources_sharing_a_slot_name(
    slot_name: str, streams: list[cp.StreamProtocol]
) -> None:
    """Refuse two different sources that would take one slot name (ITL-1425).

    A slot is named by its source's name, without the kind part, so two different
    sources whose names are equal (a SQLite table ``data.db:main.records`` and a CSV
    file at that path; Arrow and data frame sources over one table with default ids)
    would share one ``job.sources`` and ``bind`` key, and one would replace the other.
    Only sources are refused here: a slot of another stream is named by its label and
    content hash.

    Sources with one source id and schema whose key columns differ never get here:
    ``require_consistent_sources`` refuses them first (ITL-1506).

    Raises:
        SourceSlotNameCollisionError: Naming every full source id and the remedy.
    """
    from orcapod.core.sources.base import RootSource

    sources = [s for s in streams if isinstance(s, RootSource)]
    if len(sources) < 2:
        return
    from orcapod.errors import SourceSlotNameCollisionError

    ids = sorted({s.source_id for s in sources})
    described = (
        ", ".join(repr(i) for i in ids)
        if len(ids) > 1
        else f"{ids[0]!r} ({len(sources)} distinct content hashes)"
    )
    raise SourceSlotNameCollisionError(
        f"{len(sources)} different sources would take the slot name {slot_name!r}: "
        f"{described}. A slot is named by the source's name without its kind part; "
        "give each source its own name with source_id=... when it is built."
    )


@dataclass(frozen=True)
class InvocationGraph:
    """Interchange value object between Pipeline and PipelineJob.

    Carries a topologically ordered tuple of ``PodInvocation`` objects and a
    mapping from content-hash string to the corresponding source stream.
    Both classes exchange representations by converting to this neutral form
    via ``to_invocations()`` and reconstructing via ``from_invocations()``.

    Args:
        invocations: Topologically ordered sequence of pod invocations
            (sources excluded).
        source_streams: Mapping of content-hash string → source stream
            (nodes whose invocation was not recorded in the pipeline).
    """

    invocations: tuple[PodInvocation, ...]
    source_streams: dict[str, Any]  # hash → StreamProtocol-compatible node


class AbstractPipelineBase(Generic[NodeT], AutoRegisteringContextBasedTracker, ABC):
    """Shared recording mechanism and graph state for Pipeline and PipelineJob.

    Manages the ``with``-block recording phase: accumulating invocations into
    ``_invocation_lut``, capturing raw source streams into ``_source_streams``,
    and building the topology in ``_hash_graph``.  On context exit, ``compile()``
    materialises the accumulated state into a frozen DAG of node objects.

    ``_invocation_lut`` and ``_source_streams`` are **additive** — they persist
    across multiple ``with`` blocks so that repeated recording sessions extend
    the same graph rather than replacing it.

    Args:
        name: Pipeline name (string or tuple). Used to scope database paths.
        tracker_manager: Optional tracker manager override.
    """

    def __init__(
        self,
        name: str | tuple[str, ...] = "pipeline",
        tracker_manager: cp.TrackerManagerProtocol | None = None,
    ) -> None:
        """Initialize shared pipeline state.

        Args:
            name: Pipeline name (string or tuple). Used to scope database paths.
                Stored internally as a tuple.
            tracker_manager: Optional tracker manager override. Uses the default
                tracker manager if ``None``.
        """
        super().__init__(tracker_manager=tracker_manager)
        self._name: tuple[str, ...] = (name,) if isinstance(name, str) else tuple(name)

        # --- Additive recording state (never cleared) -----------------
        # Maps capture key → PodInvocation for each recorded invocation.
        self._invocation_lut: dict[str, PodInvocation] = {}
        self._legacy_invocation_keys: dict[ContentHash, str] = {}
        self._capture_key_generation = ContentIdentifiableBase.content_hash_generation()
        self._capture_stream_keys: dict[int, CaptureStreamKeys] = {}
        # Ordered graph keys chosen at capture, which stay fixed across rebindings.
        self._invocation_input_keys: dict[str, tuple[str, ...]] = {}
        # Maps content-hash-string → raw stream for each unregistered upstream.
        self._source_streams: dict[str, Any] = {}
        # Topology graph — vertices and edges are content-hash strings.
        # Additive: persists and grows across multiple with-blocks.
        self._hash_graph: "nx.DiGraph" = nx.DiGraph()

        # --- Compiled state (populated / replaced by compile()) --------
        self._persistent_node_map: dict[str, NodeT] = {}
        self._nodes: dict[str, NodeT] = {}
        self._node_graph: OrcaDAG[NodeT] | None = None
        self._compiled: bool = False

        # --- Fields populated by compile(); used by is_runnable(), run(), save() ----
        # Populated from _persistent_node_map / _hash_graph at end of compile().
        self._node_lut: dict[str, Any] = {}  # hash → non-source compiled node
        self._upstreams: dict[str, Any] = {}  # hash → source compiled node
        self._graph_edges: list[tuple[str, str]] = []  # edge list from _hash_graph

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def name(self) -> tuple[str, ...]:
        """Pipeline name tuple."""
        return self._name

    @property
    def graph(self) -> "nx.DiGraph":
        """Directed hash graph of accumulated pipeline structure."""
        return self._hash_graph

    @property
    def nodes(self) -> dict[str, Any]:
        """Copy of the compiled nodes dict (label → node)."""
        return self._nodes.copy()

    @property
    def source_pods(self) -> dict[str, Any]:
        """Copy of compiled nodes that are source nodes (label → node)."""
        return {k: v for k, v in self._nodes.items() if v.node_type == "source"}

    @property
    def function_pods(self) -> dict[str, Any]:
        """Copy of compiled nodes that are function-pod nodes (label → node)."""
        return {k: v for k, v in self._nodes.items() if v.node_type == "function"}

    @property
    def operator_pods(self) -> dict[str, Any]:
        """Copy of compiled nodes that are operator-pod nodes (label → node)."""
        return {k: v for k, v in self._nodes.items() if v.node_type == "operator"}

    def set_ephemeral_database(self, database: "ArrowDatabaseProtocol | None") -> None:
        """Assign or remove the ephemeral result database for all nodes.

        Propagates ``database`` to every function-pod and operator-pod node in the
        pipeline by calling ``node.set_ephemeral_database(database)`` on each. Source
        nodes are skipped — they produce, not consume, data. Nodes that do not
        support ephemeral storage (e.g. operator nodes in v1) treat this as a
        no-op.

        Pass ``None`` to detach the ephemeral database from all nodes, reverting
        them to persistent-only writes for subsequent runs.

        Args:
            database: An ``ArrowDatabaseProtocol`` instance to attach, or ``None``
                to detach.

        Raises:
            UnstorableColumnError: If ``database`` cannot store a function node's
                result table (ITL-1162); no node is changed.
        """
        if database is not None:
            # Every function node is checked before any changes, so a database that
            # cannot store a result table leaves every node as it was (ITL-1162).
            for node in self._nodes.values():
                if isinstance(node, FunctionNodeBase):
                    node.require_storable_results(database)
        for node in self._nodes.values():
            if node.node_type not in ("source", "side_effect"):
                node.set_ephemeral_database(database)

    @property
    def dag(self) -> OrcaDAG[NodeT]:
        """Node-object DAG for this pipeline.

        Returns an ``OrcaDAG`` whose vertices are the compiled node objects
        (``GraphNode`` for ``Pipeline``, ``JobNode`` for ``PipelineJob``) and
        whose edges follow the data-flow topology.

        Raises:
            RuntimeError: If the pipeline has not been compiled yet.
        """
        if self._node_graph is None:
            raise RuntimeError(
                "Pipeline has not been compiled. "
                "Use 'with pipeline:' or call compile() first."
            )
        return self._node_graph

    # ------------------------------------------------------------------
    # Abstract — subclass node-factory declarations
    # ------------------------------------------------------------------

    @property
    @abstractmethod
    def source_node_class(self) -> type:
        """Node class to use for source (leaf) nodes — e.g. ``SourceNode``."""
        ...

    @property
    @abstractmethod
    def function_node_class(self) -> type:
        """Node class to use for function-pod invocations — e.g. ``FunctionNode``."""
        ...

    @property
    @abstractmethod
    def operator_node_class(self) -> type:
        """Node class to use for operator-pod invocations — e.g. ``OperatorNode``."""
        ...

    @property
    @abstractmethod
    def side_effect_node_class(self) -> type:
        """Node class to use for side-effect pod invocations — e.g. ``SideEffectJobNode``."""
        ...

    # ------------------------------------------------------------------
    # Recording
    # ------------------------------------------------------------------

    def record_function_pod_invocation(
        self,
        pod: "cp.FunctionPodProtocol",
        input_stream: "cp.StreamProtocol",
        label: str | None = None,
    ) -> None:
        """Record a function pod invocation into the graph.

        Args:
            pod: The function pod being invoked.
            input_stream: The upstream stream.
            label: Optional display label for the resulting compiled node.
        """
        self._record_invocation(
            FunctionInvocation(pod=pod, input_streams=(input_stream,), label=label)
        )

    def record_operator_pod_invocation(
        self,
        pod: "cp.OperatorPodProtocol",
        upstreams: "tuple[cp.StreamProtocol, ...]" = (),
        label: str | None = None,
    ) -> None:
        """Record an operator pod invocation into the graph.

        Args:
            pod: The operator pod being invoked.
            upstreams: Upstream streams for this operator.
            label: Optional display label for the resulting compiled node.
        """
        self._record_invocation(
            OperatorInvocation(pod=pod, input_streams=tuple(upstreams), label=label)
        )

    def record_side_effect_pod_invocation(
        self,
        pod: "cp.SideEffectPodProtocol",
        input_stream: "cp.StreamProtocol",
        label: str | None = None,
    ) -> None:
        """Record a side-effect pod invocation into the graph.

        Args:
            pod: The side-effect pod being invoked.
            input_stream: The upstream stream.
            label: Optional display label for the resulting compiled node.
        """
        self._record_invocation(
            SideEffectInvocation(pod=pod, input_streams=(input_stream,), label=label)
        )

    def _record_invocation(self, invocation: PodInvocation) -> None:
        """Validate the invocation and record it immediately."""
        key, input_keys = self._validate_invocation(invocation, remember_streams=True)
        self._remember_invocation(key, invocation, input_keys)
        self._hash_graph.add_node(key)
        for upstream, upstream_hash in zip(
            invocation.input_streams, input_keys, strict=True
        ):
            self._hash_graph.add_edge(upstream_hash, key)
            self._source_streams.setdefault(upstream_hash, upstream)

    def _validate_capture_sources(self, streams: Iterable[StreamProtocol]) -> None:
        """Check the streams of a new capture before recording it."""

    def prepare_invocation(self, invocation: PodInvocation) -> Callable[[], None]:
        """Validate *invocation* and prepare to update the topology graph.

        The callback validates again against the graph as it stands when called.

        Args:
            invocation: The pod invocation to record.

        Returns:
            A callback that validates and records the invocation.

        Raises:
            ValueError: If the invocation cannot be recorded in the current graph.
        """
        self._validate_invocation(invocation)
        return partial(self._record_invocation, invocation)

    def _validate_invocation(
        self, invocation: PodInvocation, *, remember_streams: bool = False
    ) -> tuple[str, tuple[str, ...]]:
        """Check whether a capture can be recorded and resolve its graph keys.

        Non-source nodes in ``_persistent_node_map`` are keyed by the
        corresponding invocation's capture key. This retains commutative
        occurrences even when the legacy content hash drops them. For
        ``PipelineJob`` (where ``source_node_class`` is ``SourceJobNode``),
        a bound ``SourceJobNode`` delegates its ``content_hash()`` to the
        underlying concrete source, so invocation and compiled-node hashes
        agree throughout the graph.

        For ``Pipeline`` (where ``source_node_class`` is ``SourceNode``), a
        concrete ``RootSource`` upstream is promoted to a ``SourceNode`` whose
        identity is ``("source_node", name, tag_schema, data_schema)`` — a
        different structure from the raw source.  As a result the compiled
        ``FunctionNode`` / ``OperatorNode``'s own ``content_hash()`` may
        diverge from the invocation hash used as its key.  This is intentional:
        the hash-graph topology is always built from raw stream hashes, and
        ``_persistent_node_map`` uses those same keys for consistent lookup.

        Args:
            invocation: The pod invocation to record.

        Returns:
            The invocation hash and the upstream stream hashes.

        Raises:
            ValueError: If the invocation reads a source under another restriction
                than the pipeline's streams read it under now, or two of its inputs
                read one source under two restrictions (ITL-1218), whatever streams
                lead there. Nothing is recorded then.
        """
        from orcapod.pipeline.restrictions import require_one_restriction

        inputs = tuple(invocation.input_streams)
        self._validate_capture_sources(inputs)
        uses = tuple(self._source_uses(invocation))
        require_live_source_bindings(stream for _, stream in uses)
        capture_streams = self._capture_key_memo()
        key, input_keys = invocation.capture_keys(capture_streams)
        self._refuse_shared_legacy_identity(key, invocation)
        # Checked before anything is recorded, so a refused invocation leaves the
        # graph as it was. A restriction does not change a source's identity, so the
        # pipeline keeps one restriction (or none) per source identity, whatever
        # streams lead to it: every source this invocation reads is checked with
        # every source the pipeline's streams read now (nothing is remembered: a
        # slot rebound since the last invocation changes what they read).
        require_consistent_sources(uses)
        require_one_restriction(stream for _, stream in uses)

        if remember_streams:
            self._remember_capture_stream_keys(capture_streams.maps[0])
        return key, input_keys

    def _capture_key_memo(self) -> ChainMap[int, CaptureStreamKeys]:
        """Reuse upstream keys until binding or other legacy identity invalidation."""
        generation = ContentIdentifiableBase.content_hash_generation()
        if self._capture_key_generation is not generation:
            self._capture_stream_keys.clear()
            self._capture_key_generation = generation
        # Stage new entries until validation succeeds.
        return ChainMap({}, self._capture_stream_keys)

    def _remember_capture_stream_keys(
        self, keys: Mapping[int, CaptureStreamKeys]
    ) -> None:
        """Memoize keys without holding on to streams that coalesced at capture."""
        owner = ref(self)
        for identity, (stream, legacy, key) in keys.items():
            if isinstance(stream, ReferenceType):
                continue

            def discard(
                dead: ReferenceType[StreamProtocol], *, identity: int = identity
            ) -> None:
                graph = owner()
                if graph is not None:
                    memo = graph._capture_stream_keys
                    if (current := memo.get(identity)) is not None and current[
                        0
                    ] is dead:
                        del memo[identity]

            try:
                stream_ref = ref(stream, discard)
            except TypeError:
                # A third-party stream can implement the protocol without weak refs.
                continue
            self._capture_stream_keys[identity] = (stream_ref, legacy, key)

    def _refuse_shared_legacy_identity(
        self, key: str, invocation: PodInvocation
    ) -> None:
        """Refuse two recorded invocations that only their argument counts tell apart.

        The capture key counts every occurrence of a commutative argument
        (``Join()(a, b)`` and ``Join()(a, b, b)`` are two keys), but the legacy
        content hash, which compiled nodes still use for equality, drops repeats.
        Two such nodes would be one vertex of the execution graph, so a run would
        read one node's rows for the other. Until node identity counts occurrences
        (ITL-1559, steps 3 and 5) such a pair is refused before anything is recorded.

        Raises:
            ValueError: If an invocation recorded under another capture key has the
                same legacy content hash.
        """
        other_key = self._legacy_invocation_keys.get(invocation.content_hash())
        if other_key is not None and other_key != key:
            other = self._invocation_lut[other_key]
            raise ValueError(
                f"Cannot record {invocation.label or 'this invocation'!r}: it and "
                f"{other.label or 'an earlier invocation'!r} apply the same pod "
                "to the same inputs and differ only in how many times an input "
                "of a commutative operator is repeated. A job cannot yet run "
                "both: build them in separate jobs, or join a repeated input "
                "once."
            )

    def _remember_invocation(
        self, key: str, invocation: PodInvocation, input_keys: tuple[str, ...]
    ) -> None:
        """Keep the smallest explicit label when identical invocations share a node."""
        previous = self._invocation_lut.get(key)
        if previous is not None and previous.label is not None:
            if invocation.label is None or previous.label < invocation.label:
                return
        if previous is not None:
            del self._legacy_invocation_keys[previous.content_hash()]
        self._legacy_invocation_keys[invocation.content_hash()] = key
        self._invocation_lut[key] = invocation
        self._invocation_input_keys[key] = input_keys

    def _source_uses(self, extra: PodInvocation | None = None) -> Iterator[SourceUse]:
        """Held inputs and, when supplied, the candidate's inputs before deduplication."""
        # Prefer the labelled endpoint of a chain over an implicit projection.
        invocations = chain(
            reversed(self._invocation_lut.values()),
            (extra,) if extra is not None else (),
        )
        yield from invocation_source_uses(invocations)
        for stream in self._source_streams.values():
            yield f"source {stream.label!r}", stream

    def _source_node_from_recording(self, key: str) -> Any:
        """Create the source node for a recorded leaf."""
        return self.source_node_class.from_stream(self._source_streams[key])

    # ------------------------------------------------------------------
    # Diagram (ITL-1197)
    # ------------------------------------------------------------------

    def diagram(
        self,
        *,
        direction: Literal["LR", "TB"] = "LR",
        collapse: bool = False,
        max_nodes: int = 400,
        highlight: Highlight | None = None,
    ) -> PipelineDiagram:
        """A diagram of the DAG, drawn in a notebook without Graphviz.

        In development: this interface may change. The first diagram made in a
        process issues ``InDevelopmentWarning``, once.

        Shown at the end of a notebook cell (as the pipeline or job itself is) it is a
        picture of the nodes and the streams between them; where the notebook runs
        scripts it can be dragged and zoomed, and selecting a node shows its schema and,
        for a job, its run status. ``print`` gives a plain-text listing. Making it
        computes nothing.

        Args:
            direction: ``"LR"`` lays the graph out left to right, ``"TB"`` top to
                bottom.
            collapse: Fold the joins and the column selections, drops and maps that
                feed exactly one node into the edges they lie on.
            max_nodes: Above this many nodes, show the text listing instead of the
                picture.
            highlight: Nodes and edges to emphasize, with a note: a trace's path
                (``node.trace(...).highlight()``) or a missing row's
                (``node.why_missing(...).highlight()``).

        Returns:
            The diagram.

        Raises:
            RuntimeError: If the pipeline has not been compiled yet.
            ValueError: If ``highlight`` names a node the pipeline does not have.
        """
        from orcapod.pipeline.diagram import PipelineDiagram

        return PipelineDiagram(
            self,
            direction=direction,
            collapse=collapse,
            max_nodes=max_nodes,
            highlight=highlight,
        )

    def _repr_mimebundle_(
        self,
        include: Any = None,
        exclude: Any = None,
        **kwargs: Any,
    ) -> dict[str, str]:
        """The notebook display: the diagram, or the plain repr before compiling."""
        if self._node_graph is None:
            return {"text/plain": repr(self)}
        return self.diagram()._repr_mimebundle_()

    # ------------------------------------------------------------------
    # reset() — no-op after refactor
    # ------------------------------------------------------------------

    def reset(self) -> None:
        """No-op — all recording state is additive and persists across with-blocks.

        Note:
            ``_invocation_lut``, ``_source_streams``, and ``_hash_graph``
            intentionally accumulate across ``with`` blocks.
            ``_persistent_node_map``, ``_node_lut``, ``_upstreams``, and
            ``_graph_edges`` are compiled artifacts overwritten by each
            ``compile()`` call.  Nothing needs to be cleared on re-entry.
        """

    def __exit__(self, exc_type=None, exc_value=None, traceback=None) -> None:
        """Exit the recording context, compiling if no exception occurred."""
        super().__exit__(exc_type, exc_value, traceback)
        if exc_type is None:
            self.compile()

    def __getattr__(self, item: str) -> Any:
        """Look up compiled nodes by label as attribute access."""
        if item.startswith("_"):
            raise AttributeError(item)
        # Use object.__getattribute__ to avoid recursion
        nodes = object.__getattribute__(self, "_nodes")
        if item in nodes:
            return nodes[item]
        raise AttributeError(
            f"{type(self).__name__!r} has no attribute {item!r}. "
            f"Available node labels: {sorted(nodes.keys())}"
        )

    # ------------------------------------------------------------------
    # compile() — single-pass, class-property driven
    # ------------------------------------------------------------------

    def compile(self) -> None:
        """Compile recorded invocations into a frozen DAG.

        Walks ``_hash_graph`` topologically.  Streams that appear as inputs
        but have no registered invocation are promoted to source nodes via
        ``self.source_node_class.from_stream()``.  Each ``PodInvocation`` in
        ``_invocation_lut`` becomes a ``function_node_class`` or
        ``operator_node_class`` instance.

        After compilation:

        - ``_persistent_node_map`` — hash → compiled node (all node types)
        - ``_nodes`` — label → compiled node (labelled nodes only)
        - ``_node_graph`` — OrcaDAG with node objects as vertices
        - ``_node_lut``, ``_upstreams``, and ``_graph_edges`` are repopulated
          and used by ``is_runnable()``, ``run()``, and ``save()``.
        - ``_compiled`` is set to ``True``.

        This method always rebuilds from scratch; it does NOT perform
        incremental compilation.

        Raises:
            ValueError: If one source is read under two different restrictions
                (ITL-1218), judged from what the recorded streams read now.
        """
        import networkx as _nx

        from orcapod.pipeline.restrictions import require_one_restriction

        # Checked again here, from what the streams read now: a slot rebound after
        # the last invocation would otherwise connect a branch recorded over one
        # restriction to another (ITL-1218).
        uses = tuple(self._source_uses())
        require_live_source_bindings(stream for _, stream in uses)
        require_consistent_sources(uses)
        require_one_restriction(stream for _, stream in uses)

        source_node_cls = self.source_node_class

        # 1. Resolve source nodes in hash order, then insert them by their slot
        # labels. The original stream hash breaks ties between identical labels.
        sources = [
            (h, self._source_node_from_recording(h))
            for h in sorted(self._source_streams.keys() - self._invocation_lut.keys())
        ]
        node_map: dict[str, Any] = dict(
            sorted(sources, key=lambda item: (item[1].label, item[0]))
        )

        # 2. Validate source-node name uniqueness.
        # Source node names are identity-forming (used as bind() keys and
        # included in content_hash()).  Two distinct source nodes with the
        # same name are refused: with different schemas by InconsistentSourceError,
        # and when two or more are sources (RootSource), whatever their schemas, by
        # SourceSlotNameCollisionError (ITL-1425: a slot is named by the source's
        # name without its kind part, so another kind, version, key or id would
        # otherwise share the slot). Only streams that are not sources, with equal
        # schemas and colliding label:hash names, are left as they are.
        name_to_hashes: dict[str, list[str]] = {}
        for h, node in node_map.items():
            name_to_hashes.setdefault(node._name, []).append(h)
        for node_name, hashes in name_to_hashes.items():
            if len(hashes) <= 1:
                continue
            nodes = [node_map[h] for h in hashes]
            first = nodes[0]
            schemas_differ = any(
                n._tag_schema != first._tag_schema
                or n._data_schema != first._data_schema
                for n in nodes[1:]
            )
            if schemas_differ:
                from orcapod.errors import InconsistentSourceError

                from orcapod.core.sources.base import RootSource

                ids = sorted(
                    {
                        s.source_id
                        for s in (self._source_streams[h] for h in hashes)
                        if isinstance(s, RootSource)
                    }
                )
                named = f" ({', '.join(repr(i) for i in ids)})" if ids else ""
                raise InconsistentSourceError(
                    f"Pipeline '{'.'.join(self._name)}' has {len(hashes)} source "
                    f"nodes all named {node_name!r}{named} but with different "
                    f"schemas. Assign distinct source_id values to the conflicting "
                    f"sources so each slot has a unique, stable identity."
                )
            _refuse_sources_sharing_a_slot_name(
                node_name, [self._source_streams[h] for h in hashes]
            )

        # 3. Topological pass with independent invocations ordered by hash.
        for key in _nx.lexicographical_topological_sort(self._hash_graph):
            if key in node_map:
                continue  # already added as a source node in step 2
            if key not in self._invocation_lut:
                continue  # vertex with no invocation (e.g. pure source hash)
            inv = self._invocation_lut[key]
            upstream_nodes = [node_map[up] for up in self._invocation_input_keys[key]]
            if isinstance(inv, FunctionInvocation):
                node_map[key] = self.function_node_class(
                    function_pod=inv.pod,
                    input_stream=upstream_nodes[0],
                    label=inv.label,
                )
            elif isinstance(inv, SideEffectInvocation):
                node_map[key] = self.side_effect_node_class(
                    side_effect_pod=inv.pod,
                    input_stream=upstream_nodes[0],
                    label=inv.label,
                )
            else:
                node_map[key] = self.operator_node_class(
                    operator=inv.pod,
                    input_streams=tuple(upstream_nodes),
                    label=inv.label,
                )

        # 4. Reserve every original label before generating any suffixes.
        name_candidates: dict[str, list] = {}
        for node in node_map.values():
            name_candidates.setdefault(node.label, []).append(node)

        reserved_names = set(name_candidates)
        for label, nodes in name_candidates.items():
            if len(nodes) > 1:
                explicitly_named = [node for node in nodes if node._label is not None]
                if len(explicitly_named) == 1:
                    # A computed label can coincide with an otherwise unique explicit one.
                    nodes = [node for node in nodes if node is not explicitly_named[0]]
                sorted_nodes = sorted(nodes, key=lambda n: n.content_hash().to_string())
                i = 1
                for node in sorted_nodes:
                    key = f"{label}_{i}"
                    while key in reserved_names:
                        i += 1
                        key = f"{label}_{i}"
                    reserved_names.add(key)
                    node._label = key
                    i += 1

        node_map = self._ordered_node_map(node_map, self._hash_graph)
        self._persistent_node_map = node_map
        self._nodes.clear()
        self._nodes.update((node.label, node) for node in node_map.values())

        # 5. Build node_graph (OrcaDAG with node objects as vertices).
        graph_edges = sorted(self._hash_graph.edges())
        node_dag: OrcaDAG[NodeT] = OrcaDAG()
        for node in node_map.values():
            node_dag.add_node(node)
        for up_hash, down_hash in graph_edges:
            up_node = node_map.get(up_hash)
            down_node = node_map.get(down_hash)
            if up_node is not None and down_node is not None:
                node_dag.add_edge(up_node, down_node)
        self._node_graph = node_dag

        # 6. Enrich hash_graph node attributes (used by serialization).
        for node_hash, node in node_map.items():
            if node_hash not in self._hash_graph:
                continue
            attrs = self._hash_graph.nodes[node_hash]
            if not attrs.get("node_type"):
                attrs["node_type"] = node.node_type
            if not attrs.get("label"):
                computed = node._label or (
                    node.computed_label() if hasattr(node, "computed_label") else None
                )
                if computed:
                    attrs["label"] = computed
            if not attrs.get("pipeline_hash"):
                attrs["pipeline_hash"] = node.pipeline_hash().to_string()

        # 7. Populate fields used by is_runnable(), run(), and save().
        self._node_lut = {
            h: n for h, n in node_map.items() if not isinstance(n, source_node_cls)
        }
        self._upstreams = {
            h: n for h, n in node_map.items() if isinstance(n, source_node_cls)
        }
        self._graph_edges = graph_edges

        self._compiled = True

    @staticmethod
    def _ordered_node_map(
        nodes: dict[str, Any], graph: nx.DiGraph[str]
    ) -> dict[str, Any]:
        """Order compiled or restored nodes with slots first and dependencies intact."""
        from orcapod.core.nodes.source_node import SourceNodeBase

        def order_key(key: str) -> tuple[int, str, str, str]:
            node = nodes.get(key)
            if isinstance(node, SourceNodeBase):
                return (0, node.name, node.label, key)
            if node is None:  # An unrestored node may still be in the saved graph.
                return (1, key, "", key)
            # Live and saved nodes share the schema-only pipeline hash.
            return (1, node.pipeline_hash().to_string(), node.label, key)

        return {
            key: nodes[key]
            for key in nx.lexicographical_topological_sort(graph, key=order_key)
            if key in nodes
        }

    # ------------------------------------------------------------------
    # InvocationGraph transitions
    # ------------------------------------------------------------------

    def to_invocations(self) -> InvocationGraph:
        """Extract an ``InvocationGraph`` from the compiled ``_persistent_node_map``.

        Reconstructs from ``_persistent_node_map`` (not raw ``_invocation_lut``) so
        that the in-memory path and the save/load path produce consistent results.
        Source nodes (leaves) go into ``source_streams``; function and operator
        nodes become ``FunctionInvocation`` / ``OperatorInvocation`` objects.

        Returns:
            An ``InvocationGraph`` with topologically ordered invocations and
            a mapping of hash → source node (which acts as its own stream).

        Raises:
            RuntimeError: If the pipeline has not been compiled, or if a node was
                loaded from a saved file without its function pod, operator or
                side-effect pod.
        """
        import networkx as _nx

        if not self._compiled:
            raise RuntimeError(
                "Cannot call to_invocations() before compile(). "
                "Use 'with pipeline:' or call compile() first."
            )

        source_node_cls = self.source_node_class
        fn_node_cls = self.function_node_class
        source_streams: dict[str, Any] = {}
        # Map node_hash (from _persistent_node_map / _hash_graph) → invocation.
        # Using node_hash (not inv.content_hash()) so the topological sort keys
        # from _hash_graph align with inv_by_node_hash.
        inv_by_node_hash: dict[str, PodInvocation] = {}

        for node_hash, node in self._persistent_node_map.items():
            if isinstance(node, source_node_cls):
                source_streams[node.content_hash().to_string()] = node
            elif isinstance(node, fn_node_cls):
                if node._function_pod is None:
                    raise RuntimeError(
                        f"to_invocations() cannot serialise FunctionNode {node_hash!r}: "
                        "node._function_pod is None. This node was loaded without a live "
                        "function pod (read-only / stub mode). "
                        "Use PipelineJob.load() to work with loaded pipelines, or "
                        "ensure the function pod is available before calling "
                        "to_invocations() / from_pipeline()."
                    )
                inv_by_node_hash[node_hash] = FunctionInvocation(
                    pod=node._function_pod,
                    input_streams=(node.upstreams[0],),
                    label=node._label,
                )
            elif isinstance(node, SideEffectNode):
                side_effect_pod = node.producer
                if side_effect_pod is None:
                    raise RuntimeError(
                        f"to_invocations() cannot serialise SideEffectNode "
                        f"{node_hash!r}: it was loaded with no live side-effect pod "
                        "(read-only / stub mode). Use PipelineJob.load() to work with "
                        "loaded pipelines, or build the pipeline from its code before "
                        "calling to_invocations() / from_pipeline()."
                    )
                inv_by_node_hash[node_hash] = SideEffectInvocation(
                    pod=side_effect_pod,
                    input_streams=(node.upstreams[0],),
                    label=node._label,
                )
            else:
                if node._operator is None:
                    raise RuntimeError(
                        f"to_invocations() cannot serialise OperatorNode {node_hash!r}: "
                        "node._operator is None. This node was loaded without a live "
                        "operator (read-only / stub mode). "
                        "Use PipelineJob.load() to work with loaded pipelines, or "
                        "ensure the operator is available before calling "
                        "to_invocations() / from_pipeline()."
                    )
                inv_by_node_hash[node_hash] = OperatorInvocation(
                    pod=node._operator,
                    input_streams=tuple(node.upstreams),
                    label=node._label,
                )

        # Sort topologically using _hash_graph (node_hash keys match _hash_graph).
        topo_keys = _nx.lexicographical_topological_sort(self._hash_graph)
        ordered = [inv_by_node_hash[k] for k in topo_keys if k in inv_by_node_hash]

        return InvocationGraph(
            invocations=tuple(ordered),
            source_streams=source_streams,
        )

    @classmethod
    def from_invocations(
        cls,
        graph: InvocationGraph,
        name: str | tuple[str, ...] = "pipeline",
    ) -> "AbstractPipelineBase":
        """Reconstruct a Pipeline or PipelineJob from an ``InvocationGraph``.

        Calls ``cls(name=name)`` to properly initialise all fields, then
        populates ``_invocation_lut``, ``_source_streams``, and ``_hash_graph``
        from *graph* before calling ``compile()``.

        Args:
            graph: The ``InvocationGraph`` to reconstruct from.
            name: Pipeline name for the new instance.

        Returns:
            A compiled instance of ``cls``.
        """
        instance = cls(name=name)
        inputs = tuple(
            chain(
                graph.source_streams.values(),
                chain.from_iterable(
                    invocation.input_streams for invocation in graph.invocations
                ),
            )
        )
        instance._validate_capture_sources(inputs)
        require_live_source_bindings(inputs)
        require_consistent_sources(invocation_source_uses(graph.invocations))
        instance._source_streams = dict(graph.source_streams)
        capture_streams = instance._capture_key_memo()
        for inv in graph.invocations:
            key, input_keys = inv.capture_keys(capture_streams)
            instance._refuse_shared_legacy_identity(key, inv)
            instance._remember_invocation(key, inv, input_keys)
            instance._hash_graph.add_node(key)
            for input_key in input_keys:
                instance._hash_graph.add_edge(input_key, key)
        instance._remember_capture_stream_keys(capture_streams.maps[0])
        # Also add source hashes as isolated nodes (no incoming edges)
        for h in graph.source_streams:
            if h not in instance._hash_graph:
                instance._hash_graph.add_node(h)
        instance.compile()
        return instance
