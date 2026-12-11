"""AbstractPipelineBase — shared recording mechanism for Pipeline and PipelineJob."""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from collections import ChainMap
from collections.abc import Callable, Hashable, Iterable, Iterator, Mapping
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass
from functools import partial
from itertools import chain
from typing import TYPE_CHECKING, Any, Generic, Literal, TypeVar, cast

from typing_extensions import override
from weakref import ReferenceType, ref

from orcapod.core.base import ContentIdentifiableBase
from orcapod.core.identity_chains import graph_hash
from orcapod.core.nodes.function_node import FunctionNodeBase
from orcapod.core.nodes.staleness import RunHoldingNode
from orcapod.core.tracker import AutoRegisteringContextBasedTracker
from orcapod.errors import (
    InconsistentSourceError,
    InputValidationError,
    SourceSlotNameCollisionError,
)
from orcapod.pipeline.dag import CompiledDAG, OrcaDAG
from orcapod.pipeline.graph_keys import (
    compiled_graph_key,
    is_legacy_graph_key,
    rekeyed,
    rekeyed_edges,
    shared_graph_keys,
    shared_node_hash_error,
)
from orcapod.pipeline.node_attributes import resolve_node_attribute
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
    from orcapod.protocols.hashing_protocols import IdentityChainProtocol
else:
    nx = LazyModule("networkx")

logger = logging.getLogger(__name__)

NodeT = TypeVar("NodeT", bound=Hashable)
_V = TypeVar("_V")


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


def _require_one_ephemeral_flag(
    previous: PodInvocation | None, invocation: PodInvocation
) -> None:
    """Refuse one step recorded twice with two ``ephemeral`` flags (ITL-2184).

    Identical invocations share one node, and a node either holds its new results
    for the session or stores them: the two recordings cannot both hold.

    Args:
        previous: The invocation already recorded under the same graph key, if any.
        invocation: The invocation being recorded.

    Raises:
        ValueError: If both are function invocations with different flags.
    """
    if not (
        isinstance(previous, FunctionInvocation)
        and isinstance(invocation, FunctionInvocation)
    ):
        return
    if previous.ephemeral == invocation.ephemeral:
        return
    label = invocation.label or previous.label or invocation.pod.label
    raise ValueError(
        f"Step {label!r} was already recorded with ephemeral={previous.ephemeral}; "
        f"recording the same step with ephemeral={invocation.ephemeral} is refused. "
        "One step is one node, and its results are either stored or held for the "
        "session: pass the same ephemeral flag to every recording of the step."
    )


@dataclass(frozen=True, slots=True)
class CaptureLeaf:
    """A leaf a pipeline captured: the slot its compiled graph will hold (ITL-1848).

    Args:
        capture_key: The key the leaf was recorded under.
        name: The slot name the compiled graph gives it.
        node_hash: The slot's node hash as text, or ``None`` when it cannot be
            read at capture (compiling then decides).
        described: How a refusal names the leaf (``declared slot 'x'``).
        leaf: The object captured: the stream an explicit slot was declared from,
            or the stream itself. ``None`` when it is not known.
        declared: Whether the leaf came through an explicit slot declaration.
        root: Whether the leaf is a source captured directly.
        compiled: Whether the leaf is a slot a pipeline's compile built.
        named_for_result: Whether a stored result supplied the slot's name.
    """

    capture_key: str
    name: str
    node_hash: str | None
    described: str
    leaf: ReferenceType[Any] | None
    declared: bool
    root: bool
    compiled: bool = False
    named_for_result: bool = False

    def is_object(self, other: CaptureLeaf) -> bool:
        """Whether both leaves are one live object."""
        if self.leaf is None or other.leaf is None:
            return False
        mine = self.leaf()
        return mine is not None and mine is other.leaf()


def _one_object_on_two_slots(leaf: Any, first: str, second: str) -> str:
    """The refusal for one object captured under an explicit name and directly."""
    from orcapod.core.sources.base import RootSource

    what = (
        f"Source {leaf.source_id!r}"
        if isinstance(leaf, RootSource)
        else f"Stream {leaf.label!r}"
    )
    return (
        f"{what} would be read by slots {first!r} and {second!r}. One source object "
        "on two slots is not supported yet (ITL-1559, step 6). Read it through one "
        "slot and branch from that slot."
    )


def _refuse_custom_operator(invocation: PodInvocation) -> None:
    """Refuse an operator invocation whose operator is not a library operator (ITL-2269).

    One rule for a capture (``_validate_invocation``) and for a graph rebuilt from
    invocations (``from_invocations``).

    Raises:
        ValueError: If the invocation's operator is not one of
            ``BUILTIN_OPERATOR_TYPES``; it names the operator class.
    """
    if not isinstance(invocation, OperatorInvocation):
        return
    from orcapod.core.operators import BUILTIN_OPERATOR_TYPES

    operator_type = type(invocation.pod)
    if operator_type not in BUILTIN_OPERATOR_TYPES:
        raise ValueError(
            f"{operator_type.__qualname__}: custom operators are not supported for now."
        )


@dataclass(frozen=True)
class _CompilePlan:
    """A checked compile, ready to publish (ITL-2210).

    Attributes:
        node_map: The compiled nodes by capture key, in graph order.
        graph_keys: Each capture key's graph key.
        kept_labels: Each node kept from the last compile with the label it takes.
        retained: The nodes whose held runs the publication clears.
    """

    node_map: dict[str, Any]
    graph_keys: dict[str, str]
    kept_labels: tuple[tuple[Any, str | None], ...]
    retained: tuple[Any, ...]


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

        # --- Graph keys (ITL-1848) -----------------------------------------
        # The compiled maps above are keyed by graph keys (graph_keys.py): a node's
        # node hash, pinned at the first compile of its capture key and never
        # recomputed. The capture registries keep their capture keys.
        self._graph_key_of: dict[str, str] = {}  # capture key -> graph key
        self._capture_key_of: dict[str, str] = {}  # graph key -> capture key
        self._pinned_slot_names: dict[str, str] = {}  # capture key -> slot name
        # The nodes the last compile kept from the compile before it (ITL-2122).
        self._kept_node_ids: frozenset[int] = frozenset()
        # Leaves recorded so far, by capture key, checked at each new capture. A
        # key holds one leaf per origin: declarations of one slot from several
        # streams share the key, and each origin is kept.
        self._capture_leaves: dict[str, list[CaptureLeaf]] = {}

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def name(self) -> tuple[str, ...]:
        """Pipeline name tuple."""
        return self._name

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
        self._refuse_use_if_interrupted("change the databases of")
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

    @override
    def records_pipeline_steps(self) -> bool:
        """A job or a pipeline records steps into its graph (ITL-2184)."""
        return True

    def record_function_pod_invocation(
        self,
        pod: "cp.FunctionPodProtocol",
        input_stream: "cp.StreamProtocol",
        label: str | None = None,
        ephemeral: bool = False,
    ) -> None:
        """Record a function pod invocation into the graph.

        Args:
            pod: The function pod being invoked.
            input_stream: The upstream stream.
            label: Optional display label for the resulting compiled node.
            ephemeral: Whether the step's new results are held for the session
                only (ITL-2184).

        Raises:
            ValueError: If the same step was recorded before with the other
                ``ephemeral`` flag.
        """
        self._refuse_use_if_interrupted("record a step into")
        self._record_invocation(
            FunctionInvocation(
                pod=pod,
                input_streams=(input_stream,),
                label=label,
                ephemeral=ephemeral,
            )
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
        self._refuse_use_if_interrupted("record a step into")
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
        self._refuse_use_if_interrupted("record a step into")
        self._record_invocation(
            SideEffectInvocation(pod=pod, input_streams=(input_stream,), label=label)
        )

    def _record_invocation(self, invocation: PodInvocation) -> None:
        """Validate the invocation and record it immediately.

        Every check comes before the first change, so a refused invocation leaves
        the graph as it was; a job is marked from the first change until the step
        is recorded (ITL-2210).
        """
        key, input_keys, commit = self._checked_invocation(invocation)
        with self._mark_interrupted("recording a step"):
            commit()
            self._remember_invocation(key, invocation, input_keys)
            self._hash_graph.add_node(key)
            for upstream, upstream_hash in zip(
                invocation.input_streams, input_keys, strict=True
            ):
                self._hash_graph.add_edge(upstream_hash, key)
                self._source_streams.setdefault(upstream_hash, upstream)
            self._invocation_recorded()

    def _invocation_recorded(self) -> None:
        """Called inside the recording of a step, after its last change."""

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
            RuntimeError: If an interrupted operation marked the job (ITL-2210).
        """
        self._refuse_if_interrupted("record a step into")
        self._checked_invocation(invocation)
        return partial(self._record_invocation, invocation)

    def _checked_invocation(
        self, invocation: PodInvocation
    ) -> tuple[str, tuple[str, ...], Callable[[], None]]:
        """Check whether a capture can be recorded and resolve its graph keys.

        Non-source nodes in ``_persistent_node_map`` are keyed by the
        corresponding invocation's content hash while bound, and its node
        hash while unbound. A ``Pipeline`` promotes concrete inputs to
        unbound source declarations when it compiles. The persistent node map
        keeps the keys from capture so its topology can still be resolved.

        Args:
            invocation: The pod invocation to record.

        Returns:
            The invocation hash, the upstream stream hashes, and the call that
            records the capture's stream keys and leaves when the step is recorded.

        Raises:
            ValueError: If the invocation reads a source under another restriction
                than the pipeline's streams read it under now, or two of its inputs
                read one source under two restrictions (ITL-1218), whatever streams
                lead there. Nothing is recorded then.
        """
        from orcapod.pipeline.restrictions import require_one_restriction

        _refuse_custom_operator(invocation)
        inputs = tuple(invocation.input_streams)
        self._validate_capture_sources(inputs)
        uses = tuple(self._source_uses(invocation))
        require_live_source_bindings(stream for _, stream in uses)
        capture_streams = self._capture_key_memo()
        key, input_keys = invocation.capture_keys(
            capture_streams, self._input_graph_key
        )
        # Checked before anything is recorded, so a refused invocation leaves the
        # graph as it was. A restriction does not change a source's identity, so the
        # pipeline keeps one restriction (or none) per source identity, whatever
        # streams lead to it: every source this invocation reads is checked with
        # every source the pipeline's streams read now (nothing is remembered: a
        # slot rebound since the last invocation changes what they read).
        require_consistent_sources(uses)
        require_one_restriction(stream for _, stream in uses)
        _require_one_ephemeral_flag(self._invocation_lut.get(key), invocation)
        # The rules of a compiled graph keyed by node hash (ITL-1848), checked after
        # main's own checks so that their refusals come first.
        leaves = self._new_capture_leaves(inputs, input_keys)

        def commit() -> None:
            self._remember_capture_stream_keys(capture_streams.maps[0])
            self._commit_capture_leaves(leaves, zip(input_keys, inputs, strict=True))

        return key, input_keys, commit

    def _commit_capture_leaves(
        self,
        leaves: Iterable[CaptureLeaf],
        streams: Iterable[tuple[str, StreamProtocol]],
    ) -> None:
        """Record admitted leaves and hold what lies beneath them (ITL-1848).

        Args:
            leaves: Leaves ``_new_capture_leaves`` admitted.
            streams: Capture key and stream of each input, leaves among them.
        """
        new_keys: set[str] = set()
        for leaf in leaves:
            self._capture_leaves.setdefault(leaf.capture_key, []).append(leaf)
            self._prune_capture_leaves(leaf.capture_key)
            new_keys.add(leaf.capture_key)
        held: set[str] = set()
        for input_key, stream in streams:
            if input_key in new_keys and input_key not in held:
                held.add(input_key)
                self._hold_captured(stream)

    # ------------------------------------------------------------------
    # Capture leaves (ITL-1848)
    # ------------------------------------------------------------------

    def _prune_capture_leaves(self, key: str) -> None:
        """Drop the leaves of *key* whose declared origin has died.

        Every leaf of one capture key describes one slot (one name and schema), so
        the first is kept when none is alive: the structural checks still see the
        slot. A key holds at most one leaf per live origin, or one leaf.
        """
        leaves = self._capture_leaves.get(key)
        if leaves is None or len(leaves) < 2:
            return
        # A leaf with no reference names no live object (its origin was gone at
        # capture, or it cannot be referenced weakly): it is kept only as the first.
        live = [
            leaf for leaf in leaves if leaf.leaf is not None and leaf.leaf() is not None
        ]
        if len(live) < len(leaves):
            self._capture_leaves[key] = live or leaves[:1]

    def _origin_ref(
        self, origin: StreamProtocol, key: str
    ) -> ReferenceType[StreamProtocol]:
        """A weak reference to a declared origin that prunes *key* when it dies."""
        owner = ref(self)

        def prune(_dead: ReferenceType[StreamProtocol]) -> None:
            graph = owner()
            if graph is not None:
                graph._prune_capture_leaves(key)

        return ref(origin, prune)

    def _new_capture_leaves(
        self, inputs: tuple[StreamProtocol, ...], input_keys: tuple[str, ...]
    ) -> list[CaptureLeaf]:
        """Describe the leaves this capture adds and refuse the ones A refuses.

        Refused, before anything is recorded: one object captured through an
        explicit slot declaration and directly (spec rows 53, 54, 66 and 68), and a
        new leaf whose slot would have the node hash of another leaf's slot (rows 37
        and 38: a node hash is unique within a pipeline). Two sources sharing one
        slot name are left to main's own refusals.

        A known capture key is skipped, except a declaration from a stream no leaf
        of that key was declared from: declarations of one slot name and schema
        share their key, and each origin is kept, so the refusal of one object
        captured both ways does not depend on which declaration came first.

        Raises:
            InconsistentSourceError: Naming the slot and both leaves.
        """
        staged: list[CaptureLeaf] = []
        for stream, key in zip(inputs, input_keys, strict=True):
            same_key = [
                *self._capture_leaves.get(key, ()),
                *(leaf for leaf in staged if leaf.capture_key == key),
            ]
            if (
                same_key
                or key in self._invocation_lut
                or key in self._source_streams
                or key in self._graph_key_of
            ) and not self._declared_from_new_origin(stream, same_key):
                continue
            leaf = self._describe_capture_leaf(stream, key)
            known = [
                *chain.from_iterable(self._capture_leaves.values()),
                *staged,
            ]
            self._refuse_one_object_twice(leaf, known)
            for other in known:
                if leaf.name == other.name and (
                    leaf.named_for_result or other.named_for_result
                ):
                    raise SourceSlotNameCollisionError(
                        f"{other.described} and {leaf.described} would take the slot "
                        f"name {leaf.name!r}. Give a stored-result source a distinct "
                        "name with source_id=..."
                    )
            self._refuse_shared_node_hash(leaf, known)
            staged.append(leaf)
        return staged

    @staticmethod
    def _declared_from_new_origin(
        stream: StreamProtocol, same_key: list[CaptureLeaf]
    ) -> bool:
        """Whether ``stream`` declares a known slot from a stream no leaf names."""
        from orcapod.core.nodes.source_node import SourceNode

        if not isinstance(stream, SourceNode):
            return False
        declared_from = stream._declared_from  # pyright: ignore[reportPrivateUsage]  # the stream the slot was declared from
        origin = declared_from() if declared_from is not None else None
        if origin is None:
            return False
        return not any(
            leaf.leaf is not None and leaf.leaf() is origin for leaf in same_key
        )

    def _describe_capture_leaf(self, stream: StreamProtocol, key: str) -> CaptureLeaf:
        """Describe a new leaf: the slot name and node hash compiling will give it."""
        from orcapod.core.nodes.source_node import (
            SourceNode,
            SourceNodeBase,
            slot_name_for,
        )
        from orcapod.core.sources.base import RootSource
        from orcapod.core.sources.derived_source import DerivedSource
        from orcapod.types import ContentHash

        declared = isinstance(stream, SourceNode)
        compiled = declared and stream._built_by_compile  # pyright: ignore[reportPrivateUsage]  # set by a compile
        if declared:
            name = stream.name
            described = (
                f"compiled slot {name!r}" if compiled else f"declared slot {name!r}"
            )
            declared_from = stream._declared_from  # pyright: ignore[reportPrivateUsage]  # the stream the slot was declared from
            origin = declared_from() if declared_from is not None else None
            leaf = self._origin_ref(origin, key) if origin is not None else None
        else:
            origin = stream
            name = slot_name_for(stream, ContentHash.from_string(key))
            if isinstance(stream, RootSource):
                described = f"source {stream.source_id!r}"
            elif isinstance(stream, SourceNodeBase):
                described = f"slot {name!r}"
            elif stream.producer is None:
                described = f"raw stream {name!r}"
            else:
                described = f"prebuilt stream {name!r}"
            try:
                leaf = ref(stream)
            except TypeError:
                leaf = None
        try:
            node_hash: str | None = (
                SourceNode.from_stream(stream, name=None if declared else name)
                .node_hash()
                .to_string()
            )
        except (
            InputValidationError,
            ValueError,
            TypeError,
            KeyError,
            AttributeError,
            RuntimeError,
        ):
            # A leaf that cannot be a slot (a joined stream's system tags): main's
            # own checks refuse it, at capture or at compile, with main's error.
            node_hash = None
        return CaptureLeaf(
            capture_key=key,
            name=name,
            node_hash=node_hash,
            described=described,
            leaf=leaf,
            declared=declared,
            root=isinstance(stream, RootSource),
            compiled=compiled,
            named_for_result=(
                isinstance(origin, DerivedSource) and origin.default_slot_name == name
            ),
        )

    @staticmethod
    def _refuse_one_object_twice(leaf: CaptureLeaf, known: list[CaptureLeaf]) -> None:
        """Refuse one object captured through a declaration and directly (R-53/54, R-MIX)."""
        mixed = [
            other
            for other in known
            if other.declared != leaf.declared and other.is_object(leaf)
        ]
        if not mixed:
            return
        obj = leaf.leaf() if leaf.leaf is not None else None
        for other in mixed:
            if other.name != leaf.name:
                raise InconsistentSourceError(
                    _one_object_on_two_slots(obj, other.name, leaf.name)
                )
        raise InconsistentSourceError(
            "The same stream is captured directly and through a slot declared from "
            f"it (slot {leaf.name!r}). Use the slot declaration or capture the "
            "stream directly, not both (ITL-1559)."
        )

    @staticmethod
    def _refuse_shared_node_hash(leaf: CaptureLeaf, known: list[CaptureLeaf]) -> None:
        """Refuse a second leaf whose slot takes another leaf's node hash (rows 37, 38)."""
        if leaf.node_hash is None:
            return
        for other in known:
            if (
                other.node_hash != leaf.node_hash
                or other.capture_key == leaf.capture_key
            ):
                continue
            if other.root and leaf.root:
                # Two sources with one slot name: main refuses them itself, when
                # capturing (one content hash) or compiling (one slot name).
                continue
            remedy = (
                # A compiled slot keeps its name: from_stream returns it unchanged.
                "Capture the source itself in place of the compiled slot, or read "
                "every use through one slot declared with "
                "SourceNode.from_stream(source, name=...)."
                if other.compiled or leaf.compiled
                else "Read the source through one of them, or give the second its own "
                "slot name with SourceNode.from_stream(stream, name=...)."
            )
            raise InconsistentSourceError(
                f"Slot {leaf.name!r} would be two slots with one node hash: "
                f"{other.described} and {leaf.described} are distinct objects. A node "
                "hash names one node within a pipeline (ITL-1559), and a slot holds "
                "one source object until source equivalence is defined (ITL-1553). "
                f"{remedy}"
            )

    def _hold_captured(self, stream: StreamProtocol) -> None:
        """Keep a captured leaf's inputs, and those beneath it, as they are (ITL-1848).

        The leaf names its slot by its content, so a rewire beneath it would rename
        a slot this graph holds. This graph's own compiled nodes are not held.
        """
        from orcapod.core.streams.base import StreamBase

        own = {id(node) for node in self._persistent_node_map.values()}
        seen: set[int] = set()
        pending: list[Any] = [stream]
        while pending:
            current = pending.pop()
            if id(current) in seen or id(current) in own:
                continue
            seen.add(id(current))
            if isinstance(current, StreamBase):
                current._hold_for_capture(self)  # pyright: ignore[reportPrivateUsage]  # the capturing graph holds it
            try:
                pending.extend(current.upstreams)
            except (AttributeError, TypeError, ValueError, RuntimeError):
                continue

    def _input_graph_key(self, upstream: StreamProtocol) -> str:
        """Return the capture graph key for an invocation input."""
        return graph_hash(upstream).to_string()

    def _capture_key_memo(self) -> ChainMap[int, CaptureStreamKeys]:
        """Reuse upstream keys until binding or upstream invalidation."""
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
        for identity, (stream, key) in keys.items():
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
            self._capture_stream_keys[identity] = (stream_ref, key)

    def _remember_invocation(
        self, key: str, invocation: PodInvocation, input_keys: tuple[str, ...]
    ) -> None:
        """Keep the smallest explicit label when identical invocations share a node."""
        previous = self._invocation_lut.get(key)
        if previous is not None and previous.label is not None:
            if invocation.label is None or previous.label < invocation.label:
                return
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
        stream = self._source_streams[key]
        node = self.source_node_class.from_stream(stream)
        if node is not stream:
            # A slot a compile builds is not a declaration: it has no origin to
            # refuse as R-53/54. Captured beside its source in another pipeline it is
            # refused as two slots with one node hash (ROWS-37-38, ITL-1848). A slot
            # the user declared (returned as it is) keeps its origin.
            node._declared_from = None
            node._built_by_compile = True
        return node

    def _operator_node_from_recording(
        self, key: str, invocation: PodInvocation, inputs: tuple[StreamProtocol, ...]
    ) -> Any:
        """Compile a recorded operator invocation."""
        return self.operator_node_class(
            operator=invocation.pod, input_streams=inputs, label=invocation.label
        )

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
        return resolve_node_attribute(self, item, "_nodes")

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

        A node whose step is unchanged (the same pod object over the same
        upstream objects, in order) is kept as the same object, with its settings;
        every other node is built anew. The whole graph is still validated and
        published on every compile.

        Raises:
            ValueError: If one source is read under two different restrictions
                (ITL-1218), judged from what the recorded streams read now.
        """
        self._compile_nodes()

    def _compile_nodes(
        self,
        validate_nodes: Callable[[Iterable[NodeT]], None] | None = None,
        *,
        initial_nodes: Mapping[str, NodeT] | None = None,
        clear_initial_runs: bool = True,
    ) -> None:
        """Build and publish compiled nodes, optionally checking them first.

        Args:
            validate_nodes: Checks the nodes before anything is published.
            initial_nodes: Nodes given as they are, by capture key (a job's
                template nodes); they are neither rebuilt nor relabelled.
            clear_initial_runs: Whether the given nodes drop their held runs, as a
                kept node does; a template import keeps them.
        """
        self._publish_compile(
            self._prepare_compile(
                validate_nodes,
                initial_nodes=initial_nodes,
                clear_initial_runs=clear_initial_runs,
            )
        )

    def _prepare_compile(
        self,
        validate_nodes: Callable[[Iterable[NodeT]], None] | None = None,
        *,
        initial_nodes: Mapping[str, NodeT] | None = None,
        clear_initial_runs: bool = True,
    ) -> _CompilePlan:
        """Build and check the compiled nodes without changing a published one.

        Every check of a compile happens here, so a refused compile changes no node
        the pipeline shows: a new node takes its label at once, a kept node only
        when ``_publish_compile`` publishes the plan (ITL-2210).

        Args:
            validate_nodes: Checks the nodes before anything is published.
            initial_nodes: Nodes given as they are, by capture key (a job's
                template nodes); they are neither rebuilt nor relabelled.
            clear_initial_runs: Whether the given nodes drop their held runs, as a
                kept node does; a template import keeps them.

        Returns:
            The checked nodes, their graph keys and the labels the kept nodes take.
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

        # A recompile keeps each node whose recording is unchanged, with everything
        # attached to it (databases, cache mode, node config): a node rebuilt on the
        # job's defaults would drop them silently (ITL-2122).
        previous: dict[str, Any] = (
            self._capture_keyed(self._persistent_node_map)
            if self._compiled and self._keeps_compiled_nodes()
            else {}
        )
        kept: dict[int, Any] = {}
        recorded_labels: dict[str, str | None] = {}

        def kept_source(key: str, candidate: Any) -> Any:
            """Return the previous slot for ``key`` when it can be kept, else ``candidate``.

            A slot is kept when its class, name, bound source, origin and graph key
            are unchanged. A kept slot is recorded in ``kept``, and the label the
            candidate would have is recorded in ``recorded_labels``.

            Args:
                key: The slot's capture key.
                candidate: The slot built from the recording now.

            Returns:
                The previous slot when kept; otherwise ``candidate``.
            """
            prev = previous.get(key)
            if prev is None or prev is candidate:
                return candidate
            if (
                type(prev) is type(candidate)
                and prev.name == candidate.name
                and getattr(prev, "bound_source", None)
                is getattr(candidate, "bound_source", None)
                and getattr(prev, "_built_by_compile", False)
                == getattr(candidate, "_built_by_compile", False)
                and compiled_graph_key(prev, key) == compiled_graph_key(candidate, key)
            ):
                kept[id(prev)] = prev
                # The label it would have if built now, before the suffix pass.
                recorded_labels[key] = candidate._label
                return prev
            return candidate

        def kept_step(
            key: str, invocation: PodInvocation, upstream_nodes: list[Any]
        ) -> Any | None:
            """Return the previous step for ``key`` when it can be kept, else ``None``.

            A step is kept when it has the same pod object over the same upstream
            node objects, in order; a kept step is recorded in ``kept``.

            Args:
                key: The step's capture key.
                invocation: The recorded invocation.
                upstream_nodes: The step's upstream nodes in this compile.

            Returns:
                The previous step when kept; otherwise ``None``.
            """
            prev = previous.get(key)
            if (
                prev is not None
                and prev.producer is invocation.pod
                and len(prev.upstreams) == len(upstream_nodes)
                and all(
                    a is b for a, b in zip(prev.upstreams, upstream_nodes, strict=True)
                )
            ):
                kept[id(prev)] = prev
                return prev
            return None

        # 1. Resolve source nodes in hash order, then insert them by their slot
        # labels. The original stream hash breaks ties between identical labels.
        initial_nodes = initial_nodes or {}
        sources: list[tuple[str, Any, str]] = []
        for h in sorted(
            self._source_streams.keys()
            - self._invocation_lut.keys()
            - initial_nodes.keys()
        ):
            candidate = self._source_node_from_recording(h)
            sources.append((h, kept_source(h, candidate), candidate.label))
        node_map: dict[str, Any] = dict(initial_nodes)
        node_map.update(
            (h, node)
            for h, node, _ in sorted(sources, key=lambda item: (item[2], item[0]))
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
            if isinstance(node, source_node_cls):
                name_to_hashes.setdefault(node._name, []).append(h)
        for node_name, hashes in name_to_hashes.items():
            if len(hashes) <= 1:
                continue
            if any(key in initial_nodes for key in hashes):
                from orcapod.errors import InconsistentSourceError

                raise InconsistentSourceError(
                    f"Source slot {node_name!r} already exists in the pipeline job "
                    "template. Use that slot or give the new source its own name."
                )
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
            recorded_labels[key] = inv.label
            if (node := kept_step(key, inv, upstream_nodes)) is not None:
                node_map[key] = node
            elif isinstance(inv, FunctionInvocation):
                node_map[key] = self.function_node_class(
                    function_pod=inv.pod,
                    input_stream=upstream_nodes[0],
                    label=inv.label,
                    ephemeral=inv.ephemeral,
                )
            elif isinstance(inv, SideEffectInvocation):
                node_map[key] = self.side_effect_node_class(
                    side_effect_pod=inv.pod,
                    input_stream=upstream_nodes[0],
                    label=inv.label,
                )
            else:
                node_map[key] = self._operator_node_from_recording(
                    key, inv, tuple(upstream_nodes)
                )

        # Read by a job's checks of the databases it would attach to new nodes: the
        # nodes kept here and the ones given as they are (a job's template nodes),
        # which keep what is attached to them too.
        self._kept_node_ids = frozenset(kept) | frozenset(
            id(node) for node in initial_nodes.values()
        )
        # A kept step takes its recorded label (no hash holds a label), so the
        # suffixes below are those of a compile from scratch.
        labels: dict[int, str | None] = {
            id(node): recorded_labels[key]
            if id(node) in kept and key in recorded_labels
            else node._label
            for key, node in node_map.items()
        }
        node_map = self._suffixed_and_checked(
            node_map, validate_nodes, initial_nodes, labels, kept
        )
        graph_keys = self._graph_keys_for(node_map)
        return _CompilePlan(
            node_map=node_map,
            graph_keys=graph_keys,
            kept_labels=tuple((node, labels[id(node)]) for node in kept.values()),
            retained=(
                *kept.values(),
                *(initial_nodes.values() if clear_initial_runs else ()),
            ),
        )

    def _publish_compile(self, plan: _CompilePlan) -> None:
        """Publish a checked compile: the new graph, with the kept nodes' labels."""
        self._publish_compiled_nodes(
            plan.node_map, plan.graph_keys, kept_labels=plan.kept_labels
        )
        # A kept job step holds no run afterwards, as a rebuilt one would not: the
        # next run reads its stored results again (state rule, ITL-1095). A blueprint
        # node holds no run, and a source keeps its binding.
        for node in plan.retained:
            # Every run-holding kind clears its run; a test of the class keeps the
            # node's own type, which declares the method.
            if issubclass(type(node), RunHoldingNode):
                node.clear_cache()

    def _mark_interrupted(self, operation: str) -> AbstractContextManager[None]:
        """Mark the pipeline while ``operation`` changes it; a pipeline has no mark.

        ``PipelineJob`` overrides it: an operation interrupted inside the block
        leaves the job refusing every operation (ITL-2210).

        Args:
            operation: What the block does, as a refusal names it.

        Returns:
            A block that marks nothing.
        """
        return nullcontext()

    def _refuse_if_interrupted(self, action: str) -> None:
        """Refuse ``action`` on an interrupted pipeline; a pipeline is never marked.

        Args:
            action: What is refused, as the message says it.
        """

    def _refuse_use_if_interrupted(self, action: str) -> None:
        """Refuse a use of an interrupted pipeline; a pipeline is never marked.

        Every public method that reads or changes a pipeline calls it first
        (``PipelineJob`` overrides it, ITL-2210).

        Args:
            action: What is refused, as the message says it.
        """

    def _keeps_compiled_nodes(self) -> bool:
        """Whether a recompile may keep the nodes of the previous compile."""
        return True

    def _suffixed_and_checked(
        self,
        node_map: dict[str, Any],
        validate_nodes: Callable[[Iterable[NodeT]], None] | None,
        initial_nodes: Mapping[str, NodeT],
        labels: dict[int, str | None],
        kept: Mapping[int, Any],
    ) -> dict[str, Any]:
        """Give colliding labels their suffixes, order the nodes and check them.

        Args:
            node_map: The compiled nodes by capture key.
            validate_nodes: Checks the nodes before anything is published.
            initial_nodes: Nodes given as they are, by capture key.
            labels: Each node's explicit label as this compile gives it, by
                ``id``; the suffixes are written into it.
            kept: The nodes kept from the last compile, by ``id``: they take their
                labels when the compile is published, every other node now.

        Returns:
            The nodes in graph order.
        """

        def shown(node: Any) -> str:
            # The label property's rule, over the label this compile gives.
            return labels[id(node)] or node.computed_label() or type(node).__name__

        # 4. Reserve every original label before generating any suffixes.
        name_candidates: dict[str, list] = {}
        for node in node_map.values():
            name_candidates.setdefault(shown(node), []).append(node)

        reserved_names = set(name_candidates)
        initial_node_ids = {id(node) for node in initial_nodes.values()}
        for label, nodes in name_candidates.items():
            if len(nodes) > 1:
                if any(id(node) in initial_node_ids for node in nodes):
                    nodes = [node for node in nodes if id(node) not in initial_node_ids]
                else:
                    explicitly_named = [
                        node for node in nodes if labels[id(node)] is not None
                    ]
                    if len(explicitly_named) == 1:
                        # A computed label can coincide with an otherwise unique explicit one.
                        nodes = [
                            node for node in nodes if node is not explicitly_named[0]
                        ]
                sorted_nodes = sorted(nodes, key=lambda n: graph_hash(n).to_string())
                i = 1
                for node in sorted_nodes:
                    key = f"{label}_{i}"
                    while key in reserved_names:
                        i += 1
                        key = f"{label}_{i}"
                    reserved_names.add(key)
                    labels[id(node)] = key
                    i += 1

        # A new node is not published yet, so it takes its label now and the
        # checks name it so; a kept one keeps its own until publication.
        for node in node_map.values():
            if id(node) not in kept:
                node._label = labels[id(node)]
        # Ties are broken by the label this compile gives, a kept node's too, so a
        # recompile orders its steps as a fresh compile of the same recording.
        node_map = self._ordered_node_map(node_map, self._hash_graph, shown)
        if validate_nodes is not None:
            validate_nodes(node_map.values())
        return node_map

    def _publish_compiled_nodes(
        self,
        node_map: dict[str, Any],
        graph_keys: Mapping[str, str],
        *,
        kept_labels: Iterable[tuple[Any, str | None]] = (),
    ) -> None:
        """Publish checked nodes; every refusal came before (ITL-1848).

        Everything is built before anything is published, and every map is
        published by graph key, after the key translation that reads it (ITL-2202):
        a compile interrupted at any point leaves either the previous node map or the
        new one, both keyed by graph keys, so the next compile finds every slot and
        step, and its binding, under the key it looks up.
        """
        source_node_cls = self.source_node_class

        # 5. Build node_graph (OrcaDAG with node objects as vertices).
        graph_edges = sorted(self._hash_graph.edges())
        # The node hashes were checked above (_require_one_node_per_graph_key).
        node_dag: OrcaDAG[NodeT] = CompiledDAG._from_checked(  # pyright: ignore[reportPrivateUsage]  # node hashes checked by _graph_keys_for
            node_map.values(),
            (
                (node_map[up_hash], node_map[down_hash])
                for up_hash, down_hash in graph_edges
                if up_hash in node_map and down_hash in node_map
            ),
        )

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

        # 7. The fields used by is_runnable(), run(), and save(), by graph key.
        persistent_node_map = rekeyed(node_map, graph_keys)
        node_lut = {
            h: n
            for h, n in persistent_node_map.items()
            if not isinstance(n, source_node_cls)
        }
        upstreams = {
            h: n
            for h, n in persistent_node_map.items()
            if isinstance(n, source_node_cls)
        }
        keyed_edges = rekeyed_edges(graph_edges, graph_keys)
        capture_key_of = {
            **self._capture_key_of,
            **{graph: capture for capture, graph in graph_keys.items()},
        }

        # Publish: the key translation first, then the node map, which a compile
        # interrupted from here on has published (the caller checks its identity).
        self._graph_key_of.update(graph_keys)
        self._capture_key_of = capture_key_of
        self._persistent_node_map = persistent_node_map
        # A kept node shows its label until the graph that relabels it is
        # published (ITL-2210).
        for node, label in kept_labels:
            node._label = label
        self._nodes = {node.label: node for node in node_map.values()}
        self._node_graph = node_dag
        self._node_lut = node_lut
        self._upstreams = upstreams
        self._graph_edges = keyed_edges
        self._pinned_slot_names.update(
            (key, node.name)
            for key, node in node_map.items()
            if isinstance(node, source_node_cls)
        )

        self._compiled = True

    # ------------------------------------------------------------------
    # Graph keys (ITL-1848)
    # ------------------------------------------------------------------

    def _graph_keys_for(self, node_map: Mapping[str, Any]) -> dict[str, str]:
        """Give each compiled node its graph key, pinned at its first compile.

        Args:
            node_map: The compiled nodes by capture key, slots first.

        Returns:
            Capture key to graph key.

        Raises:
            InconsistentSourceError: If a slot's name or schema, or a step's node
                hash, changed since its first compile (row 87; following such a
                change is ITL-1847), or two distinct nodes would share one node
                hash.
        """
        keys: dict[str, str] = {}
        for capture_key, node in node_map.items():
            current = compiled_graph_key(node, capture_key)
            pinned = self._graph_key_of.get(capture_key)
            if pinned is None or is_legacy_graph_key(pinned):
                keys[capture_key] = current if pinned is None else pinned
                continue
            if pinned != current:
                if capture_key in self._pinned_slot_names:
                    raise InconsistentSourceError(
                        "Cannot recompile source slot "
                        f"{self._pinned_slot_names[capture_key]!r}: its name or schema "
                        f"changed since it was captured (now {node.name!r}) "
                        "(ITL-1559). Build a new pipeline or job; following such a "
                        "change is ITL-1847."
                    )
                raise InconsistentSourceError(
                    f"Cannot recompile step {node.label!r}: its node hash changed "
                    "since it was captured (ITL-1559). Build a new pipeline or job; "
                    "following such a change is ITL-1847."
                )
            keys[capture_key] = pinned
        self._require_one_node_per_graph_key(node_map, keys)
        return keys

    @staticmethod
    def _require_one_node_per_graph_key(
        nodes: Mapping[str, Any], keys: Mapping[str, str | None]
    ) -> None:
        """A node hash is unique within a pipeline: refuse two nodes under one key.

        Asserted at every compile, and when a graph is built from another or loaded
        (ITL-1848). Never resolved by a tie-break.

        Args:
            nodes: The nodes by capture key.
            keys: Each capture key's graph key (``None``: a node without one).

        Raises:
            InconsistentSourceError: Naming both nodes: two slots when slots share a
                node hash (the steps below them then share one too), so the error
                names what its remedy renames.
        """
        pairs = shared_graph_keys(keys)
        if not pairs:
            return
        slots = [
            pair
            for pair in pairs
            if getattr(nodes[pair[1]], "node_type", None) == "source"
        ]
        _, first, second = (slots or pairs)[0]
        raise shared_node_hash_error(nodes[first], nodes[second])

    def _publish_graph_keys(self, keys: Mapping[str, str]) -> None:
        """Re-key the compiled maps, given by capture key, to their graph keys."""
        self._persistent_node_map = rekeyed(self._persistent_node_map, keys)
        self._node_lut = rekeyed(self._node_lut, keys)
        self._upstreams = rekeyed(self._upstreams, keys)
        self._graph_edges = rekeyed_edges(self._graph_edges, keys)
        self._graph_key_of.update(keys)
        self._capture_key_of = {graph: capture for capture, graph in keys.items()}

    def _capture_key(self, graph_key: str) -> str:
        """The capture key of a compiled node's graph key."""
        return self._capture_key_of.get(graph_key, graph_key)

    def _compiled_key(self, capture_key: str) -> str:
        """The graph key of a capture key."""
        return self._graph_key_of.get(capture_key, capture_key)

    def _capture_keyed(self, mapping: Mapping[str, _V]) -> dict[str, _V]:
        """A compiled map re-keyed by capture keys, in its order."""
        return rekeyed(mapping, self._capture_key_of)

    def _capture_keyed_edges(self) -> list[tuple[str, str]]:
        """The compiled edge list by capture keys, in its order."""
        return rekeyed_edges(self._graph_edges, self._capture_key_of)

    @staticmethod
    def _ordered_node_map(
        nodes: dict[str, Any],
        graph: nx.DiGraph[str],
        label_of: Callable[[Any], str] | None = None,
    ) -> dict[str, Any]:
        """Order compiled or restored nodes with slots first and dependencies intact.

        Args:
            nodes: The nodes by key.
            graph: Their dependency graph.
            label_of: The label each node will show, when it is not its current
                one (a compile gives a kept node its label at publication).

        Returns:
            The nodes in that order.
        """
        from orcapod.core.nodes.source_node import SourceNodeBase

        def label(node: Any) -> str:
            return label_of(node) if label_of is not None else node.label

        def order_key(key: str) -> tuple[int, str, str, str]:
            node = nodes.get(key)
            if isinstance(node, SourceNodeBase):
                return (0, node.name, label(node), key)
            if node is None:  # An unrestored node may still be in the saved graph.
                return (1, key, "", key)
            # Live and saved nodes share the schema-only pipeline hash.
            return (1, node.pipeline_hash().to_string(), label(node), key)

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
        fn_node_cls = cast("type[FunctionNodeBase]", self.function_node_class)
        source_streams: dict[str, Any] = {}
        # Map node_hash (from _persistent_node_map / _hash_graph) → invocation.
        # Using node_hash (not inv.content_hash()) so the topological sort keys
        # from _hash_graph align with inv_by_node_hash.
        inv_by_node_hash: dict[str, PodInvocation] = {}

        for node_hash, node in self._capture_keyed(self._persistent_node_map).items():
            if isinstance(node, source_node_cls):
                source_streams[
                    graph_hash(cast("IdentityChainProtocol", node)).to_string()
                ] = node
            elif isinstance(node, fn_node_cls):
                if node._function_pod is None:
                    from orcapod.pipeline.serialization import saved_function_name

                    function_name = saved_function_name(node._descriptor)
                    raise RuntimeError(
                        f"Cannot build invocations for node {node.label!r}: "
                        f"function {function_name!r} could not be restored. "
                        "Use PipelineJob.load() with the saved job file to reuse "
                        "stored results for this function."
                    )
                inv_by_node_hash[node_hash] = FunctionInvocation(
                    pod=node._function_pod,
                    input_streams=(node.upstreams[0],),
                    label=node._label,
                    ephemeral=node.ephemeral,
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
        for invocation in graph.invocations:
            _refuse_custom_operator(invocation)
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
        # The leaves pass the checks a direct capture applies, and are held as a
        # direct capture holds them (ITL-1848).
        imported = tuple(graph.source_streams.items())
        leaves = instance._new_capture_leaves(
            tuple(stream for _, stream in imported), tuple(key for key, _ in imported)
        )
        instance._commit_capture_leaves(leaves, imported)
        instance._source_streams = dict(graph.source_streams)
        capture_streams = instance._capture_key_memo()
        for inv in graph.invocations:
            key, input_keys = inv.capture_keys(
                capture_streams, instance._input_graph_key
            )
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
