"""AbstractPipelineBase — shared recording mechanism for Pipeline and PipelineJob."""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from collections.abc import Callable, Hashable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from copy import copy
from dataclasses import dataclass, field
from itertools import chain
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Generic, Literal, TypeVar, cast
from weakref import ref

from orcapod.core.identity_chains import (
    IdentityChainsMixin,
    assign_graph_key,
    graph_hash,
    graph_key,
)
from orcapod.core.nodes.function_node import FunctionNodeBase
from orcapod.core.nodes.source_node import (
    SourceJobNode,
    SourceNode,
    SourceNodeBase,
    slot_name_for,
)
from orcapod.core.output_bindings import identity_transaction
from orcapod.core.sources.base import RootSource
from orcapod.core.streams.base import StreamBase
from orcapod.core.tracker import AutoRegisteringContextBasedTracker
from orcapod.errors import InconsistentSourceError, UnboundSourceError
from orcapod.pipeline.dag import (
    OrcaDAG,
    default_node_key,
    keyed_dag,
    node_key_in,
    public_dag,
    require_membership_key,
)
from orcapod.pipeline.pod_invocation import (
    FunctionInvocation,
    OperatorInvocation,
    PodInvocation,
    SideEffectInvocation,
)
from orcapod.pipeline.restrictions import streams_beneath
from orcapod.pipeline.source_consistency import (
    invocation_source_uses,
    require_consistent_sources,
    require_distinct_slot_bindings,
    require_live_source_bindings,
)
from orcapod.protocols import core_protocols as cp
from orcapod.side_effects import SideEffectNode
from orcapod.utils.lazy_module import LazyModule

if TYPE_CHECKING:
    import networkx as nx

    from orcapod.pipeline.diagram import PipelineDiagram
    from orcapod.pipeline.source_consistency import SourceUse
    from orcapod.protocols.core_protocols import StreamProtocol
    from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
    from orcapod.protocols.hashing_protocols import (
        ContentIdentifiableProtocol,
        IdentityChainProtocol,
    )
    from orcapod.types.provenance import Highlight
else:
    nx = LazyModule("networkx")

logger = logging.getLogger(__name__)

NodeT = TypeVar("NodeT", bound=Hashable)
_capture_batch: ContextVar[tuple[object, set[int], list[Callable[[], None]]] | None] = (
    ContextVar("capture_batch", default=None)
)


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


def _leaf_object(stream: cp.StreamProtocol) -> cp.StreamProtocol:
    if isinstance(stream, SourceJobNode):
        return stream.bound_source if stream.bound_source is not None else stream
    if isinstance(stream, SourceNode) and stream._declared_stream is not None:
        return stream._declared_stream
    return stream


def _capture_object_ref(value: object) -> Callable[[], object | None]:
    """Track object identity without retaining coalesced calls where possible."""
    try:
        return ref(value)
    except TypeError:
        # A user implementation of a pod or stream protocol may use slots.
        return lambda: value


def _has_execution_binding(stream: StreamProtocol) -> bool:
    """Return whether a slot has concrete input data for execution identity."""
    pending = [stream]
    seen: set[int] = set()
    while pending:
        current = pending.pop()
        if isinstance(current, SourceNode) or (
            isinstance(current, SourceJobNode) and current.bound_source is None
        ):
            return False
        token = id(current)
        if token not in seen:
            seen.add(token)
            pending.extend(streams_beneath(current))
    return True


def _legacy_key(element: ContentIdentifiableProtocol) -> str | None:
    """Read a legacy content key where the element implements one."""
    try:
        return element.content_hash().to_string()
    except UnboundSourceError:
        return (
            graph_hash(element).to_string()
            if isinstance(element, IdentityChainsMixin)
            else None
        )
    except NotImplementedError:
        return None


def _slot_step_collision(name: str) -> None:
    raise InconsistentSourceError(
        f"Slot {name!r} and an in-graph step share a legacy execution "
        "identity. Capture the step inside the graph and reuse its "
        "output (ITL-1559)."
    )


class ExecutionRoles:
    """Index the concrete legacy keys held by distinct slots and retained steps."""

    def __init__(self) -> None:
        self._slots: dict[str, str] = {}
        self._steps: dict[str, set[str]] = {}
        self._step_roles: dict[str, str] = {}

    def shared_step_keys(self) -> set[str]:
        """Return steps whose legacy digest is also held by a different step."""
        return {
            key for steps in self._steps.values() if len(steps) > 1 for key in steps
        }

    def prepare(
        self,
        slots: Iterable[tuple[str, str | None]],
        step_key: str | None = None,
        step_role: str | None = None,
    ) -> Callable[[], None]:
        """Validate proposed roles and return their publication callback."""
        staged: dict[str, str] = {}
        for name, digest in slots:
            if digest is None:
                continue
            first = self._slots.get(digest, staged.setdefault(digest, name))
            if first != name:
                raise InconsistentSourceError(
                    f"Slots {first!r} and {name!r} share a legacy execution "
                    "identity. Bind distinct sources to the slots, or read "
                    "through one slot and branch from it (ITL-1559)."
                )

        for role, name in staged.items():
            steps = self._steps.get(role)
            if steps and (len(steps) > 1 or step_key not in steps):
                _slot_step_collision(name)
        if step_role is not None:
            name = self._slots.get(step_role, staged.get(step_role))
            if name is not None:
                _slot_step_collision(name)

        def publish() -> None:
            for role, name in staged.items():
                self._slots.setdefault(role, name)
            if step_key is not None:
                old_role = self._step_roles.pop(step_key, None)
                if old_role is not None:
                    steps = self._steps[old_role]
                    steps.remove(step_key)
                    if not steps:
                        del self._steps[old_role]
                if step_role is not None:
                    self._step_roles[step_key] = step_role
                    self._steps.setdefault(step_role, set()).add(step_key)

        return publish


def execution_roles_for(
    slots: Iterable[tuple[str, StreamProtocol]],
    steps: Iterable[tuple[str, ContentIdentifiableProtocol]],
) -> ExecutionRoles:
    """Build a validated index for a resolved graph."""
    roles = ExecutionRoles()
    roles.prepare(
        (
            name,
            _legacy_key(
                stream.bound_source
                if isinstance(stream, SourceJobNode) and stream.bound_source is not None
                else stream
            ),
        )
        for name, stream in slots
        if _has_execution_binding(stream)
    )()
    for key, step in steps:
        roles.prepare((), key, _legacy_key(step))()
    return roles


def _leaf_description(stream: cp.StreamProtocol, name: str) -> str:
    if isinstance(stream, RootSource):
        return f"source {stream.source_id!r}"
    if isinstance(stream, SourceNodeBase):
        return f"declared slot {stream.name!r}"
    kind = "prebuilt stream" if stream.upstreams else "raw stream"
    return f"{kind} {name!r}"


@dataclass(frozen=True)
class InvocationGraph:
    """Interchange value object between Pipeline and PipelineJob.

    Carries a topologically ordered tuple of ``PodInvocation`` objects and a
    mapping from node-key string to the corresponding source stream.
    Both classes exchange representations by converting to this neutral form
    via ``to_invocations()`` and reconstructing via ``from_invocations()``.

    Args:
        invocations: Topologically ordered sequence of pod invocations
            (sources excluded).
        source_streams: Mapping of node-key string → source stream
            (nodes whose invocation was not recorded in the pipeline).
        outputs: Compiled outputs paired with invocations in an exported graph.
    """

    invocations: tuple[PodInvocation, ...]
    source_streams: Mapping[str, StreamProtocol]
    outputs: tuple[StreamProtocol, ...] = ()
    _exported: bool = field(default=False, init=False, repr=False, compare=False)


@dataclass(frozen=True)
class _CaptureName:
    """A graph slot name or a step's candidate display label."""

    key: str
    stream: StreamProtocol
    step: bool = False


class _NodeLabels(dict[str, Any]):
    """A copy of the graph's label lookup with object membership refused."""

    def __contains__(self, key: object) -> bool:
        require_membership_key(key)
        return super().__contains__(key)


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
        # Maps node key → PodInvocation for each recorded invocation.
        self._invocation_lut: dict[str, PodInvocation] = {}
        # Ordered graph keys chosen at capture, which stay fixed across rebindings.
        self._invocation_input_keys: dict[str, tuple[str, ...]] = {}
        # Maps node key → raw stream for each unregistered upstream.
        self._source_streams: dict[str, Any] = {}
        self._capture_leaves: dict[str, tuple[str, StreamProtocol]] = {}
        self._execution_roles = ExecutionRoles()
        self._unbound_keys: set[str] = set()
        self._capture_names: dict[str, dict[str, _CaptureName]] = {}
        self._leaf_names_by_object: dict[tuple[bool, int], dict[str, None]] = {}
        self._capture_owner = object()
        self._import_publications: list[Callable[[], None]] | None = None
        self._capture_nodes: dict[str, StreamProtocol] = {}
        self._captured_calls: dict[
            tuple[int, ...], tuple[str, tuple[Callable[[], object | None], ...]]
        ] = {}
        # Topology graph — vertices and edges are node-key strings.
        # Additive: persists and grows across multiple with-blocks.
        self._capture_graph: "nx.DiGraph[str]" = nx.DiGraph()
        self._hash_graph: "nx.DiGraph[str]" = self._capture_graph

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
    def nodes(self) -> dict[str, Any]:
        """Copy of the compiled nodes dict (label → node)."""
        return _NodeLabels(self._nodes)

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
        whose edges follow the data-flow topology. Use ``nodes[label]`` to
        access a node by label. The DAG holds its own vertices and raises
        ``UndefinedGraphMembershipError`` for membership of foreign stream, node,
        and invocation objects. Use the pipeline API to change the topology.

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

    @identity_transaction()
    def _record_invocation(
        self, invocation: PodInvocation, imported: dict[int, str] | None = None
    ) -> str:
        """Validate the invocation and record it immediately."""
        key, publish = self._prepare_recording(invocation, imported)
        batch = _capture_batch.get()
        if batch is not None and batch[0] is self and imported is None:
            _, declarations, publications = batch
            claims = {
                id(stream): stream
                for stream in invocation.input_streams
                if isinstance(stream, SourceNode) and stream._compiled_graph_key is None
            }
            for token, stream in claims.items():
                if token in declarations:
                    receiver = (
                        "job" if self.source_node_class is SourceJobNode else "pipeline"
                    )
                    raise self._foreign_capture_input(stream, receiver)
            declarations.update(claims)
            publications.append(publish)
        else:
            publish()
        return key

    def _prepare_recording(
        self, invocation: PodInvocation, imported: dict[int, str] | None = None
    ) -> tuple[str, Callable[[], None]]:
        """Check the entire capture and return its publication callback."""
        key, input_keys, node, leaves = self._validate_invocation(invocation, imported)
        call = (invocation.pod, *invocation.input_streams)
        call_id = tuple(map(id, call))
        previous_key = self._captured_call_key(call, call_id)
        if previous_key is not None and previous_key != key:
            raise InconsistentSourceError(
                "Capturing the same pod and input objects under a different graph key "
                "is not supported yet (ITL-1559). Create a new descriptor for the "
                "rewired inputs."
            )
        retained = self._prefer_invocation(invocation, self._invocation_lut.get(key))
        publish_roles = self._prepare_capture_roles(
            invocation, key, input_keys, leaves, retained
        )
        captured: dict[str, PodInvocation | StreamProtocol] = {key: invocation}
        captured.update((leaf_key, stream) for leaf_key, stream, _ in leaves.values())
        publish_wire_keys = self._prepare_wire_keys(captured)

        def publish() -> None:
            publish_wire_keys()
            publish_roles()
            for stream in invocation.input_streams:
                if isinstance(stream, SourceNode) and (
                    stream._compiled_graph_key is None
                    and (imported is None or id(stream) not in imported)
                ):
                    self._publish_capture_effect(
                        lambda stream=stream: setattr(
                            stream, "_capture_owner", self._capture_owner
                        )
                    )
            for name, (leaf_key, stream, slot) in leaves.items():
                self._remember_leaf(name, leaf_key, stream, slot)
            if previous_key is None:
                self._captured_calls[call_id] = (
                    key,
                    tuple(map(_capture_object_ref, call)),
                )
            self._remember_invocation(key, invocation, input_keys)
            previous_node = self._capture_nodes.get(key)
            if self._invocation_lut[key] is invocation and (
                previous_node is None or previous_node.label != node.label
            ):
                if previous_node is not None:
                    del self._capture_names[previous_node.label][key]
                self._capture_nodes[key] = node
                self._capture_names.setdefault(node.label, {})[key] = _CaptureName(
                    key, node, step=True
                )
            self._record_edges(key)

        return key, publish

    def _prepare_capture_roles(
        self,
        invocation: PodInvocation,
        key: str,
        input_keys: tuple[str, ...],
        leaves: dict[str, tuple[str, StreamProtocol, SourceNodeBase]],
        retained: bool,
    ) -> Callable[[], None]:
        """Check the execution roles introduced by one recording."""
        unbound_leaves = {
            leaf_key
            for leaf_key, stream, _ in leaves.values()
            if not _has_execution_binding(stream)
        }
        unbound = (
            bool(unbound_leaves)
            or any(input_key in self._unbound_keys for input_key in input_keys)
            or self.source_node_class is SourceNode
            and self._node_graph is not None
            and any(
                self._node_graph._contains_node(stream)  # pyright: ignore[reportPrivateUsage]  # capture checks the receiving graph's objects
                for stream in invocation.input_streams
            )
        )
        publish_roles = self._execution_roles.prepare(
            (
                (name, _legacy_key(stream))
                for name, (leaf_key, stream, _) in leaves.items()
                if leaf_key not in unbound_leaves
            ),
            key if retained else None,
            _legacy_key(invocation) if retained and not unbound else None,
        )

        def publish() -> None:
            publish_roles()
            self._unbound_keys.update(unbound_leaves)
            if retained:
                if unbound:
                    self._unbound_keys.add(key)
                else:
                    self._unbound_keys.discard(key)

        return publish

    def _captured_call_key(
        self, call: tuple[object, ...], call_id: tuple[int, ...]
    ) -> str | None:
        """Look up the capture only while the original call objects match."""
        entry = self._captured_calls.get(call_id)
        if entry is None:
            return None
        key, objects = entry
        if all(
            reference() is value for reference, value in zip(objects, call, strict=True)
        ):
            return key
        return None

    def _held_key(self, stream: StreamProtocol) -> str | None:
        if self._node_graph is not None and self._node_graph._contains_node(stream):  # pyright: ignore[reportPrivateUsage]  # capture checks the receiving graph's objects
            return str(node_key_in(self._node_graph, stream))  # pyright: ignore[reportArgumentType]  # membership proved above
        if isinstance(stream, StreamBase) and stream._was_recorded_by(self):
            call = (stream.producer, *stream.upstreams)
            return self._captured_call_key(call, tuple(map(id, call)))
        return None

    def _prepare_wire_keys(
        self, captured: dict[str, PodInvocation | StreamProtocol]
    ) -> Callable[[], None]:
        """Prepare legacy wire keys when the capture itself is serializable."""
        return lambda: None

    def _publish_capture_effect(self, publish: Callable[[], None]) -> None:
        """Delay changes to caller-owned objects until reconstruction succeeds."""
        if self._import_publications is None:
            publish()
        else:
            self._import_publications.append(publish)

    def _record_edges(self, key: str) -> None:
        """Record each input occurrence with its argument position."""
        self._capture_graph.add_node(key)
        self._capture_graph.remove_edges_from(tuple(self._capture_graph.in_edges(key)))
        for position, upstream in enumerate(self._invocation_input_keys[key]):
            if not self._capture_graph.has_edge(upstream, key):
                self._capture_graph.add_edge(upstream, key, positions=())
            edge = self._capture_graph[upstream][key]
            edge["positions"] += (position,)

    def _validate_capture_state(self) -> None:
        """Check that this graph can record a new invocation."""

    def _validate_capture_root(self, stream: RootSource) -> None:
        """Check receiver-specific requirements for a root source."""

    def _capture_input_key(
        self, stream: StreamProtocol, imported: dict[int, str], *, binding: bool = False
    ) -> str | None:
        """Classify a capture input and check wrappers before choosing a slot."""
        from orcapod.core.function_pod import FunctionPodStream
        from orcapod.core.nodes.function_node import FunctionJobNode
        from orcapod.core.nodes.operator_node import OperatorJobNode, OperatorNode
        from orcapod.core.operators.static_output_pod import DynamicPodStream
        from orcapod.core.streams.arrow_table_stream import ArrowTableStream
        from orcapod.pipeline.restrictions import streams_beneath
        from orcapod.side_effects import SideEffectPodStream

        receiver = "job" if self.source_node_class is SourceJobNode else "pipeline"
        pending = [(stream, False)]
        seen: set[tuple[int, bool]] = set()
        resolved: str | None = None
        while pending:
            current, prebuilt = pending.pop()
            visit = id(current), prebuilt
            if visit in seen:
                continue
            seen.add(visit)
            if current is stream and id(current) in imported:
                return imported[id(current)]
            held = (
                self._held_key(current)
                if isinstance(current, (StreamBase, SourceNodeBase))
                else None
            )
            if held is not None and not binding:
                if prebuilt:
                    name = self._capture_boundary_name(current)
                    raise InconsistentSourceError(
                        f"Capturing a prebuilt stream over source slot {name!r} "
                        f"is not supported yet (ITL-1559). Build the step inside the "
                        f"{receiver} from its slot, or pass the source itself."
                    )
                if current is stream:
                    if (
                        self.source_node_class is SourceNode
                        and isinstance(current, StreamBase)
                        and current._compiled_graph_key is not None
                    ):
                        raise InconsistentSourceError(
                            f"Capturing compiled blueprint step {current.label!r} "
                            "is not supported yet (ITL-1559). Pass the original "
                            "invocation stream to add a downstream step."
                        )
                    resolved = held
            elif (
                held is not None
                or isinstance(current, SourceJobNode)
                or isinstance(current, SourceNode)
                and current._capture_owner is not None
                and (binding or current._capture_owner is not self._capture_owner)
                or isinstance(current, IdentityChainsMixin)
                and current._compiled_graph_key is not None
                or isinstance(current, StreamBase)
                and current._recorded_in_graph
            ):
                raise self._foreign_capture_input(current, receiver)
            elif isinstance(current, SourceNode):
                if current._declared_stream is not None:
                    pending.append((current._declared_stream, prebuilt))
            elif isinstance(current, RootSource):
                self._validate_capture_root(current)
            elif (
                isinstance(current, OperatorNode)
                and self.source_node_class is SourceNode
            ):
                prebuilt = True
            elif isinstance(
                current,
                (
                    ArrowTableStream,
                    DynamicPodStream,
                    FunctionJobNode,
                    FunctionPodStream,
                    OperatorJobNode,
                    SideEffectNode,
                    SideEffectPodStream,
                ),
            ):
                prebuilt = True
            else:
                raise InconsistentSourceError(
                    f"Capturing an input of type {type(current).__name__!r} is not "
                    "supported yet (ITL-1559). Pass a source or a supported stream."
                )
            pending.extend(
                (upstream, prebuilt) for upstream in streams_beneath(current)
            )
        return resolved

    def _rewire_input_keys(
        self, node: StreamBase, inputs: tuple[StreamProtocol, ...]
    ) -> tuple[str | None, ...]:
        """Classify introduced edges using the capture boundary."""
        return tuple(
            self._held_key(stream)
            if any(stream is previous for previous in node.upstreams)
            else self._capture_input_key(stream, {})
            for stream in inputs
        )

    def _validate_compiled_rewire(
        self, node: StreamBase, inputs: tuple[StreamProtocol, ...]
    ) -> None:
        """Check input ownership before a compiled node refuses a topology edit."""
        _ = self._rewire_input_keys(node, inputs)

    def _foreign_capture_input(
        self, stream: StreamProtocol, receiver: str
    ) -> InconsistentSourceError:
        name = self._capture_boundary_name(stream)
        return InconsistentSourceError(
            f"Capturing source slot {name!r} from outside this {receiver} "
            "is not supported yet (ITL-1559). Pass the source itself, or "
            "use node.as_source() to read another job's stored results."
        )

    @staticmethod
    def _capture_boundary_name(stream: StreamProtocol) -> str:
        """Find a diagnostic slot name without reading data or hashing."""
        from orcapod.pipeline.restrictions import streams_beneath

        pending = [stream]
        seen: set[int] = set()
        while pending:
            current = pending.pop()
            if id(current) in seen:
                continue
            seen.add(id(current))
            if isinstance(current, SourceNodeBase):
                return current.name
            if isinstance(current, RootSource):
                return current.source_name
            upstreams = streams_beneath(current)
            if not upstreams and isinstance(current, StreamBase):
                upstreams = current._identity_inputs()
            pending.extend(reversed(upstreams))
        return stream.label

    @identity_transaction()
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
        self._prepare_recording(invocation)

        def record() -> None:
            _ = self._record_invocation(invocation)

        return record

    @contextmanager
    def _stage_invocations(
        self, declarations: set[int], publications: list[Callable[[], None]]
    ) -> Iterator[None]:
        """Collect publications for a tracker dispatch without changing the graph."""
        token = _capture_batch.set((self, declarations, publications))
        try:
            yield
        finally:
            _capture_batch.reset(token)

    def _validate_invocation(
        self, invocation: PodInvocation, imported: dict[int, str] | None = None
    ) -> tuple[
        str,
        tuple[str, ...],
        StreamProtocol,
        dict[str, tuple[str, StreamProtocol, SourceNodeBase]],
    ]:
        """Resolve receiving slot names and validate the capture before publishing it."""
        from orcapod.pipeline.restrictions import require_one_restriction

        inputs = tuple(invocation.input_streams)
        self._validate_capture_state()
        owned = imported or {}
        resolved = [self._capture_input_key(stream, owned) for stream in inputs]
        names = [
            None if key is not None else self._leaf_name(stream)
            for stream, key in zip(inputs, resolved, strict=True)
        ]

        uses = tuple(self._source_uses(invocation))
        require_live_source_bindings(stream for _, stream in uses)
        require_consistent_sources(uses)
        require_one_restriction(stream for _, stream in uses)

        new_leaves: dict[str, tuple[str, StreamProtocol, SourceNodeBase]] = {}
        namespace: dict[str, list[_CaptureName]] = {}
        leaf_names: dict[tuple[bool, int], dict[str, None]] = {}
        for index, (name, stream) in enumerate(zip(names, inputs, strict=True)):
            if name is None:
                continue
            self._check_leaf_object(leaf_names, name, stream)
            previous = new_leaves.get(name) or self._capture_leaves.get(name)
            if previous is not None:
                leaf_key = previous[0]
                self._claim_capture_name(
                    namespace, name, _CaptureName(leaf_key, stream)
                )
            else:
                self._claim_capture_name(namespace, name, _CaptureName("", stream))
                slot = self._capture_slot(stream, name)
                leaf_key = graph_key(slot, use_published=False)
                new_leaves[name] = (leaf_key, stream, slot)
                namespace[name] = [_CaptureName(leaf_key, stream)]
                leaf_names.setdefault(self._leaf_object_key(stream), {})[name] = None
            resolved[index] = leaf_key

        input_keys = tuple(key for key in resolved if key is not None)
        upstreams = tuple(
            self._capture_nodes[key] if name not in new_leaves else new_leaves[name][2]
            for name, key in zip(names, input_keys, strict=True)
        )
        node = self._node_from_invocation(invocation, upstreams)
        key = graph_key(node, use_published=False)
        self._claim_capture_name(
            namespace,
            node.label,
            _CaptureName(key, node, step=True),
            input_keys
            if imported is not None
            else tuple(leaf_key for leaf_key, _, _ in new_leaves.values()),
        )
        return key, input_keys, node, new_leaves

    def _leaf_object_key(self, stream: StreamProtocol) -> tuple[bool, int]:
        declared = self.source_node_class is SourceNode and isinstance(
            stream, SourceNode
        )
        return declared, id(_leaf_object(stream))

    def _check_leaf_object(
        self,
        staged: dict[tuple[bool, int], dict[str, None]],
        name: str,
        stream: StreamProtocol,
    ) -> None:
        """Check the other slot names that claim the same input object."""
        declared, token = self._leaf_object_key(stream)
        # A blueprint may declare several slots from one example. Refuse when
        # the same object is also captured directly, in either order.
        other_key = (
            (not declared, token)
            if self.source_node_class is SourceNode
            else (declared, token)
        )
        for other_name in chain(
            self._leaf_names_by_object.get(other_key, ()),
            staged.get(other_key, ()),
        ):
            if other_name != name:
                leaf = _leaf_object(stream)
                require_distinct_slot_bindings(((other_name, leaf), (name, leaf)))

    def _remember_leaf(
        self, name: str, key: str, stream: StreamProtocol, slot: SourceNodeBase
    ) -> None:
        """Publish a new named leaf to the capture indexes."""
        self._capture_leaves[name] = (key, stream)
        self._capture_names.setdefault(name, {})[key] = _CaptureName(key, stream)
        self._leaf_names_by_object.setdefault(self._leaf_object_key(stream), {})[
            name
        ] = None
        self._source_streams[key] = stream
        self._capture_nodes[key] = slot

    def _claim_capture_name(
        self,
        namespace: dict[str, list[_CaptureName]],
        name: str,
        incoming: _CaptureName,
        introduced_slots: tuple[str, ...] = (),
    ) -> None:
        """Validate one slot name or step label against every existing owner."""
        owners = namespace.get(name)
        if owners is None:
            owners = list(self._capture_names.get(name, {}).values())
        if incoming.step and any(
            held.step and held.key == incoming.key for held in owners
        ):
            return
        for held in owners:
            if held.step and incoming.step:
                # A repeated graph key is the same step. Main numbers distinct
                # steps that share a display label, including explicit labels.
                continue
            if not held.step and not incoming.step:
                self._check_leaf(name, held.stream, incoming.stream)
                return
            if incoming.step and held.key in introduced_slots:
                # Row 39: the step introduces its own input slot. Main numbers
                # the display labels without changing the slot's binding name.
                continue
            self._taken_capture_name(name, held, incoming)

        # A suffix becomes a display label when compilation publishes it.
        # Until then, main lets slot names and explicit labels reserve it.
        if not owners:
            published = self._nodes.get(name)
            if isinstance(published, (StreamBase, SourceNodeBase)):
                key = graph_key(published)
                if not incoming.step or incoming.key != key:
                    self._taken_capture_name(
                        name,
                        _CaptureName(
                            key,
                            published,
                            step=not isinstance(published, SourceNodeBase),
                        ),
                        incoming,
                    )
        if not incoming.step and not owners:
            namespace[name] = [incoming]

    @staticmethod
    def _taken_capture_name(
        name: str, held: _CaptureName, incoming: _CaptureName
    ) -> None:
        first = (
            f"step {held.stream.label!r}"
            if held.step
            else _leaf_description(held.stream, name)
        )
        second = (
            f"step {incoming.stream.label!r}"
            if incoming.step
            else _leaf_description(incoming.stream, name)
        )
        raise InconsistentSourceError(
            f"Name {name!r} already holds {first}; {second} is another object under "
            "the same name. Use the original object or choose a distinct name (ITL-1559)."
        )

    @staticmethod
    def _leaf_name(stream: StreamProtocol) -> str:
        return (
            stream.name if isinstance(stream, SourceNodeBase) else slot_name_for(stream)
        )

    def _capture_slot(self, stream: StreamProtocol, name: str) -> SourceNode:
        """Validate the leaf and derive a declaration independent of its data."""
        from orcapod.core.sources.source_proxy import SourceProxy

        if isinstance(stream, SourceProxy):
            # A proxy can be declared before it has the system tags required for
            # binding. Capture can still diagnose conflicting readings of it.
            return SourceNode.from_stream(stream, name=name)
        slot = self.source_node_class.from_stream(stream, name=name)
        return slot.as_node() if isinstance(slot, SourceJobNode) else slot

    def _check_leaf(
        self, name: str, first: StreamProtocol, stream: StreamProtocol
    ) -> None:
        if first is stream:
            return
        roots = [
            leaf.source_id for leaf in (first, stream) if isinstance(leaf, RootSource)
        ]
        declared = isinstance(first, SourceNodeBase) and isinstance(
            stream, SourceNodeBase
        )
        if (
            declared or len(roots) == 2
        ) and first.output_schema() != stream.output_schema():
            named = (
                f" ({', '.join(repr(source_id) for source_id in sorted(set(roots)))})"
                if roots
                else ""
            )
            raise InconsistentSourceError(
                f"Pipeline '{'.'.join(self._name)}' has 2 source nodes all named "
                f"{name!r}{named} but with different schemas. Assign distinct source_id "
                "values to the conflicting sources so each slot has a unique, "
                "stable identity."
            )
        _refuse_sources_sharing_a_slot_name(name, [first, stream])
        same_object = _leaf_object(first) is _leaf_object(stream)
        if same_object and isinstance(first, SourceNode) != isinstance(
            stream, SourceNode
        ):
            raise InconsistentSourceError(
                f"The same source object is already declared under slot {name!r}. "
                "Use the slot declaration or capture the source directly (ITL-1559)."
            )
        if not same_object:
            raise InconsistentSourceError(
                f"Slot {name!r} already holds {_leaf_description(first, name)}; "
                f"{_leaf_description(stream, name)} is another object under the same "
                "name. A slot holds exactly one source object until source equivalence "
                "is defined (ITL-1553). Pass the same object again, or declare the "
                "second one under its own slot name with "
                "SourceNode.from_stream(stream, name=...)."
            )

    def _remember_invocation(
        self, key: str, invocation: PodInvocation, input_keys: tuple[str, ...]
    ) -> None:
        """Keep the smallest explicit label when invocations share a node."""
        if self._prefer_invocation(invocation, self._invocation_lut.get(key)):
            self._invocation_lut[key] = invocation
            self._invocation_input_keys[key] = input_keys

    @staticmethod
    def _prefer_invocation(
        invocation: PodInvocation, previous: PodInvocation | None
    ) -> bool:
        return (
            previous is None
            or previous.label is None
            or invocation.label is not None
            and invocation.label <= previous.label
        )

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
        slot = self._capture_nodes[key]
        assert isinstance(slot, SourceNodeBase)
        current: SourceNodeBase = self.source_node_class.from_stream(
            self._source_streams[key], name=slot.name
        )
        if current is not slot and (
            current.output_schema() != slot.output_schema()
            or any(
                not old.equals(new, check_metadata=True)
                for old, new in zip(
                    slot.arrow_schemas, current.arrow_schemas, strict=True
                )
            )
        ):
            raise InconsistentSourceError(
                f"Cannot recompile source slot {slot.name!r} because its captured "
                "schema changed (ITL-1559). Restore the original schema or capture "
                "the new schema in a new blueprint."
            )
        return current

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

    def _prepare_compiled_roles(
        self, nodes: dict[str, cp.StreamProtocol], *, validate_steps: bool
    ) -> Callable[[], None]:
        """Prepare role validation for a replacement compiled graph."""
        return lambda: None

    @identity_transaction()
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
        self._compile_nodes()

    def _compile_nodes(self, *, validate_steps: bool = True) -> None:
        """Build and publish compiled nodes, optionally checking them first."""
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

        # 2. Topological pass with independent invocations ordered by hash.
        for key in _nx.lexicographical_topological_sort(self._capture_graph):
            if key in node_map:
                continue  # already added as a source node
            if key not in self._invocation_lut:
                continue  # vertex with no invocation (e.g. pure source hash)
            inv = self._invocation_lut[key]
            upstream_nodes = [node_map[up] for up in self._invocation_input_keys[key]]
            node_map[key] = self._node_from_invocation(inv, tuple(upstream_nodes))

        for key, node in node_map.items():
            assign_graph_key(node, key)
        self._hash_graph = self._capture_graph

        # 3. Reserve every original label before generating any suffixes.
        name_candidates: dict[str, list] = {}
        for node in node_map.values():
            name_candidates.setdefault(node.label, []).append(node)

        reserved_names = set(name_candidates)
        for label, nodes in name_candidates.items():
            if len(nodes) > 1:
                automatic = [node for node in nodes if not node.has_assigned_label]
                candidates = automatic if len(nodes) - len(automatic) == 1 else nodes
                if len(nodes) - len(automatic) <= 1 and all(
                    not isinstance(node, SourceNodeBase) for node in nodes
                ):
                    candidates = sorted(candidates, key=graph_key)
                else:
                    candidates = sorted(
                        candidates,
                        key=lambda node: _legacy_key(node) or graph_key(node),
                    )
                i = 1
                for node in candidates:
                    key = f"{label}_{i}"
                    while key in reserved_names:
                        i += 1
                        key = f"{label}_{i}"
                    reserved_names.add(key)
                    node._label = key
                    i += 1

        node_map = self._ordered_node_map(node_map, self._hash_graph)
        publish_roles = self._prepare_compiled_roles(
            node_map, validate_steps=validate_steps
        )
        self._persistent_node_map = node_map
        self._nodes.clear()
        self._nodes.update((node.label, node) for node in node_map.values())

        # 4. Build node_graph (OrcaDAG with node objects as vertices).
        graph_edges = sorted(self._hash_graph.edges())
        node_dag: OrcaDAG[NodeT] = keyed_dag(default_node_key)
        for node in node_map.values():
            node_dag.add_node(node)
        for up_hash, down_hash in graph_edges:
            up_node = node_map.get(up_hash)
            down_node = node_map.get(down_hash)
            if up_node is not None and down_node is not None:
                node_dag.add_edge(up_node, down_node)
        self._publish_compiled_dag(node_dag)

        # 5. Enrich hash_graph node attributes (used by serialization).
        for node_hash, node in node_map.items():
            if node_hash not in self._hash_graph:
                continue
            attrs = self._hash_graph.nodes[node_hash]
            if not attrs.get("node_type"):
                attrs["node_type"] = node.node_type
            attrs["label"] = node.label
            if not attrs.get("pipeline_hash"):
                attrs["pipeline_hash"] = node.pipeline_hash().to_string()

        # 6. Populate fields used by is_runnable(), run(), and save().
        self._node_lut = {
            h: n for h, n in node_map.items() if not isinstance(n, source_node_cls)
        }
        self._upstreams = {
            h: n for h, n in node_map.items() if isinstance(n, source_node_cls)
        }
        self._graph_edges = graph_edges

        self._compiled = True
        publish_roles()

    def _publish_compiled_dag(self, dag: OrcaDAG[NodeT]) -> None:
        """Publish read-only topology and register the compiled setter preflight."""
        from orcapod.core.nodes.operator_node import OperatorNodeBase

        for node in dag:
            if isinstance(node, (FunctionNodeBase, OperatorNodeBase)):
                node._watch_compiled_rewire(self._validate_compiled_rewire)
        self._node_graph = public_dag(dag)

    def _node_from_invocation(
        self, invocation: PodInvocation, upstreams: tuple[cp.StreamProtocol, ...]
    ) -> Any:
        """Build the node for this invocation and its resolved upstreams."""
        if isinstance(invocation, FunctionInvocation):
            return self.function_node_class(
                function_pod=invocation.pod,
                input_stream=upstreams[0],
                label=invocation.label,
            )
        if isinstance(invocation, SideEffectInvocation):
            return self.side_effect_node_class(
                side_effect_pod=invocation.pod,
                input_stream=upstreams[0],
                label=invocation.label,
            )
        return self.operator_node_class(
            operator=invocation.pod, input_streams=upstreams, label=invocation.label
        )

    @staticmethod
    def _ordered_node_map(
        nodes: dict[str, Any], graph: nx.DiGraph[str]
    ) -> dict[str, Any]:
        """Order compiled or restored nodes with slots first and dependencies intact."""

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
        source_streams: dict[str, StreamProtocol] = {}
        inv_by_node_hash: dict[str, PodInvocation] = {}

        for node_hash, node in self._persistent_node_map.items():
            if isinstance(node, source_node_cls):
                source_streams[
                    graph_hash(cast("IdentityChainProtocol", node)).to_string()
                ] = cast("StreamProtocol", node)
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
        ordered = [key for key in topo_keys if key in inv_by_node_hash]

        exported = InvocationGraph(
            invocations=tuple(inv_by_node_hash[key] for key in ordered),
            source_streams=MappingProxyType(source_streams),
            outputs=tuple(
                cast("StreamProtocol", self._persistent_node_map[key])
                for key in ordered
            ),
        )
        # Reconstructing a public InvocationGraph (including dataclasses.replace)
        # must go through the ordinary capture boundary again.
        object.__setattr__(exported, "_exported", True)
        return exported

    @classmethod
    @identity_transaction()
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
        publications: list[Callable[[], None]] = []
        instance._import_publications = publications
        try:
            instance._import_invocations(graph)
        finally:
            instance._import_publications = None
        for publish in publications:
            publish()
        return instance

    def _import_invocations(self, graph: InvocationGraph) -> None:
        """Build the scratch receiver before publishing caller-visible claims."""
        exported = graph._exported
        if not exported and graph.outputs:
            for output in graph.outputs:
                self._capture_input_key(output, {})
            raise InconsistentSourceError(
                "Compiled output positions must come from to_invocations() (ITL-1559)."
            )
        imported: dict[int, str] = {}
        namespace: dict[str, list[_CaptureName]] = {}
        for original in graph.source_streams.values():
            stream = original
            if exported and isinstance(original, SourceNode):
                # The exports carry the declarations, and every graph owns its slots.
                stream = copy(original)
                stream._compiled_graph_key = None
                stream._capture_owner = None
            else:
                self._capture_input_key(stream, {})
            name = self._leaf_name(stream)
            slot = self._capture_slot(stream, name)
            key = graph_key(slot, use_published=False)
            # Importing a blueprint gives the job unbound slots. The blueprint's
            # original input objects are only relevant to its own captures.
            leaf = (
                slot
                if self.source_node_class is SourceJobNode
                and isinstance(stream, SourceNode)
                else stream
            )
            self._claim_capture_name(namespace, name, _CaptureName(key, leaf))
            self._check_leaf_object({}, name, leaf)
            if name not in self._capture_leaves:
                self._remember_leaf(name, key, leaf, slot)
                if not _has_execution_binding(leaf):
                    self._unbound_keys.add(key)
                self._source_streams[key] = stream
            leaf_key, _ = self._capture_leaves[name]
            imported[id(original)] = leaf_key
            self._capture_graph.add_node(leaf_key)
        require_live_source_bindings(self._source_streams.values())
        require_consistent_sources(
            (f"source {stream.label!r}", stream)
            for stream in self._source_streams.values()
        )
        self._execution_roles.prepare(
            (name, _legacy_key(stream))
            for name, (key, stream) in self._capture_leaves.items()
            if key not in self._unbound_keys
        )()
        self._prepare_wire_keys(dict(self._source_streams))()
        for index, inv in enumerate(graph.invocations):
            key = self._record_invocation(inv, imported)
            if exported:
                imported[id(graph.outputs[index])] = key
        declarations = [
            (stream, stream._compiled_graph_key, stream._label)
            for stream in self._source_streams.values()
            if isinstance(stream, SourceNode)
        ]
        try:
            self.compile()
        except BaseException:
            for stream, key, label in declarations:
                stream._compiled_graph_key = key
                stream._label = label
            raise
        if not exported:
            for stream in graph.source_streams.values():
                if isinstance(stream, SourceNode):
                    stream._capture_owner = self._capture_owner
