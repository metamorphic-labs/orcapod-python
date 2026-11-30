"""PipelineJob — pipeline + source bindings + execution context."""

from __future__ import annotations

import contextlib
import enum
import logging
import sys
import uuid
from collections.abc import Callable, Iterable, Iterator, Sequence
from copy import deepcopy
from dataclasses import dataclass
from itertools import chain
from typing import TYPE_CHECKING, Any, cast

from typing_extensions import override

import orcapod
from orcapod.core.base import live_content_hashes
from orcapod.core.database_writes import DatabaseWrites, collect_database_writes
from orcapod.core.identity_chains import (
    IdentityChainsMixin,
    assign_graph_key,
    graph_key,
)
from orcapod.core.nodes import JobNode
from orcapod.core.nodes.function_node import FunctionJobNode, FunctionNodeBase
from orcapod.core.nodes.operator_node import OperatorJobNode, OperatorNodeBase
from orcapod.core.nodes.source_node import SourceJobNode, SourceNodeBase
from orcapod.core.nodes.staleness import RunHoldingNode
from orcapod.core.output_bindings import (
    OutputBindings,
    bindings_changed,
    capture_output_bindings,
    identity_transaction,
    output_lineage_version,
)
from orcapod.core.sources.base import RootSource
from orcapod.core.sources.derived_source import DerivedSource
from orcapod.core.streams.base import StreamBase
from orcapod.core.tracker import AutoRegisteringContextBasedTracker
from orcapod.databases._pending_commits import observe_queue
from orcapod.databases.utils import as_table_committing
from orcapod.errors import (
    InconsistentSourceError,
    OrcapodDatabaseError,
    OrcapodDatabaseReadError,
    OrcapodDatabaseWriteError,
    SourceSpecMismatchError,
    UnboundSourceError,
)
from orcapod.pipeline.base import (
    AbstractPipelineBase,
    ExecutionRoles,
    _has_execution_binding,
    _legacy_key,
    execution_roles_for,
)
from orcapod.pipeline.dag import (
    OrcaDAG,
    default_node_key,
    keyed_dag,
    node_key_in,
    nodes_of,
    successors_of,
)
from orcapod.pipeline.node_run import (
    RunPlan,
    check_sources,
    clear_run_rows,
    legacy_execution_dag,
    plan_run,
)
from orcapod.pipeline.pod_invocation import (
    FunctionInvocation,
    OperatorInvocation,
    SideEffectInvocation,
)
from orcapod.pipeline.observer_losses import RunLosses
from orcapod.pipeline.restrictions import (
    refuse_restricted_operator_caches,
    refuse_restriction_conflicts,
    restrictions_in_force,
    streams_beneath,
    warn_restricted_aggregation,
)
from orcapod.pipeline.run_summary import (
    RunCountingObserver,
    RunSummary,
    run_node_summaries,
    warn_lost_observer_events,
    warn_row_failures,
)
from orcapod.pipeline.source_consistency import (
    binding_dependency_error,
    independent_source_dependency,
    invocation_source_uses,
    require_consistent_sources,
    require_distinct_slot_bindings,
    require_live_source_bindings,
)
from orcapod.protocols import core_protocols as cp
from orcapod.side_effects import SideEffectJobNode, SideEffectNode
from orcapod.types import NodeConfig
from orcapod.utils.database_errors import (
    commit_best_effort,
    database_write_path,
)
from orcapod.utils.schema_utils import ReservedColumnNameError

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path
    from types import FrameType

    from orcapod.core.database_writes import LogTable, WriteDatabase
    from orcapod.core.nodes.source_node import (
        _DeclaredForm,  # pyright: ignore[reportPrivateUsage]  # shared binding transaction
    )
    from orcapod.databases._pending_commits import PendingCommits
    from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
    from orcapod.pipeline.execution_context import ExecutionContext
    from orcapod.pipeline.graph import GraphNode, Pipeline
    from orcapod.pipeline.observer_losses import LostObserverEvents
    from orcapod.pipeline.pod_invocation import PodInvocation
    from orcapod.pipeline.restrictions import Rebinding
    from orcapod.pipeline.source_consistency import SourceUse
    from orcapod.pipeline.sync_orchestrator import SyncPipelineOrchestrator
    from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
    from orcapod.protocols.hashing_protocols import ContentIdentifiableProtocol
    from orcapod.protocols.observability_protocols import ExecutionObserverProtocol

logger = logging.getLogger(__name__)


def _backend(database: WriteDatabase) -> WriteDatabase:
    """Unwrap library views that forward operations to a backend."""
    while isinstance(database, orcapod.databases.ExtensionAwareDatabase):
        database = database._db  # pyright: ignore[reportPrivateUsage]
    return database


def _refuse_shadowed_steps(nodes: Iterable[cp.StreamProtocol]) -> None:
    """Refuse distinct steps that the legacy execution projection would merge."""
    steps: dict[str, list[cp.StreamProtocol]] = {}
    for node in nodes:
        if isinstance(node, SourceJobNode):
            continue
        digest = _legacy_key(node)
        if digest is None:
            continue
        candidates = steps.setdefault(digest, [])
        for previous in candidates:
            if previous is not node and previous == node:
                raise ValueError(
                    f"Steps {previous.label!r} and {node.label!r} have the same "
                    "identity in this job (ITL-1767). Put them in separate jobs or use "
                    "only one of the two forms."
                )
        candidates.append(node)


def _supports_attachment_enrollment(database: WriteDatabase) -> bool:
    """Recognize stores whose durable rows we can distinguish from pending ones."""
    return isinstance(
        _backend(database),
        (
            orcapod.databases.DeltaTableDatabase,
            orcapod.databases.InMemoryArrowDatabase,
            orcapod.databases.ConnectorArrowDatabase,
        ),
    )


def _shared_queue(database: WriteDatabase) -> PendingCommits | None:
    """Identify an owned view's queue through its forwarded path property."""
    with observe_queue() as queues:
        _ = database.base_path
    return queues[0] if len(queues) == 1 else None


class _Unchanged(enum.Enum):
    """The default of ``PipelineJob.bind(result_database=...)``: keep the binding.

    ``None`` there means something else: store results in the job's own database
    again (ITL-1408).
    """

    UNCHANGED = "unchanged"


_PENDING_BEFORE_RUN_NOTE = (
    "These writes were left pending in the database before this run started (written "
    "without a flush, or by a run that failed). The run stopped before computing "
    "anything."
)


@dataclass(frozen=True)
class _PreparedRun:
    """What one run of a job needs, built by ``PipelineJob._prepare_run``.

    Attributes:
        exec_dag: The nodes to run (unbound sources and their dependents left out).
        run_id: The run's identifier.
        pipeline_uri: ``<job name>@<snapshot hash>``, passed to the observer.
        pipeline_db: The job's view of the database.
        result_db: The job's function-result view of the database.
        writes: The additional databases written by the job's nodes.
        plan: What the run runs and holds (``plan_run``, ITL-1095).
        unchecked_sources: The sources the start-of-run check could not check
            (``check_sources``, ITL-1102).
    """

    exec_dag: OrcaDAG[Any]
    run_id: str
    pipeline_uri: str
    pipeline_db: "ArrowDatabaseProtocol"
    result_db: "ArrowDatabaseProtocol"
    plan: "RunPlan"
    unchecked_sources: tuple[str, ...]
    writes: DatabaseWrites


@dataclass(frozen=True)
class _AttachmentRetry:
    """A failed whole flush, with any pending logs that could make it redundant."""

    database: ArrowDatabaseProtocol
    logs: dict[LogTable, set[bytes]]


def _with_counter(
    observer: "ExecutionObserverProtocol | None",
    counter: RunCountingObserver,
    losses: RunLosses,
) -> "ExecutionObserverProtocol":
    """The observer a run passes to its orchestrator: the user's, plus the row counter.

    Args:
        observer: The observer the user passed to ``run``, if any.
        counter: The run's row counter.
        losses: The run's observer write losses.

    Returns:
        ``counter`` alone, or a ``CompositeObserver`` calling ``observer`` then ``counter``.
    """
    if observer is None:
        return counter
    from orcapod.pipeline.composite_observer import CompositeObserver

    return CompositeObserver._for_run(observer, counter, losses)  # pyright: ignore[reportPrivateUsage, reportReturnType]  # forwards every hook; its **kwargs signatures do not match the protocol structurally


def _warn_run_completion(summary: RunSummary) -> None:
    """Issue both completion warnings, preserving interrupts and reporting errors."""
    row_error: BaseException | None = None
    caller: FrameType | None
    try:
        caller = sys._getframe(2)  # pyright: ignore[reportPrivateUsage]  # the frame that called, awaited or resumed the run
    except Exception as error:
        if not summary.ok:
            if not summary.lost_observer_events:
                raise
            row_error = error
        caller = None

    if not summary.ok and caller is not None:
        try:
            warn_row_failures(summary, caller)
        except BaseException as error:
            row_error = error
    if summary.lost_observer_events:
        try:
            warn_lost_observer_events(summary, caller)
        except BaseException as error:
            if row_error is None:
                raise
            if not isinstance(error, Exception) and isinstance(row_error, Exception):
                raise error from row_error
            raise row_error from error
    if row_error is not None:
        raise row_error


@dataclass
class _ExecutionGraph:
    """Resolved nodes and availability of their execution identities."""

    nodes: dict[str, cp.StreamProtocol]
    unbound: set[str]
    roles: ExecutionRoles

    def refuse_shadowed_steps(self) -> None:
        """Check the legacy equality of steps already known to share a hash."""
        shared = self.roles.shared_step_keys()
        if shared:
            _refuse_shadowed_steps(
                node for key, node in self.nodes.items() if key in shared
            )


class PipelineJob(AbstractPipelineBase[JobNode]):
    """Pipeline + source bindings + execution context.

    ``PipelineJob`` is the everyday working object. It is built incrementally:
    its ``with``-block records both the DAG structure and any concrete source
    bindings simultaneously. Concrete sources are automatically promoted to
    ``SourceJobNode`` declarations in the underlying graph, with their
    concrete instances stored in ``job.sources``.

    After the ``with`` block, ``job.pipeline`` returns a lightweight
    ``Pipeline`` blueprint (SourceNode-only leaves). ``job.run()`` executes
    the resolvable subgraph — nodes whose upstream SourceNodes are all bound.

    ``PipelineJob`` can also be created from a ``Pipeline`` via
    ``PipelineJob.from_pipeline(pipeline, sources=..., database=...)`` for the
    "explicit blueprint" workflow.

    Args:
        name: Pipeline name (string or tuple). Used as the path prefix for
            all cache/pipeline paths when the pipeline is run.
        database: Database for the job's records: pipeline records, operator
            caches, side-effect logs and, unless ``result_database`` is given,
            function results (under ``<name>/_result``).
        execution_context: Optional execution configuration.
        tracker_manager: Optional tracker manager override.
        auto_compile: If ``True`` (default), ``compile()`` is called
            automatically when the context manager exits.
        result_database: Optional database for function results, used as given (no
            job name is added to its paths), so jobs that share it share function
            results (ITL-1408). ``None`` (the default) stores them under the job's
            own database, at ``<name>/_result``.
    """

    # ------------------------------------------------------------------
    # Node-factory class attributes (used by AbstractPipelineBase.compile())
    # ------------------------------------------------------------------

    source_node_class = SourceJobNode
    function_node_class = FunctionJobNode
    operator_node_class = OperatorJobNode
    side_effect_node_class = SideEffectJobNode

    def __init__(
        self,
        name: str | tuple[str, ...] = "pipeline",
        database: "ArrowDatabaseProtocol | None" = None,
        execution_context: "ExecutionContext | None" = None,
        tracker_manager: cp.TrackerManagerProtocol | None = None,
        auto_compile: bool = True,
        *,
        result_database: "ArrowDatabaseProtocol | None" = None,
    ) -> None:
        super().__init__(name=name, tracker_manager=tracker_manager)
        self._database = database
        self._result_database: "ArrowDatabaseProtocol | None" = result_database
        self._node_database_views: "tuple[ArrowDatabaseProtocol, ...]" = ()
        self._retry_attachment_flushes: dict[int, _AttachmentRetry] = {}
        # For a loaded job whose file names a separate result database that is not
        # available (it could not be rebuilt, or it was in memory) and none was given:
        # that saved configuration. Its function nodes get no database rather than the
        # job's own ``_result`` location, which holds none of their results, and a save
        # writes the configuration back as it was (ITL-1408).
        self._unresolved_result_database: dict[str, Any] | None = None
        # The same for the job's own database: the saved configuration of one that
        # could not be rebuilt, written back by a save until one is given (ITL-1391).
        self._unresolved_database: dict[str, Any] | None = None
        self._execution_context = execution_context
        self._auto_compile = auto_compile
        self._has_uncompiled_invocations = False
        # name → bound concrete source (user-facing API: job.sources).
        self._sources: dict[str, cp.StreamProtocol] = {}
        # Saved configs for untouched slots whose sources could not be rebuilt on load.
        self._unresolved_sources: dict[str, dict[str, Any]] = {}
        self._rebound_source_keys: set[str] = set()
        self._sources_as_captured: dict[str, cp.StreamProtocol | None] = {}
        self._pending_source_slots: dict[str, SourceJobNode] = {}
        self._execution_graph: _ExecutionGraph | None = None
        self._stored_execution_bindings: dict[int, OutputBindings] = {}
        self._execution_lineage_version: int | None = output_lineage_version()
        self._has_run: bool = False
        # True only while the last run started has finished and committed its writes:
        # what the database then holds for each node is what that run left (ITL-1043).
        self._last_run_finished: bool = False
        self._run_id: str | None = None
        # The summary of the last run this object completed (ITL-997).
        self._last_run: RunSummary | None = None
        # A loaded job reads the results of the run this record describes.
        self._saved_run: dict[str, Any] | None = None
        # True for a job built by load(): it reads stored results and never runs.
        self._loaded: bool = False

        # Lazy cache for the corresponding Pipeline blueprint.
        # Set to None after compile() to force recomputation on next access.
        # Pre-set by from_pipeline() via _set_compiled_pipeline().
        self._compiled_pipeline: Pipeline | None = None

    # ------------------------------------------------------------------
    # Context manager — respects auto_compile flag
    # ------------------------------------------------------------------

    def __exit__(self, exc_type=None, exc_value=None, traceback=None) -> None:
        """Exit the recording context, compiling if no exception occurred."""
        AutoRegisteringContextBasedTracker.__exit__(
            self, exc_type, exc_value, traceback
        )
        if exc_type is None and self._auto_compile and not self._loaded:
            if not self._compiled or self._has_uncompiled_invocations:
                self.compile()
            else:
                # An empty block still refreshes an already compiled graph.
                self._compile_job()

    def _remember_invocation(
        self, key: str, invocation: PodInvocation, input_keys: tuple[str, ...]
    ) -> None:
        super()._remember_invocation(key, invocation, input_keys)
        self._has_uncompiled_invocations = True

    def _validate_capture_state(self) -> None:
        """Require a live graph with its original bindings before recording."""
        if self._loaded:
            raise InconsistentSourceError(
                "Capturing into a loaded job is not supported yet (ITL-1559). "
                "Rebuild the job from its original code before adding steps."
            )
        # ITL-1559: refuse additive capture until the relationship between captured
        # objects and slots is defined. Check at recording so a bind inside an
        # open capture context cannot bypass the rule.
        changed = sorted(
            {
                node.name
                for key, node in chain(
                    self._persistent_node_map.items(),
                    self._pending_source_slots.items(),
                )
                if isinstance(node, SourceJobNode)
                and key in self._sources_as_captured
                and node.bound_source is not self._sources_as_captured[key]
            }
        )
        if changed:
            names = ", ".join(repr(name) for name in changed)
            raise InconsistentSourceError(
                f"Cannot record a step because these job slots are not as captured: "
                f"{names}. Bind them back to their original objects or build a new "
                "job (ITL-1559)."
            )

    def _validate_capture_root(self, stream: RootSource) -> None:
        if (
            isinstance(stream, DerivedSource)
            and stream.stored_result_origin is not None
            and (dependency := independent_source_dependency(stream, self)) is not None
        ):
            # A stored origin ends the live capture walk, but its metadata still
            # follows bindings that must be valid for the new slot.
            raise binding_dependency_error(dependency, stream.source_name)

    def _source_uses(self, extra: PodInvocation | None = None) -> Iterator[SourceUse]:
        """Validate actual graph leaves after a binding replaces a captured input."""
        if not self._rebound_source_keys:
            yield from super()._source_uses(extra)
            return
        # A recorded operator's Python stream still holds its old upstreams.
        # Compilation connects its recorded keys to the job's actual leaves.
        for key, stream in self._source_streams.items():
            if key in self._invocation_lut:
                continue
            compiled_key = key
            slot = self._pending_source_slots.get(
                compiled_key, self._persistent_node_map.get(compiled_key)
            )
            if compiled_key in self._rebound_source_keys and isinstance(
                slot, SourceJobNode
            ):
                yield f"node {slot.label!r}", slot
            else:
                yield f"source {stream.label!r}", stream
        if extra is not None:
            yield from invocation_source_uses((extra,))

    def _source_node_from_recording(self, key: str) -> SourceJobNode:
        """Preserve an explicit binding when recompiling its slot."""
        stream = self._source_streams[key]
        compiled_key = key
        if compiled_key in self._rebound_source_keys:
            slot = self._pending_source_slots.get(
                compiled_key, self._persistent_node_map.get(compiled_key)
            )
            if isinstance(slot, SourceJobNode):
                stream = slot
        source = stream.bound_source if isinstance(stream, SourceJobNode) else stream
        if (dependency := independent_source_dependency(source, self)) is not None:
            name = None
            if isinstance(stream, SourceJobNode):
                name = stream.name
            elif isinstance(stream, RootSource):
                name = stream.source_name
            raise binding_dependency_error(dependency, name)
        captured = self._capture_nodes[key]
        assert isinstance(captured, SourceNodeBase)
        return self.source_node_class.from_stream(stream, name=captured.name)

    def _watch_execution_inputs(self, streams: Iterable[cp.StreamProtocol]) -> None:
        """Find descriptors that can change the execution roles of this job."""
        pending = list(streams)
        seen: set[int] = set()
        while pending:
            stream = pending.pop()
            if id(stream) in seen:
                continue
            seen.add(id(stream))
            if isinstance(stream, (FunctionNodeBase, OperatorNodeBase)):
                if stream._compiled_graph_key is None:  # pyright: ignore[reportPrivateUsage]  # compiled nodes have their own setter preflight
                    self._publish_capture_effect(
                        lambda stream=stream: stream._watch_rewire(self._prepare_rewire)  # pyright: ignore[reportPrivateUsage]  # the descriptor validates its dependent jobs
                    )
            elif (
                isinstance(stream, DerivedSource)
                and (origin := stream.stored_result_origin) is not None
            ):
                self._stored_execution_bindings[id(stream)] = capture_output_bindings(
                    origin
                )
            pending.extend(streams_beneath(stream))

    def _prepare_rewire(
        self, node: StreamBase, inputs: tuple[cp.StreamProtocol, ...]
    ) -> Callable[[], Callable[[], None]]:
        """Check new input ownership before the proposed edge is installed."""
        _ = self._rewire_input_keys(node, inputs)
        return self._prepare_rewired_roles

    @override
    def _validate_compiled_rewire(
        self, node: StreamBase, inputs: tuple[cp.StreamProtocol, ...]
    ) -> None:
        """Preserve the shadowed-step refusal for proposals between held nodes."""
        import networkx as nx

        keys = self._rewire_input_keys(node, inputs)
        node_key = graph_key(node)
        if (
            self._loaded
            or self._persistent_node_map.get(node_key) is not node
            or any(
                key is None
                or self._persistent_node_map.get(key) is not stream
                or nx.has_path(self._hash_graph, node_key, key)
                for key, stream in zip(keys, inputs, strict=True)
            )
        ):
            return
        with live_content_hashes():
            graph = self._prospective_binding_nodes(
                (), self._binding_slots().values(), rewire=(node, inputs)
            )
            graph.refuse_shadowed_steps()

    def _prepare_rewired_roles(self) -> Callable[[], None]:
        """Validate the job against a descriptor's proposed upstreams."""
        try:
            slots = self._binding_slots().values()
            require_live_source_bindings(
                chain(slots, self._persistent_node_map.values())
            )
            with live_content_hashes():
                graph = self._prospective_binding_nodes((), slots)
                graph.refuse_shadowed_steps()
        except SourceSpecMismatchError:
            # An invalid binding has no roles to publish. The existing read
            # and capture checks report the binding error if it is used.
            return self._invalidate_execution_roles
        return lambda: self._publish_execution_graph(graph)

    def _invalidate_execution_roles(self) -> None:
        self._execution_lineage_version = None

    def _publish_execution_graph(self, graph: _ExecutionGraph) -> None:
        self._execution_graph = graph
        self._execution_roles = graph.roles
        self._stored_execution_bindings.clear()
        self._execution_lineage_version = output_lineage_version()
        self._watch_execution_inputs(graph.nodes.values())

    def _prepare_compiled_roles(
        self, nodes: dict[str, cp.StreamProtocol], *, validate_steps: bool
    ) -> Callable[[], None]:
        slots = [
            (node.name, node)
            for node in nodes.values()
            if isinstance(node, SourceJobNode)
        ]
        unbound: dict[int, str] = {}
        steps: list[tuple[str, cp.StreamProtocol]] = []
        for key, node in nodes.items():
            if isinstance(node, SourceJobNode):
                if not _has_execution_binding(node):
                    unbound[id(node)] = key
            elif any(id(upstream) in unbound for upstream in node.upstreams):
                unbound[id(node)] = key
            else:
                steps.append((key, node))
        graph = _ExecutionGraph(
            dict(nodes), set(unbound.values()), execution_roles_for(slots, steps)
        )
        if validate_steps:
            graph.refuse_shadowed_steps()
        # These are new descriptors. Role validation can pool their hashes,
        # then the compiled graph starts with the usual lazy source-chain cache.
        for node in nodes.values():
            if isinstance(node, IdentityChainsMixin) and not node.upstreams:
                node._invalidate_identity_chains()  # pyright: ignore[reportPrivateUsage]  # discard the proposal's identity memo before publication
        return lambda: self._publish_execution_graph(graph)

    def _prepare_capture_roles(
        self,
        invocation: PodInvocation,
        key: str,
        input_keys: tuple[str, ...],
        leaves: dict[str, tuple[str, cp.StreamProtocol, SourceNodeBase]],
        retained: bool,
    ) -> Callable[[], None]:
        graph = self._execution_graph
        # A stored-result source can follow a binding in another job. Refresh
        # the receiving index before testing a new role against that source.
        refresh = self._execution_lineage_version is None or (
            bool(self._stored_execution_bindings)
            and (
                self._execution_lineage_version != output_lineage_version()
                or any(
                    bindings_changed(inputs)
                    for inputs in self._stored_execution_bindings.values()
                )
            )
        )
        if refresh:
            with live_content_hashes():
                graph = self._prospective_binding_nodes(
                    (), self._binding_slots().values()
                )
        added: dict[str, cp.StreamProtocol] = {}
        unbound: set[str] = set()
        if graph is None:
            publish_roles = super()._prepare_capture_roles(
                invocation, key, input_keys, leaves, retained
            )
        else:
            concrete_slots: list[tuple[str, str | None]] = []
            for name, (leaf_key, stream, _) in leaves.items():
                slot = self.source_node_class.from_stream(stream, name=name)
                added[leaf_key] = slot
                if not _has_execution_binding(slot):
                    unbound.add(leaf_key)
                else:
                    source = slot.bound_source
                    assert source is not None
                    concrete_slots.append((name, _legacy_key(source)))
            role = None
            if retained:
                step: cp.StreamProtocol = self._node_from_invocation(
                    invocation,
                    tuple(
                        added[up] if up in added else graph.nodes[up]
                        for up in input_keys
                    ),
                )
                added[key] = step
                if any(up in unbound or up in graph.unbound for up in input_keys):
                    unbound.add(key)
                else:
                    role = _legacy_key(step)
            publish_roles = graph.roles.prepare(
                concrete_slots,
                key if retained else None,
                role,
            )

        def publish() -> None:
            publish_roles()
            if graph is not None:
                graph.nodes.update(added)
                graph.unbound.difference_update(added)
                graph.unbound.update(unbound)
                if refresh:
                    self._publish_execution_graph(graph)
                    return
            self._watch_execution_inputs(stream for _, stream, _ in leaves.values())
            self._execution_lineage_version = output_lineage_version()

        return publish

    @identity_transaction()
    def compile(self) -> None:
        """Compile recorded invocations into a frozen DAG of job nodes.

        The base class uses ``source_node_class``, ``function_node_class``, and
        ``operator_node_class`` to create job node instances.

        Concrete source bindings already in ``_sources`` are preserved.
        Any ``SourceJobNode`` in ``_persistent_node_map`` that has a bound
        source also contributes to ``_sources`` (covers both the
        direct-recording path and the ``bind()``-before-compile path).

        The lazy ``compiled_pipeline`` cache is invalidated.

        If ``_database`` is set, distributes databases to all function and
        operator job nodes.

        Raises:
            ValueError: If distinct steps would share a vertex in the job graph
                and one would lose its current-run rows (ITL-1767).
        """
        self._compile_job(validate_steps=True)

    @identity_transaction()
    def _compile_job(self, *, validate_steps: bool = False) -> None:
        """Rebuild the graph and wire the compiled job's bindings and databases."""
        previous_slots = [
            node
            for node in self._persistent_node_map.values()
            if isinstance(node, SourceJobNode)
        ]
        self._compile_nodes(validate_steps=validate_steps)
        self._pending_source_slots.clear()
        self._has_uncompiled_invocations = False

        for slot in previous_slots:
            slot._set_binding_owner(None)  # pyright: ignore[reportPrivateUsage]  # the replaced slot no longer belongs to this job
        previous_sources = self._sources
        self._sources = {}
        for key, node in self._persistent_node_map.items():
            if isinstance(node, RunHoldingNode):
                node._set_pipeline_job(self)  # pyright: ignore[reportPrivateUsage]  # compiled node provenance
            if isinstance(node, SourceJobNode):
                if not self._loaded and key not in self._rebound_source_keys:
                    self._sources_as_captured[key] = node.bound_source
                node._set_binding_owner(self)  # pyright: ignore[reportPrivateUsage]  # setters participate in this job's binding transaction
                if node.bound_source is not None:
                    self._sources[node.name] = node.bound_source
        if self._loaded:
            # Loaded jobs have no recorded invocations (ITL-1560). Preserve the
            # bindings restored from the saved job when recompiling.
            self._sources.update(previous_sources)

        # Invalidate the lazy compiled_pipeline cache.
        self._compiled_pipeline = None

        # Wire databases if a database is already set.
        if self._database is not None:
            self._distribute_databases()

    # ------------------------------------------------------------------
    # compiled_pipeline — lazy cache
    # ------------------------------------------------------------------

    @property
    def last_run(self) -> RunSummary | None:
        """The summary of the last run this job completed, or ``None`` before one.

        The same object ``run`` and ``run_async`` returned: per function node, the rows
        computed, read from the database and failed, and each node's first error. Use
        ``job.last_run.print_traceback("<node label>")`` to see a failed row's full
        traceback. If execution fails before completion, this property keeps the
        previous summary. If a completion warning is promoted to an error, the
        new summary is already available here. A loaded job has none.
        """
        return self._last_run

    @property
    def compiled_pipeline(self) -> "Pipeline":
        """The lightweight ``Pipeline`` blueprint for this job (lazy cache).

        Computed on first access by calling ``as_pipeline()``.  Invalidated
        by ``compile()``, which sets ``_compiled_pipeline`` to ``None`` so the
        next access recomputes a fresh schema-normalised blueprint.

        ``bind()`` does **not** invalidate this cache: the blueprint contains
        only ``SourceNode`` schema-slot declarations with no concrete data, so
        it is unaffected by changes to concrete source bindings.

        Raises:
            RuntimeError: If the job has not been compiled yet.
        """
        if self._compiled_pipeline is None:
            if not self._compiled:
                raise RuntimeError(
                    "No compiled pipeline — use 'with job:' to record a DAG first."
                )
            self._compiled_pipeline = self.as_pipeline()
        return self._compiled_pipeline

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def pipeline(self) -> "Pipeline":
        """The compiled pure Pipeline (SourceNode-only leaves).

        Raises:
            RuntimeError: If the with-block has not been completed yet.
        """
        return self.compiled_pipeline

    @property
    def sources(self) -> dict[str, cp.StreamProtocol]:
        """Mapping of SourceNode name to bound concrete source."""
        return dict(self._sources)

    @property
    def database(self) -> "ArrowDatabaseProtocol | None":
        """The job's database: pipeline records, operator caches, side-effect logs.

        It also holds the function results unless ``result_database`` is set.
        """
        return self._database

    @property
    def result_database(self) -> "ArrowDatabaseProtocol | None":
        """The separate database for function results, or ``None`` when not given.

        ``None`` means the results are stored in the job's own database, under
        ``<name>/_result`` (ITL-1408).
        """
        return self._result_database

    @property
    def execution_context(self) -> "ExecutionContext | None":
        """The execution configuration, or ``None`` if unset."""
        return self._execution_context

    # ------------------------------------------------------------------
    # from_pipeline() — classmethod constructor
    # ------------------------------------------------------------------

    @classmethod
    def from_pipeline(
        cls,
        pipeline: "Pipeline",
        database: "ArrowDatabaseProtocol | None" = None,
        sources: "dict[str, cp.StreamProtocol] | None" = None,
        execution_context: "ExecutionContext | None" = None,
        *,
        result_database: "ArrowDatabaseProtocol | None" = None,
    ) -> "PipelineJob":
        """Create a runnable ``PipelineJob`` from a compiled ``Pipeline``.

        Converts the Pipeline blueprint to an ``InvocationGraph`` via
        ``pipeline.to_invocations()``, then reconstructs a PipelineJob
        using ``from_invocations()`` (which calls ``SourceJobNode.from_stream``
        for each source, creating unbound job nodes).  If *sources* are
        provided, validates and binds them.

        Args:
            pipeline: A compiled ``Pipeline`` (``pipeline._compiled`` must
                be ``True``).
            database: Database for result caching and operator records.
            sources: Mapping of ``SourceNode.name`` → concrete source.
            execution_context: Optional execution configuration.
            result_database: Optional separate database for function results, as
                for the constructor.

        Returns:
            A new ``PipelineJob`` ready to run (or ``bind()`` further).

        Raises:
            ValueError: If *pipeline* has not been compiled or the supplied
                bindings would make distinct steps share a job graph vertex (ITL-1767).
        """
        from orcapod.core.nodes.source_node import SourceNodeBase

        if not pipeline._compiled:
            raise ValueError(
                "Pipeline must be compiled before creating a PipelineJob from it. "
                "Call pipeline.compile() or use auto_compile=True."
            )

        bound_sources: dict[str, cp.StreamProtocol] = dict(sources or {})

        # Report unknown names against the blueprint. Bind checks the sources.
        if bound_sources:
            source_names = {
                node.name
                for node in pipeline._persistent_node_map.values()
                if isinstance(node, SourceNodeBase)
            }
            unknown = set(bound_sources.keys()) - source_names
            if unknown:
                raise ValueError(
                    f"from_pipeline() received source keys with no matching SourceNode: "
                    f"{sorted(unknown)}. Known names: {sorted(source_names)}"
                )

        # Reconstruct via InvocationGraph (creates unbound SourceJobNodes).
        # Leave the compiled blueprint lazy so as_pipeline() builds it with
        # the schema-based keys of the new job's slots.
        job = cls.from_invocations(pipeline.to_invocations(), name=pipeline._name)
        job._database = database  # pyright: ignore[reportAttributeAccessIssue]  # from_invocations is typed as the base class; the instance is a PipelineJob
        job._execution_context = execution_context
        job._result_database = result_database  # pyright: ignore[reportAttributeAccessIssue]  # as for _database above

        # Bind concrete sources and distribute databases.
        if bound_sources:
            job.bind(sources=bound_sources)
        if database is not None:
            job._distribute_databases()

        return job

    # ------------------------------------------------------------------
    # bind() — mutating
    # ------------------------------------------------------------------

    def bind(
        self,
        sources: "dict[str, cp.StreamProtocol] | None" = None,
        database: "ArrowDatabaseProtocol | None" = None,
        execution_context: "ExecutionContext | None" = None,
        *,
        result_database: "ArrowDatabaseProtocol | None | _Unchanged" = _Unchanged.UNCHANGED,
    ) -> None:
        """Update bindings in place. Returns ``None``.

        Mutating — modifies ``self`` directly. Existing bindings not mentioned
        in this call are preserved.

        When *sources* is provided, each concrete source is validated against
        its matching ``SourceJobNode`` slot schema, then the corresponding
        ``SourceJobNode.bound_source`` is updated in-place. A source fits its slot
        when its tag and data columns have the declared names, roles and Python
        types, so a bind never changes a pipeline hash (ITL-1112). Every source is
        validated before anything is changed: a refused source leaves the job's
        bindings and database as they were.

        When *database* or *result_database* is provided and differs from the
        current one, ``_distribute_databases()`` is called (once a database is set)
        so that all job nodes receive live DB references immediately.

        Args:
            sources: Mapping of ``SourceNode.name`` → concrete source.
            database: Replaces the current database and triggers DB redistribution.
            execution_context: Replaces the current execution context.
            result_database: Replaces the separate database for function results
                (see the constructor) and triggers DB redistribution. Leave it out to
                keep the current binding; pass ``None`` to store function results in
                the job's own database again, at ``<name>/_result`` (ITL-1408).

        Raises:
            InconsistentSourceError: If distinct source objects share a content
                hash, or sources with one ID differ in schema or key columns
                (ITL-1506). The job is left as it was.
            SourceSpecMismatchError: If any source's columns differ from its slot's
                declared names, roles or types, or the source depends on a bindable
                source slot or a node of this job (ITL-1559).
            ValueError: If a source key has no matching ``SourceJobNode`` slot, or an
                operator node that caches (``LOG`` or ``REPLAY``) would read a
                restricted source, one this bind binds or one already bound
                (ITL-1218); the job is left as it was.
            UnstorableColumnError: If *database* or *result_database* cannot store
                a table of a node (ITL-1162); the job is left as it was.
        """
        result_database_given = not isinstance(result_database, _Unchanged)
        database_changed = (
            database is not None and database is not self._database
        ) or (
            result_database_given
            and (
                result_database is not self._result_database
                or self._unresolved_result_database is not None
            )
        )

        slots = self._binding_slots()
        if sources is not None:
            unknown = sources.keys() - slots.keys()
            if unknown:
                raise ValueError(
                    f"bind() received source keys with no matching source slot "
                    f"(SourceJobNode): {sorted(unknown)}. "
                    f"Known slot names: {sorted(slots)}"
                )

        # A database that cannot store a node's tables is refused before anything
        # changes too (ITL-1162), and so is a caching operator over a restricted
        # source, one this bind binds or one already bound (ITL-1218): a bind of a
        # database alone would otherwise set it and fail while distributing it.
        # The slots this bind changes are the job's own, matched by object: a source
        # being bound may itself be a slot of another job with the same name.
        to_bind = sources or {}
        rebinding = [
            (slot, to_bind[name]) for name, slot in slots.items() if name in to_bind
        ]
        new_database = database if database is not None else self._database
        new_result_database = (
            self._result_database
            if isinstance(result_database, _Unchanged)
            else result_database
        )
        # Validate the proposed source and database bindings together before
        # publishing either.
        attach_databases = self._bind_sources(
            rebinding,
            slots.values(),
            database_change=(new_database, new_result_database)
            if database_changed
            else None,
            result_database_unresolved=(
                not result_database_given
                and self._unresolved_result_database is not None
            ),
        )
        self._database = new_database
        self._result_database = new_result_database
        if database is not None:
            self._unresolved_database = None
        if result_database_given:
            self._unresolved_result_database = None

        if execution_context is not None:
            self._execution_context = execution_context

        if attach_databases is not None:
            attach_databases()

    def _replace_source_binding(
        self, slot: SourceJobNode, source: cp.StreamProtocol | None
    ) -> None:
        """Apply a setter change through the same transaction as bind()."""
        self._bind_sources([(slot, source)], self._binding_slots().values())

    def _binding_slots(self) -> dict[str, SourceJobNode]:
        """Resolve active slots and materialize any leaves still awaiting compile."""
        slots = {
            node.name: node
            for node in self._persistent_node_map.values()
            if isinstance(node, SourceJobNode)
        }
        for name, (key, _) in self._capture_leaves.items():
            if name in slots:
                continue
            node = self._pending_source_slots.get(key)
            if node is None:
                node = self._source_node_from_recording(key)
                assign_graph_key(node, key)
            slots[name] = node
        return slots

    def _prepare_source_bindings(
        self, rebinding: Rebinding, slots: Iterable[SourceJobNode]
    ) -> list[tuple[SourceJobNode, cp.StreamProtocol | None, _DeclaredForm | None]]:
        """Validate the prospective job and prepare each changed slot's row form."""
        nodes = self._persistent_node_map.values()
        # Walk the proposed bindings in input order so a refused batch names the
        # same receiving slot as a single bind, then check the rest of the graph.
        all_nodes = tuple(
            chain(
                slots, (node for node in nodes if not isinstance(node, SourceJobNode))
            )
        )
        require_live_source_bindings(
            chain((slot for slot, _ in rebinding), all_nodes),
            rebinding=rebinding,
        )
        for _, source in rebinding:
            if source is not None:
                self._capture_input_key(source, {}, binding=True)
        require_consistent_sources(
            ((f"node {node.label!r}", node) for node in all_nodes), rebinding
        )
        prepared = [
            (
                slot,
                source,
                slot._declared_form_for(source) if source is not None else None,  # pyright: ignore[reportPrivateUsage]  # validate the exact binding before committing it
            )
            for slot, source in rebinding
        ]
        refuse_restriction_conflicts(nodes, rebinding=rebinding)
        replacements = {id(slot): source for slot, source in rebinding}
        require_distinct_slot_bindings(
            (slot.name, replacements.get(id(slot), slot.bound_source)) for slot in slots
        )
        return prepared

    def _prospective_binding_nodes(
        self,
        prepared: Sequence[
            tuple[SourceJobNode, cp.StreamProtocol | None, _DeclaredForm | None]
        ],
        binding_slots: Iterable[SourceJobNode],
        *,
        rewire: tuple[StreamBase, tuple[cp.StreamProtocol, ...]] | None = None,
    ) -> _ExecutionGraph:
        """Resolve proposed upstreams and check live execution identities."""
        # Use fresh copies for changed slots and affected steps. Inspecting the
        # proposal must not invalidate live caches or advance modification times.
        shadow: dict[int, cp.StreamProtocol] = {}
        unbound: set[int] = set()
        for slot, source, form in prepared:
            candidate = SourceJobNode.from_stream(slot.as_node())
            candidate._apply_binding(source, form)  # pyright: ignore[reportPrivateUsage]  # only the temporary slot is changed
            shadow[id(slot)] = candidate

        steps: list[tuple[str, ContentIdentifiableProtocol]] = []
        slots: list[tuple[str, cp.StreamProtocol]] = []
        # A loaded step uses its saved identity even when a formerly bound
        # upstream source could not be rebuilt in this process.
        saved_unbound = (
            self._saved_run.get("unbound_sources") if self._saved_run else None
        )
        for slot in binding_slots:
            candidate = shadow.get(id(slot), slot)
            slots.append((slot.name, candidate))
            if (
                not _has_execution_binding(candidate)
                if saved_unbound is None
                else slot.name in saved_unbound
            ):
                unbound.add(id(slot))

        nodes = cast(
            "Iterable[JobNode | SideEffectJobNode]", self._persistent_node_map.values()
        )
        for node in nodes:
            if isinstance(node, SourceJobNode):
                continue
            candidate: ContentIdentifiableProtocol = node
            rewire_inputs = (
                rewire[1] if rewire is not None and node is rewire[0] else None
            )
            upstreams = node.upstreams if rewire_inputs is None else rewire_inputs
            if not self._loaded and (
                rewire_inputs is not None or any(id(up) in shadow for up in upstreams)
            ):
                inputs = tuple(shadow.get(id(up), up) for up in upstreams)
                if isinstance(node, SideEffectJobNode):
                    pod = node.producer
                    assert pod is not None  # A live side-effect node has its pod.
                    invocation = SideEffectInvocation(pod, inputs, label=node.label)
                elif isinstance(node, FunctionJobNode):
                    invocation = FunctionInvocation(
                        node.producer, inputs, label=node.label
                    )
                else:
                    invocation = OperatorInvocation(
                        node.producer, inputs, label=node.label
                    )
                replacement: cp.StreamProtocol = self._node_from_invocation(
                    invocation, inputs
                )
                if isinstance(node, OperatorJobNode) and isinstance(
                    replacement, OperatorJobNode
                ):
                    replacement._cache_mode = node.cache_mode  # pyright: ignore[reportPrivateUsage]  # validate with the live node's cache mode
                shadow[id(node)] = replacement
                candidate = replacement
            if any(id(up) in unbound for up in upstreams):
                unbound.add(id(node))
            else:
                steps.append((graph_key(node), candidate))

        resolved: dict[str, cp.StreamProtocol] = {
            graph_key(node): shadow.get(id(node), cast("cp.StreamProtocol", node))
            for node in chain(nodes, binding_slots)
        }
        unbound_keys = {
            graph_key(node)
            for node in chain(nodes, binding_slots)
            if id(node) in unbound
        }
        if self._invocation_lut.keys() - self._persistent_node_map.keys():
            import networkx as nx

            # Resolve new branches even when inputs are unbound. Their declared
            # schemas still determine what the candidate databases must store.
            for key in nx.topological_sort(self._capture_graph):
                if key in resolved:
                    continue
                input_keys = self._invocation_input_keys[key]
                inputs = tuple(resolved[up] for up in input_keys)
                step: cp.StreamProtocol = self._node_from_invocation(
                    self._invocation_lut[key], inputs
                )
                resolved[key] = step
                if any(up in unbound_keys for up in input_keys):
                    unbound_keys.add(key)
                else:
                    steps.append((key, step))
            refuse_restriction_conflicts(resolved.values())
        return _ExecutionGraph(
            resolved, unbound_keys, execution_roles_for(slots, steps)
        )

    @identity_transaction()
    def _bind_sources(
        self,
        rebinding: Rebinding,
        slots: Iterable[SourceJobNode],
        *,
        restoring: bool = False,
        database_change: tuple[
            ArrowDatabaseProtocol | None, ArrowDatabaseProtocol | None
        ]
        | None = None,
        result_database_unresolved: bool = False,
    ) -> Callable[[], None] | None:
        """Validate and install a batch of job bindings as one transaction."""
        slots = tuple(slots)
        prepared = self._prepare_source_bindings(rebinding, slots)
        has_pending_steps = bool(
            self._invocation_lut.keys() - self._persistent_node_map.keys()
        )
        attach_databases = None
        execution_graph = None
        if prepared or database_change is not None:
            with live_content_hashes():
                execution_graph = self._prospective_binding_nodes(prepared, slots)
                if not restoring:
                    execution_graph.refuse_shadowed_steps()
                prospective = execution_graph.nodes
                if database_change is not None or has_pending_steps:
                    database, result_database = database_change or (
                        self._database,
                        self._result_database,
                    )
                    if database is not None:
                        views = self._database_views(database, result_database)
                        self._require_storable_tables(prospective.values(), *views)
                        if database_change is not None:
                            attach_databases = self._prepare_database_attachments(
                                *views,
                                result_database_unresolved=result_database_unresolved,
                            )
                    elif result_database is not None:
                        for node in prospective.values():
                            if isinstance(node, FunctionJobNode):
                                node.require_storable_results(result_database)
        if not prepared:
            return attach_databases
        for slot, source, form in prepared:
            key = graph_key(slot)
            if key not in self._persistent_node_map:
                self._sources_as_captured.setdefault(key, slot.bound_source)
                self._pending_source_slots[key] = slot
            slot._apply_binding(source, form)  # pyright: ignore[reportPrivateUsage]  # install the validated row form
            if not restoring:
                slot._update_modified_time()  # pyright: ignore[reportPrivateUsage]  # the job owns the slot's binding
                self._rebound_source_keys.add(key)
            self._unresolved_sources.pop(slot.name, None)
            if source is None:
                self._sources.pop(slot.name, None)
            else:
                self._sources[slot.name] = source

        # A binding preserves the declared schema. Clear predictions anyway so
        # that each node reads the schema from its current inputs (ITL-1111).
        for node in self._persistent_node_map.values():
            if isinstance(node, StreamBase):
                node._forget_output_schema()  # pyright: ignore[reportPrivateUsage]  # the job owns its nodes' bindings
        assert execution_graph is not None
        self._publish_execution_graph(execution_graph)

        return attach_databases

    # ------------------------------------------------------------------
    # _distribute_databases()
    # ------------------------------------------------------------------

    def _database_views(
        self,
        database: "ArrowDatabaseProtocol",
        result_database: "ArrowDatabaseProtocol | None",
    ) -> "tuple[ArrowDatabaseProtocol, ArrowDatabaseProtocol]":
        """The job's two views: its pipeline database and its function-result database.

        The one place that decides where a job stores (ITL-1408): the pipeline view is
        ``database`` under the job's name; function results go to ``result_database``
        as given, or, when none is given, under the pipeline view at ``_result``.

        Args:
            database: The job's database.
            result_database: The separate database for function results, if any.

        Returns:
            ``(pipeline view, result view)``.
        """
        pipeline_db = database.at(*self._name)
        if result_database is not None:
            return pipeline_db, result_database
        return pipeline_db, pipeline_db.at("_result")

    @staticmethod
    def _require_storable_tables(
        nodes: Iterable[cp.StreamProtocol],
        pipeline_db: ArrowDatabaseProtocol,
        result_db: ArrowDatabaseProtocol,
    ) -> None:
        """Refuse database views that cannot store a node's tables (ITL-1162)."""
        for node in nodes:
            if isinstance(node, FunctionJobNode):
                node.require_storable_tables(pipeline_db, result_db)
            elif isinstance(node, OperatorJobNode):
                node.require_storable_tables(pipeline_db, node.cache_mode)
            elif isinstance(node, SideEffectJobNode):
                node.require_storable_tables(pipeline_db)

    def _prepare_database_attachments(
        self,
        pipeline_db: ArrowDatabaseProtocol,
        result_db: ArrowDatabaseProtocol,
        *,
        result_database_unresolved: bool,
    ) -> Callable[[], None]:
        """Prepare the live nodes' final database state for installation."""
        attachments: list[Callable[[], None]] = []
        for node in self._persistent_node_map.values():
            if isinstance(node, FunctionJobNode):
                if not result_database_unresolved:
                    attachments.append(
                        node._prepare_database_attachment(pipeline_db, result_db)
                    )  # pyright: ignore[reportPrivateUsage]  # the job preflights its node attachments together
            elif isinstance(node, OperatorJobNode):
                attachments.append(
                    node._prepare_database_attachment(pipeline_db, node.cache_mode)
                )  # pyright: ignore[reportPrivateUsage]  # the job preflights its node attachments together
            elif isinstance(node, SideEffectJobNode):
                attachments.append(node._prepare_database_attachment(pipeline_db))  # pyright: ignore[reportPrivateUsage]  # the job preflights its node attachments together

        def attach() -> None:
            for install in attachments:
                install()
            self._node_database_views = (pipeline_db, result_db)

        return attach

    def _distribute_databases(self) -> None:
        """Validate and wire the database views of newly compiled or loaded nodes."""
        if self._database is None:
            raise RuntimeError(
                "Cannot distribute databases: no database is set. "
                "Call bind(database=...) or from_pipeline(..., database=...) first."
            )

        nodes = self._persistent_node_map.values()
        refuse_restricted_operator_caches(nodes)
        views = self._database_views(self._database, self._result_database)
        self._require_storable_tables(nodes, *views)
        attach = self._prepare_database_attachments(
            *views,
            result_database_unresolved=self._unresolved_result_database is not None,
        )
        attach()

    # ------------------------------------------------------------------
    # _iter_function_job_nodes() / apply_node_config()
    # ------------------------------------------------------------------

    def _iter_function_job_nodes(self) -> Iterator[FunctionJobNode]:
        """Iterate over all ``FunctionJobNode`` instances in the compiled pipeline.

        Returns:
            An iterator over every ``FunctionJobNode`` in the persistent node map.
        """
        return (
            node
            for node in (self._persistent_node_map or {}).values()
            if isinstance(node, FunctionJobNode)
        )

    def apply_node_config(
        self,
        node_config: NodeConfig,
        replace_existing: bool = False,
    ) -> None:
        """Apply a ``NodeConfig`` to all ``FunctionJobNode``s in this pipeline.

        Args:
            node_config: The config to apply.
            replace_existing: If ``False``, directly sets ``node_config`` on
                every node, replacing whatever config each node currently holds.
                If ``True``, merges ``node_config`` into each node's existing
                config — non-``None`` fields in ``node_config`` override the
                node's current values, while ``None`` fields leave existing
                values unchanged.

        Raises:
            RuntimeError: If the job has not been compiled yet (use ``with job:``
                to record a DAG before applying node config).
        """
        if not self._compiled:
            raise RuntimeError(
                "No compiled pipeline — use 'with job:' to record a DAG before "
                "calling apply_node_config()."
            )
        for node in self._iter_function_job_nodes():
            if replace_existing:
                node.node_config = node.node_config.merge(node_config)
            else:
                node.node_config = node_config

    # ------------------------------------------------------------------
    # as_pipeline()
    # ------------------------------------------------------------------

    def as_pipeline(self) -> "Pipeline":
        """Return the lightweight ``Pipeline`` blueprint for this job.

        Walks ``_persistent_node_map`` topologically and rewires each job
        node to a fresh blueprint node whose upstreams point at the
        already-built blueprint nodes in ``node_map``. Their slot names and
        structure remain available independently of the job's bindings.

        Returns:
            A compiled ``Pipeline`` whose ``_persistent_node_map`` contains
            only lightweight ``SourceNode`` / ``FunctionNode`` / ``OperatorNode``
            objects with blueprint (non-job) upstream references.  Keys in
            ``_persistent_node_map`` match those in ``self._persistent_node_map``.

        Raises:
            RuntimeError: If this job has not been compiled.
        """
        import networkx as _nx

        from orcapod.core.nodes.function_node import FunctionNode
        from orcapod.core.nodes.operator_node import OperatorNode
        from orcapod.pipeline.graph import Pipeline
        from orcapod.pipeline.loaded_side_effects import (
            LoadedSideEffectJobNode,
            LoadedSideEffectNode,
        )
        from orcapod.side_effects import SideEffectNode

        if not self._compiled:
            raise RuntimeError(
                "PipelineJob has no compiled pipeline. "
                "Either use 'with job:' to record a DAG, "
                "or create the job via PipelineJob.from_pipeline()."
            )

        persistent = self._persistent_node_map

        node_map: dict[str, Any] = {}

        for node_hash, job_node in persistent.items():
            if isinstance(job_node, SourceJobNode):
                node_map[node_hash] = job_node.as_node()

            elif isinstance(job_node, FunctionJobNode):
                upstream_bp_hash = graph_key(job_node._input_stream)
                node_map[node_hash] = FunctionNode(
                    function_pod=job_node._function_pod,
                    input_stream=node_map[upstream_bp_hash],
                    label=job_node._label,
                    table_scope=job_node._table_scope,
                    tracker_manager=job_node.tracker_manager,
                )

            elif isinstance(job_node, OperatorJobNode):
                blueprint_upstreams = tuple(
                    node_map[graph_key(s)] for s in job_node._input_streams
                )
                node_map[node_hash] = OperatorNode(
                    operator=job_node._operator,
                    input_streams=blueprint_upstreams,
                    label=job_node._label,
                    table_scope=job_node._table_scope,
                    tracker_manager=job_node.tracker_manager,
                )

            elif isinstance(job_node, LoadedSideEffectJobNode):
                # No pod to wrap: the blueprint node is restored from the saved
                # entry, with the saved blueprint identity (ITL-1094).
                upstream_bp_hash = graph_key(job_node._input_stream)
                node_map[node_hash] = LoadedSideEffectNode(
                    job_node._descriptor,
                    cast("cp.StreamProtocol", node_map[upstream_bp_hash]),
                )

            elif isinstance(job_node, SideEffectJobNode):
                upstream_bp_hash = graph_key(job_node._input_stream)
                node_map[node_hash] = SideEffectNode(
                    side_effect_pod=job_node._pod,
                    input_stream=node_map[upstream_bp_hash],
                    label=job_node._label,
                )

            else:
                node_map[node_hash] = job_node.as_node()

        # The blueprint shares the job's structure and declared slot names.
        old_to_new = {h: graph_key(bp_node) for h, bp_node in node_map.items()}
        new_node_map: dict[str, GraphNode] = {
            new_h: node_map[h] for h, new_h in old_to_new.items()
        }

        # Rebuild hash graph with schema-based keys.
        # Carry over node attributes (node_type, label, pipeline_hash) from the
        # job's hash graph — these are structural/type attributes that remain
        # valid for the blueprint nodes.
        bp_hash_graph = _nx.DiGraph()
        for old_h, new_h in old_to_new.items():
            old_attrs = (
                dict(self._hash_graph.nodes[old_h]) if old_h in self._hash_graph else {}
            )
            bp_hash_graph.add_node(new_h, **old_attrs)
        new_graph_edges = sorted(
            (old_to_new[u], old_to_new[v])
            for u, v in self._graph_edges
            if u in old_to_new and v in old_to_new
        )
        bp_hash_graph.add_edges_from(
            (old_to_new[up], old_to_new[down], dict(self._hash_graph[up][down]))
            for up, down in self._graph_edges
            if up in old_to_new and down in old_to_new
        )

        pipeline = Pipeline(name=self._name, auto_compile=False)
        pipeline._from_compiled_job = True
        pipeline._hash_graph = bp_hash_graph
        pipeline._graph_edges = new_graph_edges
        pipeline._persistent_node_map = new_node_map
        pipeline._upstreams = {
            old_to_new[h]: node_map[h] for h in self._upstreams if h in old_to_new
        }
        pipeline._node_lut = {
            old_to_new[h]: node_map[h] for h in self._node_lut if h in old_to_new
        }
        pipeline._nodes = {
            label: node_map[graph_key(job_node)]
            for label, job_node in self._nodes.items()
            if graph_key(job_node) in node_map
        }

        # Build _node_graph (OrcaDAG with node objects as vertices).
        # node_map here contains GraphNode objects (blueprint nodes).
        bp_dag: OrcaDAG[GraphNode] = keyed_dag(default_node_key)
        for key, node in new_node_map.items():
            assign_graph_key(node, key)
            bp_dag.add_node(node)
        for up_h, down_h in new_graph_edges:
            bp_dag.add_edge(new_node_map[up_h], new_node_map[down_h])
        pipeline._publish_compiled_dag(bp_dag)

        pipeline._compiled = True

        return pipeline

    def to_invocations(self):  # type: ignore[override]
        """Extract an ``InvocationGraph`` from the schema-based blueprint.

        Delegates to ``as_pipeline().to_invocations()`` so that the
        produced invocations always use schema-based (not data-based)
        hashes, regardless of whether sources are currently bound.

        This ensures stable serialization across bind/rebind cycles.

        Raises:
            RuntimeError: If this job has not been compiled.
        """
        return self.as_pipeline().to_invocations()

    # ------------------------------------------------------------------
    # Completeness introspection
    # ------------------------------------------------------------------

    @property
    def unbound_sources(self) -> list[str]:
        """Names of source slots not yet bound in this job.

        Computed live from ``_persistent_node_map`` — reflects the current
        binding state at all times (before and after run).

        Returns:
            List of unbound source slot names, in order of appearance in
            the pipeline graph. Empty list if the job is not yet compiled.
        """
        if not self._compiled:
            return []
        seen: set[str] = set()
        result: list[str] = []
        for node in (self._persistent_node_map or {}).values():
            if (
                isinstance(node, SourceJobNode)
                and node.bound_source is None
                and node.name not in seen
            ):
                result.append(node.name)
                seen.add(node.name)
        return result

    def is_complete(self) -> bool:
        """Return ``True`` when all source nodes are bound and a database is set.

        Returns:
            ``True`` if all SourceNode slots are bound and a database is set.
        """
        return self._database is not None and not self.unbound_sources

    def is_runnable(self, node_label: str) -> bool:
        """Return whether a compiled node has all its sources bound.

        Args:
            node_label: Label of the node to check.

        Returns:
            Whether the node can execute with the current bindings.
        """
        if self._loaded or not self._compiled:
            return False

        target = self._nodes.get(node_label)
        if target is None:
            return False
        target_hash = graph_key(target)
        if target_hash not in self._hash_graph:
            return False

        import networkx as nx

        for h in nx.ancestors(self._hash_graph, target_hash) | {target_hash}:
            node = self._persistent_node_map.get(h)
            if isinstance(node, SourceJobNode) and node.bound_source is None:
                return False
        return True

    # ------------------------------------------------------------------
    # run()
    # ------------------------------------------------------------------

    def run(
        self,
        orchestrator: "SyncPipelineOrchestrator | AsyncPipelineOrchestrator | None" = None,
        observer: "ExecutionObserverProtocol | None" = None,
        materialize_results: bool = True,
        commit_every_rows: int = 100,
        *,
        load_only: bool = False,
    ) -> RunSummary:
        """Execute the resolvable subgraph of this job in place.

        Nodes whose upstream includes an unbound source (and all their
        dependents) are excluded from execution. Partial execution is a
        first-class outcome — ``unbound_sources`` reports which source
        slots were excluded.

        After a successful run, ``job.nodes`` returns the execution-ready
        nodes with populated database caches.

        State-driven, as every job node's ``run()`` (developer, November 14, 2026;
        ITL-1095): a node that holds a current run (completed in this process, not
        stale, and for a full run not filled by a load-only run) is held, not run; its
        rows feed the nodes after it, and nothing is computed, read, written or
        delivered for it. A source is read only for the nodes that run. So a second run
        of an unchanged job does nothing. To run a node again, call ``clear_cache()`` on
        it (every node below it runs too), or bind a new source object.

        ``job.run(orchestrator=AsyncPipelineOrchestrator())`` works the same in a
        script and inside a running event loop, such as a Jupyter kernel: there the
        run goes on a separate thread while the call waits, and blocks that loop
        until it ends. From async code, ``await job.run_async()`` instead.

        Args:
            orchestrator: Orchestrator to use for execution. Defaults to
                ``SyncPipelineOrchestrator`` when ``None``.
            observer: Optional execution observer.
            materialize_results: Controls whether the orchestrator retains
                node outputs in its transient in-process buffer during
                execution. When ``True`` (the default) the buffer is kept for
                the duration of the run. When ``False`` each node's buffer is
                released as soon as the node completes, reducing peak memory.
                This setting does not affect database persistence or post-run
                result access: DB records are written regardless, and
                ``job.nodes["label"]`` returns the same rows from
                ``as_table()`` and ``iter_data()`` in either case, on either
                orchestrator. An operator node with the default
                ``cache_mode=OFF`` (the only mode a job sets) keeps its output
                in memory and stores nothing. Its ``get_all_records()`` returns
                ``None`` when no matching records exist; records from an earlier
                LOG run remain readable after switching to OFF.
            commit_every_rows: How many rows a function node processes between
                commits of its results and pipeline records to the database
                (default 100). Each node also commits when it finishes, before a
                failed run raises, and the job commits at its end. On a durable
                database (``DeltaTableDatabase``) a hard crash (power loss, killed
                process) loses at most the rows of the running node since its
                last commit; re-running the job recomputes only those. A larger
                value commits less often (faster, fewer files); ``1`` commits
                after every row. A node run on its own, outside ``run()``,
                commits after every row. It must be smaller than the database's
                ``batch_size`` when the database has one (``DeltaTableDatabase``,
                default 1000): the database commits every pending table by itself
                once one table's pending rows reach that size, which would
                break the node's results-before-records commit order.
            load_only: Fill the nodes from what is already stored and compute
                nothing (ITL-1095). Sources are read and operators run on the rows
                that reach them; each function node takes the results stored for
                this run's inputs (its own records under its content hash) and skips
                the inputs without one, which the summary counts (``not_stored``);
                a function node forwards only the rows it loaded. No user function
                is called, no side effect is delivered (a side-effect node passes its
                rows on) and nothing is written to the database, a ``LOG`` operator's
                cache included. Afterwards each node shows the rows it loaded.

        Rows whose function raised (with the default ``error_policy="continue"``) are
        skipped, and the run goes on. At the end, if any row failed, a single
        ``RowFailuresWarning`` names each node with failed rows, how many failed, the
        first error, and how to print its traceback. If an observer could not record
        events, a single ``ObserverEventsLostWarning`` reports the loss even when every
        row succeeded. A warnings-as-errors filter can raise either warning after
        the summary is kept in ``job.last_run``.

        Returns:
            The run's ``RunSummary``: per function node, the rows computed, read from
            the database and failed, with each node's first error. Shown at the end of a
            notebook cell; also kept as ``job.last_run``. Results are read from
            ``job.nodes``.

        Raises:
            SourceSpecMismatchError: If a bound source now depends on a bindable slot
                or the live inputs contain a cycle (ITL-1559).
            ValueError: If no database is set, or ``commit_every_rows`` is not a
                positive integer smaller than the database's ``batch_size``.
            RuntimeError: If no pipeline has been compiled, or the job was built
                by ``PipelineJob.load`` (a loaded job is read-only).
            OrcapodDatabaseWriteError: If a node's results or records could not be written
                to the database, whatever the orchestrator's ``error_policy``. The run
                stops at the first failed write. Writes that succeeded before it
                are flushed first, so rows stored before the failure are kept, and
                re-running the job does not recompute stored function results.
                A failed commit of a node's batch names the node but no row
                (``flush=True``). When a result batch fails, its pending pipeline
                records are withdrawn. The flush after the failure may retry the
                result write if the database kept the batch.
            OrcapodDatabaseReadError: If a stored table exists but could not be read,
                whatever the orchestrator's ``error_policy``, also when the read
                was needed to write a node's results. Its rows are not recomputed
                and the table is not overwritten.
        """
        from orcapod.pipeline.sync_orchestrator import SyncPipelineOrchestrator

        prepared = self._prepare_run(commit_every_rows, load_only=load_only)
        # The state rule (ITL-1095): a node that holds a current run is not run again.
        plan = prepared.plan
        counter = RunCountingObserver()
        effective_orchestrator = orchestrator or SyncPipelineOrchestrator()
        is_sync = isinstance(effective_orchestrator, SyncPipelineOrchestrator)
        # Observer events that cannot be written do not stop the run; they are
        # counted by the run's observers and reported at its end (ITL-1556).
        losses = RunLosses()
        run_observer = _with_counter(observer, counter, losses)
        with self._executing(prepared, plan, commit_every_rows, load_only=load_only):
            if is_sync:
                # Held nodes give their output streams on the sync path (ITL-1347).
                _ = effective_orchestrator.run(
                    plan.dag,
                    observer=run_observer,
                    run_id=prepared.run_id,
                    pipeline_uri=prepared.pipeline_uri,
                    materialize_results=materialize_results,
                    load_only=load_only,
                    held=plan.held,
                )
            else:
                # The async path sends the rows the plan took (until stage 5).
                _ = effective_orchestrator.run(
                    plan.dag,
                    observer=run_observer,
                    run_id=prepared.run_id,
                    pipeline_uri=prepared.pipeline_uri,
                    materialize_results=materialize_results,
                    load_only=load_only,
                    held_rows=plan.held_rows,
                )
        summary = self._finish_run(
            prepared,
            counter,
            plan,
            load_only=load_only,
            unchecked_sources=prepared.unchecked_sources,
            asynchronous=not is_sync,
            lost_observer_events=losses.by_kind(),
        )
        if not summary.ok or summary.lost_observer_events:
            _warn_run_completion(summary)
        return summary

    async def run_async(
        self,
        orchestrator: "AsyncPipelineOrchestrator | None" = None,
        observer: "ExecutionObserverProtocol | None" = None,
        materialize_results: bool = True,
        commit_every_rows: int = 100,
        *,
        load_only: bool = False,
    ) -> RunSummary:
        """Execute the job with the async orchestrator, from async code.

        The awaitable form of ``run``: ``await job.run_async()`` runs on the caller's
        event loop instead of blocking it. ``job.run(orchestrator=AsyncPipelineOrchestrator())``
        also works inside a running loop (a Jupyter kernel), but blocks that loop until
        the run ends. Both store the same rows and record ids. Arguments, errors and
        result are those of ``run``.

        Args:
            orchestrator: The async orchestrator to run with. Defaults to
                ``AsyncPipelineOrchestrator()``.
            observer: Optional execution observer.
            materialize_results: As for ``run``.
            commit_every_rows: As for ``run``.
            load_only: As for ``run``.

        Returns:
            The run's ``RunSummary``, as ``run`` returns.

        Raises:
            TypeError: If ``orchestrator`` is not an ``AsyncPipelineOrchestrator``;
                run a ``SyncPipelineOrchestrator`` with ``job.run``.
            SourceSpecMismatchError: As for ``run``.
            ValueError: As for ``run``.
            RuntimeError: As for ``run``.
            OrcapodDatabaseWriteError: As for ``run``.
            OrcapodDatabaseReadError: As for ``run``.
        """
        from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator

        if orchestrator is None:
            orchestrator = AsyncPipelineOrchestrator()
        elif not isinstance(orchestrator, AsyncPipelineOrchestrator):
            raise TypeError(
                "PipelineJob.run_async() runs an AsyncPipelineOrchestrator, got "
                f"{type(orchestrator).__name__}. Use job.run(orchestrator=...) to run "
                "it."
            )
        prepared = self._prepare_run(commit_every_rows, load_only=load_only)
        # The state rule (ITL-1095): a node that holds a current run is not run again.
        plan = prepared.plan
        counter = RunCountingObserver()
        losses = RunLosses()
        run_observer = _with_counter(observer, counter, losses)
        with self._executing(prepared, plan, commit_every_rows, load_only=load_only):
            _ = await orchestrator.run_async(
                plan.dag,
                observer=run_observer,
                run_id=prepared.run_id,
                pipeline_uri=prepared.pipeline_uri,
                materialize_results=materialize_results,
                load_only=load_only,
                held_rows=plan.held_rows,
            )
        summary = self._finish_run(
            prepared,
            counter,
            plan,
            load_only=load_only,
            unchecked_sources=prepared.unchecked_sources,
            asynchronous=True,
            lost_observer_events=losses.by_kind(),
        )
        if not summary.ok or summary.lost_observer_events:
            _warn_run_completion(summary)
        return summary

    def _project_run(self, exec_dag: OrcaDAG[JobNode]) -> tuple[OrcaDAG[JobNode], str]:
        """Use main's content equality for both scheduling and the stored run URI."""
        import hashlib

        try:
            exec_dag = legacy_execution_dag(exec_dag)
        except NotImplementedError:
            # Keep positioned replay when an old saved stub has a digest but
            # no equality structure to select a representative.
            hashes = {
                node_key_in(exec_dag, node): node.content_hash().to_string()
                for node in nodes_of(exec_dag)
            }
            upstream_hashes = {
                hashes[node_key_in(exec_dag, upstream)]
                for upstream, _ in exec_dag.edges()
            }
            leaf_hashes = sorted(set(hashes.values()) - upstream_hashes)
        else:
            leaf_hashes = sorted(
                node.content_hash().to_string()
                for node in nodes_of(exec_dag)
                if not successors_of(exec_dag, node)
            )

        snapshot_hash = hashlib.sha256("\n".join(leaf_hashes).encode()).hexdigest()[:16]
        return exec_dag, "/".join(self._name) + "@" + snapshot_hash

    def _prepare_run(
        self, commit_every_rows: int, *, load_only: bool = False
    ) -> "_PreparedRun":
        """Check the job can run and build what a run needs; shared by both run forms.

        Args:
            commit_every_rows: As for ``run``.
            load_only: As for ``run``: a loaded job can run only this way.

        Returns:
            The execution DAG, run id, pipeline URI and the database views of the run.

        Raises:
            ValueError: As for ``run``.
            RuntimeError: As for ``run``.
            OrcapodDatabaseError: If writes still pending from before the run cannot be committed.
        """

        if (
            isinstance(commit_every_rows, bool)
            or not isinstance(commit_every_rows, int)
            or commit_every_rows < 1
        ):
            raise ValueError(
                "commit_every_rows must be a positive integer (rows per commit), "
                f"got {commit_every_rows!r}"
            )
        if not self._compiled:
            raise RuntimeError(
                "PipelineJob has no compiled pipeline. "
                "Record invocations inside a 'with job:' block first."
            )
        # A loaded job never computes: function pods are not saved with it, and even
        # an operator-only loaded job, whose operators are rebuilt, stays read-only.
        # A load-only run fills it from the database (ITL-1095).
        if self._loaded and not load_only:
            raise RuntimeError(
                "PipelineJob.run() cannot execute a loaded job: its function pods are "
                "not saved with it, so it cannot compute. Fill its nodes from the "
                "database with run(load_only=True) (bind in-memory sources first), or "
                "read a node's stored results with node.as_source(). To run a new "
                "computation, create a fresh PipelineJob from the original pipeline "
                "definition."
            )
        # Live inputs can change in place after a binding has been checked.
        require_live_source_bindings(self._persistent_node_map.values())

        # The job's database, then a separate result database (ITL-1408): each one
        # that commits table by table.
        committing = [
            committing_db
            for committing_db in (
                as_table_committing(self._database),
                as_table_committing(self._result_database),
            )
            if committing_db is not None
        ]
        table_committing = committing[0] if committing else None
        for committing_db in committing:
            if commit_every_rows >= committing_db.batch_size:
                raise ValueError(
                    f"commit_every_rows={commit_every_rows} must be smaller than the "
                    + f"database's batch_size={committing_db.batch_size}: the database "
                    + "commits a table by itself once it holds batch_size pending rows, "
                    + "which could commit pipeline records before their results. Use a "
                    + "smaller commit_every_rows, or create the database with a larger "
                    + "batch_size."
                )
        if self._database is None:
            raise ValueError(
                "PipelineJob.run() requires a database. "
                "Call job.bind(database=db) before run(). "
                "For transient (in-memory) storage use "
                "job.bind(database=InMemoryArrowDatabase())."
            )

        # Reject loaded read-only stubs: nodes created by load() have no live
        # function pod / operator and cannot compute new outputs.  Replaying
        # cached results would silently produce no output for cache misses; a
        # clear error is better.  Use get_all_records() on the loaded job to
        # inspect results.
        from orcapod.pipeline.serialization import LoadStatus

        # A loaded function node has no function pod, whatever its load status
        # (READ_ONLY once a database is attached, so it can read its stored results).
        unavailable_labels = [
            node.label
            for node in self._persistent_node_map.values()
            if (
                isinstance(node, (FunctionJobNode, OperatorJobNode))
                and node.load_status == LoadStatus.UNAVAILABLE
            )
            or (
                not load_only
                and isinstance(node, FunctionJobNode)
                and node.producer is None
            )
        ]
        if unavailable_labels:
            raise RuntimeError(
                "PipelineJob.run() cannot execute a loaded job: the following "
                f"nodes are read-only stubs: {unavailable_labels}. "
                "PipelineJob.load() is for result inspection only. "
                "To run a new computation, create a fresh PipelineJob from the "
                "original pipeline definition."
            )

        # --- Build hash-keyed OrcaDAG for topological ordering + exclusion ---
        # A caller can change a slot or proxy directly after binding the job.
        require_consistent_sources(
            (f"node {node.label!r}", node)
            for node in self._persistent_node_map.values()
        )
        hash_dag: OrcaDAG[str] = OrcaDAG()
        for u, v in self._graph_edges:
            hash_dag.add_edge(u, v)
        for node_hash in self._persistent_node_map:
            if node_hash not in hash_dag:
                hash_dag.add_node(node_hash)

        # Walk topologically; exclude unbound sources and all their dependents.
        excluded_hashes: set[str] = set()
        for node_hash in hash_dag.topological_sort():
            if node_hash not in self._persistent_node_map:
                # A node a loaded job did not restore (a kind PipelineJob.load does
                # not know): below an unbound source it is left out too, so the nodes
                # below it are as well.
                if any(p in excluded_hashes for p in hash_dag.predecessors(node_hash)):
                    excluded_hashes.add(node_hash)
                continue
            node = self._persistent_node_map[node_hash]
            if isinstance(node, SourceJobNode) and node.bound_source is None:
                excluded_hashes.add(node_hash)
            elif any(p in excluded_hashes for p in hash_dag.predecessors(node_hash)):
                excluded_hashes.add(node_hash)

        # A loaded job whose graph lost a node (the file records a node of a kind
        # PipelineJob.load does not restore) cannot feed the nodes below it: every
        # saved input of a node must be a restored node.
        if self._loaded:
            for node_hash, node in self._persistent_node_map.items():
                if node_hash in excluded_hashes:
                    continue  # below an unbound source: not part of this run
                if not isinstance(node, (FunctionJobNode, OperatorJobNode)):
                    continue
                if node_hash not in self._hash_graph:
                    continue
                missing = [
                    upstream
                    for upstream in self._hash_graph.predecessors(node_hash)
                    if upstream not in self._persistent_node_map
                ]
                if missing:
                    raise RuntimeError(
                        f"Node {node.label!r} of the loaded job has lost "
                        f"{len(missing)} of its input nodes: the saved file records a "
                        "node of a kind PipelineJob.load does not restore, so the nodes "
                        "below it cannot run, not even load-only. Read their stored "
                        "results with node.as_source()."
                    )

        # Later bindings can make previously distinct graph vertices equal.
        runnable_nodes = [
            node
            for key, node in self._persistent_node_map.items()
            if key not in excluded_hashes
        ]
        _refuse_shadowed_steps(runnable_nodes)
        # Once preflight passes, stored row counts may change during the run.
        self._last_run_finished = False

        # --- Build execution OrcaDAG from existing node objects (no cloning) ---
        exec_dag: OrcaDAG[JobNode] = keyed_dag(default_node_key)
        for node in runnable_nodes:
            exec_dag.add_node(node)
        for u_hash, v_hash in self._graph_edges:
            if (
                u_hash not in excluded_hashes
                and v_hash not in excluded_hashes
                and u_hash in self._persistent_node_map
                and v_hash in self._persistent_node_map
            ):
                exec_dag.add_edge(
                    self._persistent_node_map[u_hash],
                    self._persistent_node_map[v_hash],
                )

        run_id = uuid.uuid4().hex[:16]

        exec_dag, pipeline_uri = self._project_run(exec_dag)

        pipeline_db, result_db = self._database_views(
            self._database, self._result_database
        )

        # A source read under two restrictions, or a caching operator over a restricted
        # source, is refused before any source is checked and before anything is
        # computed or written (ITL-1218).
        refuse_restriction_conflicts(nodes_of(exec_dag))
        # Every source first takes in any new data, moving its modified time, before
        # the state rule judges any node (ITL-1102).
        unchecked = check_sources(nodes_of(exec_dag))
        # A restricted source under an aggregation is allowed, and said (ITL-1218).
        warn_restricted_aggregation(exec_dag)
        # The state rule (ITL-1095): a node that holds a current run is not run again.
        plan = plan_run(exec_dag, load_only=load_only)
        writes = DatabaseWrites(
            (pipeline_db, result_db, *self._node_database_views, self._database)
            if plan.to_run and not load_only
            else (),
            shared_queue=_shared_queue,
            supports_enrollment=_supports_attachment_enrollment,
            retry_log_queues={
                queue
                for queue, retry in self._retry_attachment_flushes.items()
                if retry.logs
            },
        )
        # A database that commits a table by itself at batch_size: commit what it already
        # holds pending (writes made without a flush, or a failed run's batches) before
        # this run writes. Those rows would otherwise count towards a table's
        # batch_size, which could then be reached mid-run and commit this run's pipeline
        # records ahead of their results (ITL-919).
        # A load-only run writes nothing, and a run that runs no node touches no database,
        # so neither commits anything, not even pending writes of earlier operations.
        if table_committing is not None and not load_only and plan.to_run:
            # A separate result database (ITL-1408) is committed too, results first.
            pending_dbs = (
                (result_db, pipeline_db)
                if self._result_database is not None
                else (pipeline_db,)
            )
            for pending_db in pending_dbs:
                try:
                    self._flush_owned(pending_db, writes)
                except OrcapodDatabaseError as exc:
                    exc.add_note(_PENDING_BEFORE_RUN_NOTE)
                    raise
                except Exception as exc:
                    flush_error = OrcapodDatabaseWriteError(
                        pending_db.base_path, flush=True
                    )
                    flush_error.add_note(_PENDING_BEFORE_RUN_NOTE)
                    raise flush_error from exc

        return _PreparedRun(
            exec_dag=exec_dag,
            run_id=run_id,
            pipeline_uri=pipeline_uri,
            pipeline_db=pipeline_db,
            result_db=result_db,
            plan=plan,
            unchecked_sources=unchecked,
            writes=writes,
        )

    @contextlib.contextmanager
    def _executing(
        self,
        prepared: "_PreparedRun",
        plan: RunPlan,
        commit_every_rows: int,
        *,
        load_only: bool = False,
    ) -> Iterator[None]:
        """Hold every function node to the run's commit cadence while the orchestrator runs.

        A failure inside commits the writes that succeeded before it (not in a load-only
        run, which writes nothing), clears every node the run ran (whether their writes
        were committed is unknown), then propagates.

        Args:
            prepared: The run, from ``_prepare_run``.
            plan: The nodes the run runs (``plan_run``).
            commit_every_rows: As for ``run``.
            load_only: As for ``run``.
        """
        try:
            with (
                collect_database_writes(prepared.writes),
                contextlib.ExitStack() as batched,
            ):
                # Function nodes commit every commit_every_rows rows (ITL-919).
                for node in plan.to_run:
                    if isinstance(node, FunctionJobNode):
                        batched.enter_context(
                            node._batched_commits(commit_every_rows)  # pyright: ignore[reportPrivateUsage]  # the job owns its nodes' commit cadence
                        )
                yield
        except BaseException as run_error:
            # Retry remaining writes. Function records with failed results have
            # been withdrawn, and pending results still gate their dependent records.
            # A cancelled or interrupted run clears its nodes without flushing here.
            best_effort = isinstance(run_error, Exception) and not load_only
            if best_effort:
                owned = (
                    prepared.pipeline_db,
                    prepared.result_db,
                    # Records a separate result database's flush released (ITL-1408).
                    *(
                        (prepared.pipeline_db,)
                        if self._result_database is not None
                        else ()
                    ),
                )
                try:
                    for database in owned:
                        commit_best_effort(
                            run_error,
                            lambda: self._flush_owned(database, prepared.writes),
                        )
                except BaseException:
                    self._retain_run_attachments(prepared.writes)
                    raise
            elif not load_only:
                self._retain_run_attachments(prepared.writes)
            # Once the owned sequence returns, clear the failed run even if an
            # attachment interrupts cleanup. Keep the attachments it prevented
            # us from attempting, in addition to the one that interrupted us.
            additional: dict[int, ArrowDatabaseProtocol] = {}
            try:
                if best_effort:
                    additional = self._additional_flushes(prepared)
                    for queue in tuple(additional):
                        database = additional.pop(queue)
                        commit_best_effort(
                            run_error,
                            lambda: self._flush_attachment(
                                queue, database, prepared.writes
                            ),
                        )
            finally:
                clear_run_rows(plan.to_run)
                for queue, attachment in additional.items():
                    self._retain_attachment_flush(queue, attachment, prepared.writes)
            raise

    def _retain_run_attachments(self, writes: DatabaseWrites) -> None:
        """Retain new attachment writes when cleanup cannot attempt their flush."""
        for queue, database in writes.databases().items():
            self._retain_attachment_flush(
                queue, cast("ArrowDatabaseProtocol", database), writes
            )

    def _additional_flushes(
        self, prepared: _PreparedRun
    ) -> "dict[int, ArrowDatabaseProtocol]":
        """Include unfinished attachment flushes outside the current owned sequence."""
        # Job nodes supply the full database protocol at all the tracked write sites.
        current = cast("dict[int, ArrowDatabaseProtocol]", prepared.writes.databases())
        function = cast(
            "dict[int, ArrowDatabaseProtocol]", prepared.writes.function_databases()
        )
        retries: dict[int, ArrowDatabaseProtocol] = {}
        for queue, retry in list(self._retry_attachment_flushes.items()):
            if queue not in current and prepared.writes.replayed_durable_logs(
                queue, retry.logs
            ):
                # A second handle already published the logs. A duplicate-only
                # replay leaves this attachment's other pending writes alone.
                del self._retry_attachment_flushes[queue]
            else:
                retries[queue] = retry.database
        for queue, database in function.items():
            self._retry_attachment_flushes[queue] = _AttachmentRetry(database, {})
        return {
            queue: database
            for queue, database in (retries | current).items()
            if not prepared.writes.covers(queue)
        }

    def _flush_owned(
        self, database: "ArrowDatabaseProtocol", writes: DatabaseWrites
    ) -> None:
        """Use the existing owned flush and retire any retry it now covers."""
        database.flush()
        _ = self._retry_attachment_flushes.pop(writes.queue_id(database), None)

    def _flush_attachment(
        self, queue: int, database: "ArrowDatabaseProtocol", writes: DatabaseWrites
    ) -> None:
        """Keep a failed whole flush eligible across source or database bindings."""
        try:
            database.flush()
        except BaseException:
            self._retain_attachment_flush(queue, database, writes)
            raise
        _ = self._retry_attachment_flushes.pop(queue, None)

    def _retain_attachment_flush(
        self, queue: int, database: "ArrowDatabaseProtocol", writes: DatabaseWrites
    ) -> None:
        """Remember an attachment that the run could not finish flushing."""
        previous = self._retry_attachment_flushes.get(queue)
        if previous is not None and not previous.logs:
            return
        logs = writes.logs_to_replay(queue)
        if previous is None:
            self._retry_attachment_flushes[queue] = _AttachmentRetry(
                database, logs or {}
            )
        elif logs is not None:
            if logs:
                for path, ids in previous.logs.items():
                    logs.setdefault(path, set()).update(ids)
            self._retry_attachment_flushes[queue] = _AttachmentRetry(database, logs)

    def _finish_run(
        self,
        prepared: "_PreparedRun",
        counter: RunCountingObserver,
        plan: RunPlan,
        *,
        load_only: bool = False,
        unchecked_sources: tuple[str, ...] = (),
        asynchronous: bool,
        lost_observer_events: Mapping[str, LostObserverEvents],
    ) -> RunSummary:
        """Commit the run's last writes, mark the job as run and keep its summary.

        A failed commit clears the nodes the run ran (they hold no completed run);
        the nodes it held keep the rows of their earlier run.

        Args:
            prepared: The run, from ``_prepare_run``.
            counter: The observer that counted the run's rows.
            plan: The nodes the run ran and held (``plan_run``).
            load_only: Whether the run loaded stored results only.
            unchecked_sources: The sources the start-of-run check could not check.
            asynchronous: Whether the async orchestrator executed the run.
            lost_observer_events: The observer events the run could not record, by
                observer kind.

        Returns:
            The run's summary, also kept as ``last_run``.

        Raises:
            OrcapodDatabaseReadError: As for ``run``.
            OrcapodDatabaseWriteError: As for ``run``.
        """
        pipeline_db = prepared.pipeline_db
        result_db = prepared.result_db
        # Flush databases. Every view of the database shares one set of pending
        # batches, so a failed batch can leave the ones after it unwritten.
        pending_note = (
            "Writes that were still pending when the flush failed, such as a "
            + "cache_mode=LOG operator's output or a node's last records, may not "
            + "have been stored."
        )
        database = pipeline_db
        additional: dict[int, ArrowDatabaseProtocol] = {}
        try:
            if not load_only and plan.to_run:
                # A load-only run writes nothing and commits nothing, and a run that
                # ran no node touches no database (ITL-1095).
                # Pending results gate the pipeline records that name them (ITL-1412),
                # across databases too, so no order of these flushes publishes a record
                # before its result.
                additional = self._additional_flushes(prepared)
                self._flush_owned(database, prepared.writes)
                database = result_db
                self._flush_owned(database, prepared.writes)
                if self._result_database is not None:
                    # A separate result database (ITL-1408): records the result flush
                    # just released are still queued in the pipeline database.
                    database = pipeline_db
                    self._flush_owned(database, prepared.writes)
                # Node writes can target their own database objects (ITL-1383).
                for queue in tuple(additional):
                    database = additional.pop(queue)
                    self._flush_attachment(queue, database, prepared.writes)
        except BaseException as exc:
            for queue, attachment in additional.items():
                self._retain_attachment_flush(queue, attachment, prepared.writes)
            clear_run_rows(plan.to_run)
            if not isinstance(exc, Exception):
                # Propagate an interruption with the unfinished flushes retained.
                raise
            if isinstance(exc, OrcapodDatabaseReadError):
                # A stored table could not be read: report the read failure itself.
                exc.add_note(pending_note)
                raise
            flush_error = OrcapodDatabaseWriteError(
                database_write_path(database), flush=True
            )
            flush_error.add_note(pending_note)
            raise flush_error from exc

        # Mutate self in place.
        self._has_run = True
        self._last_run_finished = True
        self._run_id = prepared.run_id
        self._last_run = RunSummary(
            "/".join(self._name),
            run_node_summaries(prepared.exec_dag, counter, held=plan.held_counts),
            load_only=load_only,
            unchecked_sources=unchecked_sources,
            ran_nothing=not plan.to_run,
            restricted_sources=restrictions_in_force(nodes_of(prepared.exec_dag)),
            asynchronous=asynchronous,
            lost_observer_events=lost_observer_events,
        )
        return self._last_run

    def __repr__(self) -> str:
        n_sources = len(self._sources)
        has_database = self._database is not None
        is_compiled = self._compiled
        return (
            f"PipelineJob(sources={n_sources}, database={has_database}, "
            f"compiled={is_compiled})"
        )

    # ------------------------------------------------------------------
    # save() / load()
    # ------------------------------------------------------------------

    def save(self, path: "str | Path") -> None:
        """Serialize this job to a JSON file.

        Saves topology (via the embedded Pipeline) plus bindings metadata and
        run state. The format covers both "template" (pre-run) and
        "completed" (post-run) states — distinguished by ``run.status``.

        Args:
            path: File path to write JSON output to.

        Raises:
            ValueError: If no compiled pipeline exists, or a source cannot save its
                configuration exactly (a ``CSVSource`` whose explicit schema holds
                Arrow metadata); nothing is written then.
        """
        import json as _json
        import os
        import tempfile
        from pathlib import Path as _Path

        from orcapod.pipeline.serialization import (
            PIPELINE_JOB_FORMAT_VERSION,
            database_config_for_resave,
            saved_source_identifiers,
            source_config_for_resave,
        )

        # Allow save when either compile() was called or _compiled_pipeline is
        # pre-set (e.g. result of run() which has no invocation_lut but does
        # have a compiled_pipeline from exec graph construction).
        if not self._compiled and self._compiled_pipeline is None:
            raise ValueError("No compiled pipeline to save.")

        pipeline = self.compiled_pipeline

        path = _Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)

        # Save the pipeline blueprint inline via a temporary file
        with tempfile.NamedTemporaryFile(suffix=".json", delete=False, mode="w") as tmp:
            tmp_path = tmp.name
        try:
            pipeline.save(tmp_path)
            with open(tmp_path) as f:
                pipeline_data = _json.load(f)
        finally:
            os.unlink(tmp_path)

        sources_block: dict[str, dict[str, Any]] = {}
        for spec_name, source in sorted(self._sources.items()):
            if hasattr(source, "to_config"):
                try:
                    # ``hasattr`` checked it: every source declares it.
                    sources_block[spec_name] = cast(
                        "cp.SourceProtocol", source
                    ).to_config()
                except ValueError as exc:
                    # A source that cannot save its configuration exactly refuses
                    # (a CSVSource's explicit schema with Arrow metadata, ITL-1315):
                    # nothing is written.
                    exc.add_note(f"Saving the job's source {spec_name!r}")
                    raise
            else:
                sources_block[spec_name] = {"source_type": "unknown"}

        if self._unresolved_sources:
            # The serialized live bindings take precedence over retained configs
            # with the same identity, even after compile() replaces the node map.
            live_identities = {
                identity
                for config in sources_block.values()
                for identity in saved_source_identifiers(config)
            }
            for name, config in self._unresolved_sources.items():
                if live_identities.isdisjoint(saved_source_identifiers(config)):
                    sources_block[name] = source_config_for_resave(
                        config, block=f"bindings.sources[{name!r}]"
                    )
            sources_block = dict(sorted(sources_block.items()))

        # Keep unresolved bindings, applying the same storage policies at save time.
        database_block = None
        if self._database is not None and hasattr(self._database, "to_config"):
            database_block = self._database.to_config()
        elif self._unresolved_database is not None:
            database_block = database_config_for_resave(
                self._unresolved_database, block="bindings.database"
            )
        result_database_block = None
        if self._result_database is not None:
            result_database_block = self._result_database.to_config()
        elif self._unresolved_result_database is not None:
            result_database_block = database_config_for_resave(
                self._unresolved_result_database, block="bindings.result_database"
            )

        output: dict[str, Any] = {
            "orcapod_pipeline_job_version": PIPELINE_JOB_FORMAT_VERSION,
            "orcapod_version": orcapod.__version__,
            "run": self._run_record(),
            "pipeline": pipeline_data,
            "bindings": {
                "sources": sources_block,
                "database": database_block,
                "result_database": result_database_block,
            },
        }

        with open(path, "w") as f:
            _json.dump(output, f, indent=2)

    def _run_record(self) -> dict[str, Any]:
        """Return the run metadata to write to a job file."""
        # Binding and load-only replay do not write a new run's results. A loaded
        # job reports the saved run's status and unbound slots, independent of
        # which sources are available in this process.
        if self._saved_run is not None:
            return self._saved_run

        unbound_sources = self.unbound_sources
        if not self._has_run:
            status = "pending"
        elif unbound_sources:
            status = "partial"
        else:
            status = "complete"

        # Collect the live (data-inclusive) content hashes of function, operator and
        # side-effect job nodes.
        # The pipeline blueprint stores schema-only blueprint hashes; but the DB
        # records are written with the live hash (which includes the upstream data
        # content).  Saving these ensures that PipelineJob.load() can reconstruct
        # stubs whose content_hash() matches the _node_content_hash column in the
        # DB — required for _filter_by_content_hash() in get_all_records().
        node_job_content_hashes: dict[str, str | None] = {}
        # Advisory only (ITL-1043): how many rows the database holds under each node's
        # run key, written only when certain (the last run finished and committed, or
        # a loaded node's own record). A loaded node compares it with its database and
        # warns on a difference; the database stays the source of truth.
        expected_rows: dict[str, int] = {}
        for node in (self._persistent_node_map or {}).values():
            if isinstance(node, (FunctionJobNode, OperatorJobNode, SideEffectJobNode)):
                try:
                    node_job_content_hashes[node.label] = (
                        node.content_hash().to_string()
                    )
                except UnboundSourceError:
                    node_job_content_hashes[node.label] = None
                    continue
                if isinstance(node, (FunctionJobNode, OperatorJobNode)):
                    count = node._expected_row_count_to_save(self._last_run_finished)
                    if count is not None:
                        expected_rows[node.label] = count

        return {
            "run_id": self._run_id,
            "status": status,
            "unbound_sources": unbound_sources,
            "node_job_content_hashes": node_job_content_hashes,
            # A separate, optional section: deleting it changes nothing but the
            # check (ITL-1043).
            **({"expected_rows": expected_rows} if expected_rows else {}),
        }

    @classmethod
    def load(
        cls,
        path: "str | Path",
        database: "ArrowDatabaseProtocol | None" = None,
        *,
        result_database: "ArrowDatabaseProtocol | None" = None,
    ) -> "PipelineJob":
        """Deserialize a ``PipelineJob`` from a JSON file to read its stored results.

        A loaded job is for reading the results its saved run stored; it cannot be
        run again, because function pods are not saved with the job. Its nodes have
        not run in this process, so they are empty (ITL-1095): read a node's stored
        results through its stored view, ``job.nodes[label].as_source()``, or with
        ``get_all_records()``. Operators store outputs only when caching is enabled;
        the stored view of a loaded operator whose run's rows cannot be named raises
        ``RuntimeError``.

        The embedded ``Pipeline`` blueprint is always restored. Sources whose data
        lives in files (CSV, Delta) are rebuilt from the saved config. In-memory
        sources (``DictSource``, ``ListSource``, ``ArrowTableSource``,
        ``DataFrameSource``) save their configuration without their data. Loading
        logs that at INFO. Their source nodes can be read after
        ``job.bind(sources=...)``. A source that
        cannot be rebuilt for another reason (a moved file) is logged as a
        warning. Neither affects reading the other nodes. A subsequent save
        preserves the unresolved source configurations and the original run record.

        Args:
            path: Path to the JSON file produced by ``save()``.
            database: Optional database override. When provided, takes precedence
                over any database configuration in the file. Required when the file's
                database is a connector database.
            result_database: Optional override of the separate function-result
                database (ITL-1408), required when the file names a connector
                database. When provided, it is used whatever the file
                says. Otherwise the one the file names is rebuilt from its saved
                configuration, as the job's database is; a file that names none
                keeps the results in the job's database (``<name>/_result``). When
                the file names one that cannot be rebuilt, the function nodes get no
                database (a warning says what to pass) rather than the job's own
                ``_result`` location, which holds none of their results.

        Returns:
            A read-only ``PipelineJob`` whose nodes' stored views serve their stored
            results.

        Raises:
            InconsistentSourceError: If distinct reconstructed source objects
                share a content hash, or sources with one ID differ in schema
                or key columns (ITL-1506).
            SourceSpecMismatchError: If a reconstructed source depends on a bindable
                source slot (ITL-1559).
            ValueError: If the file's format version is not the one this Orcapod
                writes (an earlier format is refused, never migrated), or if it was
                saved before the database key was renamed (``bindings.store``
                instead of ``bindings.database``) and no ``database`` is given.
                An explicit ``database`` makes the saved block irrelevant, so
                such a file then loads. Also if the file's database or result
                database is a connector database (SQLite, PostgreSQL, SpiralDB) and
                the argument that gives it is missing: a connector is not rebuilt
                from a file. The message names each such binding.
        """
        import json as _json
        import os
        import tempfile
        from pathlib import Path as _Path

        from orcapod.core.nodes.source_node import SourceNodeBase
        from orcapod.pipeline.graph import Pipeline
        from orcapod.pipeline.serialization import (
            PIPELINE_JOB_FORMAT_VERSION,
            check_saved_source_config,
            check_source_config_binding,
            require_current_format,
            require_tag_only_columns,
            resolve_source_from_config,
            saved_connector_kind,
            saved_database_kind,
            saved_source_kind,
            warn_saved_tags_as_data,
        )

        path = _Path(path)
        with open(path) as f:
            data = _json.load(f)

        try:
            require_current_format(
                data.get("orcapod_pipeline_job_version", ""),
                PIPELINE_JOB_FORMAT_VERSION,
            )
        except ValueError as exc:
            exc.add_note(f"Loading the job file {path}")
            raise

        # A connector is supplied by the user, never rebuilt from the file (ITL-1391):
        # refused before anything is rebuilt. Nothing of the saved configuration is
        # shown.
        missing: list[str] = []
        for slot_name, given in (
            ("database", database),
            ("result_database", result_database),
        ):
            kind = saved_connector_kind(data.get("bindings", {}).get(slot_name))
            if kind is not None and given is None:
                missing.append(
                    f"bindings.{slot_name} is a connector database ({kind}): pass "
                    f"{slot_name}=ConnectorArrowDatabase(<your connector>)"
                )
        if missing:
            raise ValueError(
                f"{path}: a database connector is not rebuilt from a saved job; it "
                "must be given to PipelineJob.load. " + "; ".join(missing) + "."
            )

        # Reconstruct pipeline from embedded blueprint data
        with tempfile.NamedTemporaryFile(suffix=".json", delete=False, mode="w") as tmp:
            tmp_path = tmp.name
            _json.dump(data["pipeline"], tmp)
        try:
            pipeline = Pipeline.load(tmp_path)
        except ValueError as exc:
            # The embedded pipeline was read from a temporary file: name the job file.
            message = str(exc)
            if tmp_path in message:
                exc.args = (message.replace(tmp_path, str(path)),)
            raise
        finally:
            os.unlink(tmp_path)

        # Reconstruct sources (best-effort)
        slots = {
            node.name: node
            for node in pipeline._persistent_node_map.values()
            if isinstance(node, SourceNodeBase)
        }
        sources: dict[str, cp.StreamProtocol] = {}
        unresolved_sources: dict[str, dict[str, Any]] = {}
        sources_by_config: dict[str, cp.StreamProtocol | None] = {}
        for spec_name, src_config in (
            data.get("bindings", {}).get("sources", {}).items()
        ):
            # Every source states its plain tags (ITL-1019): a refusal is the file's
            # error, not a source that could not be rebuilt.
            try:
                require_tag_only_columns(src_config)
                # A tags_as_data source saved without its required source id is an
                # invalid file, refused here; the best-effort rebuild below would
                # leave the slot unbound instead (ITL-1313).
                DerivedSource.require_saved_source_id(src_config)
                if spec_name in slots:
                    slot = slots[spec_name]
                    check_source_config_binding(
                        src_config, slot.tag_schema.keys(), slot.data_schema.keys()
                    )
                # A malformed entry of a source's own (a CSVSource's saved schema,
                # ITL-1315) is the file's error: refused here, where the best-effort
                # rebuild below would leave the slot unbound.
                check_saved_source_config(src_config)
            except ValueError as exc:
                raise ValueError(f"{path}: source {spec_name!r}: {exc}") from exc
            failure: Exception | None = None
            source: cp.StreamProtocol | None = None
            try:
                # Slots with equal saved configs share a rebuild. Storage credentials
                # are outside source identity: two live objects that differ only in
                # credentials already need distinct source IDs to be saved together.
                config_key = _json.dumps(src_config, sort_keys=True)
                if config_key not in sources_by_config:
                    # Reconstruction can pass the config to a custom source factory.
                    # Keep the original intact in case it needs to be saved again.
                    sources_by_config[config_key] = resolve_source_from_config(
                        deepcopy(src_config)
                    )
                source = sources_by_config[config_key]
            except (ReservedColumnNameError, Warning):
                # A warning treated as an error propagates (ITL-1331).
                raise
            except Exception as exc:
                failure = exc
            # A failed rebuild can leave a source or a nested source unbound.
            # Check what the saved config uses regardless of what was rebuilt.
            warn_saved_tags_as_data(src_config)
            if failure is None:
                if source is None:
                    unresolved_sources[spec_name] = src_config
                    continue
                if (dependency := independent_source_dependency(source)) is not None:
                    raise binding_dependency_error(dependency, spec_name)
                try:
                    # A rebuilt source whose column types changed is treated as
                    # one that could not be rebuilt (ITL-1112).
                    if spec_name in slots:
                        slots[spec_name].validate(source)
                except Exception as exc:
                    failure = exc
                else:
                    sources[spec_name] = source
                    continue

            unresolved_sources[spec_name] = src_config
            if isinstance(failure, NotImplementedError):
                # In-memory source data is not saved with the job, by design.
                logger.info(
                    "Source %r (%s) keeps its data in memory and is not saved with the "
                    "job; the loaded job has no data for it. Stored function-node "
                    "results are still readable from the database. To read source node "
                    "%r itself, bind a source: job.bind(sources={%r: <source>}).",
                    spec_name,
                    saved_source_kind(src_config),
                    spec_name,
                    spec_name,
                )
            elif isinstance(failure, Warning):
                raise failure
            elif failure is not None:
                logger.warning(
                    "Could not reconstruct source %r (%s) from its saved config: %s. "
                    "Stored function-node results are still readable from the database. "
                    "To read source node %r itself, bind a source: "
                    "job.bind(sources={%r: <source>}).",
                    spec_name,
                    saved_source_kind(src_config),
                    # Its type, never its text (ITL-1391).
                    type(failure).__name__,
                    spec_name,
                    spec_name,
                )

        require_consistent_sources(
            (f"slot {name!r}", source) for name, source in sources.items()
        )
        require_distinct_slot_bindings(sources.items())

        # Reconstruct database
        effective_database = database
        unresolved_database: dict[str, Any] | None = None
        if effective_database is None:
            bindings = data.get("bindings", {})
            if bindings.get("store") and "database" not in bindings:
                # A file saved before ITL-1082 renamed the key. It is not read under
                # the old name: the job would load without its database, silently.
                raise ValueError(
                    f"{path} names its database under the key 'bindings.store', "
                    "which was renamed 'bindings.database' (ITL-1082); the file was "
                    "saved before the rename. Load it with an explicit database: "
                    "PipelineJob.load(path, database=...), or rewrite the key as "
                    "'bindings.database' and save it again."
                )
            store_config = bindings.get("database")
            if store_config:
                try:
                    from orcapod.pipeline.serialization import (
                        resolve_database_from_config,
                    )

                    effective_database = resolve_database_from_config(store_config)
                except Exception as exc:
                    unresolved_database = store_config
                    # The exception's type, never its text (ITL-1391).
                    logger.warning(
                        "Could not reconstruct the database from its saved config: "
                        "bindings.database (%s): %s. "
                        "Node results cannot be read until a database is given: "
                        "PipelineJob.load(path, database=...) or job.bind(database=...).",
                        saved_database_kind(store_config),
                        type(exc).__name__,
                    )

        # Reconstruct the job directly without going through to_invocations().
        # The loaded pipeline may have stub nodes (function_pod=None, operator=None)
        # that cannot compute content hashes, so the to_invocations() → from_invocations()
        # path used by from_pipeline() would fail.  Instead, attach the loaded
        # pipeline directly as the compiled blueprint and set up source bindings.
        # Reconstruct the separate result database (ITL-1408), by the same rule.
        effective_result_database = result_database
        unresolved_result_database: dict[str, Any] | None = None
        if effective_result_database is None:
            result_config = data.get("bindings", {}).get("result_database")
            if result_config and result_config.get("type") == "in_memory":
                # An in-memory database holds nothing once its process ended: a new
                # one would be empty, so it is not available, as a connector is not.
                unresolved_result_database = result_config
                logger.warning(
                    "The job's separate result database (bindings.result_database) "
                    "was an in-memory database, which keeps no data after its process "
                    "ends. The function nodes' results cannot be read until it is "
                    "given: PipelineJob.load(path, result_database=...) or "
                    "job.bind(result_database=...)."
                )
            elif result_config:
                try:
                    from orcapod.pipeline.serialization import (
                        resolve_database_from_config,
                    )

                    effective_result_database = resolve_database_from_config(
                        result_config
                    )
                except Exception as exc:
                    unresolved_result_database = result_config
                    logger.warning(
                        "Could not reconstruct the job's separate result database "
                        "(bindings.result_database) from its saved config (%s): %s. The "
                        "function nodes' results cannot be read until it is given: "
                        "PipelineJob.load(path, result_database=...) or "
                        "job.bind(result_database=...).",
                        saved_database_kind(result_config),
                        type(exc).__name__,
                    )

        job = cls(
            name=pipeline._name,
            database=effective_database,
            result_database=effective_result_database,
        )
        job._unresolved_result_database = unresolved_result_database
        job._unresolved_database = unresolved_database
        job._loaded = True
        job._compiled_pipeline = pipeline
        # Mark compiled so save() / compiled_pipeline can be accessed.
        job._compiled = True

        # Populate _upstreams / _node_lut / _graph_edges / _hash_graph from pipeline.
        job._upstreams = dict(pipeline._upstreams)
        job._node_lut = dict(pipeline._node_lut)
        job._graph_edges = list(pipeline._graph_edges)
        job._hash_graph = pipeline._hash_graph.copy()

        # Populate _persistent_node_map with job-node instances for ALL node types,
        # keyed by the same hash keys as pipeline._persistent_node_map.
        #
        # SourceJobNode stubs must be present so that bind() can locate source slots
        # and update them in-place.  FunctionJobNode and OperatorJobNode stubs must
        # also be present so that:
        #   • _distribute_databases() wires their databases correctly
        #   • job.nodes["label"].get_all_records() works after loading a completed job
        #   • run() includes them in the execution DAG
        from orcapod.core.nodes.function_node import FunctionNode as _FunctionNode
        from orcapod.core.nodes.operator_node import OperatorNode as _OperatorNode
        from orcapod.core.nodes.source_node import SourceNode as _SourceNode
        from orcapod.pipeline.loaded_side_effects import LoadedSideEffectJobNode

        job._sources = {
            name: source for name, source in sources.items() if name not in slots
        }
        job._unresolved_sources = unresolved_sources

        # Extract the live (data-inclusive) content hashes saved at run time.
        # These are keyed by node label and used below to override the blueprint
        # hash stored in each function and operator node descriptor so that loaded stubs'
        # content_hash() matches the _node_content_hash column in the DB.
        run_block = data.get("run", {})
        job._saved_run = run_block
        node_job_content_hashes: dict[str, str | None] = run_block.get(
            "node_job_content_hashes", {}
        )
        # Every function, operator and side-effect node records its run's content hash
        # (ITL-1043, ITL-1094): its stored rows carry it, and inputs rebuilt from the
        # file cannot give it. A file without one is malformed and refused, never
        # loaded with a guessed hash (developer, 2026-11-21: no backward compatibility
        # for saved files).
        # A branch recorded as unbound has an explicit null in place of a hash.
        from networkx import descendants

        unbound_slots = set(run_block.get("unbound_sources", ()))
        unbound_nodes = {
            pipeline._persistent_node_map[downstream].label
            for key, slot in pipeline._persistent_node_map.items()
            if isinstance(slot, SourceNodeBase) and slot.name in unbound_slots
            for downstream in descendants(pipeline._hash_graph, key)
        }
        unrecorded = sorted(
            bp_node.label
            for bp_node in pipeline._persistent_node_map.values()
            if isinstance(bp_node, (_FunctionNode, _OperatorNode, SideEffectNode))
            and (
                bp_node.label not in node_job_content_hashes
                or (
                    not isinstance(node_job_content_hashes[bp_node.label], str)
                    and (
                        bp_node.label not in unbound_nodes
                        or node_job_content_hashes[bp_node.label] is not None
                    )
                )
            )
        )
        if unrecorded:
            raise ValueError(
                f"{path}: saved nodes {unrecorded} have no run content hash text "
                "(run.node_job_content_hashes); a saved job records it for every "
                "function, operator and side-effect node. Save the job again with this "
                "version of Orcapod."
            )
        # The optional, advisory section (ITL-1043): a node with an entry warns when
        # its database holds another number of rows. Without it nothing is checked. The
        # ITL-904 flag (node_has_stored_records) of older files is not used: the database
        # is the source of truth.
        expected_rows: dict[str, int] = run_block.get("expected_rows", {})

        for node_hash, bp_node in pipeline._persistent_node_map.items():
            if isinstance(bp_node, _SourceNode):
                # Keeps the loaded slot's saved hashes and saved type texts (ITL-1138).
                sjn = SourceJobNode.from_stream(bp_node)
                sjn._set_binding_owner(job)  # pyright: ignore[reportPrivateUsage]  # loading assigns the job's active slots
                job._persistent_node_map[node_hash] = sjn

            elif isinstance(bp_node, _FunctionNode):
                descriptor = getattr(bp_node, "_descriptor", None) or {}
                preds = list(job._hash_graph.predecessors(node_hash))
                input_stream = job._persistent_node_map.get(preds[0]) if preds else None
                # Pass the live content hash (from the run) so the stub's
                # content_hash() matches the _node_content_hash column in
                # the DB — required for _filter_by_content_hash() to work
                # in get_all_records() on a loaded job.
                live_content_hash = node_job_content_hashes.get(bp_node.label)
                fjn = FunctionJobNode.from_descriptor(
                    descriptor,
                    input_stream=input_stream,
                    job_content_hash=live_content_hash,
                    expected_row_count=expected_rows.get(bp_node.label),
                )
                job._persistent_node_map[node_hash] = fjn

            elif isinstance(bp_node, _OperatorNode):
                descriptor = getattr(bp_node, "_descriptor", None) or {}
                # The inputs in argument order, as the file gives them (ITL-1417); a
                # graph's predecessors do not keep that order. A read-only node keeps
                # its inputs too, as before.
                preds = pipeline._loaded_input_keys.get(  # pyright: ignore[reportPrivateUsage]  # set by Pipeline.load for this loader
                    node_hash
                ) or list(job._hash_graph.predecessors(node_hash))
                input_streams = tuple(
                    job._persistent_node_map[p]
                    for p in preds
                    if p in job._persistent_node_map
                )
                # Use the reconstructed operator from the blueprint if available.
                operator = getattr(bp_node, "_operator", None)
                # The run's content hash, when the file records it (ITL-1043): the
                # rows the run stored carry it, and the rebuilt inputs cannot give it.
                ojn = OperatorJobNode.from_descriptor(
                    descriptor,
                    operator=operator,
                    input_streams=input_streams,
                    databases={},
                    job_content_hash=node_job_content_hashes.get(bp_node.label),
                    expected_row_count=expected_rows.get(bp_node.label),
                )
                job._persistent_node_map[node_hash] = ojn

            elif isinstance(bp_node, SideEffectNode):
                # Read-only: it never delivers (ITL-1094). Its upstream is the restored
                # job node, so the nodes below it keep their position in the graph.
                preds = list(job._hash_graph.predecessors(node_hash))
                # JobNode predates side-effect nodes; compile() stores them in this map
                # too, through the untyped side_effect_node_class.
                job._persistent_node_map[node_hash] = LoadedSideEffectJobNode(  # pyright: ignore[reportArgumentType]
                    getattr(bp_node, "_descriptor", None) or {},
                    input_stream=job._persistent_node_map[preds[0]],
                    job_content_hash=node_job_content_hashes.get(bp_node.label),
                )

        # Update _nodes to point to job nodes (FunctionJobNode/OperatorJobNode stubs)
        # rather than blueprint nodes, so that job.nodes["label"].get_all_records()
        # works on a loaded job.
        job._nodes = {
            label: job._persistent_node_map.get(graph_key(bp_node), bp_node)
            for label, bp_node in pipeline._nodes.items()
        }

        # Build job._node_graph as OrcaDAG[JobNode] from the job's own persistent
        # node map.  This makes job.dag consistent with the compiled-job path
        # (where compile() builds _node_graph from job nodes).
        # Callers needing blueprint nodes for rendering use job.pipeline.dag.
        job_dag: OrcaDAG[JobNode] = keyed_dag(default_node_key)
        for key, node in job._persistent_node_map.items():
            assign_graph_key(node, key)
            if isinstance(node, RunHoldingNode):
                node._set_pipeline_job(job)  # pyright: ignore[reportPrivateUsage]  # restored node provenance
            job_dag.add_node(node)
        for u_hash, v_hash in job._graph_edges:
            u_node = job._persistent_node_map.get(u_hash)
            v_node = job._persistent_node_map.get(v_hash)
            if u_node is not None and v_node is not None:
                job_dag.add_edge(u_node, v_node)
        job._publish_compiled_dag(job_dag)

        restored_slots = job._binding_slots()
        job._bind_sources(
            [
                (slot, sources[name])
                for name, slot in restored_slots.items()
                if name in sources
            ],
            restored_slots.values(),
            restoring=True,
        )

        if effective_database is not None:
            job._distribute_databases()

        # Restore run metadata (run_block was already parsed earlier in this method)
        status = run_block.get("status", "pending")
        if status in ("complete", "partial"):
            job._has_run = True
        if run_id := run_block.get("run_id"):
            job._run_id = run_id

        return job
