"""PipelineJob — pipeline + source bindings + execution context."""

from __future__ import annotations

import contextlib
import enum
import inspect
import logging
import sys
import threading
import uuid
import weakref
from collections.abc import (
    Callable,
    Container,
    Generator,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import AbstractContextManager
from copy import copy, deepcopy
from dataclasses import dataclass
from functools import partial
from io import StringIO
from itertools import chain
from typing import TYPE_CHECKING, Any, Literal, cast, overload

import orcapod
from orcapod.core.database_writes import (
    DatabaseWrites,
    collect_database_writes,
    shared_database_queue,
)
from orcapod.core.identity_chains import argument_occurrences, graph_hash
from orcapod.core.nodes import JobNode
from orcapod.core.nodes.function_node import (
    FunctionJobNode,
    require_ephemeral_steps_store_nothing,
)
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.nodes.source_node import (
    SourceJobNode,
    prospective_source_bindings,
)
from orcapod.core.nodes.staleness import RunHoldingNode
from orcapod.core.sources.base import RootSource, local_path_base
from orcapod.core.sources.derived_source import DerivedSource
from orcapod.core.streams.base import StreamBase
from orcapod.core.tracker import AutoRegisteringContextBasedTracker
from orcapod.databases.utils import as_table_committing
from orcapod.errors import (
    InconsistentSourceError,
    OrcapodDatabaseError,
    OrcapodDatabaseReadError,
    OrcapodDatabaseWriteError,
    UnboundSourceError,
)
from orcapod.pipeline.base import AbstractPipelineBase, CaptureLeaf
from orcapod.pipeline.dag import CompiledDAG, OrcaDAG
from orcapod.pipeline.graph_keys import (
    compiled_graph_key,
    defined_node_hash,
    is_legacy_graph_key,
    legacy_graph_key,
    shared_graph_keys,
    shared_node_hash_error,
)
from orcapod.pipeline.node_run import (
    DEFAULT_COMMIT_EVERY_ROWS,
    RunPlan,
    check_sources,
    clear_run_rows,
    database_write_scope,
    excluded_by_unbound_sources,
    plan_run,
    prepare_committed_runs,
    unbound_slots,
)
from orcapod.pipeline.observer_losses import RunLosses
from orcapod.pipeline.pod_invocation import OperatorInvocation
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
    UnboundSlot,
    run_node_summaries,
    source_slot_label,
    warn_lost_observer_events,
    warn_row_failures,
)
from orcapod.pipeline.source_consistency import (
    binding_dependency_error,
    independent_source_dependency,
    invocation_source_uses,
    require_consistent_sources,
    require_live_source_bindings,
    require_matching_source_keys,
)
from orcapod.pipeline.source_only_job import SourceOnlyPipelineJob
from orcapod.pipeline.stored_source import prospective_stored_source_database_views
from orcapod.protocols import core_protocols as cp
from orcapod.side_effects import SideEffectJobNode, SideEffectNode
from orcapod.utils.database_errors import (
    commit_best_effort,
    database_write_path,
)
from orcapod.utils.marked_job_guard import JobMark
from orcapod.utils.schema_utils import ReservedColumnNameError

if TYPE_CHECKING:
    from pathlib import Path
    from types import FrameType
    from typing import TextIO

    from orcapod.core.database_writes import LogTable, WriteDatabase
    from orcapod.core.nodes.source_node import (
        _DeclaredForm,  # pyright: ignore[reportPrivateUsage]  # shared binding transaction
    )
    from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
    from orcapod.pipeline.execution_context import ExecutionContext
    from orcapod.pipeline.graph import Pipeline
    from orcapod.pipeline.observer_losses import LostObserverEvents
    from orcapod.pipeline.pod_invocation import PodInvocation
    from orcapod.pipeline.repository import PipelinePublication, PipelineRepository
    from orcapod.pipeline.restrictions import Rebinding
    from orcapod.pipeline.source_consistency import SourceUse
    from orcapod.pipeline.sync_orchestrator import SyncPipelineOrchestrator
    from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
    from orcapod.protocols.hashing_protocols import IdentityChainProtocol
    from orcapod.protocols.observability_protocols import ExecutionObserverProtocol

logger = logging.getLogger(__name__)

_SAVED_OUTPUT_PATH_FIELDS = frozenset({"pipeline_path", "result_record_path"})


def _backend(database: WriteDatabase) -> WriteDatabase:
    """Unwrap library views that forward operations to a backend."""
    while isinstance(database, orcapod.databases.ExtensionAwareDatabase):
        database = database._db  # pyright: ignore[reportPrivateUsage]
    return database


def _source_slot_positions(names: Iterable[str]) -> dict[str, int]:
    """Number every source slot in the job by name, starting at one."""
    return {name: position for position, name in enumerate(sorted(set(names)), 1)}


def _refuse_shadowed_steps(nodes: Iterable[JobNode]) -> None:
    """Refuse distinct steps that would share an object-keyed DAG vertex (ITL-1767)."""
    steps: dict[JobNode, JobNode] = {}
    for node in nodes:
        # Source slots can safely read the same source. Steps hold their own run
        # rows and each needs a vertex to receive them. Use the DAG's own Python
        # key semantics: equal content hashes alone do not imply equal keys.
        if isinstance(node, SourceJobNode):
            continue
        previous = steps.setdefault(node, node)
        if previous is not node:
            raise ValueError(
                f"Steps {previous.label!r} and {node.label!r} have the same "
                "identity in this job (ITL-1767). Put them in separate jobs or use "
                "only one of the two forms."
            )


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


def _is_saved_job_backed_source(config: Mapping[str, Any]) -> bool:
    """Recognize a derived source whose job node was omitted from its config."""
    return (
        config.get("source_type") == DerivedSource.SOURCE_KIND
        and config.get("origin") is None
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
        unbound_slots: Missing source bindings and their safe display labels.
        skipped_nodes: Labels of nodes excluded because they depend on those slots.
    """

    exec_dag: OrcaDAG[Any]
    run_id: str
    pipeline_uri: str
    pipeline_db: "ArrowDatabaseProtocol"
    result_db: "ArrowDatabaseProtocol"
    plan: "RunPlan"
    unchecked_sources: tuple[str, ...]
    unbound_slots: tuple[UnboundSlot, ...]
    skipped_nodes: tuple[str, ...]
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


def _stored_in(node: JobNode) -> "list[tuple[str, ArrowDatabaseProtocol]]":
    """Where a job node stores, by role: its pipeline and, for a function, results."""
    databases: list[tuple[str, Any]] = [
        ("pipeline", getattr(node, "_pipeline_database", None))
    ]
    if isinstance(node, FunctionJobNode):
        cached = node._cached_function_pod  # pyright: ignore[reportPrivateUsage]  # where the node's results are stored
        databases.append(("result", getattr(cached, "result_database", None)))
    return [(role, database) for role, database in databases if database is not None]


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

    A job is not thread-safe for concurrent mutation: two threads changing one
    job at once (binding, compiling, recording) is unsupported.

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
        # Every view the job has attached to a node: a node kept by a recompile
        # holds the views of the compile that built it (ITL-2122).
        # The views the job installed that a node still stores in, by role and id: a
        # database the job gave in one role is not the job's in another (ITL-2122).
        self._attached_views: "dict[tuple[str, int], ArrowDatabaseProtocol]" = {}
        # The mark: the operation that was changing the job when it was interrupted
        # ("compiling", "binding sources or databases", ...), or ``None``
        # (``_interrupted``). Set before an operation's first change and cleared
        # only when it completes: a marked job refuses every operation for good,
        # and is rebuilt (developer decision INTERRUPT-B, ITL-2210). A new mark
        # each time an operation marks the unmarked job: a slot a compile or a
        # template import replaced keeps the mark of the operation that replaced
        # it, and refuses while it stands, also once the job is gone.
        self._mark = JobMark(self.name)
        # The marked blocks entered and not completed. A block is counted on entry
        # and uncounted only after its body completed, so a block left any other
        # way (its handler skipped too) keeps the count above the blocks in
        # progress: the mark is then final, and no operation clears it, an outer
        # one included (ITL-2210).
        self._unfinished_blocks = 0
        # Whether the refusal names the first interrupted block's operation.
        self._interruption_named = False
        # The generators of the marked blocks entered, with the thread that entered
        # each: one suspended at its ``yield`` is an operation in progress, which
        # may use the nodes it changes on its own thread only
        # (``_refuse_use_if_interrupted``, ITL-2210).
        self._marked_blocks: weakref.WeakKeyDictionary[Generator[None], int] = (
            weakref.WeakKeyDictionary()
        )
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
        # The ephemeral result database: the one given to set_ephemeral_database, or
        # the job's own in-memory one, made when a node first needs it (ITL-2184).
        # Never saved: a loaded job starts a new session.
        self._ephemeral_database: "ArrowDatabaseProtocol | None" = None
        self._execution_context = execution_context
        self._auto_compile = auto_compile
        self._has_uncompiled_invocations = False
        # name → bound concrete source (user-facing API: job.sources).
        self._sources: dict[str, cp.StreamProtocol] = {}
        # Saved configs for untouched slots whose sources could not be rebuilt on load.
        self._unresolved_sources: dict[str, dict[str, Any]] = {}
        self._publication_source_configs: dict[str, dict[str, Any]] = {}
        # The record of the publication this job was loaded from or last
        # published as (``publication``; ITL-2260).
        self._publication: "PipelinePublication | None" = None
        self._rebound_source_keys: set[str] = set()
        self._sources_as_captured: dict[str, cp.StreamProtocol | None] = {}
        # A saved but unavailable source can establish its original binding once.
        self._unrestored_sources: dict[str, dict[str, Any]] = {}
        self._saved_direct_source_slots: set[str] = set()
        self._saved_operator_invocation_labels: dict[str, str | None] = {}
        # Record the capture keys of rebuilt operator nodes as they are recompiled.
        self._restored_step_keys: dict[int, str] = {}
        self._has_run: bool = False
        # True only while the last run started has finished and committed its writes:
        # what the database then holds for each node is what that run left (ITL-1043).
        self._last_run_finished: bool = False
        self._run_id: str | None = None
        # The summary of the last run this object completed (ITL-997).
        self._last_run: RunSummary | None = None
        # Keep the loaded job's run status until a whole-job run completes.
        self._saved_run: dict[str, Any] | None = None
        # True for ordinary saved-job loads that preserve metadata for stored-result views.
        self._loaded: bool = False

        # Lazy cache for the corresponding Pipeline blueprint.
        # Set to None after compile() to force recomputation on next access.
        # Pre-set by from_pipeline() via _set_compiled_pipeline().
        self._compiled_pipeline: Pipeline | None = None
        self._initial_nodes: dict[str, JobNode] = {}

    # ------------------------------------------------------------------
    # Context manager — respects auto_compile flag
    # ------------------------------------------------------------------

    def __enter__(self):
        """Enter the recording context; an interrupted job refuses (ITL-2210)."""
        self._refuse_if_interrupted("record steps into")
        return super().__enter__()

    def __exit__(self, exc_type=None, exc_value=None, traceback=None) -> None:
        """Exit the recording context, compiling if no exception occurred."""
        AutoRegisteringContextBasedTracker.__exit__(
            self, exc_type, exc_value, traceback
        )
        if exc_type is None and self._auto_compile:
            if not self._compiled or self._has_uncompiled_invocations:
                self.compile()
            else:
                # A block that accepted no invocations can leave bindings partway
                # through a restore. Keep the normal refresh, and check the
                # bindings on an explicit compile or before running.
                self._compile_job()

    def _record_invocation(self, invocation: PodInvocation) -> None:
        self._refuse_if_interrupted("record a step into")
        super()._record_invocation(invocation)

    def _invocation_recorded(self) -> None:
        self._has_uncompiled_invocations = True

    def _input_graph_key(self, upstream: cp.StreamProtocol) -> str:
        """Reuse the recorded key of an active slot, imported step or restored operator."""
        if (key := self._restored_step_keys.get(id(upstream))) is not None:
            return key
        for key, node in self._initial_nodes.items():
            if node is upstream:
                return key
        if isinstance(upstream, SourceJobNode):
            for key, slot in self._persistent_node_map.items():
                if slot is upstream:
                    return self._capture_key(key)
        return super()._input_graph_key(upstream)

    def _require_original_bindings(self) -> None:
        """Refuse additional recording after a change to the captured bindings."""
        # ITL-1559: refuse additive capture until the relationship between captured
        # objects and slots is defined. Check at recording so a bind inside an
        # open capture context cannot bypass the rule.
        changed = sorted(
            {
                node.name
                for key, node in self._persistent_node_map.items()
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

    def _validate_capture_sources(self, streams: Iterable[cp.StreamProtocol]) -> None:
        """Require original bindings and refuse captures that can detach a slot."""
        self._require_original_bindings()
        # ITL-1559 stopgap: SourceJobNode has a mutable bound_source even when
        # unbound. SourceNode only declares a name and schemas.
        # A prebuilt stream can retain an own slot after compile replaces it.
        # Only recorded steps are rewired to their job's current slots.
        own_nodes = {id(node) for node in self._persistent_node_map.values()}
        visited: set[tuple[int, bool]] = set()
        pending = [(stream, False) for stream in streams]
        while pending:
            stream, prebuilt = pending.pop()
            key = id(stream), prebuilt
            if key in visited:
                continue
            visited.add(key)
            if (
                isinstance(stream, DerivedSource)
                and stream.stored_result_origin is not None
                and (dependency := independent_source_dependency(stream, self))
                is not None
            ):
                # The stored origin ends the live capture walk. Its metadata
                # still follows bindings, which must be valid for the new slot.
                raise binding_dependency_error(
                    dependency, stream.default_slot_name or stream.source_name
                )
            if isinstance(stream, SourceJobNode):
                if id(stream) not in own_nodes:
                    raise InconsistentSourceError(
                        f"Capturing source slot {stream.name!r} from outside this job "
                        "is not supported yet (ITL-1559). Pass the source itself, or "
                        "use node.stored_source() to read another job's stored results."
                    )
                if prebuilt:
                    raise InconsistentSourceError(
                        f"Capturing a prebuilt stream over source slot {stream.name!r} "
                        "is not supported yet (ITL-1559). Build the step inside the "
                        "job from its slot, or pass the source itself."
                    )
            elif id(stream) not in own_nodes and not (
                isinstance(stream, StreamBase) and stream._was_recorded_by(self)
            ):
                prebuilt = True
            pending.extend((upstream, prebuilt) for upstream in streams_beneath(stream))

        if self._loaded and not self._invocation_lut:
            self._restore_operator_recording()

    def _restore_operator_recording(self) -> None:
        """Restore the saved graph's inputs so new steps can use its operators."""
        if self._unrestored_sources:
            names = ", ".join(repr(name) for name in sorted(self._unrestored_sources))
            raise InconsistentSourceError(
                f"Cannot extend the loaded job until its saved source bindings are "
                f"restored for {names}. Use job.bind(sources=...) with the saved sources."
            )

        saved_nodes = self._capture_keyed(self._persistent_node_map)
        keys = {id(node): key for key, node in saved_nodes.items()}
        invocations: dict[str, OperatorInvocation] = {}
        input_keys: dict[str, tuple[str, ...]] = {}
        slots: dict[str, SourceJobNode] = {}
        saved_inputs = self.compiled_pipeline._loaded_input_keys  # pyright: ignore[reportPrivateUsage]  # the loader retains saved argument order
        for key, node in saved_nodes.items():
            if isinstance(node, SourceJobNode):
                slots[key] = node
            elif (
                isinstance(node, OperatorJobNode)
                and node.producer is not None
                and node.upstreams
                and all(id(upstream) in keys for upstream in node.upstreams)
            ):
                upstream_keys = tuple(keys[id(upstream)] for upstream in node.upstreams)
                if upstream_keys != tuple(
                    saved_inputs.get(key) or self._hash_graph.predecessors(key)
                ):
                    continue
                invocations[key] = OperatorInvocation(
                    node.producer,
                    node.upstreams,
                    self._saved_operator_invocation_labels.get(node.label, node.label),
                )
                input_keys[key] = upstream_keys

        if slots.keys() | invocations.keys() != self._hash_graph.nodes.keys():
            raise InconsistentSourceError(
                "Only a loaded job with a fully restored operator graph can be "
                "extended. Use a function node's stored_source() to read its stored "
                "results in a new job."
            )

        capture_keys = {
            key: graph_hash(invocation).to_string()
            for key, invocation in invocations.items()
        }
        leaves = []
        for key, slot in slots.items():
            source = slot.bound_source
            # A matching name and schema can also come from a declared slot.
            if (
                isinstance(source, RootSource)
                and slot.name in self._saved_direct_source_slots
            ):
                capture_key = graph_hash(source).to_string()
                leaf_stream = source
            else:
                capture_key = key
                declaration = slot.as_node()
                if source is not None:
                    declaration._declared_from = self._origin_ref(source, capture_key)  # pyright: ignore[reportPrivateUsage]  # retain the saved declaration's origin
                leaf_stream = declaration
            capture_keys[key] = capture_key
            leaves.append(self._describe_capture_leaf(leaf_stream, capture_key))

        self._require_one_node_per_graph_key(saved_nodes, capture_keys)
        graph_keys = {
            capture_key: self._compiled_key(saved_key)
            for saved_key, capture_key in capture_keys.items()
        }
        # Every check above refuses with the job as it was, usable; the job is
        # marked from the first change until the restoration completes (ITL-2210).
        with self._mark_interrupted("restoring the saved steps for a new step"):
            self._apply_operator_recording(
                capture_keys, graph_keys, leaves, slots, invocations, input_keys, keys
            )

    def _apply_operator_recording(
        self,
        capture_keys: dict[str, str],
        graph_keys: dict[str, str],
        leaves: list[CaptureLeaf],
        slots: dict[str, SourceJobNode],
        invocations: dict[str, OperatorInvocation],
        input_keys: dict[str, tuple[str, ...]],
        keys: dict[int, str],
    ) -> None:
        """Install a checked restoration of the saved graph's recording state."""
        from networkx import relabel_nodes

        self._hash_graph = relabel_nodes(self._hash_graph, capture_keys)
        self._graph_key_of = graph_keys
        self._capture_key_of = {graph: capture for capture, graph in graph_keys.items()}
        self._commit_capture_leaves(leaves, ())
        self._source_streams.update(
            (capture_keys[key], slot) for key, slot in slots.items()
        )
        self._invocation_lut.update(
            (capture_keys[key], invocation) for key, invocation in invocations.items()
        )
        self._invocation_input_keys.update(
            (capture_keys[key], tuple(capture_keys[upstream] for upstream in upstreams))
            for key, upstreams in input_keys.items()
        )
        self._restored_step_keys = {
            identity: capture_keys[key]
            for identity, key in keys.items()
            if key in invocations
        }

    def _source_uses(self, extra: PodInvocation | None = None) -> Iterator[SourceUse]:
        """Validate actual graph leaves after a binding replaces a captured input."""
        for node in self._initial_nodes.values():
            if isinstance(node, SourceJobNode):
                yield f"node {node.label!r}", node
        if not self._rebound_source_keys:
            yield from super()._source_uses(extra)
            return
        # A recorded operator's Python stream still holds its old upstreams.
        # Compilation connects its recorded keys to the job's actual leaves.
        for key, stream in self._source_streams.items():
            if key in self._invocation_lut:
                continue
            compiled_key = self._compiled_key(key)
            slot = self._persistent_node_map.get(compiled_key)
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
        compiled_key = self._compiled_key(key)
        if compiled_key in self._rebound_source_keys:
            slot = self._persistent_node_map.get(compiled_key)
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
        return self.source_node_class.from_stream(stream)

    def _operator_node_from_recording(
        self, key: str, invocation: PodInvocation, inputs: tuple[cp.StreamProtocol, ...]
    ) -> OperatorJobNode:
        """Restore the table scope and cache mode of an existing operator."""
        previous = self._persistent_node_map.get(self._compiled_key(key))
        if (
            isinstance(previous, OperatorJobNode)
            and id(previous) in self._restored_step_keys
        ):
            node = self.operator_node_class(
                operator=invocation.pod,
                input_streams=inputs,
                label=invocation.label,
                table_scope=previous._table_scope,
            )
            node._cache_mode = previous.cache_mode  # pyright: ignore[reportPrivateUsage]  # database attachment follows compilation
            return node
        return super()._operator_node_from_recording(key, invocation, inputs)

    def _graph_keys_for(self, node_map: Mapping[str, Any]) -> dict[str, str]:
        """Enforce node-hash uniqueness alongside restored legacy graph keys."""
        keys = super()._graph_keys_for(node_map)
        if self._restored_step_keys:
            self._require_one_node_per_graph_key(
                node_map,
                {key: defined_node_hash(node) for key, node in node_map.items()},
            )
        return keys

    def compile(self) -> None:
        """Compile recorded invocations into a frozen DAG of job nodes.

        The base class uses ``source_node_class``, ``function_node_class``, and
        ``operator_node_class`` to create job node instances.

        Concrete source bindings already in ``_sources`` are preserved.
        Any ``SourceJobNode`` in ``_persistent_node_map`` that has a bound
        source also contributes to ``_sources`` (covers both the
        direct-recording path and the ``bind()``-before-compile path).

        The lazy ``compiled_pipeline`` cache is invalidated.

        A compile after the first keeps every node whose step is recorded as before
        (the same pod object over the same inputs; a slot with the same binding),
        with everything attached to it: a database given to
        ``node.attach_databases``, an operator's cache mode, a node config and an
        ephemeral database (ITL-2122). If ``_database`` is set, the job's views go
        to the new nodes only. A kept node holds no run until the job runs again.
        Every check comes before the compile's first change, so a refused compile
        leaves the job as it was. A compile interrupted after its first change
        leaves the job refusing every operation: rebuild it with
        ``PipelineJob.load`` or by running its script again (ITL-2210). Stored
        results are unaffected.

        A node is rebuilt when a loaded job is first extended, and when its step is
        recorded again with another pod object of the same identity. A rebuilt node
        would lose a database of its own, so the compile is refused instead. The
        recording stays pending, and compiling again is refused until the node
        stores only in the job's databases: give an ephemeral node the job's
        ephemeral database (``node.set_ephemeral_database(job.ephemeral_database)``)
        and remove one from any other node (``node.set_ephemeral_database(None)``),
        and give the job's views back with
        ``job.bind(database=...)`` and a database other than the current one, which
        applies to every node of the job. Then compile, and attach the database
        again.

        Raises:
            ValueError: If distinct steps would share a vertex in the job graph
                and one would lose its current-run rows (ITL-1767), or if a rebuilt
                node would lose a database of its own (ITL-2122).
            RuntimeError: If an operation that changes the job was interrupted
                (ITL-2210): the job must be rebuilt.
        """
        self._refuse_use_if_interrupted("compile")
        self._compile_job(_refuse_shadowed_steps)

    def _compile_job(
        self, validate_nodes: Callable[[Iterable[JobNode]], None] | None = None
    ) -> None:
        """Rebuild the graph and wire the compiled job's bindings and databases."""
        self._refuse_if_interrupted("compile")
        if self._loaded and not self._has_uncompiled_invocations:
            return
        if self._loaded:
            self._require_original_bindings()
        restored_keys = set(self._restored_step_keys.values())
        previous_slots = [
            node
            for node in self._persistent_node_map.values()
            if isinstance(node, SourceJobNode)
        ]
        database_views = None
        if self._database is not None:
            database_views = self._database_views(self._database, self._result_database)

        def validate(nodes: Iterable[JobNode]) -> None:
            # The database checks run on the new nodes before anything is published,
            # so a refused database leaves the job as it was, a loaded job's view
            # included (ITL-2095).
            nodes = tuple(nodes)
            if validate_nodes is not None:
                validate_nodes(nodes)
            self._refuse_dropped_attachments(nodes)
            require_ephemeral_steps_store_nothing(nodes)
            # The ephemeral database is checked here too, on every new node before
            # any is published or attached, so a refusal leaves the job as it was
            # (ITL-2184).
            self._require_storable_ephemeral_results(nodes)
            if database_views is not None:
                # A node kept from the last compile keeps what is attached to it
                # (ITL-2122): the job's databases go to new nodes only.
                self._require_attachable_databases(
                    (node for node in nodes if id(node) not in self._kept_node_ids),
                    *database_views,
                )
                # Check stored feedback with the views the compiled nodes will have: a
                # kept node its own, a new one the job's pipeline view.
                pipeline_db, _ = database_views
                with prospective_stored_source_database_views(
                    self,
                    pipeline_db,
                    attach_functions=self._unresolved_result_database is None,
                    new_nodes=nodes,
                    kept=frozenset(
                        id(node) for node in nodes if id(node) in self._kept_node_ids
                    ),
                ):
                    for node in nodes:
                        if isinstance(node, SourceJobNode):
                            dependency = independent_source_dependency(
                                node.bound_source, self
                            )
                            if dependency is not None:
                                raise binding_dependency_error(dependency, node.name)
            # Each node knows its job before it is published, so its own run() sees
            # the mark, with or without a database (ITL-2202, ITL-2210). The nodes
            # are new: nothing the job shows changes here.
            for node in nodes:
                if isinstance(node, RunHoldingNode):
                    node._set_pipeline_job(self)  # pyright: ignore[reportPrivateUsage]  # owner before publication (ITL-2122)
                elif (
                    isinstance(node, SourceJobNode)
                    and id(node) not in self._kept_node_ids
                ):
                    node._set_binding_owner(self)  # pyright: ignore[reportPrivateUsage]  # owner before publication (ITL-2122)

        # Every check is done when the plan is ready; the mark is set before the
        # first change, a kept node's label, and cleared when the compile completes
        # (ITL-2210).
        plan = self._prepare_compile(validate, initial_nodes=self._initial_nodes)
        with self._mark_interrupted("compiling"):
            self._publish_compile(plan)
            self._finish_compile(restored_keys, database_views)
            # The compile's last change releases the slots the new graph replaced;
            # each keeps the job's refusals while this compile's mark stands, so an
            # interruption leaves no slot of the job outside them (ITL-2210).
            published = {id(node) for node in self._persistent_node_map.values()}
            self._release_slots(
                slot for slot in previous_slots if id(slot) not in published
            )

    def _release_slots(self, slots: Iterable[SourceJobNode]) -> None:
        """Release the slots an operation replaced from the job (ITL-2210).

        A released slot belongs to no job, but keeps the job's refusals while the
        mark of the operation releasing it stands: an operation interrupted after
        releasing a slot leaves that slot refusing with the job, and one that
        completes leaves it free.

        Args:
            slots: The slots the operation replaced.
        """
        for slot in slots:
            slot._retire_from(self, self._mark)  # pyright: ignore[reportPrivateUsage]  # the replaced slot no longer belongs to this job

    def _finish_compile(
        self,
        restored_keys: set[str],
        database_views: tuple[ArrowDatabaseProtocol, ArrowDatabaseProtocol] | None,
    ) -> None:
        """Wire a published compile's bindings, owners and databases."""
        self._has_uncompiled_invocations = False
        self._restored_step_keys = {
            id(self._persistent_node_map[self._compiled_key(key)]): key
            for key in restored_keys
        }
        if self._loaded:
            self._loaded = False
            self._saved_run = None
            self._has_run = False
            self._run_id = None

        slot_positions = _source_slot_positions(
            node.name
            for node in self._persistent_node_map.values()
            if isinstance(node, SourceJobNode)
        )
        self._sources = {}
        for key, node in self._persistent_node_map.items():
            if isinstance(node, RunHoldingNode):
                node.job_name = self.name
                node._set_pipeline_job(self)  # pyright: ignore[reportPrivateUsage]  # compiled node provenance
            if isinstance(node, SourceJobNode):
                self._sources_as_captured.setdefault(key, node.bound_source)
                node._slot_display_position = slot_positions[node.name]  # pyright: ignore[reportPrivateUsage]  # the job numbers its slots
                node._set_binding_owner(self)  # pyright: ignore[reportPrivateUsage]  # setters participate in this job's binding transaction
                if node.bound_source is not None:
                    self._sources[node.name] = node.bound_source
        # Invalidate the lazy compiled_pipeline cache.
        self._compiled_pipeline = None

        # Wire databases if a database is already set (checked above), to the new
        # nodes only: a kept node keeps its own (ITL-2122).
        if database_views is not None:
            self._attach_database_views(
                *database_views,
                nodes=[
                    node
                    for node in self._persistent_node_map.values()
                    if id(node) not in self._kept_node_ids
                ],
            )
        # The new nodes take the job's ephemeral database under the compile mark,
        # so an interruption here leaves the job marked (ITL-2184, ITL-2210).
        self._attach_ephemeral_database(kept=self._kept_node_ids)

    def _mark_interrupted(self, operation: str) -> AbstractContextManager[None]:
        """Mark the job while ``operation`` changes it (ITL-2210).

        Enter the block right before the operation's first change, after every
        check: the mark is cleared only when the block completes, so an operation
        interrupted inside it (by ``KeyboardInterrupt`` or any other exception)
        leaves the job refusing every operation for good. A block inside another
        keeps the outer operation's mark, and a block inside another that is left
        by an exception makes the mark final: the outer operation, even if it
        catches that exception and completes, does not clear it, and from then on
        it no longer uses the job's nodes either. A block is counted when entered
        and uncounted only after its body completed, so the finality depends on no
        handler a second exception could skip. There is no recovery: the job is
        rebuilt (developer decision INTERRUPT-B).

        While the block's body runs, its generator is suspended at its ``yield``:
        ``_refuse_use_if_interrupted`` reads that state, which the interpreter
        keeps, and the thread that entered the block, so no cleanup a stop could
        skip decides it and no other thread is exempt.

        Args:
            operation: What the block does, as the refusal names it
                ("compiling", "binding sources or databases").

        Returns:
            The block.
        """
        block = self._marked_block(operation)
        self._marked_blocks[block.gen] = threading.get_ident()
        return block

    @contextlib.contextmanager
    def _marked_block(self, operation: str) -> Iterator[None]:
        """The block ``_mark_interrupted`` returns."""
        # Marked, then counted, and uncounted only after the body completed: a
        # block left by an exception stays counted whatever its handler ran, so the
        # mark is final; a stop between the two leaves the mark with no block in
        # progress, final too.
        if self._interrupted is None:
            # A new episode, then the mark: a stop between the two marks nothing.
            self._mark.episode += 1
            self._mark.operation = operation
        self._unfinished_blocks += 1
        try:
            yield
        except BaseException:
            if not self._interruption_named:
                self._interruption_named = True
                self._mark.operation = operation
            raise
        # The body completed. The block is uncounted, and the mark cleared when no
        # other block remains, by the block's last statement: a stop at any line
        # before it leaves the block counted, so the mark is final, and nothing
        # after it can drop the count of an inner block.
        remaining = self._unfinished_blocks - 1
        if remaining:
            self._unfinished_blocks = remaining
        else:
            # One statement, the count stored first: a stop between the two stores
            # leaves the job marked.
            self._unfinished_blocks, self._mark.operation = 0, None

    @property
    def _interrupted(self) -> str | None:
        """The operation an interruption marked the job in, or ``None`` (ITL-2210)."""
        return self._mark.operation

    def _in_progress_on_this_thread(self) -> bool:
        """Whether an uninterrupted operation of the job runs on the calling thread."""
        suspended = [
            thread
            for block, thread in list(self._marked_blocks.items())
            if inspect.getgeneratorstate(block) == inspect.GEN_SUSPENDED
        ]
        # A block that was entered and is neither in progress nor completed was
        # interrupted: the mark is final, and no operation in progress uses nodes.
        return (
            len(suspended) == self._unfinished_blocks
            and threading.get_ident() in suspended
        )

    def _refuse_if_interrupted(self, action: str) -> None:
        """Refuse ``action`` when an operation that changes the job was interrupted.

        The one check of the mark ``_mark_interrupted`` sets (ITL-2210): every
        operation calls it before anything else.

        Args:
            action: What is refused, as the message says it ("compile", "run").

        Raises:
            RuntimeError: If the job is marked, naming the interrupted operation.
        """
        self._mark._refuse_if_interrupted(action)  # pyright: ignore[reportPrivateUsage]  # the job's one mark

    def _refuse_use_if_interrupted(self, action: str) -> None:
        """Refuse a use of the job or its nodes once an interruption marked it (ITL-2210).

        The check every public member of the job and of its nodes asks first
        (``utils.marked_job_guard``), and every read through the live binding walk
        (``source_consistency``). An operation of the job in progress uses the nodes
        it changes, so on the thread running it, while no block of it was
        interrupted, this refuses nothing; the operation's own refusal came first.
        Any other thread is refused while the job is marked.

        Args:
            action: What is refused, as the message says it ("read a node of").

        Raises:
            RuntimeError: If the job is marked, naming the interrupted operation,
                unless the calling thread runs an uninterrupted operation of it.
        """
        if self._interrupted is None or self._in_progress_on_this_thread():
            return
        self._refuse_if_interrupted(action)

    def _keeps_compiled_nodes(self) -> bool:
        """A loaded job's first extension rebuilds its restored nodes as live ones."""
        return not self._loaded

    def _refuse_dropped_attachments(self, nodes: tuple[JobNode, ...]) -> None:
        """Refuse a compile that would replace a node carrying its own settings.

        A recompile keeps every unchanged node. The first extension of a loaded job
        rebuilds its restored nodes, and a step recorded again with another pod object
        under the same identity is rebuilt too. A database attached to such a node
        (``node.attach_databases``) that is not the job's, or an ephemeral database,
        would be dropped silently, so the compile is refused instead (ITL-2122).

        Args:
            nodes: The nodes the compile would publish.

        Raises:
            ValueError: Naming the node whose attachment would be dropped; nothing
                changes.
        """
        new = {id(node) for node in nodes}
        job_views = self._attached_views
        for prev in self._persistent_node_map.values():
            if id(prev) in new:
                continue
            # The job's own ephemeral database is given to the rebuilt node again
            # (ITL-2184); any other is the node's own, even when it is the job's
            # separately given result database.
            ephemeral = (
                prev.ephemeral_result_database
                if isinstance(prev, FunctionJobNode)
                else None
            )
            if (
                ephemeral is not None and ephemeral is not self._ephemeral_database
            ) or any(
                (role, id(database)) not in job_views
                for role, database in _stored_in(prev)
            ):
                raise ValueError(
                    f"Cannot compile the job: node {prev.label!r} has a database "
                    "attached with attach_databases or set_ephemeral_database, and "
                    "compiling would rebuild the node without it (ITL-2122). A node "
                    "is rebuilt when a loaded job is first extended, or when its step "
                    "is recorded again with another pod object. The recording stays "
                    "pending: give an ephemeral node the job's ephemeral database "
                    "(node.set_ephemeral_database(job.ephemeral_database)) and remove "
                    "one from any other node (node.set_ephemeral_database(None)), "
                    "and give the job's databases "
                    "back with job.bind(database=...) and a database other than the "
                    "current one, which applies to every node of the job. Then "
                    "compile, and attach the database again."
                )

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
        new summary is already available here. A loaded job starts without a summary.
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
        """The database the job writes its nodes' records to, read-only.

        It holds each function node's pipeline records, the operator caches and
        the side-effect logs, under the job's name, and the function results too
        unless ``result_database`` is set. Change it with ``bind(database=...)``.

        Returns:
            The database as given, or ``None`` for a job created without one and
            for a loaded job whose saved database binding could not be opened.
        """
        return self._database

    @property
    def result_database(self) -> "ArrowDatabaseProtocol | None":
        """The separate database for function results, read-only.

        Change it with ``bind(result_database=...)``.

        Returns:
            The database as given, or ``None`` when the results are stored in the
            job's own ``database``, under ``<name>/_result`` (ITL-1408), and for a
            loaded job whose saved separate result database could not be opened:
            its function results are then not read from ``<name>/_result`` either
            (bind one with ``bind(result_database=...)``).
        """
        return self._result_database

    @property
    def publication(self) -> "PipelinePublication | None":
        """The record of the publication this job came from, read-only.

        Set when the job is loaded from a pipeline repository
        (``PipelineRepository.load``) and when it is published to one: the record
        ``PipelineRepository.publish`` returned. Publishing again replaces it. It
        records that event and is not tracked against later edits: a job changed
        after it was loaded or published keeps the record until it is published
        again.

        Use `job.nodes["publication"]` for a node with that label.

        Returns:
            The publication record, or ``None`` for a job never loaded from or
            published to a repository: a new job, a job saved to or loaded from
            a file, and a job a template was added to. Also ``None`` for a job
            loaded from a publication whose record cannot be read.
        """
        return self._publication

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
        job = cast(
            "PipelineJob",
            cls.from_invocations(pipeline.to_invocations(), name=pipeline._name),
        )
        job._database = database
        job._execution_context = execution_context
        job._result_database = result_database

        # Bind concrete sources and distribute databases.
        if bound_sources:
            prospective_views: contextlib.AbstractContextManager[None] = (
                contextlib.nullcontext()
            )
            if database is not None:
                pipeline_db, _ = job._database_views(database, result_database)
                prospective_views = prospective_stored_source_database_views(
                    job, pipeline_db, attach_functions=True
                )
            with prospective_views:
                job.bind(sources=bound_sources)
            _refuse_shadowed_steps(job._persistent_node_map.values())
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

        A bind interrupted after its first change leaves the job refusing every
        operation: rebuild it with ``PipelineJob.load`` or by running its script
        again (ITL-2210). Stored results are unaffected.

        When *database* or *result_database* is provided and differs from the
        current one, storage paths and schemas are checked with the proposed source
        bindings. Once the checks pass, all job nodes receive live database references
        immediately.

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
            RuntimeError: If an operation that changes the job was interrupted
                (ITL-2210): the job must be rebuilt.
        """
        self._refuse_if_interrupted("bind")
        from orcapod.core.nodes.source_node import SourceNodeBase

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

        if sources is not None:
            source_names = {
                node.name
                for node in (self._persistent_node_map or {}).values()
                if isinstance(node, SourceNodeBase)
            }
            unknown = set(sources.keys()) - source_names
            if unknown:
                raise ValueError(
                    f"bind() received source keys with no matching source slot "
                    f"(SourceJobNode): {sorted(unknown)}. "
                    f"Known slot names: {sorted(source_names)}"
                )

        # The slots this bind changes are the job's own, matched by object: a source
        # being bound may itself be a slot of another job with the same name.
        to_bind = sources or {}
        rebinding = [
            (node, to_bind[node.name])
            for node in (self._persistent_node_map or {}).values()
            if isinstance(node, SourceJobNode) and node.name in to_bind
        ]
        new_database = database if database is not None else self._database
        new_result_database = (
            self._result_database
            if isinstance(result_database, _Unchanged)
            else result_database
        )
        database_views = None
        if database_changed and new_database is not None:
            database_views = self._database_views(new_database, new_result_database)
            prospective_views = prospective_stored_source_database_views(
                self,
                database_views[0],
                attach_functions=(
                    result_database_given or self._unresolved_result_database is None
                ),
            )
        else:
            prospective_views = contextlib.nullcontext()
        with prospective_views:
            prepared = self._prepare_source_bindings(rebinding)
            # A replacement can change content-scoped paths and reveal Arrow types.
            # Check the candidate graph before committing any bindings.
            if database_views is not None:
                with prospective_source_bindings(prepared):
                    self._require_storable_tables(*database_views)

        # Every source is validated before anything changes: a refused source leaves
        # the job as it was, its database included (ITL-1112). The mark is set
        # before the first change and cleared when the bind completes (ITL-2210).
        with self._mark_interrupted("binding sources or databases"):
            self._database = new_database
            self._result_database = new_result_database
            if database is not None:
                self._unresolved_database = None
            if result_database_given:
                self._unresolved_result_database = None

            self._apply_source_bindings(prepared)

            if execution_context is not None:
                self._execution_context = execution_context

            if database_views is not None:
                self._attach_database_views(*database_views)

    def _replace_source_binding(
        self, slot: SourceJobNode, source: cp.StreamProtocol | None
    ) -> None:
        """Apply a setter change through the same transaction as bind().

        Raises:
            RuntimeError: If an operation that changes the job was interrupted
                (ITL-2210), a compile interrupted before releasing ``slot`` among
                them (ITL-2206); nothing is changed.
        """
        self._refuse_if_interrupted("change a slot binding of")
        if all(node is not slot for node in self._persistent_node_map.values()):
            # Only an interrupted compile leaves a slot it replaced owned by the
            # job, and that marks the job: never reached while unmarked.
            raise RuntimeError(
                f"Slot {slot.name!r} is not a slot of job {self.name!r}."
            )
        prepared = self._prepare_source_bindings([(slot, source)])
        # Marked before the first change, as a bind is (ITL-2210).
        with self._mark_interrupted(f"setting the bound source of slot {slot.name!r}"):
            self._apply_source_bindings(prepared)

    def _prepare_source_bindings(
        self, rebinding: Rebinding
    ) -> list[tuple[SourceJobNode, cp.StreamProtocol | None, _DeclaredForm | None]]:
        """Validate the prospective job and prepare each changed slot's row form."""
        nodes = self._persistent_node_map.values()
        # Walk the proposed bindings in input order so a refused batch names the
        # same receiving slot as a single bind, then check the rest of the graph.
        binding_roots = tuple(chain((slot for slot, _ in rebinding), nodes))
        require_live_source_bindings(binding_roots, rebinding=rebinding)
        require_consistent_sources(
            ((f"node {node.label!r}", node) for node in nodes), rebinding
        )
        prepared = [
            (
                slot,
                source,
                slot._declared_form_for(source) if source is not None else None,  # pyright: ignore[reportPrivateUsage]  # validate the exact binding before committing it
            )
            for slot, source in rebinding
        ]
        if prepared:
            # The first walk protects existing outputs and checks graph ancestry.
            # Recheck ownership with the content identities this bind will install.
            with prospective_source_bindings(prepared):
                require_live_source_bindings(binding_roots, rebinding=rebinding)
        refuse_restriction_conflicts(nodes, rebinding=rebinding)
        return prepared

    def _apply_source_bindings(
        self,
        prepared: Sequence[
            tuple[SourceJobNode, cp.StreamProtocol | None, _DeclaredForm | None]
        ],
    ) -> None:
        """Commit validated slot replacements and invalidate dependent predictions."""
        if not prepared:
            return
        from orcapod.pipeline.serialization import matches_saved_source_binding

        keys = {id(node): key for key, node in self._persistent_node_map.items()}
        restored = [
            (slot, source)
            for slot, source, _ in prepared
            if isinstance(source, RootSource)
            and (saved := self._unrestored_sources.get(slot.name)) is not None
            and matches_saved_source_binding(source, saved)
        ]
        for slot, source in restored:
            self._sources_as_captured[keys[id(slot)]] = source
            del self._unrestored_sources[slot.name]
        for slot, source, form in prepared:
            slot._apply_binding(source, form)  # pyright: ignore[reportPrivateUsage]  # install the validated row form
            slot._update_modified_time()  # pyright: ignore[reportPrivateUsage]  # the job owns the slot's binding
            key = keys[id(slot)]
            self._rebound_source_keys.add(key)
            if source is not None and self._capture_key(key) in self._initial_nodes:
                self._sources_as_captured.setdefault(key, source)
            self._unresolved_sources.pop(slot.name, None)
            self._publication_source_configs.pop(slot.name, None)
            if source is None:
                self._sources.pop(slot.name, None)
            else:
                self._sources[slot.name] = source

        # A binding preserves the declared schema. Clear predictions anyway so
        # that each node reads the schema from its current inputs (ITL-1111).
        for node in self._persistent_node_map.values():
            if isinstance(node, StreamBase):
                node._forget_output_schema()  # pyright: ignore[reportPrivateUsage]  # the job owns its nodes' bindings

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

    def _require_storable_tables(
        self,
        pipeline_db: "ArrowDatabaseProtocol",
        result_db: "ArrowDatabaseProtocol",
        nodes: Iterable[JobNode] | None = None,
    ) -> None:
        """Refuse databases that cannot store a table of one of the job's nodes.

        The same views as ``_distribute_databases`` gives the nodes. Nothing
        changes (ITL-1162).

        Args:
            pipeline_db: The scoped database for pipeline records.
            result_db: The scoped database for function results.
            nodes: The nodes to check; the job's compiled nodes when ``None``.

        Raises:
            UnstorableColumnError: For the first node whose table a database
                cannot store, naming the node.
        """
        if nodes is None:
            nodes = (self._persistent_node_map or {}).values()
        for node in nodes:
            if isinstance(node, FunctionJobNode):
                # Checked against the candidate databases only, never the job's
                # current binding state: a loaded job (the only one whose result
                # database can be unavailable) has function nodes without a function,
                # which this check skips by itself.
                node.require_storable_tables(pipeline_db, result_db)
            elif isinstance(node, OperatorJobNode):
                node.require_storable_tables(pipeline_db, node.cache_mode)
            elif isinstance(node, SideEffectJobNode):
                node.require_storable_tables(pipeline_db)

    def _distribute_databases(self) -> None:
        """Wire live DB references to all FunctionJobNode and OperatorJobNode objects.

        Called when compiling or restoring a job with a database already set.

        Raises:
            RuntimeError: If ``_database`` is not set.
        """
        if self._database is None:
            raise RuntimeError(
                "Cannot distribute databases: no database is set. "
                "Call bind(database=...) or from_pipeline(..., database=...) first."
            )

        pipeline_db, result_db = self._database_views(
            self._database, self._result_database
        )
        self._require_attachable_databases(
            (self._persistent_node_map or {}).values(), pipeline_db, result_db
        )
        self._attach_database_views(pipeline_db, result_db)

    def _require_attachable_databases(
        self,
        nodes: Iterable[JobNode],
        pipeline_db: "ArrowDatabaseProtocol",
        result_db: "ArrowDatabaseProtocol",
    ) -> None:
        """Refuse databases that cannot be attached to ``nodes``; change nothing.

        Every node is checked before any is attached, so a refused database leaves
        every node as it was (ITL-1162), and so is a caching operator over a
        restricted source (ITL-1218).

        Args:
            nodes: The job nodes the databases would be attached to.
            pipeline_db: The scoped database for pipeline records.
            result_db: The scoped database for function results.
        """
        nodes = tuple(nodes)
        refuse_restricted_operator_caches(nodes)
        self._require_storable_tables(pipeline_db, result_db, nodes)

    def _attach_database_views(
        self,
        pipeline_db: "ArrowDatabaseProtocol",
        result_db: "ArrowDatabaseProtocol",
        *,
        nodes: Iterable[JobNode] | None = None,
    ) -> None:
        """Install the validated views on ``nodes``, by default every job node."""
        nodes = tuple(
            (self._persistent_node_map or {}).values() if nodes is None else nodes
        )
        # The views are the job's as soon as a node may hold one (ITL-2122).
        self._attached_views.update(
            {
                ("pipeline", id(pipeline_db)): pipeline_db,
                ("result", id(result_db)): result_db,
            }
        )
        for node in nodes:
            self._install_job_views(node, pipeline_db, result_db)
        self._node_database_views = (pipeline_db, result_db)
        # Keep only the views a node of the job still stores in: a compile makes new
        # views, and the earlier ones are the job's only while a kept node holds one.
        held = {
            (role, id(database))
            for node in (self._persistent_node_map or {}).values()
            for role, database in _stored_in(node)
        }
        self._attached_views = {
            key: view for key, view in self._attached_views.items() if key in held
        }

    def _install_job_views(
        self,
        node: JobNode,
        pipeline_db: "ArrowDatabaseProtocol",
        result_db: "ArrowDatabaseProtocol",
    ) -> None:
        """Give one node the job's views."""
        if isinstance(node, FunctionJobNode):
            if self._unresolved_result_database is not None:
                # Left without a database (see ``load``), never given ``_result``.
                return
            node._attach_databases(  # pyright: ignore[reportPrivateUsage]  # checked for all nodes before attaching any
                pipeline_database=pipeline_db,
                result_database=result_db,
            )
        elif isinstance(node, OperatorJobNode):
            node._attach_databases(  # pyright: ignore[reportPrivateUsage]  # checked for all nodes before attaching any
                pipeline_database=pipeline_db,
                cache_mode=node.cache_mode,
            )
        elif isinstance(node, SideEffectJobNode):
            node._attach_database(pipeline_db)  # pyright: ignore[reportPrivateUsage]  # checked for all nodes before attaching any

    # ------------------------------------------------------------------
    # Ephemeral results (ITL-2184)
    # ------------------------------------------------------------------

    @property
    def ephemeral_database(self) -> "ArrowDatabaseProtocol | None":
        """The database that holds ephemeral function results for this session.

        The one given to ``set_ephemeral_database``, or, once a function node of
        the job is ephemeral, the job's own ``InMemoryArrowDatabase``. ``None``
        while neither exists. It is never saved: a loaded job starts with a new one.
        """
        return self._ephemeral_database

    def set_ephemeral_database(self, database: "ArrowDatabaseProtocol | None") -> None:
        """Replace the database that holds ephemeral function results.

        A job holds the results of its ephemeral steps (``pod(stream,
        ephemeral=True)``) in its own ``InMemoryArrowDatabase`` unless another is
        given here. Every function node is given the database, so a node that is
        not ephemeral can still read the results the session holds.

        The job is marked before any node changes. If the setter is interrupted,
        the job refuses every operation (ITL-2184, ITL-2210); build the job again.

        Args:
            database: The database to hold ephemeral results, or ``None`` to detach
                it from a job that has no ephemeral step.

        Raises:
            ValueError: If *database* is ``None`` and a function node of the job is
                ephemeral; no node is changed.
            UnstorableColumnError: If *database* cannot store a function node's
                result table (ITL-1162); no node is changed.
            RuntimeError: If an operation that changes the job was interrupted
                (ITL-2210): the job must be rebuilt.
        """
        self._refuse_if_interrupted("change the ephemeral database of")
        if database is None:
            ephemeral = sorted(
                node.label for node in self._iter_function_job_nodes() if node.ephemeral
            )
            if ephemeral:
                raise ValueError(
                    "set_ephemeral_database(None) is refused: the job's function "
                    f"nodes {ephemeral} are ephemeral and need an ephemeral database. "
                    "Give another database to replace the current one."
                )
        else:
            # Every function node is checked before anything changes, so a refused
            # database leaves the job as it was, unmarked (ITL-1162).
            self._require_storable_ephemeral_results(
                self._iter_function_job_nodes(), database
            )
        # The job is marked first: an interruption before every node has the
        # database leaves the job refusing every operation (ITL-2184; the decision
        # INTERRUPT-B, ITL-2210).
        with self._mark_interrupted("changing the ephemeral database"):
            self._ephemeral_database = database
            for node in self._iter_function_job_nodes():
                node.set_ephemeral_database(database)

    def _require_storable_ephemeral_results(
        self, nodes: Iterable[JobNode], database: "ArrowDatabaseProtocol | None" = None
    ) -> None:
        """Refuse an ephemeral database that cannot store a node's result table.

        Checks every function node of *nodes* before anything changes; the job's
        own default (an ``InMemoryArrowDatabase``) stores every result table.

        Args:
            nodes: The nodes to check.
            database: The ephemeral database the nodes would take, the job's own
                when ``None``.

        Raises:
            UnstorableColumnError: If the database cannot store a node's result
                table (ITL-1162).
        """
        if database is None:
            database = self._ephemeral_database
        if database is None:
            return
        for node in nodes:
            if isinstance(node, FunctionJobNode):
                node.require_storable_results(database)

    def _ephemeral_database_for(
        self, nodes: Iterable[JobNode]
    ) -> "ArrowDatabaseProtocol | None":
        """The ephemeral database *nodes* would take, without changing the job.

        The job's own, or a new ``InMemoryArrowDatabase`` when none exists and a
        function node of *nodes* is ephemeral; ``None`` when neither.
        """
        if self._ephemeral_database is not None:
            return self._ephemeral_database
        if any(isinstance(node, FunctionJobNode) and node.ephemeral for node in nodes):
            from orcapod.databases import InMemoryArrowDatabase

            return InMemoryArrowDatabase()
        return None

    def _attach_ephemeral_database(self, *, kept: Container[int] = ()) -> None:
        """Give the function nodes the job's ephemeral database (ITL-2184).

        When a node is ephemeral and no database was given, the job makes its own
        ``InMemoryArrowDatabase`` first. A job with neither leaves its nodes as
        they are.

        Args:
            kept: Ids of the nodes a compile kept. A kept node with an ephemeral
                database attached to it directly keeps it (ITL-2122), so the
                results it holds stay readable; one with none takes the job's.
        """
        nodes = tuple(self._iter_function_job_nodes())
        if self._ephemeral_database is None:
            if not any(node.ephemeral for node in nodes):
                return
            from orcapod.databases import InMemoryArrowDatabase

            self._ephemeral_database = InMemoryArrowDatabase()
        for node in nodes:
            current = node.ephemeral_result_database
            if id(node) in kept and current is not None:
                continue
            if current is not self._ephemeral_database:
                node.set_ephemeral_database(self._ephemeral_database)

    # ------------------------------------------------------------------
    # _iter_function_job_nodes()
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

    # ------------------------------------------------------------------
    # as_pipeline()
    # ------------------------------------------------------------------

    def as_pipeline(self) -> "Pipeline":
        """Return the lightweight ``Pipeline`` blueprint for this job.

        Walks ``_persistent_node_map`` topologically and rewires each job
        node to a fresh blueprint node whose upstreams point at the
        already-built blueprint nodes in ``node_map`` (not at job nodes).
        This ensures that the content_hash of every node in the returned
        ``Pipeline`` is consistent with the hash keys in
        ``_persistent_node_map``.

        Returns:
            A compiled ``Pipeline`` whose ``_persistent_node_map`` contains
            only lightweight ``SourceNode`` / ``FunctionNode`` / ``OperatorNode``
            objects with blueprint (non-job) upstream references.  Keys in
            ``_persistent_node_map`` match those in ``self._persistent_node_map``.

        Raises:
            RuntimeError: If this job has not been compiled.
        """
        self._refuse_use_if_interrupted("export")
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

        # Reverse lookup: job node Python id → its key in _persistent_node_map.
        # Required to wire blueprint upstreams to the correct hash key even when
        # job node identity (content_hash) differs from the map key.
        job_id_to_bp_hash: dict[int, str] = {
            id(job_node): bp_hash for bp_hash, job_node in persistent.items()
        }

        node_map: dict[str, IdentityChainProtocol] = {}

        for node_hash, job_node in persistent.items():
            if isinstance(job_node, SourceJobNode):
                node_map[node_hash] = job_node.as_node()

            elif isinstance(job_node, FunctionJobNode):
                upstream_bp_hash = job_id_to_bp_hash[id(job_node._input_stream)]
                upstream = cast("cp.StreamProtocol", node_map[upstream_bp_hash])
                if self._initial_nodes and job_node._descriptor:
                    node_map[node_hash] = FunctionNode.from_descriptor(
                        {
                            **job_node._descriptor,
                            "label": job_node.label,
                            "ephemeral": job_node.ephemeral,
                        },
                        function_pod=job_node.producer,
                        input_stream=upstream,
                        databases={},
                        function_unavailable=job_node.producer is None,
                    )
                else:
                    node_map[node_hash] = FunctionNode(
                        function_pod=job_node._function_pod,
                        input_stream=upstream,
                        label=job_node._label,
                        table_scope=cast(
                            "Literal['pipeline_hash', 'content_hash']",
                            job_node._table_scope,
                        ),
                        tracker_manager=job_node.tracker_manager,
                        ephemeral=job_node.ephemeral,
                    )

            elif isinstance(job_node, OperatorJobNode):
                blueprint_upstreams = tuple(
                    cast("cp.StreamProtocol", node_map[job_id_to_bp_hash[id(stream)]])
                    for stream in job_node.upstreams
                )
                if self._initial_nodes and job_node._descriptor:
                    node_map[node_hash] = OperatorNode.from_descriptor(
                        {**job_node._descriptor, "label": job_node.label},
                        operator=job_node.producer,
                        input_streams=blueprint_upstreams,
                        databases={},
                    )
                else:
                    node_map[node_hash] = OperatorNode(
                        operator=job_node._operator,
                        input_streams=blueprint_upstreams,
                        label=job_node._label,
                        table_scope=cast(
                            "Literal['pipeline_hash', 'content_hash']",
                            job_node._table_scope,
                        ),
                        tracker_manager=job_node.tracker_manager,
                    )

            elif isinstance(job_node, LoadedSideEffectJobNode):
                # No pod to wrap: the blueprint node is restored from the saved
                # entry, with the saved blueprint identity (ITL-1094).
                upstream_bp_hash = job_id_to_bp_hash[id(job_node._input_stream)]
                node_map[node_hash] = LoadedSideEffectNode(
                    {**job_node._descriptor, "label": job_node.label},
                    cast("cp.StreamProtocol", node_map[upstream_bp_hash]),
                )

            elif isinstance(job_node, SideEffectJobNode):
                upstream_bp_hash = job_id_to_bp_hash[id(job_node._input_stream)]
                node_map[node_hash] = SideEffectNode(
                    side_effect_pod=job_node._pod,
                    input_stream=node_map[upstream_bp_hash],
                    label=job_node._label,
                )

            else:
                node_map[node_hash] = job_node.as_node()

        # Remap captured keys to the corresponding blueprint declarations' hashes.
        old_to_new: dict[str, str] = {
            h: graph_hash(bp_node).to_string() for h, bp_node in node_map.items()
        }
        # Two distinct nodes under one key would collapse into one below: refuse
        # them first, never keep one silently (rule iii, ITL-1848).
        for _, first, second in shared_graph_keys(old_to_new):
            raise shared_node_hash_error(node_map[first], node_map[second])
        # Re-key node_map with declaration hashes.
        new_node_map: dict[str, object] = {
            new_h: node_map[h] for h, new_h in old_to_new.items()
        }

        # Rebuild hash graph with schema-based keys.
        # Carry over node attributes (node_type, label, pipeline_hash) from the
        # job's hash graph — these are structural/type attributes that remain
        # valid for the blueprint nodes.
        bp_hash_graph = _nx.DiGraph()
        for old_h, new_h in old_to_new.items():
            captured = self._capture_key(old_h)
            old_attrs = (
                dict(self._hash_graph.nodes[captured])
                if captured in self._hash_graph
                else {}
            )
            bp_hash_graph.add_node(new_h, **old_attrs)
        new_graph_edges = sorted(
            (old_to_new[u], old_to_new[v])
            for u, v in self._graph_edges
            if u in old_to_new and v in old_to_new
        )
        bp_hash_graph.add_edges_from(new_graph_edges)

        pipeline = Pipeline(name=self._name, auto_compile=False)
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
            label: node_map[job_id_to_bp_hash[id(job_node)]]
            for label, job_node in self._nodes.items()
            if id(job_node) in job_id_to_bp_hash
            and job_id_to_bp_hash[id(job_node)] in node_map
        }

        # Build _node_graph (OrcaDAG with node objects as vertices).
        # node_map here contains GraphNode objects (blueprint nodes).
        bp_dag: OrcaDAG = _checked_compiled_dag(
            pipeline._persistent_node_map,
            (
                (new_node_map[up_h], new_node_map[down_h])
                for up_h, down_h in new_graph_edges
            ),
        )
        pipeline._node_graph = bp_dag

        # The blueprint's graph keys (ITL-1848): each node's node hash, or its
        # capture key under legacy: where the job's node has none or was loaded.
        blueprint_keys = {
            new_h: legacy_graph_key(new_h)
            if is_legacy_graph_key(old_h)
            else compiled_graph_key(new_node_map[new_h], new_h)
            for old_h, new_h in old_to_new.items()
        }
        pipeline._require_one_node_per_graph_key(new_node_map, blueprint_keys)  # pyright: ignore[reportPrivateUsage]  # the blueprint is built here
        pipeline._publish_graph_keys(blueprint_keys)  # pyright: ignore[reportPrivateUsage]  # the blueprint is built here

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
        self._refuse_use_if_interrupted("export")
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
        """Return whether *node_label* and its upstreams can compute with current bindings.

        Uses hash-based traversal of ``_hash_graph`` combined with
        ``_persistent_node_map`` to check whether every upstream source slot
        is bound.  This avoids relying on the object-identity graph
        (``_node_graph``), which breaks after ``bind()`` because
        ``SourceJobNode.__hash__()`` changes when ``bound_source`` is mutated.

        Args:
            node_label: Label of the node to check.

        Returns:
            ``True`` if the node can be executed with current bindings; ``False``
            for a job an interrupted operation left marked (ITL-2210), which runs
            nothing.
        """
        if not self._compiled or self._interrupted is not None:
            return False

        target = self._nodes.get(node_label)
        if target is None:
            return False

        # Build a reverse lookup: node object id → hash key.
        # _persistent_node_map covers SourceJobNode slots (all compiled paths)
        # and all node types for directly-compiled jobs.
        # _node_lut covers non-source nodes for loaded jobs, where
        # _persistent_node_map only holds SourceJobNodes.
        node_id_to_hash: dict[int, str] = {}
        for h, node in self._node_lut.items():
            node_id_to_hash[id(node)] = h
        for h, node in self._persistent_node_map.items():
            # _persistent_node_map wins on collision (it contains live job nodes)
            node_id_to_hash[id(node)] = h

        target_hash = node_id_to_hash.get(id(target))
        if target_hash is None:
            return False
        target_hash = self._capture_key(target_hash)

        import networkx as nx

        from orcapod.pipeline.serialization import LoadStatus

        for h in nx.ancestors(self._hash_graph, target_hash) | {target_hash}:
            node = self._persistent_node_map.get(self._compiled_key(h))
            if node is None:
                return False
            if isinstance(node, SourceJobNode) and node.bound_source is None:
                return False
            if (
                isinstance(node, (FunctionJobNode, OperatorJobNode, SideEffectJobNode))
                and node.producer is None
            ):
                return False
            if (
                isinstance(node, (FunctionJobNode, OperatorJobNode))
                and node.load_status == LoadStatus.UNAVAILABLE
            ):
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
        commit_every_rows: int = DEFAULT_COMMIT_EVERY_ROWS,
        *,
        load_only: bool = False,
    ) -> RunSummary:
        """Execute the resolvable subgraph of this job in place.

        Nodes whose upstream includes an unbound source (and all their
        dependents) are excluded from execution. The run summary reports
        the unbound source slots and the skipped nodes.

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
                after every row. A node run on its own commits every 100 rows
                and at node end when writing to SpiralDB, and otherwise commits
                after every row. It must be smaller than the database's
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
            RuntimeError: If no pipeline has been compiled, a read-only function
                node has an input that requires computation, or an operation that
                changes the job (a bind, a compile, a setter, a template import,
                a recording) was interrupted: the job must be rebuilt (ITL-2210).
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
            SpiralDBScopeOpenError: If a writable dataset already has an open
                write scope in this process.
        """
        self._refuse_use_if_interrupted("run")
        # The write scopes of the writable SpiralDB databases the run writes are held
        # from the source check to the end of the run (ITL-1844).
        with contextlib.ExitStack() as write_scopes:
            summary = self._run_holding(
                write_scopes,
                orchestrator,
                observer,
                materialize_results,
                commit_every_rows,
                load_only=load_only,
            )
        # Warned from here: the warnings point at the caller's line.
        if not summary.ok or summary.lost_observer_events:
            _warn_run_completion(summary)
        return summary

    def _run_holding(
        self,
        write_scopes: contextlib.ExitStack,
        orchestrator: "SyncPipelineOrchestrator | AsyncPipelineOrchestrator | None",
        observer: "ExecutionObserverProtocol | None",
        materialize_results: bool,
        commit_every_rows: int,
        *,
        load_only: bool,
    ) -> RunSummary:
        """``run``, with the run's write scopes entered on ``write_scopes``."""
        from orcapod.pipeline.sync_orchestrator import SyncPipelineOrchestrator

        prepared = self._prepare_run(
            commit_every_rows, load_only=load_only, write_scopes=write_scopes
        )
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
        return summary

    async def run_async(
        self,
        orchestrator: "AsyncPipelineOrchestrator | None" = None,
        observer: "ExecutionObserverProtocol | None" = None,
        materialize_results: bool = True,
        commit_every_rows: int = DEFAULT_COMMIT_EVERY_ROWS,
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
            SpiralDBScopeOpenError: As for ``run``.
        """
        self._refuse_use_if_interrupted("run")
        from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator

        if orchestrator is None:
            orchestrator = AsyncPipelineOrchestrator()
        elif not isinstance(orchestrator, AsyncPipelineOrchestrator):
            raise TypeError(
                "PipelineJob.run_async() runs an AsyncPipelineOrchestrator, got "
                f"{type(orchestrator).__name__}. Use job.run(orchestrator=...) to run "
                "it."
            )
        # The write scopes of the writable SpiralDB databases the run writes
        # (ITL-1844).
        with contextlib.ExitStack() as write_scopes:
            summary = await self._run_async_holding(
                write_scopes,
                orchestrator,
                observer,
                materialize_results,
                commit_every_rows,
                load_only=load_only,
            )
        # Warned from here: the warnings point at the caller's line.
        if not summary.ok or summary.lost_observer_events:
            _warn_run_completion(summary)
        return summary

    async def _run_async_holding(
        self,
        write_scopes: contextlib.ExitStack,
        orchestrator: "AsyncPipelineOrchestrator",
        observer: "ExecutionObserverProtocol | None",
        materialize_results: bool,
        commit_every_rows: int,
        *,
        load_only: bool,
    ) -> RunSummary:
        """``run_async``, with the run's write scopes entered on ``write_scopes``."""
        prepared = self._prepare_run(
            commit_every_rows, load_only=load_only, write_scopes=write_scopes
        )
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
        return summary

    def _prepare_run(
        self,
        commit_every_rows: int,
        *,
        load_only: bool = False,
        write_scopes: contextlib.ExitStack | None = None,
    ) -> "_PreparedRun":
        """Check the job can run and build what a run needs; shared by both run forms.

        Args:
            commit_every_rows: As for ``run``.
            load_only: As for ``run``, use stored results and skip inputs with no result.
            write_scopes: Where the run's SpiralDB write scopes are entered (ITL-1844),
                just before its sources are checked; ``None`` takes none.

        Returns:
            The execution DAG, run id, pipeline URI and the database views of the run.

        Raises:
            ValueError: As for ``run``.
            RuntimeError: As for ``run``.
            OrcapodDatabaseError: If writes still pending from before the run cannot be committed.
        """
        import hashlib

        self._refuse_if_interrupted("run")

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
        # An ephemeral step whose function, through a proxy's binding, would store
        # its results is refused before any source is read (ITL-2184).
        require_ephemeral_steps_store_nothing(self._persistent_node_map.values())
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

        # Replaying saved entries requires a database even in a load-only run.
        from orcapod.pipeline.serialization import LoadStatus

        unavailable_labels = [
            node.label
            for node in self._persistent_node_map.values()
            if (
                isinstance(node, (FunctionJobNode, OperatorJobNode))
                and node.load_status == LoadStatus.UNAVAILABLE
            )
        ]
        if unavailable_labels:
            raise RuntimeError(
                "PipelineJob.run() cannot execute a loaded job: the following "
                f"nodes are unavailable: {unavailable_labels}."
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

        excluded_hashes = excluded_by_unbound_sources(
            hash_dag,
            (
                key
                for key, node in self._persistent_node_map.items()
                if isinstance(node, SourceJobNode) and node.bound_source is None
            ),
        )

        # A loaded job whose graph lost a node (the file records a node of a kind
        # PipelineJob.load does not restore) cannot feed the nodes below it: every
        # saved input of a node must be a restored node.
        if self._loaded:
            for node_hash, node in self._persistent_node_map.items():
                if node_hash in excluded_hashes:
                    continue  # below an unbound source: not part of this run
                if not isinstance(node, (FunctionJobNode, OperatorJobNode)):
                    continue
                capture_key = self._capture_key(node_hash)
                if capture_key not in self._hash_graph:
                    continue
                missing = [
                    upstream
                    for upstream in self._hash_graph.predecessors(capture_key)
                    if self._compiled_key(upstream) not in self._persistent_node_map
                ]
                if missing:
                    raise RuntimeError(
                        f"Node {node.label!r} of the loaded job has lost "
                        f"{len(missing)} of its input nodes: the saved file records a "
                        "node of a kind PipelineJob.load does not restore, so the nodes "
                        "below it cannot run, not even load-only. Read their stored "
                        "results with node.stored_source()."
                    )

        # Later bindings can make previously distinct graph vertices equal.
        runnable_nodes = [
            node
            for key, node in self._persistent_node_map.items()
            if key not in excluded_hashes
        ]
        missing_bindings = unbound_slots(self._persistent_node_map.values())
        skipped_nodes = tuple(
            sorted(
                node.label
                for key, node in self._persistent_node_map.items()
                if key in excluded_hashes and not isinstance(node, SourceJobNode)
            )
        )
        _refuse_shadowed_steps(runnable_nodes)

        # --- Build execution OrcaDAG from existing node objects (no cloning) ---
        exec_dag: OrcaDAG = OrcaDAG()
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

        # Snapshot hash: SHA-256 of the sink nodes' content hashes, for the run URI.
        # Each enters with its label (ITL-1154); the result is written into a name,
        # the run URI, and so is bare hex.
        leaf_hashes = sorted(
            node.content_hash().to_string()
            for node in exec_dag.nodes()
            if not exec_dag.successors(node) and hasattr(node, "content_hash")
        )
        snapshot_hash = hashlib.sha256("\n".join(leaf_hashes).encode()).hexdigest()[:16]
        pipeline_uri = "/".join(self._name) + "@" + snapshot_hash

        pipeline_db, result_db = self._database_views(
            self._database, self._result_database
        )

        # A source read under two restrictions, or a caching operator over a restricted
        # source, is refused before any source is checked and before anything is
        # computed or written (ITL-1218).
        refuse_restriction_conflicts(exec_dag.nodes())
        # Open the scopes before source checks, which can write cached source rows.
        if write_scopes is not None:
            write_scopes.enter_context(
                database_write_scope(
                    list(exec_dag.nodes()),
                    load_only=load_only,
                    # Every database a full run's flushes may write: its own, the
                    # node views and the attachments whose failed flush it retries.
                    databases=(
                        pipeline_db,
                        result_db,
                        *self._node_database_views,
                        self._database,
                        *(r.database for r in self._retry_attachment_flushes.values()),
                    ),
                )
            )
        # Once preflight passes and the write scopes are open, stored row counts may change
        # during the run.
        self._last_run_finished = False
        # Every source first takes in any new data, moving its modified time, before
        # the state rule judges any node (ITL-1102).
        unchecked = check_sources(exec_dag.nodes())
        # A restricted source under an aggregation is allowed, and said (ITL-1218).
        warn_restricted_aggregation(exec_dag)
        # The state rule (ITL-1095): a node that holds a current run is not run again.
        plan = plan_run(exec_dag, load_only=load_only)
        writes = DatabaseWrites(
            (pipeline_db, result_db, *self._node_database_views, self._database)
            if plan.to_run and not load_only
            else (),
            shared_queue=shared_database_queue,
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
            unbound_slots=missing_bindings,
            skipped_nodes=skipped_nodes,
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

        A failed commit or publication clears the nodes the run ran (they hold no
        completed run). The nodes it held keep the rows of their earlier run.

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
        try:
            committed_nodes = () if load_only else plan.to_run
            # Load-only runs and runs that ran no node touch no database (ITL-1095).
            if committed_nodes:
                self._flush_run(prepared)
            summary = RunSummary(
                "/".join(self._name),
                run_node_summaries(prepared.exec_dag, counter, held=plan.held_counts),
                load_only=load_only,
                unchecked_sources=unchecked_sources,
                unbound_slots=prepared.unbound_slots,
                skipped_nodes=prepared.skipped_nodes,
                ran_nothing=not plan.to_run,
                restricted_sources=restrictions_in_force(prepared.exec_dag.nodes()),
                asynchronous=asynchronous,
                lost_observer_events=lost_observer_events,
            )
            publication = prepare_committed_runs(committed_nodes)
            publication.stage(
                self,
                _has_run=True,
                _last_run_finished=True,
                _saved_run=None if committed_nodes else self._saved_run,
                _run_id=prepared.run_id,
                _last_run=summary,
            )
            publication.publish()
        except BaseException:
            clear_run_rows(plan.to_run)
            raise
        if message := summary.unbound_sources_message():
            logger.warning("%s", message)
        return summary

    def _flush_run(self, prepared: "_PreparedRun") -> None:
        """Flush the run's writes and retain any unfinished attachment flushes."""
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
            RuntimeError: If an operation that changes the job was interrupted
                (as ``run`` refuses; ITL-2208, ITL-2210); nothing is written then.
        """
        self._refuse_use_if_interrupted("save")
        from pathlib import Path as _Path

        path = _Path(path)
        text = self._saved_text()
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8", newline="\n")

    def to_json(self) -> str:
        """Return this job as the JSON document ``save`` writes (ITL-2267).

        Exactly the text ``save(path)`` writes to its file: topology, bindings
        metadata and run state, in the saved-job format.

        Raises:
            ValueError: If no compiled pipeline exists, or a source cannot save its
                configuration exactly (as ``save`` refuses).
            RuntimeError: If an operation that changes the job was interrupted
                (as ``save`` refuses; ITL-2208, ITL-2210).
        """
        self._refuse_use_if_interrupted("save")
        return self._saved_text()

    def _saved_text(self) -> str:
        """Encode the job in its saved-job format.

        Raises:
            RuntimeError: If an operation that changes the job was interrupted
                (ITL-2208, ITL-2210): its graph or databases may be partly changed.
        """
        self._refuse_if_interrupted("save")
        import json as _json
        import os
        import tempfile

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

        # Save the pipeline blueprint inline via a temporary file
        with tempfile.NamedTemporaryFile(suffix=".json", delete=False, mode="w") as tmp:
            tmp_path = tmp.name
        try:
            pipeline.save(tmp_path)
            with open(tmp_path) as f:
                pipeline_data = _json.load(f)
        finally:
            os.unlink(tmp_path)

        # A publication reader can bypass a source cache or open a later snapshot
        # of the input. Until explicitly rebound, save the original binding under
        # its owner's save policy, as for any other retained binding.
        sources_block = {
            name: source_config_for_resave(config, block=f"bindings.sources[{name!r}]")
            for name, config in self._publication_source_configs.items()
        }
        for spec_name, source in sorted(self._sources.items()):
            if spec_name in sources_block:
                continue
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
            # Imported assignments belong to individual named slots. A live
            # binding on another slot does not replace the imported recipe.
            # Retain the saved-job replacement rule for jobs without a template.
            live_identities = (
                set()
                if self._initial_nodes
                else {
                    identity
                    for config in sources_block.values()
                    for identity in saved_source_identifiers(config)
                }
            )
            for name, config in self._unresolved_sources.items():
                if name not in sources_block and live_identities.isdisjoint(
                    saved_source_identifiers(config)
                ):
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

        recording = self._operator_recording_config()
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
            **({"recording": recording} if recording else {}),
        }

        return _json.dumps(output, indent=2)

    def _operator_recording_config(self) -> dict[str, Any]:
        """Save capture information used to extend a restored operator-only job."""
        if self._loaded:
            direct_slots = self._saved_direct_source_slots
            invocation_labels = self._saved_operator_invocation_labels
        else:
            invocation_labels = {}
            # Slots an import marked as direct captures have no recorded stream.
            direct_slots = set(self._saved_direct_source_slots)
            for key, node in self._persistent_node_map.items():
                capture_key = self._capture_key(key)
                if isinstance(node, SourceJobNode):
                    if any(
                        leaf.root and not leaf.declared
                        for leaf in self._capture_leaves.get(capture_key, ())
                    ):
                        direct_slots.add(node.name)
                elif isinstance(node, OperatorJobNode):
                    invocation = self._invocation_lut.get(capture_key)
                    if invocation is not None and invocation.label != node.label:
                        invocation_labels[node.label] = invocation.label
                else:
                    return {}

        recording: dict[str, Any] = {}
        if direct_slots:
            recording["direct_source_slots"] = sorted(direct_slots)
        if invocation_labels:
            recording["operator_invocation_labels"] = invocation_labels
        return recording

    def _run_record(self) -> dict[str, Any]:
        """Return the run metadata to write to a job file."""
        unbound_sources = self.unbound_sources
        if not self._has_run:
            status = "pending"
        elif unbound_sources:
            status = "partial"
        else:
            status = "complete"

        # Preserve the loaded run's status and unbound slots until a whole-job
        # run completes. Each restored node keeps its own latest stored key.
        saved_run = self._saved_run or {}
        node_job_content_hashes: dict[str, str | None] = dict(
            saved_run.get("node_job_content_hashes", {})
        )
        # Advisory only (ITL-1043): how many rows the database holds under each node's
        # run key, written only when certain (the last run finished and committed, or
        # a loaded node's own record). A loaded node compares it with its database and
        # warns on a difference; the database stays the source of truth.
        expected_rows: dict[str, int] = {}
        # The node hash each function and operator node's stored rows hold (ITL-2237),
        # used by a loaded node to select its stored rows.
        node_hashes: dict[str, str] = {}
        for node in (self._persistent_node_map or {}).values():
            if not isinstance(
                node, (FunctionJobNode, OperatorJobNode, SideEffectJobNode)
            ):
                continue
            if isinstance(node, (FunctionJobNode, OperatorJobNode)):
                node_hashes[node.label] = node._stored_view_node_hash().to_string()
                stored_hash = node._stored_run_content_hash
                if stored_hash is not None:
                    node_job_content_hashes[node.label] = stored_hash.to_string()
            if node.label not in node_job_content_hashes:
                try:
                    node_job_content_hashes[node.label] = (
                        node.content_hash().to_string()
                    )
                except UnboundSourceError:
                    node_job_content_hashes[node.label] = None
            if node_job_content_hashes[node.label] is not None and isinstance(
                node, (FunctionJobNode, OperatorJobNode)
            ):
                count = node._expected_row_count_to_save(self._last_run_finished)
                if count is not None:
                    expected_rows[node.label] = count

        return {
            "run_id": saved_run.get("run_id", self._run_id),
            "status": saved_run.get("status", status),
            "unbound_sources": saved_run.get("unbound_sources", unbound_sources),
            "node_job_content_hashes": node_job_content_hashes,
            "node_hashes": node_hashes,
            # A separate, optional section: deleting it changes nothing but the
            # check (ITL-1043).
            **({"expected_rows": expected_rows} if expected_rows else {}),
        }

    @overload
    def add_from_template(
        self,
        repo: PipelineRepository,
        template_name: str | tuple[str, ...],
        *,
        ver: int | None = None,
    ) -> dict[str, str]: ...

    @overload
    def add_from_template(self, path: str | Path, /) -> dict[str, str]: ...

    def add_from_template(
        self,
        repo: PipelineRepository | str | Path,
        template_name: str | tuple[str, ...] | None = None,
        *,
        ver: int | None = None,
    ) -> dict[str, str]:
        """Add a pipeline job template to this job from a repository or saved job file.

        Restores the steps and source assignments using the regular saved-job
        loader. Imported steps use this job's databases for output. A new step
        with an occupied label gets a numeric suffix, starting at ``_2``. Reuse
        requires matching saved definitions for steps or matching source hashes
        and saved configurations for same-named slots. Choose destination storage
        separate from the template job's output storage.

        Args:
            repo: Repository holding the publication, or the path to a saved job file.
            template_name: Publication name in the repository. This is separate from
                the destination job's name. Omit it when passing a saved job path.
            ver: Publication version. Defaults to the latest committed version.

        Returns:
            A mapping from every template node label to its label in this job.

        Raises:
            KeyError: If the requested publication or version does not exist.
            TypeError: If the arguments mix repository and saved-file selectors.
            ValueError: If source slot names conflict, this job has no database,
                or loading fails. A template slot cannot reuse a source this job
                captured directly under a different slot name (ITL-1559).
            RuntimeError: If an operation that changes the job was interrupted
                (ITL-2210): the job must be rebuilt.
        """
        self._refuse_if_interrupted("add a template to")
        from pathlib import Path

        if self._database is None:
            raise ValueError(
                "Adding a pipeline job template requires a job with a database."
            )
        if not self.name or any(
            not isinstance(part, str) or not part for part in self.name
        ):
            raise ValueError(
                "A pipeline job name must have one or more non-empty strings."
            )

        if isinstance(repo, (str, Path)):
            if template_name is not None or ver is not None:
                raise TypeError(
                    "Pass only the path when adding a saved job file as a template."
                )
            with open(repo, encoding="utf-8") as stream:
                return self._add_saved_template(stream, self._database)
        else:
            if template_name is None:
                raise TypeError("A repository template requires a publication name.")
            name, version, saved_text = repo._saved_publication(template_name, ver)  # pyright: ignore[reportPrivateUsage]  # shared publication lookup
            try:
                # A publication's sources connect with the reader's own
                # credentials, as a repository load's do.
                return self._add_saved_template(
                    StringIO(saved_text), self._database, reader_credentials=True
                )
            except ValueError as exc:
                exc.add_note(
                    f"Loading pipeline job template {name!r} at version {version}."
                )
                raise

    def _add_saved_template(
        self,
        stream: TextIO,
        database: ArrowDatabaseProtocol,
        *,
        reader_credentials: bool = False,
    ) -> dict[str, str]:
        """Stage restoration, collisions and database checks before changing this job."""
        restored = self._load_saved_job(
            stream,
            template_destination=self.name,
            reader_credentials=reader_credentials,
        )
        staged = copy(self)
        staged._hash_graph = self._hash_graph.copy()
        staged._graph_key_of = self._graph_key_of.copy()
        staged._pinned_slot_names = self._pinned_slot_names.copy()
        staged._nodes = self._nodes.copy()
        staged._capture_leaves = self._capture_leaves.copy()
        staged._unresolved_sources = self._unresolved_sources.copy()
        staged._saved_direct_source_slots = self._saved_direct_source_slots.copy()
        staged._attached_views = self._attached_views.copy()
        if self._has_uncompiled_invocations:
            # Compiling the pending steps keeps every compiled node as it is, with
            # its attached databases and held run: an import never rebuilds or
            # reattaches an existing node (the rule of ITL-2122).
            staged._compile_nodes(
                _refuse_shadowed_steps,
                initial_nodes=self._capture_keyed(self._persistent_node_map)
                if self._compiled
                else self._initial_nodes,
                clear_initial_runs=False,
            )
            staged._compiled_pipeline = None

        labels, added = staged._merge_template_graph(restored)
        if not added and self._compiled and not self._has_uncompiled_invocations:
            return labels
        if staged._node_graph is None:
            # An empty template into a job never compiled: the job is compiled
            # with the empty DAG, as an ordinary load of the same file is.
            staged._node_graph = _checked_compiled_dag(staged._persistent_node_map, ())

        destination_views = self._database_views(database, self._result_database)
        nodes = tuple(staged._persistent_node_map.values())
        require_live_source_bindings(nodes)
        require_consistent_sources((f"node {node.label!r}", node) for node in nodes)
        refuse_restriction_conflicts(nodes)
        refuse_restricted_operator_caches(nodes)
        _refuse_shadowed_steps(nodes)
        existing_ids = {id(node) for node in self._persistent_node_map.values()}
        # Only the added nodes take the job's databases: a retained node keeps its
        # own attachment, so it is not checked against them.
        added_nodes = [node for node in nodes if id(node) not in existing_ids]
        staged._require_storable_tables(*destination_views, nodes=added_nodes)
        # Imported nodes take THIS job's ephemeral database (its given one, or its
        # default, made if needed), never the one the template's temporary job
        # made; checked before anything changes (ITL-2184).
        ephemeral_database = self._ephemeral_database_for(nodes)
        require_ephemeral_steps_store_nothing(added_nodes)
        self._require_storable_ephemeral_results(added_nodes, ephemeral_database)
        staged._attach_database_views(*destination_views, nodes=added_nodes)
        if ephemeral_database is not None:
            for node in added_nodes:
                if isinstance(node, FunctionJobNode):
                    node.set_ephemeral_database(ephemeral_database)

        staged_ids = {id(node) for node in nodes}
        previous_nodes = self._persistent_node_map
        # Every check is done: the job is marked from its first change until the
        # import is complete (ITL-2210).
        with self._mark_interrupted("adding a template"):
            # Every node the job will show belongs to it before it is shown, so a
            # stop below leaves no node outside the job's refusals (ITL-2210).
            self._set_restored_node_owners(nodes)
            if ephemeral_database is not None and self._ephemeral_database is None:
                # The default made for an ephemeral imported node. A retained
                # function node with no ephemeral database takes it too; one with a
                # database attached to it directly keeps it, so what it holds stays
                # readable (ITL-2184).
                self._ephemeral_database = ephemeral_database
                for node in nodes:
                    if (
                        isinstance(node, FunctionJobNode)
                        and id(node) in existing_ids
                        and node.ephemeral_result_database is None
                    ):
                        node.set_ephemeral_database(ephemeral_database)
            self._hash_graph = staged._hash_graph
            self._nodes = staged._nodes
            self._persistent_node_map = staged._persistent_node_map
            self._node_graph = staged._node_graph
            self._node_lut = staged._node_lut
            self._upstreams = staged._upstreams
            self._graph_edges = staged._graph_edges
            self._graph_key_of = staged._graph_key_of
            self._capture_key_of = staged._capture_key_of
            self._pinned_slot_names = staged._pinned_slot_names
            self._initial_nodes = self._capture_keyed(self._persistent_node_map)
            self._attached_views = staged._attached_views
            self._capture_leaves = staged._capture_leaves
            self._sources = {
                node.name: node.bound_source
                for node in nodes
                if isinstance(node, SourceJobNode) and node.bound_source is not None
            }
            self._unresolved_sources = staged._unresolved_sources
            self._saved_direct_source_slots = staged._saved_direct_source_slots
            for key, node in self._persistent_node_map.items():
                if isinstance(node, SourceJobNode) and node.bound_source is not None:
                    self._sources_as_captured.setdefault(key, node.bound_source)
            slot_positions = _source_slot_positions(
                node.name
                for node in self._persistent_node_map.values()
                if isinstance(node, SourceJobNode)
            )
            for node in self._persistent_node_map.values():
                if isinstance(node, SourceJobNode):
                    # Number the slots of the merged job, as compilation does.
                    node._slot_display_position = slot_positions[node.name]  # pyright: ignore[reportPrivateUsage]  # the job numbers its slots
            self._node_database_views = destination_views
            self._compiled_pipeline = None
            self._saved_run = None
            self._last_run_finished = False
            if previous_nodes.keys() != self._persistent_node_map.keys():
                # The earlier run did not cover the added steps: the job is no longer
                # complete under that run, while retained nodes keep their stored keys.
                self._has_run = False
                self._run_id = None
            self._has_uncompiled_invocations = False
            self._set_restored_node_owners()
            self._compiled = True
            # The import's last change releases the slots it replaced; each keeps
            # the job's refusals while this import's mark stands (ITL-2210).
            self._release_slots(
                node
                for node in previous_nodes.values()
                if isinstance(node, SourceJobNode) and id(node) not in staged_ids
            )
        return labels

    def _template_source_matches(
        self, template: PipelineJob, nodes: Mapping[str, JobNode]
    ) -> tuple[dict[str, str], dict[str, cp.StreamProtocol]]:
        """Check all slot names and find the receiving job's live source objects."""
        from orcapod.core.nodes.source_node import SourceNodeBase

        existing_slots = {
            node.name: (key, node)
            for key, node in nodes.items()
            if isinstance(node, SourceJobNode)
        }
        existing_assignments = {
            name: _TemplateSourceAssignment.from_slot(
                slot, self._unresolved_sources.get(name)
            )
            for name, (_, slot) in existing_slots.items()
        }
        incoming = {
            key: _TemplateSourceAssignment.from_slot(
                slot, template._unresolved_sources.get(slot.name)
            )
            for key, slot in template._capture_keyed(
                template._persistent_node_map
            ).items()
            if isinstance(slot, SourceJobNode)
        }
        by_hash: dict[str | None, list[_TemplateSourceAssignment]] = {}
        by_source_id: dict[str | None, list[_TemplateSourceAssignment]] = {}
        sources: dict[str, cp.StreamProtocol] = {}
        raw_sources: set[str] = set()

        def index(assignment: _TemplateSourceAssignment) -> None:
            if assignment.content_hash is not None:
                by_hash.setdefault(assignment.content_hash, []).append(assignment)
            if assignment.source_id is not None:
                by_source_id.setdefault(assignment.source_id, []).append(assignment)

        for name, assignment in existing_assignments.items():
            index(assignment)
            identity = assignment.content_hash
            source = assignment.slot.bound_source
            if identity is None or source is None:
                continue
            sources.setdefault(identity, source)
            key = existing_slots[name][0]
            recorded = self._source_streams.get(key)
            if (
                # A loaded or imported direct capture keeps its saved marker, also
                # after a branch restores the capture recording, which records the
                # slot itself as the stream.
                name in self._saved_direct_source_slots
                or (recorded is not None and not isinstance(recorded, SourceNodeBase))
                or any(
                    leaf.root and not leaf.declared
                    for leaf in self._capture_leaves.get(self._capture_key(key), ())
                )
            ):
                raw_sources.add(identity)

        recipes: dict[int, dict[str, Any] | None] = {}

        def recipe(assignment: _TemplateSourceAssignment) -> dict[str, Any] | None:
            key = id(assignment.slot)
            if key not in recipes:
                recipes[key] = assignment.configuration()
            return recipes[key]

        matches: dict[str, str] = {}
        conflicts: list[str] = []
        known_keys: dict[str, list[tuple[str, tuple[str, ...]]]] = {}
        for assignment in chain(existing_assignments.values(), incoming.values()):
            if assignment.source_id is not None and assignment.keys is not None:
                known_keys.setdefault(assignment.source_id, []).append(
                    (f"slot {assignment.slot.name!r}", assignment.keys)
                )
        for source_id, keys in known_keys.items():
            try:
                require_matching_source_keys(source_id, keys)
            except InconsistentSourceError as exc:
                conflicts.append(str(exc).rstrip("."))

        for key, assignment in incoming.items():
            node = assignment.slot
            identity = assignment.content_hash
            same_slot = existing_assignments.get(node.name)
            same_hash = by_hash.get(identity, [])
            # Saved recipes are compared only where the specification compares
            # them: a matching content hash or slot name. A shared source id alone
            # is checked by its keys above, so no recipe is serialized for it.
            related = [*same_hash]
            if same_slot is not None:
                related.append(same_slot)
            try:
                for candidate in related:
                    recipe(candidate)
                config = recipe(assignment) if related else None
            except InconsistentSourceError as exc:
                conflicts.append(str(exc).rstrip("."))
                continue
            if any(recipe(candidate) != config for candidate in same_hash):
                conflicts.append(
                    f"slot {node.name!r} has the same source content hash as an "
                    "existing source with a different saved configuration"
                )
                continue
            if same_slot is not None:
                if (
                    identity == same_slot.content_hash
                    and config == recipe(same_slot)
                    and node.node_hash() == same_slot.slot.node_hash()
                ):
                    matches[key] = existing_slots[node.name][0]
                else:
                    conflicts.append(
                        f"slot {node.name!r} already has a different source or schema"
                    )
            elif identity is not None and identity in raw_sources:
                current = sources[identity]
                source_name = (
                    current.source_id
                    if isinstance(current, RootSource)
                    else current.label
                )
                conflicts.append(
                    f"slot {node.name!r} would share source {source_name!r} "
                    "with a direct capture (ITL-1559). Declare the existing source as a named slot in the job"
                )
            index(assignment)
        if conflicts:
            raise InconsistentSourceError(
                "Cannot add pipeline job template. "
                + ". ".join(sorted(conflicts))
                + "."
            )
        return matches, sources

    def _merge_template_graph(
        self, template: PipelineJob
    ) -> tuple[dict[str, str], bool]:
        """Combine the candidate graphs on a staged job, retaining existing nodes."""
        from orcapod.core.nodes.source_node import SourceNode
        from orcapod.pipeline.loaded_side_effects import LoadedSideEffectJobNode

        nodes = self._capture_keyed(self._persistent_node_map)
        matches, sources = self._template_source_matches(template, nodes)
        incoming = template._capture_keyed(template._persistent_node_map)
        input_keys = {id(node): key for key, node in incoming.items()}
        original_labels = {key: node.label for key, node in incoming.items()}
        step_keys = {
            identity: key
            for key, node in nodes.items()
            if (identity := _template_step_identity(node)) is not None
        }
        graph_keys = {key: self._compiled_key(key) for key in nodes}
        used_keys = set(self._hash_graph)
        added: dict[str, tuple[str, ...]] = {}
        existing_definitions: dict[str, dict[str, Any]] | None = None
        template_definitions: dict[str, dict[str, Any]] | None = None

        for key, node in incoming.items():
            upstream_keys: tuple[str, ...] = ()
            identity = None
            if isinstance(node, SourceJobNode):
                if key in matches:
                    continue
                if (source := node.bound_source) is not None:
                    bound = sources.setdefault(
                        source.content_hash().to_string(), source
                    )
                    if bound is not source:
                        node._bind(bound)  # pyright: ignore[reportPrivateUsage]  # install the shared input on the staged slot
            else:
                upstream_keys = tuple(
                    matches[input_keys[id(stream)]] for stream in node.upstreams
                )
                upstreams = tuple(nodes[item] for item in upstream_keys)
                if any(
                    new is not old
                    for new, old in zip(upstreams, node.upstreams, strict=True)
                ):
                    if isinstance(node, LoadedSideEffectJobNode):
                        rewired = LoadedSideEffectJobNode(
                            node._descriptor, upstreams[0]
                        )  # pyright: ignore[reportPrivateUsage]  # keep the saved side-effect descriptor
                        node = cast("JobNode", rewired)  # pyright: ignore[reportInvalidCast]  # JobNode predates side-effect job nodes
                    else:
                        node.upstreams = upstreams
                identity = _template_step_identity(node)
                if identity is not None and identity in step_keys:
                    target_key = step_keys[identity]
                    retained = nodes[target_key]
                    if template_definitions is None:
                        template_definitions = _saved_template_definitions(
                            template.compiled_pipeline
                        )
                    if target_key in added:
                        definitions = template_definitions
                    else:
                        if existing_definitions is None:
                            existing_definitions = _saved_template_definitions(
                                self.compiled_pipeline
                            )
                        definitions = existing_definitions
                    differing = _different_template_fields(
                        definitions[retained.label],
                        template_definitions[original_labels[key]],
                        retained,
                        node,
                    )
                    if differing:
                        raise InconsistentSourceError(
                            f"Cannot add template step {node.label!r}. It shares a node "
                            f"hash with {retained.label!r} and has different saved values for "
                            + ", ".join(differing)
                            + "."
                        )
                    matches[key] = target_key
                    continue

            target_key = key
            while target_key in used_keys:
                target_key = legacy_graph_key(target_key)
            used_keys.add(target_key)
            matches[key] = target_key
            nodes[target_key] = node
            added[target_key] = upstream_keys
            if identity is not None:
                step_keys[identity] = target_key

        occupied = set(self._nodes)
        reserved = occupied | {nodes[key].label for key in added}
        for target_key, upstream_keys in added.items():
            node = nodes[target_key]
            label = node.label
            if label in occupied:
                suffix = 2
                while f"{label}_{suffix}" in reserved:
                    suffix += 1
                label = f"{label}_{suffix}"
                node.label = label
            reserved.add(label)
            occupied.add(label)
            graph_keys[target_key] = legacy_graph_key(target_key)
            self._hash_graph.add_node(target_key)
            self._hash_graph.add_edges_from(
                (upstream, target_key) for upstream in upstream_keys
            )
            if isinstance(node, SourceJobNode):
                declaration = node.as_node()
                if node.bound_source is not None:
                    declaration = SourceNode.from_stream(
                        node.bound_source, name=node.name
                    )
                self._capture_leaves[target_key] = [
                    self._describe_capture_leaf(declaration, target_key)
                ]
                if node.name in template._saved_direct_source_slots:
                    # The template captured this source directly: the merged job
                    # keeps the marker, so a later import naming the source under
                    # another slot is refused as for an ordinary load (ITL-1559).
                    self._saved_direct_source_slots.add(node.name)
                if node.name in template._unresolved_sources:
                    self._unresolved_sources[node.name] = template._unresolved_sources[
                        node.name
                    ]
        labels = {
            label: nodes[matches[key]].label for key, label in original_labels.items()
        }
        if not added:
            return labels, False
        self._persistent_node_map = self._ordered_node_map(nodes, self._hash_graph)
        self._nodes = {node.label: node for node in self._persistent_node_map.values()}
        self._upstreams = {
            key: node for key, node in nodes.items() if isinstance(node, SourceJobNode)
        }
        self._node_lut = {
            key: node for key, node in nodes.items() if key not in self._upstreams
        }
        self._graph_edges = sorted(self._hash_graph.edges())
        self._node_graph = _checked_compiled_dag(
            self._persistent_node_map,
            (
                (nodes[up], nodes[down])
                for up, down in self._graph_edges
                if up in nodes and down in nodes
            ),
        )
        self._publish_graph_keys(graph_keys)
        return labels, True

    def _set_restored_node_owners(self, nodes: Iterable[JobNode] | None = None) -> None:
        """Attach restored nodes to the job that owns their bindings and run state.

        Args:
            nodes: The nodes to attach; the job's compiled nodes when ``None``.
        """
        for node in self._persistent_node_map.values() if nodes is None else nodes:
            if isinstance(node, SourceJobNode):
                node._set_binding_owner(self)  # pyright: ignore[reportPrivateUsage]  # restored source binding owner
            if isinstance(node, RunHoldingNode):
                node.job_name = self.name
                node._set_pipeline_job(self)  # pyright: ignore[reportPrivateUsage]  # restored node provenance

    @classmethod
    @overload
    def load(
        cls,
        path: "str | Path",
        database: "ArrowDatabaseProtocol | None" = None,
        *,
        result_database: "ArrowDatabaseProtocol | None" = None,
        read_only: Literal[False] = False,
    ) -> "PipelineJob": ...

    @classmethod
    @overload
    def load(
        cls,
        path: "str | Path",
        database: "ArrowDatabaseProtocol | None" = None,
        *,
        result_database: "ArrowDatabaseProtocol | None" = None,
        read_only: Literal[True],
    ) -> SourceOnlyPipelineJob: ...

    @classmethod
    @overload
    def load(
        cls,
        path: "str | Path",
        database: "ArrowDatabaseProtocol | None" = None,
        *,
        result_database: "ArrowDatabaseProtocol | None" = None,
        read_only: bool,
    ) -> "PipelineJob | SourceOnlyPipelineJob": ...

    @classmethod
    def load(
        cls,
        path: "str | Path",
        database: "ArrowDatabaseProtocol | None" = None,
        *,
        result_database: "ArrowDatabaseProtocol | None" = None,
        read_only: bool = False,
    ) -> "PipelineJob | SourceOnlyPipelineJob":
        """Restore a ``PipelineJob`` from a JSON file.

        A full load imports the saved functions and rebuilds their pods. When a
        function cannot be restored, its node warns and can only replay results.
        The nodes have not run in this process, so they are empty (ITL-1095): read a node's stored
        results through its stored view, ``job.nodes[label].stored_source()``, or with
        ``get_all_records()``. Operators store outputs only when caching is enabled;
        the stored view of a loaded operator whose run's rows cannot be named raises
        ``RuntimeError``.

        To extend a loaded operator-only graph, restore unavailable source bindings
        with their saved sources and record new steps inside ``with job:``.

        The embedded ``Pipeline`` blueprint is always restored. Sources whose data
        lives in files (CSV, Delta) are rebuilt from the saved config. In-memory
        sources (``DictSource``, ``ListSource``, ``ArrowTableSource``,
        ``DataFrameSource``) save their configuration without their data. Loading
        logs that at INFO. Their source nodes can be read after
        ``job.bind(sources=...)``. A source that
        cannot be rebuilt for another reason (a moved file) is logged as a
        warning. Neither affects reading the other nodes. A subsequent save
        preserves the unresolved source configurations and the run record.
        Saved local Delta database bindings require existing root directories.
        A missing root leaves the binding unresolved and logs a warning.

        Args:
            path: Path to the JSON file produced by ``save()``.
            database: Optional database override. When provided, takes precedence
                over any database configuration in the file. Required when the file's
                database is a connector database. When the saved and the given databases
                are both SpiralDB, their modes (writable or plain) must match; any
                other database may be given.
            result_database: Optional override of the separate function-result
                database (ITL-1408), required when the file names a connector
                database. When provided, it is used whatever the file
                says, except that when the saved and the given databases are both
                SpiralDB, their modes (writable or plain) must match. By default,
                the separate database is rebuilt from its saved configuration.
                A file that names none keeps the results in the job's database
                (``<name>/_result``). If the named database cannot be rebuilt, a
                warning is logged and the function results are unavailable.
            read_only: Open the provisional view of configured sources and stored
                results without restoring function pods or operator implementations.
                Configured sources open on slot access or when enumerating readers. A saved
                separate result database requires an explicit ``result_database``
                to expose its function results. Opening the view and reading its
                sources make no writes to database tables.

        Returns:
            A ``PipelineJob`` by default, or a ``SourceOnlyPipelineJob`` when
            ``read_only=True``.

        Raises:
            InconsistentSourceError: In a regular load, if distinct reconstructed
                source objects share a content hash, or sources with one ID differ in
                schema or key columns (ITL-1506). A read-only view records the conflict
                in its unavailable mapping.
            SourceSpecMismatchError: In a regular load, if a reconstructed source
                depends on a bindable source slot (ITL-1559). A read-only view reports
                this error on slot access.
            ValueError: If the file's format version is not the one this Orcapod
                writes (an earlier format is refused, never migrated), or if it was
                saved before the database key was renamed (``bindings.store``
                instead of ``bindings.database``) and no ``database`` is given.
                An explicit ``database`` makes the saved block irrelevant, so
                such a file then loads. Also if the file's database or result
                database is a connector database (SQLite, PostgreSQL, SpiralDB) and
                the argument that gives it is missing: a connector is not rebuilt
                from a file. The message names each such binding. Also if a
                SpiralDB database was saved writable
                (``SpiralDBKeyedConnector(..., writable=True)``) and the one given is a
                plain SpiralDB connector database, or the other way round
                (ITL-1844). Only a SpiralDB database of the other kind is refused:
                a database that is not a SpiralDB one may stand for a saved
                SpiralDB database. A saved SpiralDB connector with a ``store`` key
                or a ``writable`` that is not a boolean is refused whatever
                database is given, also when none is (checked first).
        """
        with open(path, encoding="utf-8") as stream:
            return cls._load_saved_job(
                stream,
                database=database,
                result_database=result_database,
                read_only=read_only,
            )

    @classmethod
    @overload
    def _load_saved_job(
        cls,
        stream: TextIO,
        database: ArrowDatabaseProtocol | None = None,
        *,
        result_database: ArrowDatabaseProtocol | None = None,
        read_only: Literal[False] = False,
        repository_database: ArrowDatabaseProtocol | None = None,
        template_destination: tuple[str, ...] | None = None,
        reader_credentials: bool = False,
    ) -> PipelineJob: ...

    @classmethod
    @overload
    def _load_saved_job(
        cls,
        stream: TextIO,
        database: ArrowDatabaseProtocol | None = None,
        *,
        result_database: ArrowDatabaseProtocol | None = None,
        read_only: bool,
        repository_database: ArrowDatabaseProtocol | None = None,
    ) -> PipelineJob | SourceOnlyPipelineJob: ...

    @classmethod
    def _load_saved_job(
        cls,
        stream: TextIO,
        database: ArrowDatabaseProtocol | None = None,
        *,
        result_database: ArrowDatabaseProtocol | None = None,
        read_only: bool = False,
        repository_database: ArrowDatabaseProtocol | None = None,
        template_destination: tuple[str, ...] | None = None,
        reader_credentials: bool = False,
    ) -> PipelineJob | SourceOnlyPipelineJob:
        """Reconstruct a job or its stored source view from saved text.

        ``reader_credentials`` applies the repository credential policy to a load
        that is not otherwise a repository load: a template read from a
        repository connects with the reader's own credentials only.
        """
        import json as _json
        import os
        import tempfile

        from orcapod.core.nodes.source_node import SourceNodeBase
        from orcapod.pipeline.graph import Pipeline
        from orcapod.pipeline.serialization import (
            PIPELINE_JOB_FORMAT_VERSION,
            check_saved_source_config,
            check_source_config_binding,
            require_current_format,
            require_tag_only_columns,
            resolve_database_from_config,
            reuse_repository_database,
            resolve_source_from_config,
            saved_connector_kind,
            saved_database_kind,
            saved_source_display_class,
            saved_source_kind,
            refuse_saved_credentials,
            source_rebuild_failure_reason,
            spiraldb_saved_config_refusal,
            spiraldb_writable_mismatch,
            uncached_source_config,
            warn_saved_tags_as_data,
        )
        from orcapod.pipeline.stored_source import (
            PUBLISHED_OPERATOR_ROWS_REASON,
            InvalidStoredNodeError,
            StoredSourceUnavailableError,
            reads_stored_operator_rows,
            saved_source_dependencies,
        )

        path = getattr(stream, "name", "published job")
        data = _json.load(stream)
        as_template = template_destination is not None
        published = repository_database is not None
        # Only a read-only view is a reader view: a full repository load rebuilds
        # and runs the job as a file load does (ITL-2069). Every repository load
        # and every read-only view connects with the reader's own credentials.
        reader_view = read_only
        reader_credentials_only = read_only or published or reader_credentials

        try:
            require_current_format(
                data.get("orcapod_pipeline_job_version", ""),
                PIPELINE_JOB_FORMAT_VERSION,
            )
        except ValueError as exc:
            exc.add_note(f"Loading the job file {path}")
            raise

        bindings = data.get("bindings", {})
        pipeline_data = data["pipeline"]
        if template_destination is not None:
            # Saved output bindings and run metadata play no part in a template.
            bindings = {"sources": bindings.get("sources", {})}
            pipeline_data["pipeline"]["name"] = list(template_destination)
            for descriptor in pipeline_data["nodes"].values():
                for field in _SAVED_OUTPUT_PATH_FIELDS:
                    descriptor.pop(field, None)

        # Report unsupported keyed SpiralDB configurations before reporting missing
        # connectors, even if the caller supplies a connector for the affected slot.
        unreadable = [
            f"bindings.{slot_name}: {reason}"
            for slot_name in ("database", "result_database")
            if (reason := spiraldb_saved_config_refusal(bindings.get(slot_name)))
            is not None
        ]
        if unreadable:
            raise ValueError(f"{path}: " + "; ".join(unreadable) + ".")
        if repository_database is not None:
            if database is None:
                database = reuse_repository_database(
                    bindings.get("database"), repository_database
                )
            if result_database is None:
                result_database = reuse_repository_database(
                    bindings.get("result_database"), repository_database
                )

        # A connector is supplied by the user, never rebuilt from the file (ITL-1391):
        # refused before anything is rebuilt. Nothing of the saved configuration is
        # shown.
        missing: list[str] = []
        for slot_name, given in (
            ("database", database),
            ("result_database", result_database),
        ):
            kind = saved_connector_kind(bindings.get(slot_name))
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
        # A writable SpiralDB database and a plain SpiralDB connector read different
        # tables (ITL-1844).
        mismatched = [
            f"bindings.{slot_name}: {reason}"
            for slot_name, given in (
                ("database", database),
                ("result_database", result_database),
            )
            if (reason := spiraldb_writable_mismatch(bindings.get(slot_name), given))
            is not None
        ]
        if mismatched:
            raise ValueError(f"{path}: " + "; ".join(mismatched) + ".")

        # Reconstruct pipeline from embedded blueprint data
        with tempfile.NamedTemporaryFile(suffix=".json", delete=False, mode="w") as tmp:
            tmp_path = tmp.name
            _json.dump(pipeline_data, tmp)
        try:
            pipeline = Pipeline._load(tmp_path, restore_code=not read_only)  # pyright: ignore[reportPrivateUsage]  # shared blueprint loader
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
        saved_source_details: dict[str, str] = {}
        deferred_sources: dict[str, Callable[[], cp.StreamProtocol | str]] = {}
        unresolved_sources: dict[str, dict[str, Any]] = {}
        sources_by_config: dict[str, cp.StreamProtocol | None] = {}
        slot_positions = _source_slot_positions(slots)

        def rebuild_source(
            spec_name: str,
            config: dict[str, object],
            *,
            saved_config_to_warn: dict[str, object] | None = None,
        ) -> tuple[cp.StreamProtocol | None, Exception | None]:
            """Rebuild a slot under the reader's access and validate its live schema."""
            failure: Exception | None = None
            source: cp.StreamProtocol | None = None
            try:
                # Slots with equal saved configs share a rebuild. Storage credentials
                # are outside source identity: two live objects that differ only in
                # credentials already need distinct source IDs to be saved together.
                if reader_credentials_only:
                    # Connect only with the reader's own credentials.
                    refuse_saved_credentials(config)
                config_key = _json.dumps(config, sort_keys=True)
                if config_key not in sources_by_config:
                    # Reconstruction can pass the config to a custom source factory.
                    # Keep the original intact in case it needs to be saved again.
                    sources_by_config[config_key] = resolve_source_from_config(
                        deepcopy(config)
                    )
                source = sources_by_config[config_key]
            except Warning:
                # A warning treated as an error propagates (ITL-1331).
                raise
            except Exception as exc:
                if isinstance(exc, ReservedColumnNameError) and not reader_view:
                    raise
                failure = exc
            # A failed rebuild can leave a source or a nested source unbound.
            # Check what the saved config uses regardless of what was rebuilt.
            if saved_config_to_warn is not None:
                warn_saved_tags_as_data(saved_config_to_warn)
            if failure is None and source is not None:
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
                    return source, None
            if isinstance(failure, Warning):
                raise failure
            return None, failure

        load_directory = os.getcwd()

        def open_read_only_source(
            spec_name: str, config: dict[str, object]
        ) -> cp.StreamProtocol | str:
            """Resolve a requested reader and check it against already opened slots."""
            if published and reads_stored_operator_rows(config):
                # A publication's view never exposes operator rows, also through a
                # slot bound to an operator's stored results.
                return PUBLISHED_OPERATOR_ROWS_REASON
            # A relative path means what it meant at load, whatever the working
            # directory is when the reader is requested.
            with local_path_base(load_directory):
                source, failure = rebuild_source(spec_name, config)
            if source is None:
                if isinstance(failure, StoredSourceUnavailableError):
                    # A library-generated reason, safe to show: it says how to
                    # recover (a stored result on another S3 endpoint: rebind).
                    return str(failure)
                return source_rebuild_failure_reason(config, failure)
            try:
                require_consistent_sources(
                    (f"slot {name!r}", stream)
                    for name, stream in chain(sources.items(), ((spec_name, source),))
                )
            except InconsistentSourceError:
                return "the source conflicts with an already opened source"
            sources[spec_name] = source
            return source

        saved_source_configs = cast(
            "dict[str, dict[str, object]]",
            data.get("bindings", {}).get("sources", {}),
        )
        for spec_name, src_config in saved_source_configs.items():
            # Malformed saved metadata is a file error even for a deferred reader.
            try:
                require_tag_only_columns(src_config)
                DerivedSource.require_saved_source_id(src_config)
                if spec_name in slots:
                    slot = slots[spec_name]
                    check_source_config_binding(
                        src_config, slot.tag_schema.keys(), slot.data_schema.keys()
                    )
                check_saved_source_config(src_config)
                config = (
                    uncached_source_config(src_config) if reader_view else src_config
                )
            except InvalidStoredNodeError as exc:
                raise ValueError(f"source {spec_name!r}: {exc}") from None
            except ValueError as exc:
                raise ValueError(f"{path}: source {spec_name!r}: {exc}") from exc
            if read_only:
                if spec_name in slots:
                    saved_source_details[slots[spec_name].label] = (
                        saved_source_display_class(config)
                    )
                warn_saved_tags_as_data(src_config)
                deferred_sources[spec_name] = partial(
                    open_read_only_source, spec_name, config
                )
                continue

            source, failure = rebuild_source(
                spec_name, config, saved_config_to_warn=src_config
            )
            if source is not None:
                sources[spec_name] = source
                continue
            unresolved_sources[spec_name] = src_config
            if reader_view:
                reason = source_rebuild_failure_reason(config, failure)
                logger.info("Source slot %r is unavailable: %s.", spec_name, reason)
                continue
            slot_label = source_slot_label(
                spec_name,
                slot_positions.get(spec_name),
                default_name=src_config.get("source_name_given") is False,
            )
            if isinstance(failure, NotImplementedError) and _is_saved_job_backed_source(
                src_config
            ):
                logger.info(
                    "Source %s reads another job's stored results. Bind it again "
                    "using the upstream job's node.stored_source().",
                    slot_label,
                )
                continue
            if spec_name not in slots:
                remedy = "Check the source bindings in the saved job."
            elif slot_label.startswith("#"):
                remedy = (
                    "To read the source node itself, bind a source: "
                    "job.bind(sources={slot_name: source}). "
                    "Exact slot names are available in job.unbound_sources."
                )
            else:
                remedy = (
                    f"To read source node {slot_label} itself, bind a source: "
                    f"job.bind(sources={{{slot_label}: <source>}})."
                )
            if as_template and failure is not None:
                log = (
                    logger.info
                    if isinstance(failure, NotImplementedError)
                    else logger.warning
                )
                bind = (
                    "Bind the slot with job.bind(sources={slot_name: <source>}); "
                    "exact slot names are available in job.unbound_sources."
                    if slot_label.startswith("#") or spec_name not in slots
                    else f"Bind the slot with job.bind(sources={{{slot_label}: <source>}})."
                )
                log(
                    "Could not reconstruct %s (%s) from its saved config: %s. %s",
                    # A template numbers its slots on its own, not as the job it
                    # is added to does: a masked label shows no number.
                    "a source with a default name"
                    if slot_label.startswith("#")
                    else f"source {slot_label}",
                    saved_source_kind(src_config),
                    type(failure).__name__,
                    bind,
                )
            elif isinstance(failure, NotImplementedError):
                # In-memory source data is not saved with the job, by design.
                logger.info(
                    "Source %s (%s) keeps its data in memory and is not saved with the "
                    "job; the loaded job has no data for it. Stored function-node "
                    "results are still readable from the database. %s",
                    slot_label,
                    saved_source_kind(src_config),
                    remedy,
                )
            elif failure is not None:
                logger.warning(
                    "Could not reconstruct source %s (%s) from its saved config: %s. "
                    "Stored function-node results are still readable from the database. "
                    "%s",
                    slot_label,
                    saved_source_kind(src_config),
                    # Only stored-source errors carry a library-generated reason.
                    str(failure)
                    if isinstance(failure, StoredSourceUnavailableError)
                    else type(failure).__name__,
                    remedy,
                )

        require_consistent_sources(
            (f"slot {name!r}", source) for name, source in sources.items()
        )

        # Reconstruct database
        effective_database = database
        unresolved_database: dict[str, Any] | None = None
        if effective_database is None:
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
                    if reader_credentials_only:
                        # A reader connects with their own credentials only.
                        refuse_saved_credentials(store_config)
                    effective_database = resolve_database_from_config(
                        store_config, create_base_path=False
                    )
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
            result_config = bindings.get("result_database")
            if result_config is not None and not isinstance(result_config, dict):
                raise ValueError(f"{path}: bindings.result_database must be an object.")
            if result_config and read_only:
                # The function nodes need a live handle to their separate store.
                unresolved_result_database = result_config
            elif result_config and result_config.get("type") == "in_memory":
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
                    if reader_credentials_only:
                        refuse_saved_credentials(result_config)
                    effective_result_database = resolve_database_from_config(
                        result_config, create_base_path=False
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
        job._loaded = not as_template
        job._compiled_pipeline = pipeline
        # Mark compiled so save() / compiled_pipeline can be accessed.
        job._compiled = True

        # Populate _upstreams / _node_lut / _graph_edges / _hash_graph from pipeline.
        # The job is built by saved (capture) keys, then holds its nodes under the
        # loaded pipeline's graph keys (``legacy:`` and the saved key until ITL-1864).
        bp_map = pipeline._capture_keyed(pipeline._persistent_node_map)  # pyright: ignore[reportPrivateUsage]  # the loader reads the loaded pipeline
        job._upstreams = pipeline._capture_keyed(pipeline._upstreams)  # pyright: ignore[reportPrivateUsage]  # the loader reads the loaded pipeline
        job._node_lut = pipeline._capture_keyed(pipeline._node_lut)  # pyright: ignore[reportPrivateUsage]  # the loader reads the loaded pipeline
        job._graph_edges = pipeline._capture_keyed_edges()  # pyright: ignore[reportPrivateUsage]  # the loader reads the loaded pipeline
        job._hash_graph = pipeline._hash_graph.copy()

        # Populate _persistent_node_map with job-node instances for ALL node types,
        # keyed by the same hash keys as bp_map.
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

        job._sources = dict(sources)
        job._unresolved_sources = unresolved_sources
        if published and not read_only:
            job._publication_source_configs = saved_source_configs
        recording = data.get("recording", {})
        job._saved_direct_source_slots = set(recording.get("direct_source_slots", ()))
        job._saved_operator_invocation_labels = recording.get(
            "operator_invocation_labels", {}
        )

        # Extract the live (data-inclusive) content hashes saved at run time.
        # These are keyed by node label and used below to override the blueprint
        # hash stored in each function and operator node descriptor so that loaded stubs'
        # content_hash() matches the _node_content_hash column in the DB.
        run_block = {} if as_template else data.get("run", {})
        job._saved_run = None if as_template else run_block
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
            bp_map[downstream].label
            for key, slot in bp_map.items()
            if isinstance(slot, SourceNodeBase) and slot.name in unbound_slots
            for downstream in descendants(pipeline._hash_graph, key)
        }
        unrecorded = sorted(
            bp_node.label
            for bp_node in bp_map.values()
            if not as_template
            and isinstance(bp_node, (_FunctionNode, _OperatorNode, SideEffectNode))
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
        # The node hash each node's stored rows hold (ITL-2237); a node the file
        # does not list uses its own node hash.
        node_hashes: dict[str, str] = run_block.get("node_hashes", {})

        for node_hash, bp_node in bp_map.items():
            if isinstance(bp_node, _SourceNode):
                # Keeps the loaded slot's saved hashes and saved type texts (ITL-1138).
                sjn = SourceJobNode._from_loaded_slot(  # pyright: ignore[reportPrivateUsage]  # the loader is the one caller
                    bp_node,
                    bound_source=None if read_only else sources.get(bp_node.name),
                    default_source_name=(
                        unresolved_sources.get(bp_node.name, {}).get(
                            "source_name_given"
                        )
                        is False
                    ),
                    job_backed_binding=_is_saved_job_backed_source(
                        unresolved_sources.get(bp_node.name, {})
                    ),
                )
                sjn._slot_display_position = slot_positions[bp_node.name]  # pyright: ignore[reportPrivateUsage]  # keep the loader's numbering
                if read_only:
                    # The view leaves slots unbound; keep what a saved job-backed
                    # binding records for the dependency record of its results.
                    # A cache wrapper keeps its stored-result source nested.
                    sjn._saved_binding_dependencies = saved_source_dependencies(  # pyright: ignore[reportPrivateUsage]  # loader-owned slot metadata
                        cast(
                            "dict[str, Any]", saved_source_configs.get(bp_node.name, {})
                        )
                    )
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
                    function_pod=bp_node.producer,
                    job_node_hash=node_hashes.get(bp_node.label),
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
                    restore_cache_path=read_only and not published,
                    fresh_run=as_template,
                    excluded_from_publication=read_only and published,
                    job_node_hash=node_hashes.get(bp_node.label),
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
        bp_id_to_hash: dict[int, str] = {id(bp): h for h, bp in bp_map.items()}
        job._nodes = {
            label: job._persistent_node_map.get(
                bp_id_to_hash.get(id(bp_node), ""), bp_node
            )
            for label, bp_node in pipeline._nodes.items()
        }

        # Build job._node_graph as OrcaDAG[JobNode] from the job's own persistent
        # node map.  This makes job.dag consistent with the compiled-job path
        # (where compile() builds _node_graph from job nodes).
        # Callers needing blueprint nodes for rendering use job.pipeline.dag.
        # Stored views read the persistent nodes directly. Check for shadowed
        # steps if a load-only run builds an execution graph to fill live views.
        job._publish_graph_keys(pipeline._graph_key_of)  # pyright: ignore[reportPrivateUsage]  # the loaded pipeline's graph keys
        for key, node in job._persistent_node_map.items():
            if isinstance(node, SourceJobNode):
                job._sources_as_captured[key] = node.bound_source
                if (config := unresolved_sources.get(node.name)) is not None:
                    job._unrestored_sources[node.name] = config
        job._set_restored_node_owners()
        persistent = job._persistent_node_map
        job_dag: OrcaDAG = _checked_compiled_dag(
            persistent,
            (
                (persistent[u_hash], persistent[v_hash])
                for u_hash, v_hash in job._graph_edges
                if u_hash in persistent and v_hash in persistent
            ),
        )
        job._node_graph = job_dag

        if effective_database is not None:
            if reader_view:
                job._attach_database_views(
                    *job._database_views(effective_database, effective_result_database)
                )
            else:
                job._distribute_databases()

        job._attach_ephemeral_database()

        if read_only:
            saved_descriptors = {
                label: descriptor
                for descriptor in pipeline_data["nodes"].values()
                if (label := descriptor.get("label")) in job._nodes
            }
            return SourceOnlyPipelineJob._from_nodes(  # pyright: ignore[reportPrivateUsage]  # loader builds the view
                job.name,
                {label: job._nodes[label] for label in saved_descriptors},
                job_dag,
                {
                    label: descriptor["output_schema"]
                    for label, descriptor in saved_descriptors.items()
                },
                saved_source_details,
                deferred_sources,
            )

        # Restore run metadata (run_block was already parsed earlier in this method)
        status = run_block.get("status", "pending")
        if status in ("complete", "partial"):
            job._has_run = True
        if run_id := run_block.get("run_id"):
            job._run_id = run_id

        return job


def _template_step_identity(node: JobNode) -> tuple[str, str] | None:
    """Identify a step for reuse, including a saved descriptor without runnable code."""
    if isinstance(node, SourceJobNode):
        return None
    if (identity := defined_node_hash(node)) is not None:
        return "node", identity
    descriptor = getattr(node, "_descriptor", {})
    if isinstance(saved_identity := descriptor.get("content_hash"), str):
        return "saved", saved_identity
    return None


def _live_source_recipe(source: object) -> dict[str, Any] | None:
    """Return a live source's saved configuration, or ``None`` when it has none."""
    try:
        return cast("cp.SourceProtocol", source).to_config()
    except Warning:
        raise
    except Exception:
        return None


# The public members of a job that a marked job still answers (ITL-2210): they
# read no data and change neither the graph, the bindings nor the databases.
# ``set_active`` only (de)registers the tracker, which a recording block's exit
# needs; recording itself refuses. ``records_pipeline_steps`` answers a constant
# (ITL-2184). Class methods (``load``) use no job. Every other
# public method calls ``_refuse_use_if_interrupted`` (or ``_refuse_if_interrupted``)
# first; property getters are attribute reads.
PIPELINE_JOB_INSPECTION: frozenset[str] = frozenset(
    {
        "diagram",
        "is_active",
        "is_complete",
        "is_runnable",
        "records_pipeline_steps",
        "reset",
        "set_active",
    }
)


@dataclass(frozen=True, slots=True)
class _TemplateSourceAssignment:
    """Index a slot by identity before asking its source to serialize."""

    slot: SourceJobNode
    content_hash: str | None = None
    source_id: str | None = None
    keys: tuple[str, ...] | None = None
    saved_config: dict[str, Any] | None = None

    @classmethod
    def from_slot(
        cls, slot: SourceJobNode, saved: dict[str, Any] | None
    ) -> _TemplateSourceAssignment:
        """Read the live identity or use what the retained recipe records."""
        from orcapod.pipeline.serialization import (
            saved_source_identifiers,
            saved_source_key_columns,
        )

        source = slot.bound_source
        if source is not None:
            # A live source's resolved keys are authoritative; a source that cannot
            # resolve them (a restored cache over an unbound proxy) keeps its recipe's.
            source_id = source.source_id if isinstance(source, RootSource) else None
            keys = (
                source._resolved_key_columns  # pyright: ignore[reportPrivateUsage]  # same keys as source consistency
                if isinstance(source, RootSource)
                else None
            )
            if keys is None or source_id is None:
                recipe = saved if saved is not None else _live_source_recipe(source)
                if recipe is not None:
                    if source_id is None:
                        source_id = dict(saved_source_identifiers(recipe)).get(
                            "source_id"
                        )
                    if keys is None:
                        keys = saved_source_key_columns(recipe)
            return cls(slot, source.content_hash().to_string(), source_id, keys)
        if saved is None:
            return cls(slot)
        identifiers = dict(saved_source_identifiers(saved))
        return cls(
            slot,
            identifiers.get("content_hash"),
            identifiers.get("source_id"),
            saved_source_key_columns(saved),
            saved,
        )

    def configuration(self) -> dict[str, Any] | None:
        """Serialize a live source only when its assignment must be compared."""
        source = self.slot.bound_source
        if source is None:
            return self.saved_config
        try:
            if not hasattr(source, "to_config"):
                raise ValueError(
                    "the live source does not expose a saved configuration"
                )
            return cast("cp.SourceProtocol", source).to_config()
        except Warning:
            raise
        except Exception as exc:
            raise InconsistentSourceError(
                f"slot {self.slot.name!r} cannot compare its saved source configuration because {exc}"
            ) from exc


def _saved_template_definitions(blueprint: Pipeline) -> dict[str, dict[str, Any]]:
    """Index the same saved descriptors used when writing a pipeline."""
    definitions: dict[str, dict[str, Any]] = {}
    nodes = blueprint.nodes
    for descriptor in blueprint._saved_node_descriptors().values():  # pyright: ignore[reportPrivateUsage]  # compare the saved form
        label = cast(str, descriptor["label"])
        saved = getattr(nodes[label], "_descriptor", {})
        definitions[label] = {**descriptor, **saved, "config": descriptor["config"]}
    return definitions


def _different_template_fields(
    existing: dict[str, Any],
    incoming: dict[str, Any],
    existing_node: JobNode,
    incoming_node: JobNode,
) -> list[str]:
    """Compare saved settings independently of labels and serialized graph keys."""
    from orcapod.pipeline.serialization import OPERATOR_INPUTS_KEY

    keys = (
        (existing.keys() | incoming.keys())
        - _SAVED_OUTPUT_PATH_FIELDS
        - {
            "label",
            "content_hash",
            "bindings",
            "run",
            "run_id",
            "status",
            "unbound_sources",
            "node_job_content_hashes",
            "node_hashes",
            "expected_rows",
            OPERATOR_INPUTS_KEY,
        }
    )
    missing = object()
    differences = [
        key for key in keys if existing.get(key, missing) != incoming.get(key, missing)
    ]
    if OPERATOR_INPUTS_KEY in existing or OPERATOR_INPUTS_KEY in incoming:
        if not _same_template_inputs(existing_node, incoming_node):
            differences.append(OPERATOR_INPUTS_KEY)
    return sorted(differences)


def _same_template_inputs(existing: JobNode, incoming: JobNode) -> bool:
    """Compare resolved inputs using the same symmetry as structural identity."""
    existing_inputs = existing.upstreams
    incoming_inputs = incoming.upstreams
    if tuple(map(id, existing_inputs)) == tuple(map(id, incoming_inputs)):
        return True
    if isinstance(existing, OperatorJobNode) and isinstance(incoming, OperatorJobNode):
        if (existing_pod := existing.producer) is not None and (
            incoming_pod := incoming.producer
        ) is not None:
            return argument_occurrences(
                existing_pod, existing_inputs
            ) == argument_occurrences(incoming_pod, incoming_inputs)
    return False


def _checked_compiled_dag(
    nodes: Mapping[str, Any], edges: Iterable[tuple[Any, Any]]
) -> CompiledDAG[Any]:
    """A compiled DAG of *nodes*, their node hashes checked once (ITL-1848).

    Reads each node's node hash once, refuses two distinct nodes with one node hash
    before anything is built, then builds the DAG without reading them again (a
    vertex-by-vertex ``add_node`` reads every held vertex's node hash each time).

    Args:
        nodes: The vertices by key, in insertion order.
        edges: The edges, as pairs of vertices among *nodes*.

    Raises:
        InconsistentSourceError: If two distinct nodes share one node hash.
    """
    unique: dict[str, Any] = {}
    seen: set[int] = set()
    for key, node in nodes.items():
        if id(node) not in seen:
            seen.add(id(node))
            unique[key] = node
    PipelineJob._require_one_node_per_graph_key(  # pyright: ignore[reportPrivateUsage]  # the one uniqueness rule
        unique, {key: defined_node_hash(node) for key, node in unique.items()}
    )
    return CompiledDAG._from_checked(unique.values(), edges)  # pyright: ignore[reportPrivateUsage]  # node hashes checked just above
