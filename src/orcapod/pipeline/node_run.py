"""``node.run()`` of a job node: run it and the job nodes it depends on (ITL-1095).

Developer, November 13, 2026: "given that the initially loaded job is empty, I think it's
fair that node.run will cascade node.run on all nodes it depends on recursively.
Critically, node.run(load_only=True) would trigger the upstream node.run also with
load_only=True." And: "if it's not stale, it shouldn't even trigger a run and simply
return what's in the stream cached already."

The cascade is ``job.run()`` restricted to the node's dependencies, on the synchronous
orchestrator: a dependency that holds a current run is not run again (its rows feed the
nodes after it), every other one runs once, in dependency order, and the run ends with
the commit ``job.run()`` makes.
"""

from __future__ import annotations

import contextlib
import logging
from collections import deque
from collections.abc import Callable, Hashable, Iterable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, TypeVar

from orcapod.core.database_writes import (
    DatabaseWrites,
    collect_database_writes,
    shared_database_queue,
)
from orcapod.core.pod_result_databases import pod_result_databases, result_cache_owners
from orcapod.errors import (
    CachedSourceChangedRowError,
    OrcapodDatabaseError,
    OrcapodDatabaseWriteError,
    live_input_cycle_error,
)
from orcapod.pipeline.restrictions import restrictions_in_force, source_name
from orcapod.pipeline.result import StreamsOnRead
from orcapod.pipeline.run_summary import (
    RunCountingObserver,
    RunSummary,
    UnboundSlot,
    run_node_summaries,
    source_slot_label,
)
from orcapod.utils.database_errors import flush_best_effort

if TYPE_CHECKING:
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.pipeline.dag import OrcaDAG
    from orcapod.protocols.database_protocols import ArrowDatabaseProtocol

DEFAULT_COMMIT_EVERY_ROWS = 100
logger = logging.getLogger(__name__)
_Node = TypeVar("_Node", bound=Hashable)


def refuse_interrupted_job_install(node: Any) -> None:
    """Refuse a node's run while its job's databases are not on every node.

    A bind that changes the job's databases, or a compile, interrupted before
    every node it reached received them, leaves the job refusing to run until a
    bind completes (developer decision, ITL-2122); a node's run is refused the
    same way, and so is the run of a node that would run such a job's nodes as
    its dependencies. A node outside any job runs as before.

    Args:
        node: The job node whose ``run()`` is called.

    Raises:
        RuntimeError: As ``PipelineJob.run`` raises in that state.
    """
    for job_node in _job_nodes_under([node]):
        job_ref = getattr(job_node, "_pipeline_job", None) or getattr(
            job_node, "_binding_owner", None
        )
        job = job_ref() if job_ref is not None else None
        refuse = getattr(job, "_refuse_interrupted_install", None)
        if refuse is not None:
            refuse("run")


def refuse_ephemeral_steps_that_store(node: Any) -> None:
    """Refuse a node's run when an ephemeral step it reaches would store results.

    Checks ``node`` and every job node it depends on, as ``PipelineJob.run`` checks
    the whole job (``require_ephemeral_steps_store_nothing``, ITL-2184).

    Args:
        node: The job node whose ``run()`` is called.

    Raises:
        ValueError: As ``require_ephemeral_steps_store_nothing`` raises.
    """
    from orcapod.core.nodes.function_node import require_ephemeral_steps_store_nothing

    require_ephemeral_steps_store_nothing(_job_nodes_under([node]))


def excluded_by_unbound_sources(
    graph: OrcaDAG[_Node], unbound: Iterable[_Node]
) -> set[_Node]:
    """Find the unbound source vertices and every vertex that depends on one."""
    excluded = set(unbound)
    for node in graph.topological_sort():
        if any(parent in excluded for parent in graph.predecessors(node)):
            excluded.add(node)
    return excluded


def unbound_slots(nodes: Iterable[Any]) -> tuple[UnboundSlot, ...]:
    """Capture missing bindings in graph order, using the job's slot numbers."""
    from orcapod.core.nodes.source_node import SourceJobNode

    slots: dict[str, UnboundSlot] = {}
    position = 0
    for node in nodes:
        if not isinstance(node, SourceJobNode):
            continue
        position += 1
        if node.bound_source is None and node.name not in slots:
            slots[node.name] = UnboundSlot(
                node.name,
                source_slot_label(
                    node.name,
                    node._slot_display_position or position,  # pyright: ignore[reportPrivateUsage]  # standalone slots have no job number
                    default_name=node._default_source_name,  # pyright: ignore[reportPrivateUsage]  # reporting uses the slot's binding metadata
                ),
                node._job_backed_binding,  # pyright: ignore[reportPrivateUsage]  # reporting uses the slot's binding metadata
            )
    return tuple(slots.values())


def _is_job_node(stream: Any) -> bool:
    """Whether ``stream`` is a node of a job (as opposed to a stream outside any job)."""
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.core.nodes.staleness import RunHoldingNode
    from orcapod.side_effects import SideEffectJobNode

    return isinstance(stream, (RunHoldingNode, SideEffectJobNode, SourceJobNode))


def depends_on_job_nodes(node: Any) -> bool:
    """Whether any direct input of ``node`` is a job node.

    A node built directly over streams outside a job (a source, a pod's stream) has
    nothing to run first: its ``run()`` reads its input as it always has.
    """
    return any(_is_job_node(upstream) for upstream in node.upstreams)


def _streams_read_by(node: Any) -> Iterator[Any]:
    """Yield the streams outside a job that a run of ``node`` reads.

    The node's inputs, the stream bound to a source slot among them, and, through every
    stream outside a job, that stream's own inputs and the inputs a source reads live
    (``live_source_inputs``, a wrapper's such as a ``CachedSource``'s). A job node
    other than a source slot is not entered: the run reads the rows the node holds
    (none if it has not run in this process). Nor are the ``upstreams`` of an
    ``ArrowTableStream``: reading it reads only the table it holds, whatever they name
    (ITL-1121).

    Args:
        node: A job node; for a source slot, its bound stream is what it reads.
    """
    from orcapod.core.nodes.source_node import SourceJobNode

    start = [node.bound_source] if isinstance(node, SourceJobNode) else node.upstreams
    yield from _streams_reached(start)


def _streams_reached(start: Iterable[Any]) -> Iterator[Any]:
    """Yield the streams outside a job read through ``start`` (``_streams_read_by``)."""
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.core.streams.arrow_table_stream import ArrowTableStream

    pending: list[Any] = list(start)
    seen: list[Any] = []
    while pending:
        stream = pending.pop()
        if stream is None or any(stream is other for other in seen):
            continue
        seen.append(stream)
        if isinstance(stream, SourceJobNode):
            pending.append(stream.bound_source)
            continue
        if _is_job_node(stream):
            continue
        yield stream
        pending.extend(getattr(stream, "live_source_inputs", None) or ())
        if not isinstance(stream, ArrowTableStream):
            pending.extend(getattr(stream, "upstreams", ()))


def _unloadable(stream: Any) -> str | None:
    """What a stream outside a job does when read that a load-only run cannot, or
    ``None`` when a load-only run can read it."""
    from orcapod.core.function_pod import FunctionPodStream
    from orcapod.side_effects import SideEffectNode, SideEffectPodStream

    # A SideEffectJobNode is a job node: the walks never yield one.
    if isinstance(stream, (SideEffectPodStream, SideEffectNode)):
        return (
            "a side-effect pod's stream outside a job, which delivers its side "
            "effects when it is read, and a load-only run delivers nothing"
        )
    if isinstance(stream, FunctionPodStream):
        return (
            "a function pod's stream outside a job, which computes when it is "
            "read, and a load-only run computes nothing"
        )
    return None


def refuse_unloadable_source_checks(streams: Iterable[Any]) -> None:
    """Refuse a load-only run whose source check would read an input which computes or
    delivers when it is read.

    A run checks every source feeding it (``check_sources``) before it plans, and a
    source that reads another stream live (``live_source_inputs``: a ``CachedSource``
    over a source that reads a function pod's stream) reads that input when checked.
    So a load-only run is refused, as ``refuse_unloadable_inputs`` refuses a node,
    before a write scope opens, a source is checked or anything is written.

    Args:
        streams: The nodes of the run, or the node whose ``run()`` it is.

    Raises:
        ValueError: If a source the run checks would read such a stream.
    """
    for source in run_sources(streams):
        for upstream in _streams_reached(
            getattr(source, "live_source_inputs", None) or ()
        ):
            what = _unloadable(upstream)
            if what is not None:
                raise ValueError(
                    f"A load-only run cannot check source {source_name(source)!r}: "
                    f"its input {upstream.label!r} is {what}. Build the pod inside "
                    "the job, or run without load_only."
                )


def refuse_unloadable_inputs(node: Any) -> None:
    """Refuse a load-only run of ``node`` that would read an input which computes or
    delivers when it is read.

    A load-only run computes, delivers and writes nothing (ITL-1095), so it reads only
    job nodes, sources and streams that neither compute nor deliver (developer,
    November 14, 2026: "Refuse is consistent"; ITL-1121). Outside a job, a function
    pod's stream (``FunctionPodStream``, a cached pod's included) computes its rows when
    read, and a side-effect pod's stream (``SideEffectPodStream``) or node
    (``SideEffectNode``, the blueprint a ``Pipeline`` records) delivers its side
    effects. Such a stream is refused before anything is read, whether it is an input of
    ``node``, bound to a source slot, or read through another stream outside a job (an
    operator's stream over it, a source reading it live).

    Args:
        node: A job node a load-only run would run or read.

    Raises:
        ValueError: If a run of ``node`` would read such a stream.
    """
    for upstream in _streams_read_by(node):
        what = _unloadable(upstream)
        if what is None:
            continue
        raise ValueError(
            f"A load-only run cannot run node {node.label!r}: its input "
            f"{upstream.label!r} is {what}. Build the pod inside the job, or run "
            "without load_only."
        )


def _databases(nodes: Iterable[Any]) -> list[ArrowDatabaseProtocol]:
    """The distinct databases the given nodes write to, each node's results first.

    A function node's result database comes before its pipeline database, so the
    end-of-run commit stores results before the records that point at them (ITL-919),
    also when the results are in a separate database (ITL-1408).
    """
    found: list[ArrowDatabaseProtocol] = []
    seen: set[int] = set()
    for node in nodes:
        pipeline_database = getattr(node, "_pipeline_database", None)
        cached_pod = getattr(node, "_cached_function_pod", None)
        result_database = getattr(cached_pod, "result_database", None)
        for database in (result_database, pipeline_database):
            if database is not None and id(database) not in seen:
                seen.add(id(database))
                found.append(database)
    return found


def _require_storable_result_paths(stream: Any) -> None:
    """Refuse a function pod stream or function job node whose result table paths are
    deeper than their databases allow (ITL-1871).

    Every result database the stream's or node's own pods write
    is checked; the caller names the stream or node. Nothing is read or written.

    Raises:
        ValueError: If a result table's path is deeper than its database allows.
    """
    from orcapod.contexts.stored import require_storable_record_path

    for owner in result_cache_owners(
        getattr(stream, "_function_pod", None),
        getattr(stream, "_ephemeral_cached_pod", None),
    ):
        database = getattr(owner, "result_database", None)
        if database is None:
            continue
        require_storable_record_path(
            database,
            lambda: getattr(owner, "record_path"),  # noqa: B009, B023  # dynamic cache owner, called at once
        )


def _job_name(node: Any) -> str:
    """The name of the job ``node`` belongs to: its pipeline database's location."""
    database = getattr(node, "_pipeline_database", None)
    base_path: tuple[str, ...] = getattr(database, "base_path", ())
    return "/".join(base_path)


def clear_run_rows(nodes: Iterable[Any]) -> None:
    """Drop the rows of a run whose end-of-run commit failed from every node it filled.

    A run that raised defines no rows (ITL-1093): each function and operator job node of
    the run is cleared (not run, stale) before the commit's error propagates. What was
    committed stays stored. A load-only run writes nothing, so its commit has nothing
    to fail on.

    Args:
        nodes: The nodes of the run.
    """
    from orcapod.core.nodes.staleness import RunHoldingNode

    for node in nodes:
        if isinstance(node, RunHoldingNode):
            node.clear_cache()  # pyright: ignore[reportAttributeAccessIssue]  # every RunHoldingNode is a job node with clear_cache


def run_sources(streams: Iterable[Any]) -> list[Any]:
    """The distinct sources that feed ``streams``, in the order first met.

    A ``SourceJobNode`` gives its bound source; a root source is itself; any other
    stream is followed through its ``upstreams``. A bound stream that is not a root
    source (a pod's stream bound to a slot) is followed the same way.

    Args:
        streams: The nodes of a run, or the node whose ``run()`` it is.

    Returns:
        Every ``RootSource`` met, once each.
    """
    return [source for source, _ in _run_sources_with_slots(streams)]


def _run_sources_with_slots(streams: Iterable[Any]) -> list[tuple[Any, str | None]]:
    """Remember the first receiving slot for each source's check diagnostics."""
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.core.sources.base import RootSource

    found: list[tuple[Any, str | None]] = []
    visited: list[Any] = []
    pending: list[tuple[Any, str | None]] = [(stream, None) for stream in streams]
    while pending:
        stream, slot = pending.pop(0)
        if any(stream is seen for seen in visited):
            continue
        visited.append(stream)
        if isinstance(stream, SourceJobNode):
            if stream.bound_source is not None:
                pending.append((stream.bound_source, stream.name))
        elif isinstance(stream, RootSource):
            found.append((stream, slot))
        else:
            pending.extend(
                (upstream, slot) for upstream in getattr(stream, "upstreams", ())
            )
    return found


def _source_side_streams(
    streams: Iterable[Any], *, load_only: bool
) -> list[tuple[Any, bool]]:
    """What feeds ``streams`` from outside the job's nodes, through bound sources,
    wrapped sources and streams, each with whether a run reads its pods.

    A run checks every source it finds (``check_sources``), so the cache of every
    ``CachedSource`` met is written. A function pod stream a run reads (a stream
    built outside the job and bound to a slot, or passed into a step) computes, and
    writes its pod's caches, when the run reads it. Behind an ``ArrowTableStream`` no
    pod is read: the table holds its rows, whatever its ``upstreams`` name (ITL-1121).
    A load-only run reads no function pod stream (``refuse_unloadable_inputs`` refuses
    one). A job node's own pods are not counted here (``write_scope_databases``). Each
    stream is visited at most twice, behind a table and not (linear in the size of the
    graph).

    Returns:
        Each stream met (job nodes' bound sources in place of the nodes) and whether
        a run reads its pods, in the order met.
    """
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.core.streams.arrow_table_stream import ArrowTableStream

    found: list[tuple[Any, bool]] = []
    visited: set[tuple[int, bool]] = set()
    pending: deque[tuple[Any, bool]] = deque((stream, False) for stream in streams)
    while pending:
        stream, behind_table = pending.popleft()
        if (id(stream), behind_table) in visited:
            continue
        visited.add((id(stream), behind_table))
        if isinstance(stream, SourceJobNode):
            if stream.bound_source is not None:
                pending.append((stream.bound_source, behind_table))
            continue
        reads_pods = not load_only and not behind_table and not _is_job_node(stream)
        found.append((stream, reads_pods))
        behind = behind_table or isinstance(stream, ArrowTableStream)
        inputs = getattr(stream, "live_source_inputs", None)
        pending.extend((each, behind) for each in inputs or ())
        pending.extend((each, behind) for each in getattr(stream, "upstreams", ()))
    return found


def _source_side_databases(
    streams: Iterable[Any], *, load_only: bool, source_streams: list[Any] | None
) -> list[Any]:
    """The databases written by what feeds ``streams`` from outside the job's nodes
    (``_source_side_streams``): the cache of every ``CachedSource`` and the result
    databases of every function pod stream a run reads. Collect those live pod streams
    in ``source_streams`` when provided.
    """
    from orcapod.core.function_pod import FunctionPodStream
    from orcapod.core.sources.cached_source import CachedSource

    found: list[Any] = []
    for stream, reads_pods in _source_side_streams(streams, load_only=load_only):
        if isinstance(stream, CachedSource):
            found.append(stream._cache_database)  # pyright: ignore[reportPrivateUsage]  # the database the run may write
        if reads_pods:
            found.extend(db for db in pod_result_databases(stream) if db is not None)
            if source_streams is not None and isinstance(stream, FunctionPodStream):
                source_streams.append(stream)
    return found


def preflight_run_writes(streams: Sequence[Any], *, load_only: bool) -> None:
    """Refuse a run that would write a table its database cannot store, before it opens
    a write scope, checks a source or writes anything (ITL-1871).

    Whatever the backends, and whether or not a writable SpiralDB connector exists:
    every cache table of a ``CachedSource`` the run checks
    (``CachedSource.require_storable_cache``) and every result table of a function pod
    stream outside the job the run reads (``_require_storable_result_paths``), found by
    the walk the write scopes use (``_source_side_streams``), and, for a full run, the
    result tables of every job node's own pods (``function_pod(result_database=)``,
    ``pod_cache_database``, an ephemeral result database): a job checks them when it
    attaches its databases (``require_storable_tables``), a job node built on its own
    only here. Nothing is read or written.

    Args:
        streams: The nodes of the run, or the node whose ``run()`` it is.
        load_only: Whether the run is load-only.

    Raises:
        ValueError: If a table's path is deeper than its database allows, naming the
            cached source, stream or node.
        UnstorableColumnError: If a writable SpiralDB cache cannot store a column.
    """
    from orcapod.core.sources.cached_source import CachedSource

    if not load_only:
        # A job node's pods are also checked when a job attaches its databases, but a
        # job node built on its own (no pipeline, no ephemeral database) never is.
        for node in _job_nodes_under(streams):
            try:
                _require_storable_result_paths(node)
            except ValueError as exc:
                raise ValueError(f"Node {node.label!r}: {exc}") from exc
    for stream, reads_pods in _source_side_streams(streams, load_only=load_only):
        if isinstance(stream, CachedSource):
            stream.require_storable_cache()
        if reads_pods:
            try:
                _require_storable_result_paths(stream)
            except ValueError as exc:
                raise ValueError(f"Stream {stream.label!r}: {exc}") from exc


def _job_nodes_under(targets: Iterable[Any]) -> list[Any]:
    """Every job node among ``targets`` and the job nodes they depend on, once each.

    One walk shared by all targets (linear in the size of the graph).
    """
    found: list[Any] = []
    visited: set[int] = set()
    pending = list(targets)
    while pending:
        node = pending.pop()
        if id(node) in visited:
            continue
        visited.add(id(node))
        if not _is_job_node(node):
            continue
        found.append(node)
        pending.extend(getattr(node, "upstreams", ()))
    return found


def write_scope_databases(
    streams: Sequence[Any],
    *,
    load_only: bool,
    databases: Iterable[Any] = (),
    source_streams: list[Any] | None = None,
) -> list[Any]:
    """The databases a run may write, for its write scopes (``database_write_scope``).

    A full run may write ``databases`` (a job's database and result database), the
    databases of the job nodes in ``streams`` and of every job node they depend on
    (a function pod's own result databases included), and what feeds them from
    outside the job's nodes: the cache of every ``CachedSource`` and the result
    databases of a function pod stream bound to a slot (``_source_side_databases``).
    A load-only run writes none of the nodes' databases; it may still write a cached
    source's cache, which takes in new rows when checked or read (it refuses a
    function pod stream). Each node is visited once.

    Args:
        streams: The nodes of the run, or the node whose ``run()`` it is.
        load_only: Whether the run is load-only.
        databases: The job's own databases, for a full run.
        source_streams: If provided, collect the live pod streams the job reads.

    Returns:
        The databases, in the order met (repeats are left to ``database_writes``).
    """
    written: list[Any] = []
    if not load_only:
        written.extend(databases)
        nodes = _job_nodes_under(streams)
        written.extend(_databases(nodes))
        # A function pod's own result databases are written on a cache miss too.
        written.extend(
            db for node in nodes for db in pod_result_databases(node) if db is not None
        )
    written.extend(
        _source_side_databases(
            streams, load_only=load_only, source_streams=source_streams
        )
    )
    return written


def database_write_scope(
    streams: Sequence[Any],
    *,
    load_only: bool,
    databases: Iterable[Any] = (),
) -> AbstractContextManager[None]:
    """The write scopes a run holds on the writable SpiralDB databases it may write.

    The run may write the databases ``write_scope_databases`` lists. Entered before the
    run checks its sources (``spiraldb_keyed.write_scope.database_writes``). A load-only run
    whose source check would read an input that computes or delivers is refused first
    (``refuse_unloadable_source_checks``). When no writable
    SpiralDB connector exists in the process, no run can write one: nothing is walked
    for scopes and the scope holds nothing. Either way, the run's preflight first
    refuses a table its database cannot store (``preflight_run_writes``).

    Args:
        streams: The nodes of the run, or the node whose ``run()`` it is.
        load_only: Whether the run is load-only.
        databases: The job's own databases, for a full run.

    Returns:
        The context manager that holds the scopes.

    Raises:
        ValueError: As ``refuse_unloadable_source_checks``, for a load-only run; as
            ``preflight_run_writes``.
        UnstorableColumnError: As ``preflight_run_writes``.
    """
    from orcapod.databases.spiraldb_keyed.writable_registry import (
        any_writable_connector,
    )

    if load_only:
        # Reject inputs that compute or deliver before opening scopes or checking
        # sources, including when they are reached through a source's live inputs.
        refuse_unloadable_source_checks(streams)
    # The run's preflight, whatever the backends (ITL-1871), before a scope is opened.
    preflight_run_writes(streams, load_only=load_only)
    if not any_writable_connector():
        return contextlib.nullcontext()
    from orcapod.databases.spiraldb_keyed.write_scope import database_writes

    source_streams: list[Any] = []
    written = write_scope_databases(
        streams, load_only=load_only, databases=databases, source_streams=source_streams
    )
    return database_writes(written, source_streams=source_streams)


def check_sources(streams: Iterable[Any]) -> tuple[str, ...]:
    """Ask each source feeding ``streams`` once whether its data changed (ITL-1102).

    Called at the start of a run, before the state rule decides which nodes run: a
    source that found new data has moved its modified time, so the nodes below it are
    stale. A changed cached row refuses the run (ITL-1396). Other check failures
    issue one ``SourceCheckFailedWarning`` (developer, November 14, 2026) naming
    the source, its slot when known, and the error at the user's line on every run.
    The run proceeds with the data the source holds (a ``PollingSource`` that a run
    reads is polled again by that read, and a poll that fails then raises: ITL-1139).

    Args:
        streams: The nodes of the run, or the node whose ``run()`` it is.

    Returns:
        The source ids of the sources that could not be checked, in the order met.
    """
    import sys

    from orcapod.contexts.stored import reading_source_slot
    from orcapod.errors import SourceCheckFailedWarning
    from orcapod.utils.warning_utils import outside_orcapod_stacklevel, warn_at_frame

    unchecked: list[str] = []
    for source, slot in _run_sources_with_slots(streams):
        try:
            with reading_source_slot(slot):
                source.check_for_new_data()
        except CachedSourceChangedRowError:
            raise
        except Exception as exc:
            name = source_name(source)
            unchecked.append(name)
            receiving = f" (receiving slot {slot!r})" if slot is not None else ""
            # Shown at the user's line that started the run, at every run, as
            # RowFailuresWarning is: the next run's failure is never hidden.
            caller = sys._getframe(outside_orcapod_stacklevel() - 1)  # pyright: ignore[reportPrivateUsage]  # as the warnings module does
            warn_at_frame(
                f"Source {name!r} could not be checked for new data{receiving}: "
                f"{type(exc).__name__}: {str(exc).rstrip('.')}. The run proceeds "
                "with the data the source already holds.",
                SourceCheckFailedWarning,
                caller,
            )
    return tuple(unchecked)


def _rows_on_read(rows: Sequence[Any], node: Any) -> Any:
    """A held node's output: its rows, built where a successor reads them (``RowsOnRead``)."""
    from orcapod.core.operators.static_output_pod import rows_on_read

    return rows_on_read(rows, node)


def missing_function_results_error(nodes: Sequence[FunctionJobNode]) -> RuntimeError:
    """Describe read-only nodes that have inputs requiring computation."""
    names = ", ".join(node.unavailable_function for node in nodes)
    return RuntimeError(
        f"Cannot compute missing results for read-only nodes: {names}. "
        "Use run(load_only=True) to skip inputs without stored results."
    )


@dataclass(frozen=True)
class RunPlan:
    """What a run does with each node of its graph (ITL-1095).

    Attributes:
        dag: The nodes the run touches: those it runs, and the predecessors that feed
            them (a source slot is read; any other one is held).
        held: The output stream of each held node of ``dag``: of its current run, or
            of a stream outside the job; it feeds the nodes after it as if the node had
            just run (the sync orchestrator). Built when read (``RowsOnRead``).
        held_rows: The rows of each held node, as the plan took them; ``held`` is
            built from them. The async orchestrator sends them (it carries rows until
            ITL-1347 stage 5).
        to_run: The nodes the run runs, in dependency order.
        held_counts: Every node of the whole graph that holds a current run, with its
            row count, for the summary.
    """

    dag: Any
    held: Mapping[Any, Any]
    to_run: list[Any]
    held_counts: dict[Any, int]
    held_rows: dict[Any, list[Any]]


def plan_run(graph: Any, *, load_only: bool, outside: Sequence[Any] = ()) -> RunPlan:
    """Choose the nodes a run runs: the state rule of every job node's run (ITL-1095).

    A node that holds a current run (``holds_current_run``) is not run; a source slot
    is read only when a node that runs reads it; a stream outside the job
    (``outside``) is read for the nodes it feeds; every other node runs. The same plan
    serves ``job.run()`` (its whole graph) and ``node.run()`` (the node and what it
    depends on). A load-only plan refuses, before reading anything, a node to run whose
    input computes or delivers when read (``refuse_unloadable_inputs``). A full run
    checks read-only functions whose input rows can be read during planning.

    Args:
        graph: The run's node graph (``topological_sort``, ``predecessors``).
        load_only: Whether the run is load-only (a node filled by a load-only run is
            current only for one).
        outside: Streams of ``graph`` that are not job nodes.

    Returns:
        The plan.

    Raises:
        ValueError: As ``refuse_unloadable_inputs``, for a load-only run.
        RuntimeError: If a read-only function has an input with no stored result.
    """
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.core.nodes.staleness import RunHoldingNode
    from orcapod.pipeline.dag import OrcaDAG

    order = list(graph.topological_sort())

    def is_outside(node: Any) -> bool:
        """Whether ``node`` is one of the ``outside`` streams: by identity, not by
        equality (two equal streams are still two inputs)."""
        return any(node is other for other in outside)

    def is_current(node: Any) -> bool:
        """Whether ``node`` holds a run this run need not redo (it is held)."""
        return isinstance(node, RunHoldingNode) and node.holds_current_run(
            load_only=load_only
        )

    def is_source(node: Any) -> bool:
        """Whether ``node`` is a source slot: read when a node that runs reads it."""
        return isinstance(node, SourceJobNode)

    current = [node for node in order if is_current(node)]
    to_run = [
        node
        for node in order
        if not is_source(node)
        and not is_outside(node)
        and not any(node is c for c in current)
    ]
    if load_only:
        # Refused before any stream is read below: a load-only run cannot read an
        # input that computes or delivers (ITL-1121).
        for node in to_run:
            refuse_unloadable_inputs(node)
    included: list[Any] = []
    for node in order:
        feeds_a_run = any(
            any(successor is r for r in to_run) for successor in graph.successors(node)
        )
        if any(node is r for r in to_run) or feeds_a_run:
            included.append(node)
    dag: OrcaDAG[Any] = OrcaDAG()
    for node in included:
        dag.add_node(node)
    for node in to_run:
        for upstream in graph.predecessors(node):
            dag.add_edge(upstream, node)
    # A held node's output stream: what the sync orchestrator built from its rows for
    # the nodes after it, exactly (ITL-1347, stage 2).
    held_rows = {
        node: list(node.iter_data())
        for node in included
        if not any(node is r for r in to_run) and not is_source(node)
    }
    if not load_only:
        _require_known_function_results(to_run, held_rows)
    # The rows main held, built where a successor reads them (``RowsOnRead``,
    # ``at_edge``), never while planning; an async run reads only the rows.
    # The plan keeps no output it handed out (``keep=False``): the orchestrator drops
    # each once the node's successors ran.
    held = StreamsOnRead(held_rows, _rows_on_read, keep=False)
    # Counted from what each node holds: iterating an operator's rows would build a
    # (Tag, Data) pair per row only to count them (ITL-1351).
    held_counts = {node: node.held_row_count() for node in current}
    return RunPlan(dag, held, to_run, held_counts, held_rows)


def _require_known_function_results(
    nodes: Sequence[Any], held_rows: Mapping[Any, list[Any]]
) -> None:
    """Refuse read-only nodes with missing results among already readable inputs."""
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.core.sources.cached_source import CachedSource
    from orcapod.pipeline.serialization import LoadStatus

    missing: list[FunctionJobNode] = []
    for node in nodes:
        if (
            not isinstance(node, FunctionJobNode)
            or node.load_status != LoadStatus.READ_ONLY
        ):
            continue
        (upstream,) = node.upstreams
        if upstream in held_rows:
            rows = held_rows[upstream]
        elif isinstance(upstream, SourceJobNode) and all(
            _unloadable(stream) is None and not isinstance(stream, CachedSource)
            for stream in _streams_read_by(node)
        ):
            # Cached sources may ingest on a consuming read, so leave those to execution.
            rows = upstream.iter_data()
        else:
            continue
        if node.has_missing_stored_results(rows):
            missing.append(node)
    if missing:
        raise missing_function_results_error(missing)


def commit_run(databases: Sequence[ArrowDatabaseProtocol], ran: Sequence[Any]) -> None:
    """Commit a run's writes at its end; a failed commit clears the nodes that ran.

    A run whose commit failed did not complete, so no node it ran holds its rows
    (ITL-1095); nodes it held keep the rows of their earlier run.

    Raises:
        OrcapodDatabaseError: The commit's own database error.
        OrcapodDatabaseWriteError: If committing failed for another reason.
    """
    for database in databases:
        try:
            database.flush()
        except OrcapodDatabaseError:
            clear_run_rows(ran)
            raise
        except Exception as exc:
            clear_run_rows(ran)
            raise OrcapodDatabaseWriteError(database.base_path, flush=True) from exc
        except BaseException:
            # An interruption during the commit leaves its outcome unknown too.
            clear_run_rows(ran)
            raise
    try:
        prepare_committed_runs(ran).publish()
    except BaseException:
        clear_run_rows(ran)
        raise


class RunPublication:
    """Publish a committed run's selectors and metadata as one transition."""

    def __init__(self) -> None:
        self.invalidations: list[Callable[[], None]] = []
        self._changes: list[
            tuple[dict[str, object], dict[str, object], dict[str, object]]
        ] = []

    def stage(self, target: object, /, **updates: object) -> None:
        """Remember a run state change and the values it replaces."""
        state: dict[str, object] = vars(target)
        previous = {key: state[key] for key in updates if key in state}
        self._changes.append((state, updates, previous))

    def publish(self) -> None:
        """Invalidate dependent identities and install all values, or restore them."""
        # Hash and path preparation can cache identities. Invalidate them only once
        # preparation is complete, before changing any selector.
        for invalidate in self.invalidations:
            invalidate()
        try:
            for state, updates, _ in self._changes:
                state.update(updates)
        except BaseException:
            # Only plain attribute dictionaries are changed during installation.
            for state, updates, previous in self._changes:
                state.update(previous)
                for key in updates.keys() - previous.keys():
                    _ = state.pop(key, None)
            raise


def prepare_committed_runs(nodes: Sequence[object]) -> RunPublication:
    """Prepare stored selectors for the nodes whose full run committed."""
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.core.nodes.operator_node import OperatorJobNode

    publication = RunPublication()
    for node in nodes:
        if isinstance(node, (FunctionJobNode, OperatorJobNode)):
            node._stage_committed_run(publication)  # pyright: ignore[reportPrivateUsage]  # shared commit bookkeeping
    return publication


def batches_node_commits(node: Any) -> bool:
    """Whether a node run (a job node's ``run()``, outside ``job.run()``) commits this
    node's writes in batches; the one place this is decided.

    A function job node with a pipeline database and without an invocation context
    batches when every store it commits to is a writable SpiralDB database or an
    ``InMemoryArrowDatabase``, and at least one is a writable SpiralDB
    database. Each SpiralDB append is a service request, and an in-memory store has
    no reader outside the process. Every other node keeps committing after every row.
    A Delta, SQL, PostgreSQL or read-only store anywhere among its databases keeps
    its rows visible to another reader as each is stored.

    Args:
        node: A node the run executes.

    Returns:
        Whether to run it inside ``FunctionJobNode._batched_commits``.
    """
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.databases.extension_aware_database import unwrap_database_views
    from orcapod.databases.in_memory_databases import InMemoryArrowDatabase
    from orcapod.databases.spiraldb_keyed.writable_registry import (
        any_writable_connector,
    )
    from orcapod.databases.spiraldb_keyed.write_scope import writable_connectors

    if not isinstance(node, FunctionJobNode) or not any_writable_connector():
        return False
    if node._pipeline_database is None:  # pyright: ignore[reportPrivateUsage]  # batched commits publish pipeline records
        return False
    if node._delivers_side_effects:  # pyright: ignore[reportPrivateUsage]  # the run sets the commit cadence
        return False
    databases = node._committed_databases()  # pyright: ignore[reportPrivateUsage]  # the run sets the commit cadence
    spiral = [bool(writable_connectors([database])) for database in databases]
    return any(spiral) and all(
        is_spiral or isinstance(unwrap_database_views(database), InMemoryArrowDatabase)
        for database, is_spiral in zip(databases, spiral)
    )


@contextlib.contextmanager
def batch_node_commits(nodes: Sequence[Any], *, load_only: bool) -> Iterator[None]:
    """Commit in batches the writes of the nodes ``batches_node_commits`` names.

    Failed appends can retry in order. On interruption, withdraw still-pending
    function writes from this run before relinquishing the write scope.

    Args:
        nodes: The nodes the run executes.
        load_only: Whether the run is load-only: it writes nothing, so nothing is
            batched.
    """
    batched = (
        [] if load_only else [node for node in nodes if batches_node_commits(node)]
    )
    if not batched:
        yield
        return
    writes = DatabaseWrites(
        (),
        shared_queue=shared_database_queue,
        supports_enrollment=lambda _: True,
        retry_log_queues=(),
    )
    with contextlib.ExitStack() as stack:
        for node in batched:
            stack.enter_context(
                node._batched_commits(  # pyright: ignore[reportPrivateUsage]  # the run sets the commit cadence
                    DEFAULT_COMMIT_EVERY_ROWS, results_in_order=True
                )
            )
        stack.enter_context(collect_database_writes(writes))
        try:
            yield
        except BaseException as error:
            if not isinstance(error, Exception):
                writes.withdraw_pending_function_writes()
            raise


def run_with_dependencies(
    target: Any, *, load_only: bool, unchecked_sources: Sequence[str] = ()
) -> RunSummary:
    """Run ``target`` and every job node it depends on that holds no current run.

    The dependencies are found through ``upstreams``; the plan (``plan_run``) is the
    one ``job.run()`` makes over the job: a dependency that holds a current run is not
    run and its rows feed the nodes after it, a stream outside the job is read, every
    other node runs once, in dependency order, on the ``SyncPipelineOrchestrator``
    (error policy ``"continue"``). The run ends with a commit of every database it wrote
    to, also, best-effort, when it fails; a load-only run commits nothing (it writes
    nothing, and pending writes of others stay pending). A run that raises leaves no
    node it ran holding rows.

    Args:
        target: The job node whose ``run()`` this is.
        load_only: Whether to load stored results only.
        unchecked_sources: The sources the caller's start-of-run check could not
            check (``check_sources``), for the summary.

    Returns:
        The run's summary, one entry per function node of the graph.

    Raises:
        OrcapodDatabaseWriteError: If committing the run's writes failed.
        ValueError: For a load-only run, if a node it would run reads an input that
            computes or delivers when read (``refuse_unloadable_inputs``); nothing has run then.
    """
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.pipeline.dag import OrcaDAG
    from orcapod.pipeline.sync_orchestrator import SyncPipelineOrchestrator

    graph: OrcaDAG[Any] = OrcaDAG()
    active: set[int] = set()
    seen: set[int] = set()
    outside: list[Any] = []

    def visit(node: Any) -> None:
        """Add ``node`` and what it depends on, up to the sources of the job."""
        key = id(node)
        if key in active:
            raise live_input_cycle_error()
        if key in seen:
            return
        seen.add(key)
        graph.add_node(node)
        if isinstance(node, SourceJobNode):
            return
        if not _is_job_node(node):
            outside.append(node)
            return
        active.add(key)
        for upstream in node.upstreams:
            visit(upstream)
            graph.add_edge(upstream, node)
        active.remove(key)

    visit(target)
    slots = unbound_slots(graph.nodes())
    skipped_nodes: tuple[str, ...] = ()
    if slots:
        excluded = excluded_by_unbound_sources(
            graph,
            (
                node
                for node in graph.nodes()
                if isinstance(node, SourceJobNode) and node.bound_source is None
            ),
        )
        skipped_nodes = tuple(
            sorted(
                node.label for node in excluded if not isinstance(node, SourceJobNode)
            )
        )
        runnable: OrcaDAG[Any] = OrcaDAG()
        for node in graph.nodes():
            if node not in excluded:
                runnable.add_node(node)
        for parent, child in graph.edges():
            if parent not in excluded and child not in excluded:
                runnable.add_edge(parent, child)
        graph = runnable
    plan = plan_run(graph, load_only=load_only, outside=outside)
    databases = _databases(plan.to_run)
    counter = RunCountingObserver()
    try:
        with batch_node_commits(plan.to_run, load_only=load_only):
            _ = SyncPipelineOrchestrator().run(
                plan.dag, observer=counter, load_only=load_only, held=plan.held
            )
    except BaseException as run_error:
        if isinstance(run_error, Exception) and not load_only:
            # Commit the writes that succeeded before the failure, as job.run() does;
            # a load-only run writes nothing, so it commits nothing (ITL-1095).
            flush_best_effort(run_error, *databases)
        # A run that raised leaves no node it ran holding rows: whether their writes
        # were committed is unknown.
        clear_run_rows(plan.to_run)
        raise
    if not load_only:
        commit_run(databases, plan.to_run)
    summary = RunSummary(
        _job_name(target),
        run_node_summaries(graph, counter, held=plan.held_counts),
        load_only=load_only,
        target=target.label,
        unchecked_sources=unchecked_sources,
        unbound_slots=slots,
        skipped_nodes=skipped_nodes,
        ran_nothing=not plan.to_run,
        restricted_sources=restrictions_in_force(graph.nodes()),
    )
    if message := summary.unbound_sources_message():
        logger.warning("%s", message)
    return summary
