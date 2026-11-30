"""Async pipeline orchestrator for push-based channel execution.

Walks a compiled pipeline's node graph and launches all nodes concurrently
via ``asyncio.TaskGroup``, wiring them together with bounded channels.
Uses TypeGuard dispatch with tightened per-type async_execute signatures.
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import functools
import logging
import threading
import uuid
import warnings
from collections import defaultdict
from collections.abc import Callable, Coroutine
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, Literal, TypeVar

from orcapod.channels import BroadcastChannel, Channel
from orcapod.errors import (
    OrcapodDatabaseError,
    OrcapodDatabaseWriteError,
    TypeIdentityError,
)
from orcapod.core.output_bindings import capture_output_bindings
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.pipeline.result import OrchestratorResult, StreamsOnRead
from orcapod.utils.database_errors import keep_database_error
from orcapod.protocols.node_protocols import (
    is_function_node,
    is_operator_node,
    is_side_effect_function_node,
    is_side_effect_node,
    is_source_node,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

    from orcapod.channels import WritableChannel
    from orcapod.pipeline.dag import GraphProtocol
    from orcapod.protocols.core_protocols import (
        DataProtocol,
        TagProtocol,
    )
    from orcapod.protocols.observability_protocols import ExecutionObserverProtocol

logger = logging.getLogger(__name__)

_T = TypeVar("_T")

# How often a caller waiting for a run on its own thread checks for an interrupt.
_INTERRUPT_CHECK_SECONDS = 0.1


class AsyncPipelineOrchestrator:
    """Execute a compiled pipeline asynchronously using channels.

    After compilation, the orchestrator:

    1. Walks the node graph in topological order.
    2. Creates bounded channels (or broadcast channels for fan-out)
       between connected nodes.
    3. Launches every node's ``async_execute`` concurrently via
       ``asyncio.TaskGroup``, using TypeGuard dispatch for per-type
       signatures.

    Args:
        buffer_size: Channel buffer size. Defaults to 64.
    """

    def __init__(
        self,
        buffer_size: int = 64,
        error_policy: Literal["continue", "fail_fast"] = "continue",
    ) -> None:
        self._buffer_size = buffer_size
        self._error_policy: Literal["continue", "fail_fast"] = error_policy

    def run(
        self,
        graph: "GraphProtocol[Any]",
        *,
        observer: ExecutionObserverProtocol | None = None,
        materialize_results: bool = True,
        run_id: str | None = None,
        pipeline_uri: str = "",
        load_only: bool = False,
        held_rows: Mapping[Any, list[tuple[TagProtocol, DataProtocol]]] | None = None,
    ) -> OrchestratorResult:
        """Synchronous entry point — runs the async pipeline to completion.

        Without a running event loop on the calling thread (a script), the run uses
        ``asyncio.run``. With one (a Jupyter kernel, or a call from async code), the
        same coroutine runs to completion on a separate thread with its own event loop
        while the caller waits, so the call works the same in both places. The caller's
        loop is blocked until the run ends; async code should await ``run_async``
        instead. A ``KeyboardInterrupt`` while waiting (the notebook's interrupt button)
        cancels the run, waits for the functions still running to return, and is
        re-raised. A second interrupt during that wait returns at once, with a
        ``RuntimeWarning`` naming the nodes whose functions have not returned; when they
        do, nothing more is written to the database.

        Args:
            graph: A ``GraphProtocol`` DAG with GraphNode objects as vertices.
            observer: Optional execution observer forwarded to nodes.
            materialize_results: If True, collect all node outputs into
                the result. If False, return empty node_outputs.
            run_id: Optional run identifier.  If not provided, a UUID is
                generated automatically.
            pipeline_uri: Opaque URI string identifying this pipeline run
                (e.g. ``"my_pipeline@a1b2c3d4e5f6a1b2"``).  Forwarded
                verbatim to ``observer.on_run_start``.

        Returns:
            OrchestratorResult with node outputs.
        """
        try:
            _ = asyncio.get_running_loop()
        except RuntimeError:
            loop_running = False
        else:
            loop_running = True
        # Run outside the handler, so the run's own errors carry no context from it.
        if not loop_running:
            return asyncio.run(
                self._run_async(
                    graph,
                    materialize_results,
                    observer=observer,
                    run_id=run_id,
                    pipeline_uri=pipeline_uri,
                    load_only=load_only,
                    held_rows=held_rows,
                )
            )

        from orcapod.pipeline.composite_observer import CompositeObserver

        rows_in_flight = _RowsInFlight(_async_function_labels(graph))
        watched: Any = (
            rows_in_flight
            if observer is None
            else CompositeObserver(observer, rows_in_flight)
        )

        def make_run() -> Coroutine[Any, Any, OrchestratorResult]:
            """Build the run's coroutine, observed for rows still in flight."""
            return self._run_async(
                graph,
                materialize_results,
                observer=watched,
                run_id=run_id,
                pipeline_uri=pipeline_uri,
                load_only=load_only,
                held_rows=held_rows,
            )

        return _run_on_own_thread(make_run, rows_in_flight)

    async def run_async(
        self,
        graph: "GraphProtocol[Any]",
        *,
        observer: ExecutionObserverProtocol | None = None,
        materialize_results: bool = True,
        run_id: str | None = None,
        pipeline_uri: str = "",
        load_only: bool = False,
        held_rows: Mapping[Any, list[tuple[TagProtocol, DataProtocol]]] | None = None,
    ) -> OrchestratorResult:
        """Async entry point for callers already inside an event loop.

        Args:
            graph: A ``GraphProtocol`` DAG with GraphNode objects as vertices.
            observer: Optional execution observer forwarded to nodes.
            materialize_results: If True, collect all node outputs.
            run_id: Optional run identifier.  If not provided, a UUID is
                generated automatically.
            pipeline_uri: Opaque URI string identifying this pipeline run.
                Forwarded verbatim to ``observer.on_run_start``.
            load_only: As for ``SyncPipelineOrchestrator.run``.
            held_rows: Nodes not run, with the rows of their current run as the run's
                plan took them (``RunPlan.held_rows``): those rows feed their
                successors. The async path carries rows until ITL-1347 stage 5.

        Returns:
            OrchestratorResult with node outputs.
        """
        return await self._run_async(
            graph,
            materialize_results,
            observer=observer,
            run_id=run_id,
            pipeline_uri=pipeline_uri,
            load_only=load_only,
            held_rows=held_rows,
        )

    async def _run_async(
        self,
        graph: "GraphProtocol[Any]",
        materialize_results: bool,
        *,
        observer: ExecutionObserverProtocol | None = None,
        run_id: str | None = None,
        pipeline_uri: str = "",
        load_only: bool = False,
        held_rows: Mapping[Any, list[tuple[TagProtocol, DataProtocol]]] | None = None,
    ) -> OrchestratorResult:
        """Core async logic: wire channels, launch tasks, collect results."""
        from orcapod.core.nodes.operator_node import ordered_operator_inputs
        from orcapod.core.operators.static_output_pod import (
            rows_on_read,
        )
        from orcapod.pipeline.observer import NoOpObserver

        run_id = run_id or str(uuid.uuid4())
        effective_observer = observer if observer is not None else NoOpObserver()
        effective_observer.on_run_start(run_id, pipeline_uri=pipeline_uri)

        topo_order: list[Any] = []
        database_error: OrcapodDatabaseError | TypeIdentityError | None = None
        # id of each exception a node raised -> that node's label.
        failed_nodes: dict[int, str] = {}
        # The build of a stream handed on as rows (``RowsOnRead``) runs on one reader
        # thread, one at a time as on the sync path. A source node read off the event
        # loop (a SpiralDB scan, ``_reads_off_the_loop``) has a thread of its own, as
        # on the row route (``_read_off_the_loop``). A read still running when the run
        # stops (cancelled or failed) ends on its thread and its result is dropped;
        # nothing waits for it.
        reader = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="orcapod-table-read"
        )
        try:
            topo_order = list(graph.topological_sort())
            buf = self._buffer_size

            # Build edge maps
            in_edges: dict[Any, list[Any]] = defaultdict(list)
            for upstream_node, downstream_node in graph.edges():
                in_edges[downstream_node].append(upstream_node)
            out_edges: dict[Any, list[tuple[Any, int]]] = defaultdict(list)
            for node, predecessors in in_edges.items():
                if is_operator_node(node):
                    predecessors = in_edges[node] = ordered_operator_inputs(
                        node, predecessors
                    )
                for position, upstream in enumerate(predecessors):
                    out_edges[upstream].append((node, position))

            # Source nodes and operator nodes over them hand on their output stream,
            # an Arrow table, as on the sync path (ITL-1800); every other node moves
            # rows over channels.
            table_route = _table_route(
                topo_order, in_edges, held_rows if held_rows is not None else {}
            )
            table_outputs: dict[Any, asyncio.Future[StreamProtocol | None]] = {
                node: asyncio.get_running_loop().create_future() for node in table_route
            }

            # Create a row channel for each edge into a node that reads rows
            node_output_channels: dict[Any, Channel | BroadcastChannel] = {}
            edge_readers: dict[tuple[Any, int], Any] = {}

            for node, downstreams in out_edges.items():
                row_downstreams = [d for d in downstreams if d[0] not in table_route]
                if not row_downstreams:
                    continue
                if len(row_downstreams) == 1:
                    ch = Channel(buffer_size=buf)
                    node_output_channels[node] = ch
                    edge_readers[row_downstreams[0]] = ch.reader
                else:
                    bch = BroadcastChannel(buffer_size=buf)
                    node_output_channels[node] = bch
                    for ds in row_downstreams:
                        edge_readers[ds] = bch.add_reader()

            # Terminal nodes of the row route need sink channels
            terminal_channels: list[Channel] = []
            for node in topo_order:
                if node not in node_output_channels and node not in table_route:
                    ch = Channel(buffer_size=buf)
                    node_output_channels[node] = ch
                    terminal_channels.append(ch)

            # Result collection: the rows a row-route node sends, or the output
            # stream of a table-route node.
            collectors: dict[Any, Any] = {}
            bindings_at_collection = {}
            if materialize_results:
                for node in topo_order:
                    collectors[node] = _TableOutput() if node in table_route else []
                    bindings_at_collection[id(node)] = capture_output_bindings(node)

            def collected_output(rows: Any, node: StreamProtocol) -> StreamProtocol:
                if isinstance(rows, _TableOutput):
                    return rows.stream()
                return rows_on_read(
                    rows, node, bindings=bindings_at_collection[id(node)]
                )

            # Launch all nodes concurrently
            async with asyncio.TaskGroup() as tg:
                for node in topo_order:
                    if node in table_route:
                        channel = node_output_channels.get(node)
                        _start_node(
                            tg,
                            failed_nodes,
                            node,
                            _run_table_node(
                                node,
                                [table_outputs[p] for p in in_edges.get(node, [])],
                                table_outputs[node],
                                None if channel is None else channel.writer,
                                collectors.get(node),
                                reader,
                                observer=effective_observer,
                                load_only=load_only,
                            ),
                        )
                        continue

                    writer = node_output_channels[node].writer

                    if materialize_results:
                        collector = collectors[node]
                        writer = _CollectingWriter(writer, collector)

                    if held_rows is not None and node in held_rows:
                        # Not run: the rows of its current run feed its successors. Its
                        # own inputs are read and discarded, so no producer blocks on
                        # a channel nobody reads.
                        for position in range(len(in_edges.get(node, []))):
                            tg.create_task(_drain(edge_readers[(node, position)]))
                        _start_node(
                            tg,
                            failed_nodes,
                            node,
                            # The rows the plan took (ITL-1347, stage 5 changes it).
                            _send_held(held_rows[node], writer),
                        )
                    elif is_source_node(node):
                        _start_node(
                            tg,
                            failed_nodes,
                            node,
                            node.async_execute(writer, observer=effective_observer),
                        )
                    elif is_function_node(node) or is_side_effect_function_node(node):
                        predecessors = in_edges.get(node, [])
                        if len(predecessors) != 1:
                            raise ValueError(
                                f"FunctionNode expects exactly 1 upstream, got {len(predecessors)}"
                            )
                        input_reader = edge_readers[(node, 0)]
                        _start_node(
                            tg,
                            failed_nodes,
                            node,
                            node.async_execute(
                                input_reader,
                                writer,
                                observer=effective_observer,
                                error_policy=self._error_policy,
                                run_id=run_id,
                                load_only=load_only,
                            ),
                        )
                    elif is_operator_node(node):
                        predecessors = in_edges.get(node, [])
                        input_readers = [
                            edge_readers[(node, position)]
                            for position in range(len(predecessors))
                        ]
                        _start_node(
                            tg,
                            failed_nodes,
                            node,
                            node.async_execute(
                                input_readers,
                                writer,
                                observer=effective_observer,
                                load_only=load_only,
                            ),
                        )
                    elif is_side_effect_node(node):
                        predecessors = in_edges.get(node, [])
                        if not predecessors:
                            raise ValueError(
                                "SideEffectNode expects exactly 1 upstream, got 0"
                            )
                        input_reader = edge_readers[(node, 0)]
                        # In a load-only run the node passes its rows on and delivers
                        # nothing.
                        _start_node(
                            tg,
                            failed_nodes,
                            node,
                            node.async_execute(
                                [input_reader],
                                writer,
                                observer=effective_observer,
                                run_id=run_id,
                                load_only=load_only,
                            ),
                        )
                    else:
                        raise TypeError(
                            f"Unknown node type: {getattr(node, 'node_type', None)!r}"
                        )

                # Drain terminal channels concurrently
                for ch in terminal_channels:
                    tg.create_task(ch.reader.collect())

            return OrchestratorResult(
                node_outputs=(
                    StreamsOnRead(collectors, collected_output)
                    if materialize_results
                    else {}
                )
            )
        except ExceptionGroup as group:
            # A failed database read or write stops the run. Raise it on its own, as the
            # sync orchestrator does, rather than inside the TaskGroup's exception
            # group.
            database_error = _single_database_error(group, topo_order)
            if database_error is not None:
                raise database_error
            # A stored row that cannot be decoded as its class stops the run too,
            # raised on its own as the sync orchestrator raises it (ITL-881).
            identity_errors = [
                exc for exc in _leaves(group) if isinstance(exc, TypeIdentityError)
            ]
            if identity_errors:
                database_error = identity_errors[0]
                raise database_error
            # Any other failure is raised on its own too, as the sync orchestrator
            # raises it: a row's error under fail_fast, a side effect's delivery error.
            raise _single_failure(group, topo_order, failed_nodes)
        finally:
            reader.shutdown(wait=False, cancel_futures=True)
            # A failing on_run_end must not replace a failed database read or write.
            with keep_database_error(database_error, "Observer on_run_end"):
                effective_observer.on_run_end(run_id)


def _run_on_own_thread(
    make_run: Callable[[], Coroutine[Any, Any, _T]], rows_in_flight: _RowsInFlight
) -> _T:
    """Run a coroutine to completion on a new thread with its own event loop.

    For a caller whose thread already runs an event loop, where ``asyncio.run`` is
    refused. The caller blocks until the run ends and gets its result, or its exception
    unchanged. The thread runs in a copy of the caller's context variables.

    A first ``KeyboardInterrupt`` in the caller (the notebook's interrupt button)
    cancels the run and waits for it to stop: a function already running on the loop's
    thread pool cannot be interrupted, so the wait lasts until it returns. A second
    interrupt during that wait returns control at once: it warns that a function has
    not returned yet, naming the nodes with rows in flight, and is raised. The cancelled
    run never resumes, so when that function returns nothing more is written.

    Args:
        make_run: Builds the coroutine; called on the new thread, and not at all when
            the caller is interrupted before the thread starts it.
        rows_in_flight: Observes the run, to name in the warning the nodes whose
            functions have not returned.

    Returns:
        What the coroutine returned.
    """
    loop = asyncio.new_event_loop()
    # Guards the hand-over between caller and thread: once the caller has cancelled,
    # the thread does not start the run; once the thread has started it, the caller
    # cancels the task.
    state_lock = threading.Lock()
    cancelled = threading.Event()
    tasks: list[asyncio.Task[_T]] = []
    finished = threading.Event()
    results: list[_T] = []
    errors: list[BaseException] = []

    def run_loop() -> None:
        """Run the coroutine on this thread's loop, unless the caller cancelled first."""
        asyncio.set_event_loop(loop)
        try:
            with state_lock:
                if cancelled.is_set():
                    return
                task = loop.create_task(make_run())
                tasks.append(task)
            results.append(loop.run_until_complete(task))
        except BaseException as exc:  # noqa: BLE001  # handed to the waiting caller
            errors.append(exc)
        finally:
            try:
                _cancel_leftover_tasks(loop)
                loop.run_until_complete(loop.shutdown_asyncgens())
                loop.run_until_complete(loop.shutdown_default_executor())
            finally:
                asyncio.set_event_loop(None)
                loop.close()
                finished.set()

    context = contextvars.copy_context()
    thread = threading.Thread(
        target=context.run, args=(run_loop,), name="orcapod-async-run", daemon=True
    )
    try:
        thread.start()
        _wait_until(finished)
    except KeyboardInterrupt:
        with state_lock:
            cancelled.set()
            started = tasks[0] if tasks else None
        if started is not None:
            # The loop may have closed after the run ended on its own.
            with contextlib.suppress(RuntimeError):
                _ = loop.call_soon_threadsafe(started.cancel)
            try:
                _wait_until(finished)
            except KeyboardInterrupt:
                _warn_function_still_running(
                    rows_in_flight.labels(), rows_in_flight.async_labels
                )
                raise
        raise
    if errors:
        raise errors[0]
    return results[0]


def _cancel_leftover_tasks(loop: asyncio.AbstractEventLoop) -> None:
    """Cancel the tasks still pending on ``loop`` and let them finish, as ``asyncio.run`` does.

    A task a pod started and left running would otherwise lose its cancellation
    cleanup when the loop closes.

    Args:
        loop: The bridge thread's loop, no longer running.
    """
    leftover = asyncio.all_tasks(loop)
    if not leftover:
        return
    for task in leftover:
        _ = task.cancel()
    _ = loop.run_until_complete(asyncio.gather(*leftover, return_exceptions=True))


def _wait_until(event: threading.Event) -> None:
    """Block until ``event`` is set, letting a ``KeyboardInterrupt`` through.

    Waits on an event, not ``Thread.join``: on Python 3.12 an interrupt inside join
    marks a thread that is still running as stopped. Waits in short slices, so a pending
    interrupt is raised between them even when the signal reached another thread.

    Args:
        event: The event to wait for.
    """
    while not event.wait(_INTERRUPT_CHECK_SECONDS):
        pass


def _warn_function_still_running(
    labels: list[str], async_labels: frozenset[str]
) -> None:
    """Warn that a cancelled run's function has not returned, naming its nodes.

    A sync function runs on the loop's thread pool: the run is already cancelled, so
    when it returns nothing more is written. An async function that has not returned is
    blocking the loop's own thread, so the cancellation cannot run until it returns, and
    rows already in progress may still be stored then.

    Args:
        labels: The nodes with rows whose function has not returned.
        async_labels: The nodes whose function is an async function.
    """
    blocking = [label for label in labels if label in async_labels]
    if blocking:
        message = (
            f"The run was cancelled, but an async function in {_nodes(blocking)} is "
            "blocking the event loop and has not returned yet. When it returns, rows "
            "already in progress may still be stored before the run stops. To stop it "
            "now, restart the kernel (or end the process)."
        )
    else:
        which = f"a function in {_nodes(labels)}" if labels else "a function"
        message = (
            f"The run was cancelled, but {which} has not returned yet. Nothing more "
            "will be written to the database when it does. To stop it, restart the kernel "
            "(or end the process)."
        )
    # Shown every time, whatever filters hide repeated warnings.
    with warnings.catch_warnings():
        warnings.simplefilter("always", RuntimeWarning)
        warnings.warn(message, RuntimeWarning, stacklevel=2)


def _nodes(labels: list[str]) -> str:
    """``node 'a'`` or ``nodes 'a', 'b'``."""
    names = ", ".join(repr(label) for label in labels)
    return f"node {names}" if len(labels) == 1 else f"nodes {names}"


def _async_function_labels(graph: GraphProtocol[Any]) -> frozenset[str]:
    """The labels of the graph's function nodes whose function is an async function.

    Args:
        graph: The run's graph.

    Returns:
        The labels.
    """
    labels: set[str] = set()
    for node in graph.nodes():
        label: str = node.label
        if not (is_function_node(node) or is_side_effect_function_node(node)):
            continue
        # Only a Python data function has a kind; a loaded node has no pod.
        data_function = getattr(getattr(node, "producer", None), "data_function", None)
        if getattr(data_function, "is_async", False) is True:
            labels.add(label)
    return frozenset(labels)


class _RowsInFlight:
    """Observes a run: per node label, the rows started whose function has not returned.

    Rows already handed to the thread pool but not started are cancelled without an
    end event, so a node can count rows that were only queued. Every contextualized copy
    is this observer itself. Hooks may be called from several threads, so the counts are
    updated under a lock.

    Attributes:
        async_labels: The nodes whose function is an async function.
    """

    def __init__(self, async_labels: frozenset[str]) -> None:
        """Start with no rows in flight.

        Args:
            async_labels: The nodes whose function is an async function.
        """
        self.async_labels: frozenset[str] = async_labels
        self._lock: threading.Lock = threading.Lock()
        self._open: dict[str, int] = {}

    def labels(self) -> list[str]:
        """The nodes with rows in flight, in the order their first row started.

        Returns:
            The node labels.
        """
        with self._lock:
            return [label for label, n in self._open.items() if n > 0]

    def _change(self, node_label: str, delta: int) -> None:
        """Add ``delta`` to the rows in flight of ``node_label``."""
        with self._lock:
            self._open[node_label] = self._open.get(node_label, 0) + delta

    def contextualize(self, *identity_path: str) -> _RowsInFlight:
        """Return this observer: rows are keyed by node label."""
        return self

    def on_run_start(self, run_id: str, pipeline_uri: str = "") -> None:
        """Nothing to track."""

    def on_run_end(self, run_id: str) -> None:
        """Nothing to track."""

    def on_node_start(
        self, node_label: str, node_hash: str, tag_schema: Any = None
    ) -> None:
        """Nothing to track."""

    def on_node_end(self, node_label: str, node_hash: str) -> None:
        """Nothing to track."""

    def on_data_start(self, node_label: str, tag: Any, data: Any) -> None:
        """A row's function starts."""
        self._change(node_label, 1)

    def on_data_end(
        self,
        node_label: str,
        tag: Any,
        input_data: Any,
        output_data: Any,
        cached: bool,
    ) -> None:
        """A row's function returned (or its result came from the database)."""
        self._change(node_label, -1)

    def on_data_crash(
        self, node_label: str, tag: Any, data: Any, error: Exception
    ) -> None:
        """A row's function raised."""
        self._change(node_label, -1)

    def create_data_logger(self, tag: Any, data: Any) -> Any:
        """No logging of its own."""
        from orcapod.pipeline.observer import NoOpLogger

        return NoOpLogger()


async def _drain(reader: Any) -> None:
    """Read ``reader`` to its end, keeping nothing."""
    async for _ in reader:
        pass


async def _send_held(
    rows: list[tuple[TagProtocol, DataProtocol]],
    writer: WritableChannel[tuple[TagProtocol, DataProtocol]],
) -> None:
    """Send the rows of a node the run holds rather than runs, then close."""
    try:
        for row in rows:
            await writer.send(row)
    finally:
        await writer.close()


def _table_route(
    topo_order: list[Any],
    in_edges: Mapping[Any, list[Any]],
    held: Mapping[Any, Any],
) -> set[Any]:
    """The nodes that run as on the sync path and hand on their output stream (ITL-1800).

    A source node whose bound source's async read is its sync rows
    (``_reads_a_snapshot``; not a ``PollingSource``, which keeps streaming), unless
    the run holds it, and an operator node whose every input is such a node. Each runs its
    ``execute`` over its inputs' output streams, exactly as the sync orchestrator
    runs it, so its output is the sync path's, and no row is made between them. A
    node that reads rows (a function or side-effect node, an operator over one, a
    held node) gets the rows of that stream, as the sync path reads them.

    Args:
        topo_order: The run's nodes in topological order.
        in_edges: Each node's predecessors, an operator's in its inputs' order.
        held: The nodes the run holds rather than runs.

    Returns:
        The nodes of the table route.
    """
    route: set[Any] = set()
    for node in topo_order:
        if node in held:
            continue
        if is_source_node(node):
            if _reads_a_snapshot(node):
                route.add(node)
        elif is_operator_node(node):
            predecessors = in_edges.get(node, [])
            if predecessors and all(p in route for p in predecessors):
                route.add(node)
    return route


def _reads_a_snapshot(node: Any) -> bool:
    """Whether a source node's async read gives exactly its sync rows.

    True when its bound source's ``async_iter_data`` is marked
    ``async_read_is_iter_data``, or when nothing is bound (both reads raise). A
    source that streams new rows while read asynchronously (``PollingSource``), or
    decides when its rows arrive, keeps its async read.

    Args:
        node: A source node.

    Returns:
        Whether the node may run as on the sync path.
    """
    from orcapod.core.streams.base import reads_iter_data_when_async

    bound = getattr(node, "bound_source", None)
    return bound is None or reads_iter_data_when_async(bound)


def _reads_off_the_loop(node: Any) -> bool:
    """Whether a table-route source node's bound source reads off the event loop.

    True when its bound source overrides ``async_iter_data`` (a SpiralDB table, which
    reads each batch on a reader thread): the row route read it off the loop, so the
    table route runs its ``execute`` on a reader thread of its own
    (``_read_off_the_loop``). A source with the
    ``StreamBase`` default async read was read on the loop and still is, so the order
    of the run's observer events stays the row route's.

    Args:
        node: A table-route source node.

    Returns:
        Whether its ``execute`` runs on a reader thread of its own.
    """
    from orcapod.core.streams.base import StreamBase

    bound = getattr(node, "bound_source", None)
    if bound is None:
        return False
    read = getattr(type(bound), "async_iter_data", None)
    return read is not StreamBase.async_iter_data


class _TableOutput:
    """The output stream a table-route node handed on, kept for the run's result."""

    def __init__(self) -> None:
        self._stream: StreamProtocol | None = None

    def keep(self, stream: StreamProtocol) -> None:
        """Keep the node's output stream."""
        self._stream = stream

    def stream(self) -> StreamProtocol:
        """The node's output stream.

        Raises:
            RuntimeError: If the node handed on no output (it did not complete).
        """
        if self._stream is None:
            raise RuntimeError("The node did not complete; it has no output.")
        return self._stream


async def _off_loop(
    reader: ThreadPoolExecutor, call: Callable[..., _T], *args: Any
) -> _T:
    """Run ``call(*args)`` on ``reader``, in a copy of the caller's context variables.

    Cancelling the caller stops its wait at once. A call already running cannot be
    interrupted: it is marked cancelled (``read_cancellation``), so a read that pulls
    batches asks for none after the one in flight, and its result is dropped.

    Args:
        reader: The thread to run it on.
        call: What to run.
        *args: Its arguments.

    Returns:
        What ``call`` returned.
    """
    from orcapod.utils.read_cancellation import watch_for_cancellation

    cancelled = threading.Event()
    context = contextvars.copy_context()
    context.run(watch_for_cancellation, cancelled)
    try:
        return await asyncio.get_running_loop().run_in_executor(
            reader, functools.partial(context.run, call, *args)
        )
    except asyncio.CancelledError:
        cancelled.set()
        raise


async def _at_edge(
    reader: ThreadPoolExecutor, stream: StreamProtocol
) -> StreamProtocol:
    """``at_edge(stream)``, built on ``reader`` when it reads rows (``RowsOnRead``).

    A stream that needs no build is returned at once, without yielding to the loop,
    so the order of the run's observer events stays that of the row route.

    Args:
        reader: The run's reader thread.
        stream: An output a node handed on.

    Returns:
        The stream to give the next node.
    """
    from orcapod.core.operators.static_output_pod import RowsOnRead, at_edge

    if isinstance(stream, RowsOnRead):
        return await _off_loop(reader, at_edge, stream)
    return stream


async def _run_table_node(
    node: Any,
    inputs: list[asyncio.Future[StreamProtocol | None]],
    output: asyncio.Future[StreamProtocol | None],
    writer: WritableChannel[tuple[TagProtocol, DataProtocol]] | None,
    collector: _TableOutput | None,
    reader: ThreadPoolExecutor,
    *,
    observer: ExecutionObserverProtocol,
    load_only: bool,
) -> None:
    """Run a table-route node as the sync orchestrator runs it (ITL-1800).

    Waits for its inputs' output streams, runs the node's ``execute`` over them
    (``at_edge``, as the sync orchestrator gives them) and hands its output stream on:
    to its table-route successors through ``output``, and as rows (the rows the sync
    path's successor reads) to the successors that read rows through ``writer``.

    An operator node reports its start when its task starts, before its inputs are
    ready, as the row route's ``async_execute`` did (``report_start``), so the run's
    observer events keep the row route's order.

    A node whose input did not complete (its producer failed or was cancelled) is not
    run: it hands on nothing and closes its row output, as a node whose input
    channel closes early; the run fails with the producer's error. An operator node
    that reported its start is cleared: it defines no rows.

    Args:
        node: A source node or an operator node.
        inputs: The output streams of its predecessors, in its inputs' order.
        output: Where its own output stream is handed on (``None``: not run).
        writer: The row channel of its successors that read rows, if any.
        collector: Keeps its output stream for the run's result, if collected.
        reader: The run's reader thread, where a ``RowsOnRead`` output is built.
        observer: The run's observer.
        load_only: As for ``SyncPipelineOrchestrator.run``.
    """
    started: ExecutionObserverProtocol | None = None
    # The operator node that reported its start, cleared if it never runs.
    started_node: Any = None
    executed = False
    is_source = is_source_node(node)
    try:
        if not is_source:
            # Reported when its task starts, before its inputs are ready, where the
            # row route's ``async_execute`` reported it: the run's observer events
            # keep the row route's order, also when an input fails or the run is
            # cancelled (ITL-1800).
            started = node.report_start(observer, load_only=load_only)
            started_node = node
        streams: list[StreamProtocol] = []
        for upstream in inputs:
            stream = await upstream
            if stream is None:
                return
            streams.append(await _at_edge(reader, stream))
        executed = True
        if is_source:
            if _reads_off_the_loop(node):
                result = await _read_off_the_loop(node, observer)
            else:
                result = node.execute(observer=observer)
        else:
            result = node.execute(*streams, observer=started, load_only=load_only)
        if collector is not None:
            collector.keep(result)
        output.set_result(result)
        if writer is not None:
            for row in (await _at_edge(reader, result)).iter_data():
                await writer.send(row)
    finally:
        if started_node is not None and not executed:
            # Started, never run: it defines no rows, as ``async_execute`` cleared
            # itself when its input failed or the run was cancelled.
            started_node.clear_cache()
        if not output.done():
            output.set_result(None)
        if writer is not None:
            await writer.close()


async def _read_off_the_loop(
    node: Any, observer: ExecutionObserverProtocol
) -> StreamProtocol:
    """Run a source node's ``execute`` on a reader thread of its own (ITL-1800).

    As the row route read such a source (``_reads_off_the_loop``): each on its own
    thread, so the scans of several sources overlap and the loop runs meanwhile; the
    node's observer hooks run on the loop, around the read, and a cancelled read reports
    no completion. Cancelling the run stops the wait at once and the read at its next
    batch (``_off_loop``); the thread ends with it. One thread per such source node.

    Args:
        node: A table-route source node whose bound source reads off the event loop.
        observer: The run's observer.

    Returns:
        The node's output stream.
    """
    from orcapod.core.identity_chains import graph_hash

    node_label = node.label
    node_hash = graph_hash(node).to_string()
    observer.on_node_start(node_label, node_hash)
    own = ThreadPoolExecutor(max_workers=1, thread_name_prefix="orcapod-source-read")
    try:
        result = await _off_loop(own, functools.partial(node.execute, observer=None))
    finally:
        own.shutdown(wait=False, cancel_futures=True)
    observer.on_node_end(node_label, node_hash)
    return result


def _start_node(
    tg: asyncio.TaskGroup,
    failed_nodes: dict[int, str],
    node: Any,
    work: Coroutine[Any, Any, None],
) -> None:
    """Start a node's coroutine in ``tg``, recording which node each failure came from.

    A database error raised on its own or inside an exception group (a node that runs
    its own task group) gets the node's label when it has none. Every exception the
    node raises, each one inside a group included, is recorded in ``failed_nodes``
    under the node's label, so ``_single_failure`` can order the run's failures as
    the sync orchestrator meets them.

    Args:
        tg: The run's task group.
        failed_nodes: The run's record, by exception id, of the node that raised it.
        node: The node the coroutine runs.
        work: The node's ``async_execute`` coroutine.
    """

    async def run() -> None:
        try:
            await work
        except OrcapodDatabaseError as exc:
            # Name the node the failure belongs to, if the raising site did not,
            # so _single_database_error can order it like the sync orchestrator.
            exc.add_context(node_label=node.label)
            failed_nodes[id(exc)] = node.label
            raise
        except BaseExceptionGroup as group:
            # A node that runs its own task group raises its database errors inside
            # a group; name the node on each and re-raise the group unchanged.
            for database_error in OrcapodDatabaseError.in_group(group):
                database_error.add_context(node_label=node.label)
            for leaf in _leaves(group):
                failed_nodes[id(leaf)] = node.label
            raise
        except Exception as exc:
            failed_nodes[id(exc)] = node.label
            raise

    tg.create_task(run())


def _single_failure(
    group: BaseExceptionGroup, topo_order: list[Any], failed_nodes: dict[int, str]
) -> BaseException:
    """Pick the one exception an async run raises when no database error is among its failures.

    The caller gets one exception, as from the sync orchestrator, never the task
    group's exception group: the one whose node comes first in topological order (the
    one the sync orchestrator would meet first, when both failures happen), with ties
    and exceptions of no node broken by their order in the group, which is the order
    the failures happened in. Every other exception is noted on the chosen one; the
    whole group becomes its ``__context__`` when it is raised.

    Args:
        group: The exception group the run's ``TaskGroup`` raised.
        topo_order: The run's nodes in topological order.
        failed_nodes: The node label of each exception a node raised, by exception id.

    Returns:
        The exception to raise.
    """
    leaves = _leaves(group)
    rank = {getattr(node, "label", None): i for i, node in enumerate(topo_order)}
    chosen = min(leaves, key=lambda exc: rank.get(failed_nodes.get(id(exc)), len(rank)))
    for other in leaves:
        if other is chosen:
            continue
        label = failed_nodes.get(id(other))
        where = f"Node {label!r}" if label is not None else "Another task"
        chosen.add_note(
            f"{where} also failed in the same run: {type(other).__name__}: {other}"
        )
    return chosen


def _single_database_error(
    group: ExceptionGroup, topo_order: list[Any]
) -> OrcapodDatabaseError | None:
    """Pick the one ``OrcapodDatabaseError`` an async run raises from its exception group.

    Concurrent node tasks can fail together, so the ``TaskGroup``'s group may hold
    several database errors, read and write ones alike, and other exceptions. The
    caller gets a single ``OrcapodDatabaseError``, as from the sync orchestrator: the one
    whose node comes first in topological order (the one the sync orchestrator
    would meet first, when both failures happen), with ties and node-less errors
    broken by their order in the group. Every other exception stays attached for
    diagnosis: each is noted on the chosen error, other database errors are also
    logged at WARNING, and the whole group is the chosen error's ``__context__``.
    Its ``__cause__`` stays the backend error.

    Args:
        group: The exception group the run's ``TaskGroup`` raised.
        topo_order: The run's nodes in topological order.

    Returns:
        The database error to raise, or ``None`` when the group holds none.
    """
    database_errors = OrcapodDatabaseError.in_group(group)
    if not database_errors:
        return None
    rank = {getattr(node, "label", None): i for i, node in enumerate(topo_order)}
    chosen = min(database_errors, key=lambda err: rank.get(err.node_label, len(rank)))
    for other in _leaves(group):
        if other is chosen:
            continue
        if isinstance(other, OrcapodDatabaseError):
            kind = "write" if isinstance(other, OrcapodDatabaseWriteError) else "read"
            logger.warning(
                "Another database %s failed in the same run: %s",
                kind,
                other,
                exc_info=other,
            )
            chosen.add_note(f"Another database {kind} failed in the same run: {other}")
        else:
            chosen.add_note(
                f"Another node failed in the same run: {type(other).__name__}: {other}"
            )
    return chosen


def _leaves(group: BaseExceptionGroup) -> list[BaseException]:
    """Return every non-group exception in ``group``, nested groups flattened."""
    found: list[BaseException] = []
    for exc in group.exceptions:
        if isinstance(exc, BaseExceptionGroup):
            found.extend(_leaves(exc))
        else:
            found.append(exc)
    return found


class _CollectingWriter:
    """Wrapper that collects items while forwarding to real writer."""

    def __init__(self, writer: Any, collector: list) -> None:
        self._writer = writer
        self._collector = collector

    async def send(self, item: Any) -> None:
        self._collector.append(item)
        await self._writer.send(item)

    async def close(self) -> None:
        await self._writer.close()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._writer, name)
