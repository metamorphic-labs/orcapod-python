"""Async pipeline orchestrator for push-based channel execution.

Walks a compiled pipeline's node graph and launches all nodes concurrently
via ``asyncio.TaskGroup``, wiring them together with bounded channels.
Uses TypeGuard dispatch with tightened per-type async_execute signatures.
"""

from __future__ import annotations

import asyncio
import sys
import contextlib
import contextvars
import logging
import threading
import uuid
import warnings
from collections import defaultdict
from collections.abc import Callable, Collection, Coroutine
from typing import TYPE_CHECKING, Any, Literal, TypeVar, cast

from orcapod.channels import BroadcastChannel, Channel
from orcapod.errors import (
    OrcapodDatabaseError,
    OrcapodDatabaseWriteError,
    TypeIdentityError,
    UpstreamFailedError,
)
from orcapod.core.output_bindings import capture_output_bindings
from orcapod.pipeline.observer import DeferredObserverInterrupt
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.pipeline.result import OrchestratorResult, StreamsOnRead
from orcapod.utils.database_errors import keep_run_error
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
    from orcapod.core.nodes.operator_node import OperatorJobNode
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.pipeline.dag import GraphProtocol
    from orcapod.pipeline.key_demand import KeyPushdown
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
        buffer_size: Channel buffer size. Defaults to 64. A row channel queues at
            most this many rows. A reader of a batch region output queues at most
            ``min(buffer_size, BATCH_BUFFER_SIZE)`` record batches, each of at most
            its producer's batch size in rows (a batched source's ``batch_rows``):
            a bound in batches, not rows or bytes. Below 1: unbounded.
        error_policy: What a failed row does: ``"continue"`` records it and goes
            on, ``"fail_fast"`` stops the run.
        join_key_pushdown: Read a large keyed source that is joined with a small
            input only at the small input's key tuples (``pipeline.key_demand``,
            ITL-2256). An execution detail that changes no result; ``False`` reads
            every source whole, to rule it out when diagnosing.
    """

    def __init__(
        self,
        buffer_size: int = 64,
        error_policy: Literal["continue", "fail_fast"] = "continue",
        *,
        join_key_pushdown: bool = True,
    ) -> None:
        self._buffer_size = buffer_size
        self._error_policy: Literal["continue", "fail_fast"] = error_policy
        self._join_key_pushdown = join_key_pushdown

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
        from orcapod.core.record_batch_channels import BATCH_BUFFER_SIZE, OutputChannel
        from orcapod.core.streams.base import shared_zero_row_memo
        from orcapod.core.operators.static_output_pod import (
            rows_on_read,
        )
        from orcapod.pipeline.column_demand import read_columns
        from orcapod.pipeline.key_demand import plan_key_pushdowns
        from orcapod.pipeline.observer import NoOpObserver

        run_id = run_id or str(uuid.uuid4())
        effective_observer = observer if observer is not None else NoOpObserver()
        effective_observer.on_run_start(run_id, pipeline_uri=pipeline_uri)

        topo_order: list[Any] = []
        # id of each exception a node raised -> that node's label.
        failed_nodes: dict[int, str] = {}
        # The snapshot batch streams the region's sources were admitted with, by node
        # id: the orchestrator owns each until its source node's task begins and takes
        # it (``_start_region_node``); any still here when the run ends (a setup
        # failure, a partial admission, a cancellation before a task started) are
        # closed by this method (``_close_owned_snapshots``).
        snapshots: dict[int, Any] = {}
        run_error: BaseException | None = None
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

            # The batch region (ITL-1347, stage 5a): the nodes whose outputs travel
            # as Arrow record batches. Each gets a record-batch output channel, and
            # each of its successors a reader of it, opened before any task starts;
            # a successor outside the region gets that reader's rows through a
            # boundary adapter, into a row channel, as they arrive.
            demands: dict[Any, frozenset[str] | None] = {
                node: read_columns(node, graph)
                for node in topo_order
                if is_source_node(node)
            }
            batch_outputs: dict[Any, Any] = {}
            adapters: list[tuple[Any, Any]] = []
            edge_readers: dict[tuple[Any, int], Any] = {}
            # The region's descriptions are read here, in one zero-row derivation
            # (each node derived once, not once per channel and per upstream path);
            # the memo ends before any task starts.
            # Source nodes read once their join's other input is complete, restricted
            # to its key tuples (ITL-2256); each stays on main's row route.
            pushdowns = (
                plan_key_pushdowns(graph, held_rows if held_rows is not None else {})
                if self._join_key_pushdown
                else {}
            )
            with shared_zero_row_memo():
                region = _batch_region(
                    topo_order, in_edges, held_rows, snapshots, excluded=pushdowns
                )
                for node in topo_order:
                    if node not in region:
                        continue
                    if is_source_node(node):
                        # A region source node is a ``SourceJobNode`` (``_batch_region``).
                        description = cast("SourceJobNode", node).batch_description(
                            demands[node]
                        )
                        retain = materialize_results
                    else:
                        description = node
                        retain = True
                    # The end is shown to the readers only once the node's own work
                    # after its last batch succeeded (``_start_region_node``). A
                    # reader of an output that keeps no batch queues at most
                    # ``BATCH_BUFFER_SIZE`` batches, fewer when the orchestrator's
                    # buffer size is smaller, so lowering it bounds the region too
                    # (``_region_buffer_size``).
                    batch_outputs[node] = OutputChannel(
                        description,
                        retain=retain,
                        buffer_size=_region_buffer_size(buf, BATCH_BUFFER_SIZE),
                        hold_end=True,
                    )
                    try:
                        batch_outputs[node].read_description()
                    except Exception:  # noqa: BLE001  # read again, and raised, by the node's first send
                        pass
            for node in topo_order:
                if node not in region:
                    continue
                batch_output = batch_outputs[node]
                for downstream in out_edges.get(node, []):
                    reader = batch_output.open_reader()
                    if downstream[0] in region:
                        edge_readers[downstream] = reader
                    else:
                        ch = Channel(buffer_size=buf)
                        edge_readers[downstream] = ch.reader
                        adapters.append((reader, ch.writer))

            # Create channels for each edge
            node_output_channels: dict[Any, Channel | BroadcastChannel] = {}

            for node, downstreams in out_edges.items():
                if node in region:
                    continue
                if len(downstreams) == 1:
                    ch = Channel(buffer_size=buf)
                    node_output_channels[node] = ch
                    edge_readers[downstreams[0]] = ch.reader
                else:
                    bch = BroadcastChannel(buffer_size=buf)
                    node_output_channels[node] = bch
                    for ds in downstreams:
                        edge_readers[ds] = bch.add_reader()

            # Terminal nodes need sink channels
            terminal_channels: list[Channel] = []
            for node in topo_order:
                if node not in node_output_channels and node not in region:
                    ch = Channel(buffer_size=buf)
                    node_output_channels[node] = ch
                    terminal_channels.append(ch)

            # The other input of each pushdown's join passes through a tee that holds
            # its rows until it decides the key tuples the source node reads at.
            tees: list[tuple[Any, Any, Any, Any, Any]] = []
            key_futures: dict[int, asyncio.Future[Any]] = {}
            for source_node, pushdown in pushdowns.items():
                position = next(
                    i
                    for i, upstream in enumerate(in_edges[pushdown.join])
                    if upstream is pushdown.other
                )
                original = edge_readers[(pushdown.join, position)]
                tee = Channel(buffer_size=buf)
                key_future: asyncio.Future[Any] = (
                    asyncio.get_running_loop().create_future()
                )
                key_futures[id(source_node)] = key_future
                tees.append((source_node, pushdown, original, tee.writer, key_future))
                edge_readers[(pushdown.join, position)] = tee.reader

            # Result collection
            collectors: dict[Any, list[tuple[TagProtocol, DataProtocol]]] = {}
            bindings_at_collection = {}
            if materialize_results:
                for node in topo_order:
                    collectors[node] = []
                    bindings_at_collection[id(node)] = capture_output_bindings(node)

            # A source node that sent a narrowed read's rows (ITL-1798): its output is
            # the whole one it returned, never the narrowed rows collected.
            whole_outputs: dict[int, StreamProtocol] = {}
            region_results: dict[Any, StreamProtocol] = {}

            def collected_output(
                rows: list[tuple[TagProtocol, DataProtocol]], node: StreamProtocol
            ) -> StreamProtocol:
                if node in region_results:
                    # A region node's output (``region_results``).
                    return region_results[node]
                whole = whole_outputs.get(id(node))
                if whole is not None:
                    return whole
                return rows_on_read(
                    rows, node, bindings=bindings_at_collection[id(node)]
                )

            # Launch all nodes concurrently
            async with asyncio.TaskGroup() as tg:
                for reader, row_writer in adapters:
                    tg.create_task(_rows_from_batches(reader, row_writer))
                for source_node, pushdown, original, tee_writer, key_future in tees:
                    tg.create_task(
                        _tee_key_tuples(
                            original, tee_writer, key_future, source_node, pushdown
                        )
                    )
                for node in topo_order:
                    if node in region:
                        _start_region_node(
                            tg,
                            failed_nodes,
                            node,
                            batch_outputs[node],
                            [
                                edge_readers[(node, position)]
                                for position in range(len(in_edges.get(node, [])))
                            ],
                            observer=effective_observer,
                            demand=demands.get(node),
                            whole_outputs=whole_outputs,
                            load_only=load_only,
                            keep_whole=materialize_results,
                            snapshots=snapshots,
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
                    elif id(node) in key_futures:
                        _start_node(
                            tg,
                            failed_nodes,
                            node,
                            _restricted_source_execution(
                                node,
                                writer,
                                effective_observer,
                                key_futures[id(node)],
                                pushdowns[node],
                                whole_outputs,
                            ),
                        )
                    elif is_source_node(node):
                        _start_node(
                            tg,
                            failed_nodes,
                            node,
                            _source_execution(
                                node,
                                writer,
                                effective_observer,
                                graph,
                                read_columns,
                                whole_outputs,
                            ),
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

            if materialize_results:
                # A region node's result is taken as the run ends, while the bindings
                # it was computed under are current, as main collected its rows then;
                # the stream carries those bindings, so using it after a rebind raises
                # ``StaleOutputError``, as main's collected output does.
                # A region node that sent no row is collected as the sync route
                # collects it, its rows (none) as a ``RowsOnRead`` (e10), so the two
                # routes give one form, empty or not: checked first, also for a
                # source that sent a narrowed form of its whole read (its whole
                # output holds no row either). A source that sent rows of a narrowed
                # read is its whole output; any other node the batches it sent.
                for node, output in batch_outputs.items():
                    if not output.sent_rows:
                        region_results[node] = rows_on_read(
                            [], node, bindings=bindings_at_collection[id(node)]
                        )
                    elif id(node) in whole_outputs:
                        region_results[node] = whole_outputs[id(node)]
                    else:
                        region_results[node] = output.result()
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
                run_error = database_error
                raise database_error
            # A stored row that cannot be decoded as its class stops the run too,
            # raised on its own as the sync orchestrator raises it (ITL-881).
            identity_errors = [
                exc for exc in _leaves(group) if isinstance(exc, TypeIdentityError)
            ]
            if identity_errors:
                run_error = identity_errors[0]
                raise run_error
            # Any other failure is raised on its own too, as the sync orchestrator
            # raises it: a row's error under fail_fast, a side effect's delivery error.
            failure = _single_failure(group, topo_order, failed_nodes)
            run_error = (
                failure.original
                if isinstance(failure, DeferredObserverInterrupt)
                else failure
            )
            raise run_error
        except BaseException as exc:
            run_error = exc
            raise
        finally:
            try:
                with keep_run_error(run_error, "Closing source snapshots"):
                    _close_owned_snapshots(snapshots)
            except BaseException as exc:
                run_error = exc
                raise
            finally:
                with keep_run_error(run_error, "Observer on_run_end"):
                    effective_observer.on_run_end(run_id)


async def _source_execution(
    node: Any,
    writer: Any,
    observer: Any,
    graph: Any,
    read_columns: Callable[[Any, Any], frozenset[str] | None],
    whole_outputs: dict[int, Any],
) -> None:
    """A source node's ``async_execute``, given its successors' columns when known
    (ITL-1798); without them, called exactly as before.

    When the node sends a narrowed read's rows, it returns its whole output, recorded
    in ``whole_outputs`` (by the node's id): the run's collected output for the node
    is that, never the narrowed rows its successors received.
    """
    demand = read_columns(node, graph)
    if demand is None:
        await node.async_execute(writer, observer=observer)
        return
    whole = await node.async_execute(writer, observer=observer, read_columns=demand)
    if whole is not None:
        whole_outputs[id(node)] = whole
        if isinstance(writer, _CollectingWriter):
            writer.discard_collected()


async def _restricted_source_execution(
    node: Any,
    writer: Any,
    observer: Any,
    key_future: asyncio.Future[Any],
    pushdown: KeyPushdown,
    whole_outputs: dict[int, Any],
) -> None:
    """A source node's ``async_execute`` once its join's other input is complete
    (ITL-2256): restricted to that input's key tuples when they may be pushed,
    otherwise whole, as before.

    When the node sends a restricted read's rows, it returns its whole output,
    recorded in ``whole_outputs`` (by the node's id), as for a projected read.
    """
    tuples = await key_future
    if tuples is None:
        await node.async_execute(writer, observer=observer)
        return
    whole = await node.async_execute(
        writer, observer=observer, key_restriction=(pushdown.columns, tuples)
    )
    if whole is not None:
        whole_outputs[id(node)] = whole
        if isinstance(writer, _CollectingWriter):
            writer.discard_collected()


async def _tee_key_tuples(
    reader: Any,
    writer: Any,
    key_future: asyncio.Future[Any],
    source_node: Any,
    pushdown: KeyPushdown,
) -> None:
    """Pass a join's other input on to the join, deciding first the key tuples its
    source node is read at (ITL-2256).

    The rows are held until the input ends, then the key tuples are decided
    (``key_demand.key_tuples``, as the sync route decides them) and the rows sent on;
    past ``MAX_KEY_ROWS`` rows the source node is read whole and the rows are sent
    on as they come. The source node waits for the decision, never the join: no row
    the join needs is held behind the source node's read.

    Args:
        reader: The other input's row channel to the join.
        writer: The join's row channel for that input.
        key_future: Resolved with the key tuples, or ``None`` (read whole).
        source_node: The source node read restricted.
        pushdown: Its join, the other input and the key columns.
    """
    from orcapod.pipeline.key_demand import MAX_KEY_ROWS

    held: list[Any] = []
    try:
        async for row in reader:
            if key_future.done():
                await writer.send(row)
                continue
            held.append(row)
            if len(held) > MAX_KEY_ROWS:
                key_future.set_result(None)
                for kept in held:
                    await writer.send(kept)
                held = []
        if not key_future.done():
            key_future.set_result(_held_key_tuples(held, source_node, pushdown))
            for kept in held:
                await writer.send(kept)
    finally:
        if not key_future.done():
            # The input failed or was cancelled: the run raises its error.
            key_future.set_result(None)
        await writer.close()


def _held_key_tuples(
    rows: list[Any], source_node: Any, pushdown: KeyPushdown
) -> list[tuple[object, ...]] | None:
    """The key tuples of the join's other input's ``rows`` (``key_demand.key_tuples``,
    over the table of their tags), or ``None``: read the source whole."""
    import pyarrow as pa

    from orcapod.core.streams.base import typed_zero_row_table
    from orcapod.pipeline.key_demand import key_tuples

    if not rows:
        return None
    zero_rows = typed_zero_row_table(source_node)
    if zero_rows is None:
        return None
    try:
        tags = pa.concat_tables(
            [tag.as_table().select(list(pushdown.columns)) for tag, _ in rows]
        )
    except (KeyError, ValueError, pa.ArrowInvalid):
        # Rows whose tags do not hold the keys alike: the join decides, as before.
        return None
    return key_tuples(tags, pushdown.columns, zero_rows.schema)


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


def _batch_region(
    topo_order: list[Any],
    in_edges: Mapping[Any, list[Any]],
    held_rows: Mapping[Any, Any] | None,
    snapshots: dict[int, Any],
    *,
    excluded: Collection[Any] = (),
) -> set[Any]:
    """The nodes of a run whose outputs travel as Arrow record batches (ITL-1347,
    stage 5a), and the snapshot batch streams of the region's sources that read
    their rows their own way.

    The region is decided from the graph and the classes alone, never from rows:

    - a source job node that is not held, whose Arrow types are declared, bound to a
      source that reads a fixed snapshot: its async read is the default one over its
      whole read (``StreamBase.async_iter_data``), or it reads a pinned snapshot in
      batches (``snapshot_batch_streams``, a ``SpiralDBTableSource``). A
      ``PollingSource`` (its own async read) stays outside;
    - an operator job node that is not held, of exactly a library unary operator
      class (every one is row by row or a barrier), whose one input is a region node
      with declared Arrow types.

    Every other node (a multi-input operator, a function, side-effect or held node, a
    user's operator class) runs main's row form, its region inputs' rows given to it
    at the boundary.

    Args:
        topo_order: The run's nodes, in topological order.
        in_edges: Each node's inputs, in the operator's order.
        held_rows: The nodes the run holds rather than runs.
        excluded: Nodes kept on main's row route: the source nodes read restricted
            to their join's key tuples (``pipeline.key_demand``, ITL-2256).
        snapshots: Where the snapshot batch streams asked for are put, by node id,
            each as soon as it is acquired: the caller owns them from then on, and
            closes those no source task took (a later admission or setup step that
            raises leaves none open).

    A source with its own ``async_iter_data`` is admitted only when its
    ``snapshot_batch_streams``, asked here, once, before the source is wired into the
    region, returns streams (``SourceJobNode.region_snapshot_batches``); those streams
    are the ones the node sends. ``None`` (the protocol's answer for a kind with no
    per-batch snapshot read) keeps it on main's row route, its own reader.

    Returns:
        The region's nodes.
    """
    from orcapod.core.nodes.operator_node import OperatorJobNode
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.core.sources.base import RootSource
    from orcapod.core.streams.base import StreamBase, reads_as_its_class

    unary = _library_unary_operators()
    region: set[Any] = set()
    # Whether each region node declares its Arrow types, asked once per node.
    declared: dict[int, bool] = {}
    for node in topo_order:
        if held_rows is not None and node in held_rows:
            continue
        if node in excluded:
            continue
        if is_source_node(node):
            if not reads_as_its_class(node, SourceJobNode):
                continue
            source_node = cast("SourceJobNode", node)
            source = source_node.bound_source
            if source is None:
                continue
            declared[id(node)] = source_node.arrow_types_declared
            if not declared[id(node)]:
                continue
            kind = type(source)
            # Main's async route reads the instance's ``async_iter_data``: a source
            # whose instance replaces one of its class's members stays outside the
            # region, which reads it through its class's readers.
            if not reads_as_its_class(source, kind):
                continue
            reads_whole = kind.async_iter_data is StreamBase.async_iter_data
            # A source's own reader and its snapshot batches must come from one
            # class: a subclass that replaces one of them and inherits the other
            # (its reader filtering what the inherited scan sends) stays on main's
            # row route.
            in_batches = (
                isinstance(source, RootSource)
                and type(source).snapshot_batch_streams
                is not RootSource.snapshot_batch_streams
                and _defined_by(kind, "async_iter_data")
                is _defined_by(kind, "snapshot_batch_streams")
            )
            if reads_whole:
                region.add(node)
                continue
            # A source with its own reader joins only where its batches are read
            # exactly as its ``snapshot_batch_streams`` gives them, asked now, before
            # it is wired: streams admit it, and are what it sends; ``None`` (no
            # per-batch snapshot read) keeps it on main's row route, its own
            # ``async_iter_data``.
            # A source that cannot answer stays there too (``_admitted_snapshot_batches``).
            streams = _admitted_snapshot_batches(source_node) if in_batches else None
            if streams is not None:
                region.add(node)
                snapshots[id(node)] = streams
        elif is_operator_node(node):
            if not reads_as_its_class(node, OperatorJobNode):
                continue
            operator_node = cast("OperatorJobNode", node)
            predecessors = in_edges.get(node, [])
            if (
                type(operator_node.producer) in unary
                and len(predecessors) == 1
                and predecessors[0] in region
                and declared[id(predecessors[0])]
            ):
                region.add(node)
                declared[id(node)] = operator_node.arrow_types_declared
    return region


def _close_owned_snapshots(snapshots: dict[int, Any]) -> None:
    """Close the snapshot batch streams no source node's task took, emptying
    ``snapshots``.

    Every one is closed, also after another's close failed. When the run is raising,
    a close failure is noted on that exception; otherwise the first is raised.
    """
    failures: list[Exception] = []
    while snapshots:
        _, streams = snapshots.popitem()
        close = getattr(streams, "close", None)
        if not callable(close):
            continue
        try:
            _ = close()
        except Exception as failure:  # noqa: BLE001  # every stream is closed first
            failures.append(failure)
    if not failures:
        return
    raising = sys.exception()
    if raising is None:
        raise failures[0]
    for failure in failures:
        raising.add_note(
            "Closing snapshot batch streams no source task took also failed: "
            + f"{type(failure).__name__}: {failure}"
        )


def _admitted_snapshot_batches(source_node: Any) -> Any:
    """A source node's snapshot batch streams, asked when the region is decided, or
    ``None``: the node stays on main's row route.

    A source that cannot answer (a closed source, a failing pin) is left on main's
    row route rather than stopping the run before any task starts: there its own
    task reads it and raises, as on main, while the run's other nodes start.
    """
    try:
        return source_node.region_snapshot_batches()
    except Exception:  # noqa: BLE001  # in doubt: main's row route, whose read raises it
        return None


def _region_buffer_size(buffer_size: int, batch_buffer_size: int) -> int:
    """How many record batches a region output's reader queues.

    At most ``batch_buffer_size``, fewer when the orchestrator's ``buffer_size`` is
    smaller. A ``buffer_size`` below 1 makes the row channels unbounded
    (``asyncio.Queue``), so it makes the region's queues unbounded too.

    Args:
        buffer_size: The orchestrator's buffer size (rows per row channel).
        batch_buffer_size: The record-batch channels' default queue length.
    """
    if buffer_size < 1:
        return sys.maxsize
    return min(buffer_size, batch_buffer_size)


def _defined_by(kind: type, name: str) -> type | None:
    """The class of ``kind``'s method resolution order that defines ``name``."""
    return next((base for base in kind.__mro__ if name in vars(base)), None)


def _library_unary_operators() -> frozenset[type]:
    """The library's unary operator classes (exactly these, never a subclass)."""
    import inspect

    import orcapod.operators as operators
    from orcapod.core.operators.base import UnaryOperator

    return frozenset(
        value
        for value in vars(operators).values()
        if inspect.isclass(value) and issubclass(value, UnaryOperator)
    )


def _start_region_node(
    tg: asyncio.TaskGroup,
    failed_nodes: dict[int, str],
    node: Any,
    output: Any,
    inputs: list[Any],
    *,
    observer: Any,
    demand: frozenset[str] | None,
    whole_outputs: dict[int, Any],
    load_only: bool,
    keep_whole: bool,
    snapshots: dict[int, Any],
) -> None:
    """Start a region node's record-batch form (ITL-1347, stage 5a).

    The node's output holds its end (``hold_end``): it is released when the node's
    work returned, so a reader never ends normally before the producer's own work
    after its last batch succeeded.

    Args:
        tg: The run's task group.
        failed_nodes: The run's record of which node raised each exception.
        node: A source or unary operator job node of the region.
        output: Its output channel.
        inputs: Its input channels (none for a source node).
        observer: The run's observer.
        demand: A source node's successors' columns (ITL-1798), or ``None``.
        whole_outputs: Where a source node's whole output is recorded when it sent
            a narrowed read.
        load_only: Whether the run is load-only.
        keep_whole: Whether a source node keeps its whole batches when it sends a
            narrowed form of them (only when the run's results are collected).
        snapshots: The snapshot batch streams the region's sources were admitted
            with, by node id (``_batch_region``), owned by the orchestrator: a source
            node's task takes its own when it begins, so streams of a task that
            never began stay with the orchestrator, which closes them.
    """
    if is_source_node(node):
        source_node = cast("SourceJobNode", node)

        async def source_work() -> None:
            # The streams pass to the node here, as its task begins, with no await
            # point before ``async_execute_batches`` owns them.
            snapshot_streams = snapshots.pop(id(node), None)
            whole = await source_node.async_execute_batches(
                output,
                observer=observer,
                read_columns=demand,
                keep_whole=keep_whole,
                snapshot_streams=snapshot_streams,
            )
            if whole is not None:
                whole_outputs[id(node)] = whole
            output.release_end()

        _start_node(tg, failed_nodes, node, source_work())
    else:

        async def operator_work() -> None:
            # The operator closes the output after its last batch; the node then keeps
            # its output, stores it, moves its modified time and calls its end hook. A
            # failure there fails the output (the node's handler), so the readers see
            # the end only now, when all of it succeeded (e7).
            await node.async_execute_batches(
                inputs, output, observer=observer, load_only=load_only
            )
            output.release_end()

        _start_node(tg, failed_nodes, node, operator_work())


async def _rows_from_batches(reader: Any, writer: Any) -> None:
    """Hand a region node's record batches to a successor outside the region as rows.

    Each batch, as it arrives, becomes the rows of the stream it is part of
    (``stream_from_batches`` of the batch with the producer's description,
    read once: ``BatchStreams``), sent
    into the successor's row channel at once. When the producer fails, the row
    channel is closed as on ``main``, where a failing producer closed its output: the
    successor runs as there, and the run raises the producer's own error.

    Args:
        reader: The successor's input channel on the region node's output.
        writer: The successor's row channel.
    """
    streams = reader.batch_streams()
    try:
        async for batch in reader:
            for pair in streams([batch]).iter_data():
                await writer.send(pair)
    except UpstreamFailedError:
        pass
    finally:
        try:
            await reader.close()
        finally:
            await writer.close()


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
    # A reader's ``UpstreamFailedError`` only stops it: its producer's own error is
    # the run's (ITL-1347, stage 5a).
    own = [exc for exc in leaves if not isinstance(exc, UpstreamFailedError)]
    chosen = min(
        own or leaves,
        key=lambda exc: rank.get(failed_nodes.get(id(exc)), len(rank)),
    )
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

    def discard_collected(self) -> None:
        """Forget the items collected: the node's output is held elsewhere."""
        self._collector.clear()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._writer, name)
