"""Synchronous pipeline orchestrator.

Walks a compiled pipeline's node graph topologically, delegating to each
node's ``execute()`` method with observer injection.
"""

from __future__ import annotations

import logging
import uuid
from typing import TYPE_CHECKING, Any, Literal

from orcapod.errors import OrcapodDatabaseError
from orcapod.pipeline.result import OrchestratorResult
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

    from orcapod.pipeline.dag import GraphProtocol
    from orcapod.pipeline.key_demand import KeyPushdown
    from orcapod.protocols.observability_protocols import ExecutionObserverProtocol
    from orcapod.protocols.core_protocols import StreamProtocol

logger = logging.getLogger(__name__)


class SyncPipelineOrchestrator:
    """Execute a compiled pipeline synchronously via node ``execute()`` methods.

    Walks the node graph in topological order. For each node, delegates
    to ``node.execute(observer=...)`` which owns all per-data logic,
    cache lookups, and observer hooks internally.

    The orchestrator is responsible only for topological ordering and for handing
    each node's output stream to its successors: a node's ``execute`` returns the
    stream every successor reads (ITL-1347, stage 2).
    """

    def __init__(
        self,
        error_policy: Literal["continue", "fail_fast"] = "continue",
        *,
        join_key_pushdown: bool = True,
    ) -> None:
        """Configure the orchestrator.

        Args:
            error_policy: What a failed row does: ``"continue"`` records it and goes
                on, ``"fail_fast"`` stops the run.
            join_key_pushdown: Read a large keyed source that is joined with a small
                input only at the small input's key tuples (``pipeline.key_demand``,
                ITL-2256). An execution detail that changes no result; ``False``
                reads every source whole, to rule it out when diagnosing.
        """
        self._error_policy = error_policy
        self._join_key_pushdown = join_key_pushdown

    def run(
        self,
        graph: GraphProtocol[Any],
        *,
        observer: ExecutionObserverProtocol | None = None,
        materialize_results: bool = True,
        run_id: str | None = None,
        pipeline_uri: str = "",
        load_only: bool = False,
        held: Mapping[Any, StreamProtocol] | None = None,
    ) -> OrchestratorResult:
        """Execute the node graph synchronously.

        Args:
            graph: A ``GraphProtocol`` DAG with GraphNode objects as vertices.
            observer: Optional execution observer forwarded to nodes.
            materialize_results: If True, keep every node's output stream and return
                them. If False, drop each one once its successors have run (only
                DB-persisted results survive).
            run_id: Optional run identifier.  If not provided, a UUID is
                generated automatically.
            pipeline_uri: Opaque URI string identifying this pipeline run
                (e.g. ``"my_pipeline@a1b2c3d4e5f6a1b2"``).  Forwarded
                verbatim to ``observer.on_run_start``.
            load_only: Fill the nodes from what is stored and compute nothing
                (ITL-1095): function nodes load their inputs' stored results and skip
                the others, operators run without storing, and a side-effect node
                passes its rows on and delivers nothing.
            held: Nodes of ``graph`` that are not run: each one's output stream (of
                its current run, or of a stream outside the job) feeds its successors
                as if it had just run. Used by ``node.run()``, which runs only the
                nodes it depends on that hold no current run (ITL-1095).

        Returns:
            OrchestratorResult with each node's output stream.
        """
        from orcapod.pipeline.column_demand import read_columns
        from orcapod.pipeline.key_demand import plan_key_pushdowns
        from orcapod.pipeline.observer import NoOpObserver

        run_id = run_id or str(uuid.uuid4())
        effective_observer = observer if observer is not None else NoOpObserver()
        effective_observer.on_run_start(run_id, pipeline_uri=pipeline_uri)

        run_error: BaseException | None = None
        current: Any = None
        try:
            topo_order = list(graph.topological_sort())
            # Taken before any node runs: an observer may rebind a source, which
            # changes how the graph finds that node afterwards.
            neighbours = (
                {
                    id(n): (list(graph.predecessors(n)), list(graph.successors(n)))
                    for n in topo_order
                }
                if materialize_results
                else {}
            )
            outputs: dict[Any, StreamProtocol] = {}
            processed: set[Any] = set()

            held_streams = held if held is not None else {}
            # Source nodes read after their join's other input, restricted to its
            # key tuples (ITL-2256), and the stream each gives its join, by node id.
            pushdowns = (
                plan_key_pushdowns(graph, held_streams)
                if self._join_key_pushdown
                else {}
            )
            join_edges: dict[int, StreamProtocol] = {}
            for node in topo_order:
                current = node
                if node in held_streams:
                    outputs[node] = held_streams[node]
                elif node in pushdowns:
                    # Read at its join's turn, once the join's other input is complete.
                    continue
                elif is_source_node(node):
                    # The data columns its successors read, when known (ITL-1798).
                    demand = read_columns(node, graph)
                    if demand is None:
                        outputs[node] = node.execute(observer=effective_observer)
                    else:
                        outputs[node] = node.execute(
                            observer=effective_observer, read_columns=demand
                        )
                elif is_function_node(node) or is_side_effect_function_node(node):
                    input_stream = self._single_input(node, graph, outputs)
                    outputs[node] = node.execute(
                        input_stream,
                        observer=effective_observer,
                        error_policy=self._error_policy,
                        run_id=run_id,
                        load_only=load_only,
                    )
                elif is_operator_node(node):
                    for deferred in graph.predecessors(node):
                        if deferred in pushdowns and deferred not in processed:
                            current = deferred
                            self._execute_restricted(
                                deferred,
                                pushdowns[deferred],
                                outputs,
                                join_edges,
                                effective_observer,
                            )
                            processed.add(deferred)
                            current = node
                    input_streams = self._ordered_inputs(
                        node, graph, outputs, join_edges
                    )
                    outputs[node] = node.execute(
                        *input_streams, observer=effective_observer, load_only=load_only
                    )
                    for deferred in graph.predecessors(node):
                        # Read by its one successor, this join: no longer held.
                        _ = join_edges.pop(id(deferred), None)
                elif is_side_effect_node(node):
                    input_stream = self._single_input(node, graph, outputs)
                    # In a load-only run the node passes its rows on and delivers nothing.
                    outputs[node] = node.execute(
                        input_stream,
                        observer=effective_observer,
                        run_id=run_id,
                        load_only=load_only,
                    )
                else:
                    raise TypeError(
                        f"Unknown node type: {getattr(node, 'node_type', None)!r}"
                    )

                processed.add(node)

                if not materialize_results:
                    self._gc_outputs(node, graph, outputs, processed)
                else:
                    self._release_built_inputs(node, neighbours, outputs, processed)

            if not materialize_results:
                outputs.clear()

            return OrchestratorResult(node_outputs=outputs)
        except BaseException as exc:
            run_error = exc
            # Name the node the failure belongs to, if the raising site did not.
            if isinstance(exc, OrcapodDatabaseError) and current is not None:
                exc.add_context(node_label=current.label)
            raise
        finally:
            with keep_run_error(run_error, "Observer on_run_end"):
                effective_observer.on_run_end(run_id)

    @staticmethod
    def _single_input(
        node: Any,
        graph: "GraphProtocol[Any]",
        outputs: dict[Any, StreamProtocol],
    ) -> StreamProtocol:
        """The output stream of a node's one predecessor (function and side-effect nodes)."""
        predecessors = list(graph.predecessors(node))
        if len(predecessors) != 1:
            raise ValueError(
                f"FunctionNode expects exactly 1 upstream, got {len(predecessors)}"
            )
        from orcapod.core.operators.static_output_pod import at_edge

        return at_edge(outputs[predecessors[0]])

    @staticmethod
    def _ordered_inputs(
        node: Any,
        graph: "GraphProtocol[Any]",
        outputs: dict[Any, StreamProtocol],
        join_edges: Mapping[int, StreamProtocol] | None = None,
    ) -> list[StreamProtocol]:
        """The output streams of an operator node's predecessors, in ``node.upstreams``
        order; a source node read restricted to this join's keys gives its restricted
        rows (``join_edges``, ITL-2256)."""
        from orcapod.core.nodes.operator_node import ordered_operator_inputs
        from orcapod.core.operators.static_output_pod import at_edge

        predecessors = ordered_operator_inputs(node, graph.predecessors(node))
        edges = join_edges if join_edges is not None else {}
        return [
            edges[id(p)] if id(p) in edges else at_edge(outputs[p])
            for p in predecessors
        ]

    @staticmethod
    def _execute_restricted(
        node: Any,
        pushdown: KeyPushdown,
        outputs: dict[Any, StreamProtocol],
        join_edges: dict[int, StreamProtocol],
        observer: ExecutionObserverProtocol,
    ) -> None:
        """Execute a source node at its join's turn, restricted to the join's other
        input's key tuples when they may be pushed (ITL-2256); otherwise whole, as
        before.

        Args:
            node: The source node.
            pushdown: Its join, the join's other input and the key columns.
            outputs: The retained outputs; the node's own output is put here.
            join_edges: Where the restricted stream for the join is put, by node id.
            observer: The run's observer.
        """
        from orcapod.core.operators.static_output_pod import at_edge
        from orcapod.core.streams.base import typed_zero_row_table
        from orcapod.pipeline.key_demand import key_tuples

        other = at_edge(outputs[pushdown.other])
        zero_rows = typed_zero_row_table(node)
        tuples = (
            None
            if zero_rows is None
            else key_tuples(other.as_table(), pushdown.columns, zero_rows.schema)
        )
        result = (
            None
            if tuples is None
            else node.execute_restricted_to_keys(
                pushdown.columns, tuples, observer=observer
            )
        )
        if result is None:
            outputs[node] = node.execute(observer=observer)
            return
        edge, own = result
        join_edges[id(node)] = edge
        outputs[node] = own

    @staticmethod
    def _release_built_inputs(
        current_node: Any,
        neighbours: dict[int, tuple[list[Any], list[Any]]],
        outputs: dict[Any, StreamProtocol],
        processed: set[Any],
    ) -> None:
        """Keep a retained output read by all its successors as its rows only.

        A ``RowsOnRead`` output builds its table at each successor's edge; once every
        successor has run, the retained output drops the built stream and keeps the
        rows, which is all ``main`` retained (ITL-1347). A later read builds it again.

        Args:
            current_node: The node that just ran.
            neighbours: Each node's predecessors and successors, by ``id``, taken
                before the run.
            outputs: The retained outputs.
            processed: The nodes that ran.
        """
        from orcapod.core.operators.static_output_pod import RowsOnRead

        for pred in neighbours[id(current_node)][0]:
            output = outputs.get(pred)
            if isinstance(output, RowsOnRead) and all(
                succ in processed for succ in neighbours[id(pred)][1]
            ):
                output.release_built()

    @staticmethod
    def _gc_outputs(
        current_node: Any,
        graph: "GraphProtocol[Any]",
        outputs: dict[Any, StreamProtocol],
        processed: set[Any],
    ) -> None:
        """Drop output streams no unprocessed successor still needs."""
        for pred in graph.predecessors(current_node):
            if pred not in outputs:
                continue
            all_successors_done = all(
                succ in processed for succ in graph.successors(pred)
            )
            if all_successors_done:
                del outputs[pred]
