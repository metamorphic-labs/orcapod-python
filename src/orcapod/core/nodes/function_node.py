"""FunctionNode hierarchy — pure blueprint + DB-backed execution node.

Three classes:

* ``FunctionNodeBase`` — shared base; no DB state.  Holds identity,
  schema, and all non-DB properties.
* ``FunctionNode`` — thin blueprint descriptor.  Raises
  ``PipelineJobRequiredError`` on ``iter_data()``.  This is the node
  recorded in a ``Pipeline`` and serialized to disk.
* ``FunctionJobNode`` — DB-backed execution node with full persistence
  logic.  Created by ``PipelineJob`` at run time.

``FunctionNode`` and ``FunctionJobNode`` are *siblings*: both inherit
directly from ``FunctionNodeBase``, neither from the other.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import dataclasses
import logging
import sys
import uuid
from abc import abstractmethod
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from datetime import datetime, timezone
from functools import partial
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, cast

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc

from orcapod import contexts
from orcapod.core.base import isolating_identity_hashes
from orcapod.core.result_cache import read_stored_result_table
from orcapod.core.output_bindings import (
    OutputBindings,
    capture_output_bindings,
    invalidate_output_lineage,
)
from orcapod.core.nodes.provenance_methods import ProvenanceMethods
from orcapod.core.sources.spiraldb_entries import (
    RetainedOutputHashes,
    without_retained_output_hashes,
)
from orcapod.core.function_pod import (
    _FunctionPodBase,  # pyright: ignore[reportPrivateUsage]  # function pod dispatch within a node
    fall_through_tags,
    function_input,
    function_input_schema,
    require_ephemeral_allowed,
    result_data_schema,
    result_pod,
    with_fall_through,
)
from orcapod.core.data_tags import (
    mark_data_tags,
    require_database_keeps_marker,
    stored_data_tags,
    without_tag_kind_marks,
)
from orcapod.channels import Channel, ReadableChannel, WritableChannel
from orcapod.config import OrcapodConfig
from orcapod.core.cached_function_pod import CachedFunctionPod
from orcapod.core.data_function import PYTHON_FUNCTION, declaration_for
from orcapod.core.result_cache import with_recorded_output_keys
from orcapod.core.streams.arrow_table_stream import ArrowTableStream
from orcapod.core.streams.base import (
    ZERO_ROW_INPUT_COLUMNS,
    StreamBase,
    check_head_size,
    schema_requires_io,
    short_stream_repr,
    typed_arrow_schemas,
)
from orcapod.core.streams.view import (
    BLUEPRINT_NOTE,
    JOB_NODE_NOT_RUN_NOTE,
    STALE_NOTE,
    ViewStatus,
    StreamView,
)
from orcapod.core.tracker import DEFAULT_TRACKER_MANAGER
from orcapod.core.nodes.marked_job_refusal import clean_up_after_refusal
from orcapod.core.nodes.staleness import RunHoldingNode
import orcapod.core.row_ids as row_ids
from orcapod.core.data_function import output_source_info
from orcapod.core.datagrams.tag_data import Data, EmptyData, Tag
from orcapod.core.row_ids import INSTANCE_ID_COL, RECORD_ID_COL
from orcapod.core.database_writes import (
    exclude_unpublished_result,
    track_database_write,
)
from orcapod.core.pod_result_databases import result_databases_of_pods
from orcapod.core.provisional_pods import CONTEXT_FUNCTION_POD, warn_provisional_pod
from orcapod.errors import (
    EphemeralResultMissingError,
    InputValidationError,
    PipelineJobRequiredError,
    OrcapodDatabaseError,
    SpiralDBEntryMissingError,
    TypeIdentityError,
    OrcapodDatabaseWriteError,
    StoredTableSchemaError,
    UnboundSourceError,
    UnstorableColumnError,
)
from orcapod.hashing.prefetch import prefetched_columns, prefetched_rows
from orcapod.contexts.stored import (
    StaleTables,
    keep_rows_of_data_context,
    require_same_data_context,
    account_for_stale_tables,
    describe_database_table,
    find_stale_tables,
    report_rows_of_other_data_contexts,
    report_unexpected_row_count,
    restored_read_label,
    require_storable,
    require_storable_path,
)
from orcapod.utils.database_errors import (
    commit_best_effort,
    database_write_path,
    keep_run_error,
)
from orcapod.protocols.core_protocols import (
    FunctionPodProtocol,
    DataFunctionExecutorProtocol,
    DataFunctionProtocol,
    DataProtocol,
    StreamProtocol,
    TagProtocol,
    TrackerManagerProtocol,
)
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.protocols.hashing_protocols import IdentityWalkProtocol
from orcapod.protocols.spiraldb_run import (
    InOrderFlushProtocol,
    invocation_write_database,
)
from orcapod.protocols.observability_protocols import (
    DataExecutionLoggerProtocol,
    ExecutionObserverProtocol,
)
from orcapod.system_constants import (
    constants,
    PIPELINE_DB_SCHEMA_VERSION,
    RESULT_DB_SCHEMA_VERSION,
)
from orcapod.types import (
    ColumnConfig,
    ContentHash,
    Schema,
)
from orcapod.utils import arrow_utils, schema_utils

from orcapod.semantic_types._schema_conversion import arrow_schema_for_types

if TYPE_CHECKING:
    from orcapod.pipeline.node_run import RunPublication

logger = logging.getLogger(__name__)

PIPELINE_RUN_ID_COL = "__pipeline_run_id"
PIPELINE_RECORDED_AT_COL = "__recorded_at"


@dataclasses.dataclass(frozen=True, slots=True)
class StoredFunctionTables:
    """Listed paths and Arrow schemas for a read-only function node."""

    pipeline_path: tuple[str, ...]
    result_path: tuple[str, ...]
    arrow_schemas: tuple[pa.Schema, pa.Schema]


_PIPELINE_RECORDING_FIELDS = (
    pa.field(PIPELINE_RUN_ID_COL, pa.large_string()),
    pa.field(PIPELINE_RECORDED_AT_COL, pa.timestamp("us", tz="UTC"), nullable=False),
)


_PREFETCH_ROWS = 256
"""At most how many waiting input rows an async function node takes together, so
that what hashing them needs is fetched together (ITL-1789)."""


@contextlib.contextmanager
def _recover_observer_batch(
    recover: Callable[[BaseException], object],
) -> Iterator[None]:
    """Submit held records after a callback failure and preserve that failure."""
    try:
        yield
    except BaseException as exc:
        with keep_run_error(exc, "Submitting records after an observer failure"):
            _ = recover(exc)
        raise


class _BatchObserver:
    """Apply the same failure recovery to every callback in an active batch."""

    def __init__(
        self,
        observer: ExecutionObserverProtocol,
        recover: Callable[[BaseException], object],
    ) -> None:
        self._observer = observer
        self._recover = recover
        self.failure: BaseException | None = None

    def __getattr__(self, name: str) -> Any:
        def report(*args: Any, **kwargs: Any) -> Any:
            return self.invoke(lambda: getattr(self._observer, name)(*args, **kwargs))

        return report

    def invoke(self, callback: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """Check the batch before invoking a callback or its row-report gate."""
        from orcapod.pipeline.observer import DeferredObserverInterrupt

        try:
            if self.failure is not None:
                raise self.failure
            with _recover_observer_batch(self.preserve):
                return callback(*args, **kwargs)
        except Exception:
            raise
        except BaseException as exc:
            # TaskGroup ignores a child's CancelledError. Carry callback
            # interruptions as failures so it also stops sibling tasks.
            raise DeferredObserverInterrupt(exc) from exc

    def preserve(self, error: BaseException) -> None:
        """Mark the batch failed before submitting its pending records."""
        if self.failure is not None:
            return
        self.failure = error
        if not isinstance(error, asyncio.CancelledError):
            _ = self._recover(error)


@contextlib.contextmanager
def _report_during_batch_failure(
    recover: Callable[[BaseException], object] | None,
    original: BaseException,
    hook: str,
) -> Iterator[None]:
    """Keep the first error and recover held records if failure reporting raises."""
    with keep_run_error(original, hook):
        with (
            _recover_observer_batch(lambda _: recover(original))
            if recover is not None
            else contextlib.nullcontext()
        ):
            yield


@contextlib.contextmanager
def _recovery_output_hashes(
    retained: RetainedOutputHashes,
    rows: Sequence[DataProtocol],
    data_context: contexts.DataContext,
    original: BaseException,
) -> Iterator[None]:
    """Use retained reference outcomes and make at most one grouped read."""
    # Recovery is best effort for completed rows only. Preserve the original
    # failure, reuse fetched hashes, and commit only submissions on cancellation.
    with retained.active(recovering=True), contextlib.ExitStack() as prefetch:
        if rows:
            with keep_run_error(original, "Prefetching held rows"):
                _ = prefetch.enter_context(
                    prefetched_rows(
                        rows, data_context.type_converter, data_context.semantic_hasher
                    )
                )
        yield


async def _with_waiting_rows(
    channel: ReadableChannel[tuple[TagProtocol, DataProtocol]],
    first: tuple[TagProtocol, DataProtocol],
) -> list[tuple[TagProtocol, DataProtocol]]:
    """Return ``first`` and the rows that are waiting or that upstream sends at once.

    Rows already buffered are taken; then the event loop is given a turn while that
    brings more, so an upstream that can send at once (a source, a chain of
    operators) sends its rows into one batch. Nothing waits on a row that is not
    ready. At most ``_PREFETCH_ROWS`` rows, in the order they were sent.
    """
    batch = [first]
    idle_turns = 0
    while len(batch) < _PREFETCH_ROWS and idle_turns < _IDLE_TURNS:
        more = channel.take_ready(_PREFETCH_ROWS - len(batch))
        if more:
            batch.extend(more)
            idle_turns = 0
        else:
            await asyncio.sleep(0)
            idle_turns += 1
    return batch


_IDLE_TURNS = 4
"""How many event-loop turns in a row that bring no row end a batch (each upstream hop
needs a turn to pass a row on)."""


class _DeferredRecord(NamedTuple):
    """A pipeline record waiting for its emitted result's hash."""

    output_data: DataProtocol
    record: Callable[..., None]


def _observer_crash_error(error: BaseException) -> Exception:
    """Keep crash notifications catchable without changing the run's error."""
    if isinstance(error, Exception):
        return error
    notification = RuntimeError(f"Row execution interrupted by {type(error).__name__}")
    notification.__cause__ = error
    return notification


@dataclasses.dataclass(slots=True, eq=False)
class _RowReport:
    """Deliver at most one terminal callback for this row's execution."""

    tag: TagProtocol
    data: DataProtocol
    _reported: bool = dataclasses.field(default=False, init=False)
    _outstanding: dict[_RowReport, None] | None = dataclasses.field(
        default=None, init=False, repr=False
    )

    def start(
        self,
        observer: ExecutionObserverProtocol,
        node: str,
        outstanding: dict[_RowReport, None],
    ) -> None:
        """Register the row before invoking the start callback."""
        self._outstanding = outstanding
        outstanding[self] = None
        observer.on_data_start(node, self.tag, self.data)

    def _begin_terminal(self) -> bool:
        if self._reported:
            return False
        # A callback that raises still counts as delivered.
        self._reported = True
        if self._outstanding is not None:
            _ = self._outstanding.pop(self, None)
            self._outstanding = None
        return True

    def end(
        self,
        observer: ExecutionObserverProtocol,
        node: str,
        result: DataProtocol | None,
        *,
        cached: bool,
    ) -> None:
        """Report completion, unless the row already had a terminal callback."""
        if self._begin_terminal():
            observer.on_data_end(node, self.tag, self.data, result, cached=cached)

    def crash(
        self, observer: ExecutionObserverProtocol, node: str, error: BaseException
    ) -> None:
        """Report a crash, unless the row already had a terminal callback."""
        if self._begin_terminal():
            observer.on_data_crash(
                node, self.tag, self.data, _observer_crash_error(error)
            )

    def replay(
        self,
        observer: ExecutionObserverProtocol,
        node: str,
        result: DataProtocol | None,
    ) -> None:
        """Report an already loaded row without entering batch recovery."""
        try:
            self.start(observer, node, {})
            self.end(observer, node, result, cached=True)
        except asyncio.CancelledError:
            raise
        except BaseException as error:
            with keep_run_error(error, "Observer on_data_crash"):
                self.crash(observer, node, error)
            raise


class _HeldRow(NamedTuple):
    """A row a sync run holds until its batch's results are hashed
    (``FunctionJobNode._execute_fetching_outputs``)."""

    report: _RowReport
    instance_id: bytes
    tag_out: TagProtocol
    result: DataProtocol | None
    # The index of its deferred pipeline record, or ``None``.
    record: int | None
    cached: bool


def _pipeline_record_order(
    recorded_at: datetime, result_id: bytes
) -> tuple[datetime, bytes]:
    """Order records of one instance by recording time, then by result UUID bytes."""
    return recorded_at, result_id


def _pipeline_meta_schema() -> pa.Schema:
    """The bookkeeping columns of a function node's pipeline record (``pdb_v3``).

    The record holds the tags, system tags and input source-info columns, then
    these. The instance id is the plain column a run looks a row up by, and the
    record id names the row and is the table's key (``core/row_ids.py``,
    ITL-1471). The record id covers the node's content hash and node hash: one
    table holds the rows of every node with one pipeline hash, and two of them
    can record one instance with one result, each under its own record id
    (ITL-2237). One definition for the writer (``add_pipeline_record``) and for the
    check of the pipeline database when it is attached (ITL-1162).
    """
    return pa.schema(
        [
            pa.field(constants.DATA_RECORD_ID, pa.large_binary()),
            pa.field(constants.NODE_CONTENT_HASH_COL, pa.large_binary()),
            pa.field(constants.NODE_HASH_COL, pa.large_binary()),
            pa.field(constants.INPUT_DATA_HASH_COL, pa.large_binary()),
            pa.field(constants.OUTPUT_DATA_HASH_COL, pa.large_binary()),
            pa.field(constants.DATA_CONTEXT_COL, pa.large_string()),
            pa.field(f"{constants.META_PREFIX}computed", pa.bool_()),
            pa.field(constants.IS_EPHEMERAL_COL, pa.bool_()),
            pa.field(INSTANCE_ID_COL, pa.large_binary()),
            pa.field(RECORD_ID_COL, pa.large_binary()),
            *_PIPELINE_RECORDING_FIELDS,
        ]
    )


def own_rows_mask(table: pa.Table, own: Mapping[str, bytes]) -> Any:
    """Return whether each row of ``table`` holds every value of ``own`` (ITL-2237).

    Args:
        table: A stored pipeline or operator-cache table.
        own: Column to the labelled hash the node's rows hold
            (``FunctionJobNode._own_row_values``).
    """
    mask: Any = pa.chunked_array([pa.repeat(True, table.num_rows)], pa.bool_())
    for column, value in own.items():
        holds = pc.fill_null(
            pc.equal(table[column], pa.scalar(value, pa.large_binary())),
            pa.scalar(False),
        )
        mask = pc.and_(mask, holds)
    return mask


def _own_rows(table: pa.Table, own: Mapping[str, bytes]) -> pa.Table:
    """Return the rows of ``table`` that are the node's of ``own`` (ITL-2237)."""
    return table.filter(own_rows_mask(table, own))


def require_ephemeral_steps_store_nothing(nodes: Iterable[object]) -> None:
    """Refuse ephemeral steps whose function would store their results (ITL-2184).

    A function pod over a ``DataFunctionProxy`` reaches its function only through
    the proxy's binding, which stays free to change after the step is recorded,
    through any chain of proxies. So every ephemeral function node's whole chain is
    checked again where nothing has been written yet: at compile and before every
    run, before any source is read.

    Args:
        nodes: The nodes to check; other kinds of node are ignored.

    Raises:
        ValueError: Naming, in name order, every ephemeral step whose function, or
            a function it is bound to, declares its own result database.
    """
    offending = sorted(
        node.label
        for node in nodes
        if isinstance(node, FunctionNodeBase)
        and node.ephemeral
        and any(
            database is not None for database in result_databases_of_pods(node.producer)
        )
    )
    if offending:
        raise ValueError(
            f"Ephemeral steps {', '.join(map(repr, offending))} cannot run: each "
            "function, or a function bound to it through a function proxy, declares "
            "its own result database, which would store the step's results; "
            "ephemeral means nothing of them persists. Bind a function without its "
            "result database, or drop ephemeral=True."
        )


def require_discoverable_pipeline_records(
    table: pa.Table, *, own: Mapping[str, bytes] | None = None
) -> None:
    """Validate the table bookkeeping and read lineage for the selected node.

    Args:
        table: The stored pipeline table.
        own: The node content hash and node hash of the selected node's rows
            (``FunctionJobNode._own_row_values``); ``None`` reads every row.
    """
    from orcapod.core.sources.derived_source import read_stored_lineage

    for field in _pipeline_meta_schema():
        if field.name not in table.column_names:
            raise InputValidationError(f"missing pipeline column {field.name!r}")
        found = table.schema.field(field.name)
        if (
            arrow_utils.normalize_to_large_types(found.type, keep_null=True)
            != field.type
        ):
            raise InputValidationError(
                f"pipeline column {field.name!r} has type {found.type}; expected {field.type}"
            )
        if not field.nullable and table[field.name].null_count:
            raise InputValidationError(
                f"pipeline column {field.name!r} contains null values"
            )
    if own is None:
        read_stored_lineage(table)
    else:
        read_stored_lineage(table, rows=pc.indices_nonzero(own_rows_mask(table, own)))


def _large_layout(table: "pa.Table") -> "pa.Table":
    """Return ``table`` with every column in its large layout, ``null`` kept ``null``.

    Args:
        table: The table to normalize.

    Returns:
        The table with large-normalized column types; names, nullability and
        metadata kept.
    """
    schema = pa.schema(
        [
            field.with_type(
                arrow_utils.normalize_to_large_types(field.type, keep_null=True)
            )
            for field in table.schema
        ]
    )
    return table if schema.equals(table.schema) else table.cast(schema)


def _concat_row_tables(tables: "list[pa.Table]") -> "pa.Table":
    """Concatenate one-row tables by column name, refusing a column whose types differ.

    Rows never make a column of a type one of them does not have: two rows whose
    Arrow types for one column differ (other than by their large variants) are an
    error, never widened or cast.

    Args:
        tables: The rows' tables, in row order; not empty.

    Returns:
        The concatenated table, with the first table's column order.

    Raises:
        InputValidationError: If two rows give one column different Arrow types,
            naming the column and both types.
    """
    # Large and non-large layouts of one type are one type: give every row the
    # large layout, so they also concatenate. Layouts only: ``null`` stays ``null``.
    tables = [_large_layout(t) for t in tables]
    # The first type seen for each column, whichever row first has the column.
    seen: dict[str, pa.DataType] = {}
    for table in tables:
        for name, row_type in zip(table.schema.names, table.schema.types):
            expected = seen.setdefault(name, row_type)
            if arrow_utils.shared_arrow_type(expected, row_type) is None:
                message = (
                    f"Rows disagree on the Arrow type of column {name!r}: "
                    f"{arrow_utils.describe_arrow_type(expected)} and "
                    f"{arrow_utils.describe_arrow_type(row_type)}"
                )
                raise InputValidationError(message)
    return arrow_utils.concat_tables_by_name(tables)


def _bare_digest(hash_string: str) -> str:
    """Return the bare hex digest of a stored ``"<label>:<hex>"`` hash string.

    Args:
        hash_string: A hash as stored in a saved job, or ``""`` when absent.

    Returns:
        The hex digest without its label, or ``""`` for an empty string.
    """
    if not hash_string:
        return ""
    return ContentHash.from_string(hash_string).to_hex()


# Private meta-column name stamped into tags routed to the compute channel.
# Carries the correlation key (bytes) that links an execution result back to
# its original (tag, input_data) pair. Stripped from output tags in
# record_and_forward() before downstream emission.
_TAG_NODE_INPUT_REF = "_tag_node_input_ref"


def _with_datagram_id(data: Data, datagram_id: uuid.UUID) -> Data:
    """Return ``data`` rebuilt with ``datagram_id`` as its datagram id.

    A stored row read back is built by a stream, which gives every row a fresh id.
    The rebuilt datagram has the same columns, types, source info and data context.

    Args:
        data: The datagram a stream built from a stored row.
        datagram_id: The id the row was stored under.

    Returns:
        A datagram equal to ``data`` whose ``datagram_uuid`` is ``datagram_id``.
    """
    return Data(
        data.as_table(columns={"source": True}),
        record_uuid=datagram_id,
        data_context=data.data_context_key,
    )


def rows_as_output_stream(
    rows: Sequence[tuple[TagProtocol, DataProtocol]],
    node: StreamProtocol,
    *,
    bindings: OutputBindings | None = None,
) -> StreamProtocol:
    """Return ``rows`` as ``node``'s output stream: the rows, built when read.

    For the job nodes whose output is still their rows (function and side-effect
    nodes, until ITL-1347 stages 3 and 4): ``RowsOnRead``, built by ``main``'s row path
    where a successor reads it. One place imports the operator module for them.

    Args:
        rows: The node's output rows, in order.
        node: The node.
        bindings: The bindings at production, when already captured.

    Returns:
        The node's output stream.
    """
    from orcapod.core.operators.static_output_pod import rows_on_read

    return rows_on_read(rows, node, bindings=bindings)


def _executor_supports_concurrent(
    data_function: DataFunctionProtocol,
) -> bool:
    """Return True if the data function's executor supports concurrent execution."""
    executor = data_function.executor
    return executor is not None and executor.supports_concurrent_execution


class _CloseDeferredWriter:
    """A writer that forwards rows to ``output`` and leaves closing it to its owner.

    A node hands it to a pod that closes the writer it is given, when the node must
    still do something (stamp its modified time) before its downstream nodes see the
    end. The node closes ``output`` itself afterwards.
    """

    def __init__(self, output: WritableChannel[tuple[TagProtocol, DataProtocol]]):
        """Wrap ``output``."""
        self._output = output

    async def send(self, item: tuple[TagProtocol, DataProtocol]) -> None:
        """Send ``item`` to the wrapped output."""
        await self._output.send(item)

    async def close(self) -> None:
        """Do nothing: the owner closes the wrapped output."""


# ---------------------------------------------------------------------------
# FunctionNodeBase — shared base (no DB)
# ---------------------------------------------------------------------------


def run_job_node(
    node: Any,
    *,
    load_only: bool,
    run_alone: Callable[[tuple[str, ...]], Any],
    caller: Any,
) -> StreamView | None:
    """Run a job node as its ``run()`` does (developer, November 13, 2026; ITL-1095).

    Source bindings and registrations are checked as in ``job.run()``. Every
    source feeding the node is then checked for new data (``check_sources``,
    ITL-1102). Nothing runs when the node then holds a current run
    (``holds_current_run``). Otherwise a node that depends on job nodes runs with them
    (``run_with_dependencies``) and one built over streams outside a job runs alone
    (``run_alone``). The run's summary, if
    it gives one, is kept as the node's ``last_run``, and failed rows warn at the
    caller's line, as ``job.run()`` warns.

    Args:
        node: The job node (a ``RunHoldingNode``).
        load_only: Whether to load stored results only.
        run_alone: Runs the node over its input when no job node feeds it, given the
            sources the check could not check; returns its ``RunSummary`` or ``None``.
        caller: The frame of the ``run()`` caller.

    Returns:
        An unavailable view for a target skipped because of a missing binding.
    """
    from orcapod.pipeline.node_run import (
        check_sources,
        database_write_scope,
        refuse_ephemeral_steps_that_store,
        refuse_interrupted_job_install,
        depends_on_job_nodes,
        refuse_unloadable_inputs,
        run_with_dependencies,
    )
    from orcapod.pipeline.restrictions import refuse_restriction_conflicts
    from orcapod.pipeline.run_summary import warn_row_failures
    from orcapod.pipeline.source_consistency import (
        require_consistent_sources,
        require_live_source_bindings,
    )

    # A job an interrupted operation marked refuses first (ITL-2210).
    refuse_interrupted_job_install(node)
    require_live_source_bindings([node])
    require_consistent_sources([(f"node {node.label!r}", node)])
    # An ephemeral step whose function, through a proxy's binding, would store its
    # results is refused before any source is read (ITL-2184).
    refuse_ephemeral_steps_that_store(node)
    # A source read under two restrictions, or a caching operator over a restricted
    # source, is refused before any source is checked and before anything is
    # computed or written (ITL-1218).
    refuse_restriction_conflicts([node])
    # The write scopes of the writable SpiralDB databases the run may write are held
    # from the source check to the end of the run.
    with database_write_scope([node], load_only=load_only):
        # Every source feeding the run first takes in any new data (ITL-1102).
        unchecked = check_sources([node])
        if node.holds_current_run(load_only=load_only):
            return None
        if depends_on_job_nodes(node):
            summary = run_with_dependencies(
                node, load_only=load_only, unchecked_sources=unchecked
            )
        else:
            if load_only:
                refuse_unloadable_inputs(node)
            summary = run_alone(unchecked)
    if summary is None:
        return None
    node._last_run = summary
    if not summary.ok:
        warn_row_failures(summary, caller)
    if node.label in summary.skipped_nodes:
        return node._head_without_rows(
            ColumnConfig(),
            ViewStatus.UNAVAILABLE,
            note=summary.unbound_sources_message(),
        )
    return None


EPHEMERAL_KEY = "ephemeral"
"""The key of a saved function node's ``ephemeral`` flag (ITL-2184)."""


def saved_ephemeral_flag(descriptor: Mapping[str, Any]) -> bool:
    """Read a saved function node's ``ephemeral`` flag (ITL-2184).

    Args:
        descriptor: The saved node descriptor.

    Returns:
        The flag.

    Raises:
        ValueError: If the descriptor has no flag, or one that is not a boolean.
    """
    if EPHEMERAL_KEY not in descriptor:
        raise ValueError(
            f"Function node descriptor {descriptor.get('label', '<unlabeled>')!r} is "
            f"missing the required {EPHEMERAL_KEY!r} field. Save the pipeline again "
            "with this version of Orcapod."
        )
    flag = descriptor[EPHEMERAL_KEY]
    if not isinstance(flag, bool):
        raise ValueError(
            f"Function node descriptor {descriptor.get('label', '<unlabeled>')!r} has "
            f"{EPHEMERAL_KEY!r} = {flag!r}; expected true or false."
        )
    return flag


class FunctionNodeBase(StreamBase):
    """Shared base for ``FunctionNode`` and ``FunctionJobNode``.

    Carries all non-DB state: identity, schema, upstreams, and properties
    shared by both the blueprint and the execution variant.
    """

    # Set by each subclass's ``__init__``: the output table and content hashes that
    # ``as_table`` builds once.
    _cached_output_table: "pa.Table | None"
    _cached_content_hash_column: "pa.Array[Any] | None"
    _discovered_storage: StoredFunctionTables | None = None

    def __init__(
        self,
        function_pod: FunctionPodProtocol,
        input_stream: StreamProtocol,
        tracker_manager: TrackerManagerProtocol | None = None,
        label: str | None = None,
        config: OrcapodConfig | None = None,
        table_scope: Literal["pipeline_hash", "content_hash"] = "pipeline_hash",
        ephemeral: bool = False,
    ):
        # Derive node_type from the pod: "side_effect_function" when ctx_arg_name is set
        self._node_type: str = (
            "side_effect_function"
            if function_pod.ctx_arg_name is not None
            else "function"
        )
        if tracker_manager is None:
            tracker_manager = DEFAULT_TRACKER_MANAGER
        self.tracker_manager = tracker_manager
        self._data_function = function_pod.data_function

        # FunctionPod used for the ``producer`` property and pipeline identity
        self._function_pod = function_pod
        super().__init__(label=label, config=config)

        # validate the input stream — skip for UNAVAILABLE streams because their
        # stored schema uses serialized type strings (e.g. 'int64') that the
        # schema-compatibility checker cannot handle, and we will never actually
        # iterate such a stream (CACHE_ONLY mode reads directly from the DB).
        from orcapod.pipeline.serialization import LoadStatus

        _stream_unavailable = (
            hasattr(input_stream, "load_status")
            and input_stream.load_status == LoadStatus.UNAVAILABLE
        )
        if not _stream_unavailable:
            incoming_tag_types, incoming_data_types = input_stream.output_schema()
            # Use the pod's exposed input schema (ctx excluded) rather than the
            # data function's full schema, because ctx is auto-injected per row.
            expected_data_schema = function_pod.input_data_schema
            # Fall-through columns (ITL-1023) pass by the function.
            reason = schema_utils.schema_incompatibility(
                function_input_schema(function_pod, incoming_data_types),
                expected_data_schema,
            )
            if reason is not None:
                raise ValueError(
                    f"Incoming data schema {incoming_data_types} from {input_stream} "
                    f"is not compatible with expected input schema "
                    f"{expected_data_schema}: {reason}"
                )

            output_keys = function_pod.data_function.output_data_schema.keys()
            schema_utils.require_names_not_system(
                {*incoming_tag_types, *incoming_data_types, *output_keys}
            )
            schema_utils.require_output_keys_not_tags(
                incoming_tag_types.keys(), output_keys
            )

        self._input_stream = input_stream

        # Descriptor fields — populated by from_descriptor() for read-only/UNAVAILABLE
        # nodes.  Initialized here so they are always present on the concrete class
        # (avoids getattr access for possibly-absent attributes).
        from orcapod.pipeline.serialization import LoadStatus

        self._load_status: LoadStatus = LoadStatus.FULL
        self._stored_content_hash: str | None = None
        self._stored_pipeline_hash: str | None = None
        self._stored_schema: dict = {}
        self._stored_node_uri: tuple[str, ...] = ()
        self._stored_pipeline_path: tuple[str, ...] = ()
        self._stored_result_record_path: tuple[str, ...] = ()
        self._descriptor: dict = {}

        if table_scope not in ("pipeline_hash", "content_hash"):
            raise ValueError(
                f"Unknown table_scope {table_scope!r}. "
                "Expected one of: 'pipeline_hash', 'content_hash'."
            )
        self._table_scope = table_scope
        self._node_identity_path_cache: tuple[str, ...] | None = None
        require_ephemeral_allowed(function_pod, function_pod.ctx_arg_name, ephemeral)
        self._ephemeral = ephemeral

    @property
    def ephemeral(self) -> bool:
        """Whether this node's new results are held for the session only (ITL-2184).

        Set where the step is recorded (``pod(stream, ephemeral=True)``) and saved
        with the pipeline. It enters no hash, identity or stored path: it decides
        only which result database a new result is written to.
        """
        return self._ephemeral

    def declared_data_tags(self) -> tuple[str, ...]:
        """Return the data-tags this node lets fall through, as it declares them.

        A node with a pod declares the pod's (``FallThroughPod``); a node
        loaded from a saved file declares the file's record (``fall_through_tags``
        of its descriptor, ITL-1019). They are what the node's stored pipeline table
        must mark.

        Returns:
            The data-tags; empty for a plain pod.

        Raises:
            ValueError: If the node has neither a pod nor a saved record.
        """
        if self._function_pod is not None:
            return fall_through_tags(self._function_pod)
        from orcapod.pipeline.serialization import FALL_THROUGH_TAGS_KEY

        if FALL_THROUGH_TAGS_KEY not in self._descriptor:
            raise ValueError(
                f"Function node {self.label!r} has no pod and no saved "
                f"{FALL_THROUGH_TAGS_KEY}: its data-tags are unknown"
            )
        return tuple(self._descriptor[FALL_THROUGH_TAGS_KEY])

    # ------------------------------------------------------------------
    # load_status
    # ------------------------------------------------------------------

    @property
    def load_status(self) -> Any:
        """Return the load status of this node.

        Returns:
            The ``LoadStatus`` enum value indicating how this node was
            loaded.  Defaults to ``FULL`` for nodes created via
            ``__init__``.
        """
        return self._load_status

    # ------------------------------------------------------------------
    # Core properties
    # ------------------------------------------------------------------

    @property
    def node_type(self) -> str:
        """Return ``"side_effect_function"`` when the pod injects ``InvocationContext``, else ``"function"``."""
        return self._node_type

    @property
    def producer(self) -> FunctionPodProtocol:
        return self._function_pod

    @property
    def data_context(self) -> contexts.DataContext:
        return contexts.resolve_context(self.data_context_key)

    @property
    def data_context_key(self) -> str:
        """Key of the node's data context.

        A node loaded from a saved job without its function pod (read-only) has
        the data context saved in its descriptor.
        """
        if self._function_pod is None:
            return self._data_context.context_key
        return self._function_pod.data_context_key

    @property
    def executor(self) -> DataFunctionExecutorProtocol | None:
        """The executor set on the underlying data function."""
        return self._data_function.executor

    @executor.setter
    def executor(self, executor: DataFunctionExecutorProtocol | None) -> None:
        """Set or clear the executor on the underlying data function."""
        self._refuse_if_job_marked("change a node of")
        self._data_function.executor = executor

    @property
    def upstreams(self) -> tuple[StreamProtocol, ...]:
        if self._discovered_storage is not None:
            return ()
        return (self._input_stream,)

    @upstreams.setter
    def upstreams(self, value: tuple[StreamProtocol, ...]) -> None:
        """Replace the node's input.

        Raises:
            ValueError: If ``value`` does not hold exactly one stream.
            InconsistentSourceError: If a live pipeline or job captured this node as
                an input and ``value`` holds another input (ITL-1848); nothing
                changes.
        """
        self._refuse_if_job_marked("change a node of")
        if len(value) != 1:
            raise ValueError("FunctionPod can only have one upstream")
        if self._captured_rewire_is_noop(tuple(value)):
            return
        with self._identity_lock:
            self._input_stream = value[0]
            invalidate_output_lineage()
            self._invalidate_capture_keys()
            self._invalidate_identity_chains(names=True)
        self._forget_output_schema()

    # ------------------------------------------------------------------
    # Read-only overrides (for deserialized nodes without live function_pod)
    # ------------------------------------------------------------------

    def content_hash(self, hasher=None) -> ContentHash:
        """Return the live identity, or the saved run's when it cannot be rebuilt."""
        saved_hash = self._stored_content_hash
        if self._function_pod is None and saved_hash is not None:
            return ContentHash.from_string(saved_hash)
        try:
            return super().content_hash(hasher)
        except UnboundSourceError:
            if saved_hash is None:
                raise
            return ContentHash.from_string(saved_hash)

    def pipeline_hash(self, hasher=None) -> ContentHash:
        """Return the pipeline hash, using stored value in read-only mode."""
        if self._function_pod is None and self._stored_pipeline_hash is not None:
            from orcapod.types import ContentHash as CH

            return CH.from_string(self._stored_pipeline_hash)
        return super().pipeline_hash(hasher)

    def output_schema(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        """Return output schema, using stored value in read-only mode.

        Raises:
            ValueError: If the node was loaded and a column's saved type cannot be
                restored to a Python type (an unregistered logical type).
        """
        if self._discovered_storage is not None:
            tags, data = self._discovered_storage.arrow_schemas
            converter = self.data_context.type_converter
            return (
                converter.arrow_schema_to_python_schema(tags),
                converter.arrow_schema_to_python_schema(data),
            )
        if self._function_pod is None:
            return self._read_saved_output_schema()
        # Memoized (ITL-1111). The prediction depends on the data function's declared
        # output types and on the input stream's schema; the ``upstreams`` setter and a
        # job's ``bind`` clear it when the input changes. Never on rows.
        return self._memoized_output_schema(
            columns,
            all_info,
            lambda: (
                self._input_stream.output_schema(columns=columns, all_info=all_info)[0],
                result_data_schema(
                    self._function_pod, self._input_stream.output_schema()[1]
                ),
            ),
        )

    def _read_saved_output_schema(self) -> tuple[Schema, Schema]:
        """Resolve the schema recorded for this node's historical rows."""
        from orcapod.logical_types.identifier import LogicalTypeIdentifierError
        from orcapod.pipeline.serialization import (
            SavedSchemaVersionError,
            deserialize_output_schema,
        )

        try:
            return deserialize_output_schema(
                self._stored_schema,
                self.data_context.type_converter,
            )
        except (LogicalTypeIdentifierError, SavedSchemaVersionError) as exc:
            exc.args = (
                f"Cannot restore the output schema of loaded node {self.label!r}: {exc}",
            )
            raise
        except ValueError as exc:
            raise ValueError(
                f"Cannot restore the output schema of loaded node {self.label!r}: {exc}"
            ) from exc

    def keys(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        if self._discovered_storage is not None:
            tags, data = self._discovered_storage.arrow_schemas
            return tuple(tags.names), tuple(data.names)
        if self._function_pod is None:
            tag_keys = tuple(self._stored_schema.get("tag", {}).keys())
            data_keys = tuple(self._stored_schema.get("data", {}).keys())
            return tag_keys, data_keys
        tag_schema, data_schema = self.output_schema(columns=columns, all_info=all_info)
        return tuple(tag_schema.keys()), tuple(data_schema.keys())

    # ------------------------------------------------------------------
    # Pipeline path
    # ------------------------------------------------------------------

    @property
    def node_identity_path(self) -> tuple[str, ...]:
        """Return the node identity path for observer contextualization.

        When ``table_scope="pipeline_hash"`` (default) the path is
        ``pod.uri + (schema:{pipeline_hash},)`` — all runs that share the same
        pipeline structure are routed to one shared table, with per-run
        disambiguation via the ``_node_content_hash`` row-level column.

        When ``table_scope="content_hash"`` the legacy path is returned:
        ``pod.uri + (schema:{pipeline_hash}, instance:{content_hash})``.

        In read-only/UNAVAILABLE mode (no pod) the path stored from the
        deserialized descriptor is returned (empty tuple when absent).
        """
        if self._discovered_storage is not None:
            return self._discovered_storage.pipeline_path[:-1]
        if self._data_function is None:
            if (
                isinstance(self, FunctionJobNode)
                and self._table_scope == "content_hash"
            ):
                return self._stored_pipeline_path + (
                    f"instance:{self.content_hash().to_hex()}",
                )
            return self._stored_pipeline_path
        isolated = isolating_identity_hashes()
        if not isolated and self._node_identity_path_cache is not None:
            return self._node_identity_path_cache
        pf = self._function_pod
        # Hashes inside a path are bare hex digests: a label never enters a name.
        path = pf.uri + (f"schema:{self.pipeline_hash().to_hex()}",)
        if self._table_scope != "pipeline_hash":
            return path + (f"instance:{self.content_hash().to_hex()}",)
        if not isolated:
            self._node_identity_path_cache = path
        return path

    @property
    def node_name_path(self) -> tuple[str, ...]:
        """The beginning of ``node_identity_path`` up to the function's name.

        ``(<function name>,)``, or ``("side_effect_function", <function name>)`` for
        a pod that takes the invocation context. Unlike the rest of the path it
        holds no hash, so it is the same in every version of Orcapod; tables an
        earlier version wrote for this function are found under it (ITL-954).
        """
        depth = 2 if self.node_type == "side_effect_function" else 1
        return self.node_identity_path[:depth]

    @property
    def node_uri(self) -> tuple[str, ...]:
        """Canonical URI tuple identifying this computation.

        Identical to ``data_function.uri`` at runtime.
        Returns stored value in read-only (deserialized) mode.
        """
        if self._data_function is None:
            return self._stored_node_uri
        return self._data_function.uri

    # ------------------------------------------------------------------
    # Caching
    # ------------------------------------------------------------------

    def clear_cache(self) -> None:
        """Clear the node identity path cache."""
        self._node_identity_path_cache = None
        self._update_modified_time()

    # ------------------------------------------------------------------
    # as_table
    # ------------------------------------------------------------------

    def as_table(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> "pa.Table":
        # A stale cache is cleared before any of it is used: the table and the content
        # hashes are then built from the same rows, and they are the current ones
        # (ITL-1045). ``iter_data`` clears a stale cache too, but only after the
        # cached table would already have been read.
        if self._read_finds_stale():
            self.clear_cache()
        if self._cached_output_table is None:
            self._cached_output_table = self._table_from_pairs(list(self.iter_data()))

        column_config = ColumnConfig.handle_config(columns, all_info=all_info)

        def all_content_hashes() -> "pa.Array[Any]":
            if self._cached_content_hash_column is None:
                self._cached_content_hash_column = pa.array(
                    [data.content_hash().to_string() for _, data in self.iter_data()],
                    type=pa.large_string(),
                )
            return self._cached_content_hash_column

        return self._shape_table(
            self._cached_output_table, column_config, all_content_hashes
        )

    def _read_finds_stale(self) -> bool:
        """Whether a read finds the rows this node holds out of date."""
        return self.is_stale

    def _zero_row_output_table(self) -> "pa.Table | None":
        """This node's rows' table with no row; see ``function_zero_row_table``."""
        if self._discovered_storage is not None:
            tags, data = self._discovered_storage.arrow_schemas
            return pa.schema(
                [*tags, *(field for field in data if field.name not in tags.names)]
            ).empty_table()

        from orcapod.core.function_pod import function_zero_row_table

        return function_zero_row_table(
            self._input_stream,
            self.output_schema()[1],
            self.data_context,
            output_arrow_schema=self._saved_arrow_schema("data"),
        )

    @property
    def arrow_schemas(self) -> "tuple[pa.Schema, pa.Schema] | None":
        """Return a loaded node's saved Arrow pair when both schemas can be restored."""
        if "tag" not in self._stored_schema or "data" not in self._stored_schema:
            return None
        tags = self._saved_arrow_schema("tag")
        data = self._saved_arrow_schema("data")
        if tags is None or data is None:
            return None
        return tags, data

    def _saved_arrow_schema(self, role: Literal["tag", "data"]) -> "pa.Schema | None":
        """A loaded node's output types for one role, or ``None`` for a live one.

        The saved text holds the Arrow types the node's rows were stored with; the
        Python types restored from it can stand for several (``set[int8]`` reads as
        ``set[int]``), so the zero-row table of a loaded node takes the saved Arrow
        types themselves (ITL-640).
        """
        if self._function_pod is not None or not self._stored_schema:
            return None
        from orcapod.pipeline.serialization import arrow_schema_from_texts

        saved = self._stored_schema
        nullable = saved.get("nullable")
        try:
            return arrow_schema_from_texts(
                saved.get(role, {}),
                self.data_context.type_converter,
                None if nullable is None else nullable.get(role, []),
            )
        except (ValueError, TypeError):
            return None

    def _typed_zero_row_table(self) -> "pa.Table | None":
        """This node's zero-row table, without calling the function (ITL-912)."""
        return self._zero_row_table(ZERO_ROW_INPUT_COLUMNS)

    def _zero_row_table(self, config: ColumnConfig) -> "pa.Table | None":
        """``as_table(columns=config)`` with no rows, shaped as ``as_table`` shapes it."""
        table = self._zero_row_output_table()
        if table is None:
            return None
        return self._shape_table(
            table, config, lambda: pa.array([], type=pa.large_string())
        )

    def _table_from_pairs(
        self, pairs: "list[tuple[TagProtocol, DataProtocol]]"
    ) -> "pa.Table":
        """Return the output rows ``pairs`` as one table with every column group.

        Built from each row's own Arrow tables, so every column keeps the type its
        row has: a tag the type of the input's tag, never a type inferred from
        Python values (ITL-928). A row's meta columns (a computed row's
        ``__computed`` flag) are its own bookkeeping, not part of the node's
        output, as for the pod's stream outside a job. With no rows the table is
        ``function_zero_row_table``: the input's tags and system tags and the
        declared data, context and source-info columns, typed as computed rows are
        (ITL-912); only when the input cannot say its Arrow types without rows is
        it built from the declared Python schema.

        Raises:
            InputValidationError: If two rows give one column different Arrow
                types, naming this node, the column and both types.
        """
        if not pairs:
            # No data was produced (node has not been run yet or produced zero
            # outputs): the table computed rows would have, with no row (ITL-912).
            typed = self._zero_row_output_table()
            if typed is not None:
                return typed
            # The input cannot say its Arrow types without rows: the declared schema.
            tag_python_schema, data_python_schema = self.output_schema(all_info=True)
            return pa.Table.from_pylist(
                [],
                schema=arrow_schema_for_types(
                    self.data_context.type_converter,
                    tag_python_schema + data_python_schema,
                ),
            )
        try:
            tag_table = _concat_row_tables(
                [tag.as_table(columns={"system_tags": True}) for tag, _ in pairs]
            )
            data_table = _concat_row_tables(
                [
                    data.as_table(columns={"source": True, "context": True})
                    for _, data in pairs
                ]
            )
        except InputValidationError as exc:
            raise InputValidationError(f"Function node {self.label!r}: {exc}") from exc
        # A data-tag is one column: laid out once, among the tags.
        shared = [c for c in data_table.column_names if c in tag_table.column_names]
        if shared:
            data_table = data_table.drop_columns(shared)
        return arrow_utils.hstack_tables(tag_table, data_table)

    def _shape_table(
        self,
        table: "pa.Table",
        column_config: ColumnConfig,
        content_hashes: "Callable[[], pa.Array[Any]]",
    ) -> "pa.Table":
        """Return ``table`` with the column groups of ``column_config``.

        The content hashes are attached before the rows are sorted by tag
        (``sort_by_tags``), so every row keeps its own hash (ITL-1029).

        Args:
            table: Output rows with every column group (``_table_from_pairs``).
            column_config: The column groups to keep.
            content_hashes: Returns the content hash of each row of ``table``, in the
                order of ``table``; called only when ``column_config`` asks for them.
        """
        tag_keys = self.keys()[0]
        # The sort sees the hash column and the system tags (they break ties).
        return arrow_utils.with_content_hash_column(
            table,
            column_config.content_hash,
            content_hashes,
            lambda carried: arrow_utils.apply_column_config(
                carried, column_config, tag_keys
            ),
        )

    def head(
        self,
        n: int = 10,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> StreamView:
        """Return no rows: a node of this kind holds no data. See ``StreamBase.head``."""
        check_head_size(n)
        return self._head_without_rows(
            ColumnConfig.handle_config(columns, all_info=all_info),
            ViewStatus.UNAVAILABLE,
            note=BLUEPRINT_NOTE,
        )

    def _head_of_pairs(
        self,
        pairs: "Sequence[tuple[TagProtocol, DataProtocol | None]]",
        n: int,
        config: ColumnConfig,
        origin: str,
    ) -> StreamView:
        """Return the first ``n`` of ``pairs`` as this node's head.

        A ``None`` output (a filtered input) is not a row. An ``EmptyData`` placeholder
        (a result kept in an ephemeral database that is gone) has no values to show: it is
        left out and counted in the note.
        """
        rows = [
            (t, d) for t, d in pairs if d is not None and not isinstance(d, EmptyData)
        ]
        missing = sum(1 for _, d in pairs if isinstance(d, EmptyData))
        # At least one row is tabulated even for n == 0 so the empty head has the
        # columns of the rows' own table. Only displayed rows are hashed.
        shown = rows if config.sort_by_tags else rows[: max(n, 1)]
        window, indices = arrow_utils.head_table_window(
            self._table_from_pairs(shown),
            n,
            self.keys()[0] if config.sort_by_tags else (),
        )
        table = self._shape_table(
            window,
            dataclasses.replace(config, sort_by_tags=False),
            lambda: pa.array(
                [shown[i][1].content_hash().to_string() for i in indices],
                type=pa.large_string(),
            ),
        )
        note = None
        if missing:
            note = (
                f"{missing:,} {'result' if missing == 1 else 'results'} not shown: "
                "kept in an ephemeral database that is gone"
            )
        return StreamView.of_rows(
            self,
            table,
            tag_columns=self.keys(columns=config)[0],
            total_rows=len(rows),
            origin=origin,
            note=note,
        )

    def __repr__(self) -> str:
        # The input by class and label only: its own repr would nest every path (ITL-1111).
        return (
            f"{type(self).__name__}(label={self.label!r}, "
            f"data_function={self._data_function!r}, "
            f"input_stream={short_stream_repr(self._input_stream)})"
        )

    def require_storable_results(self, result_database: ArrowDatabaseProtocol) -> None:
        """Refuse a result database that cannot store this node's result table (ITL-1162).

        Nothing is computed and nothing changes. A node without its function stores
        no results and is not checked.

        Args:
            result_database: The database results would be stored in (the
                persistent result database or an ephemeral one).

        Raises:
            ValueError: If a result table's path (in ``result_database`` or a
                function's own result database) is deeper than its database allows,
                naming this node.
            UnstorableColumnError: If the database cannot store a column, naming
                this node.
        """
        self._refuse_if_job_marked("read a node of")
        if self._function_pod is None:
            return
        try:
            CachedFunctionPod(
                self._function_pod, result_database=result_database
            ).require_storable_results()
        except UnstorableColumnError as exc:
            exc.add_context(node_label=self.label)
            raise
        except ValueError as exc:
            # A result table's path deeper than its database allows (ITL-1871).
            raise ValueError(f"Node {self.label!r}: {exc}") from exc

    @abstractmethod
    def set_ephemeral_database(self, database: "ArrowDatabaseProtocol | None") -> None:
        """Assign or remove the ephemeral result database for this node.

        ``FunctionJobNode`` overrides this with a real implementation that routes
        new computation results to ``database`` instead of the persistent result
        database. ``FunctionNode`` (blueprint) provides a no-op override.

        Args:
            database: An ``ArrowDatabaseProtocol`` instance to attach, or ``None``
                to detach.
        """


# ---------------------------------------------------------------------------
# FunctionNode — thin blueprint (no DB)
# ---------------------------------------------------------------------------


class FunctionNode(FunctionNodeBase):
    """Thin blueprint descriptor for a function pod invocation.

    Carries no database references.  Calling ``iter_data()`` raises
    ``PipelineJobRequiredError`` — wrap the containing ``Pipeline`` in a
    ``PipelineJob`` to obtain an executable ``FunctionJobNode``.

    This is the node type recorded inside a ``Pipeline`` context manager
    and serialized to disk via ``Pipeline.save()``.
    """

    _saved_identity_inputs: tuple[StreamProtocol, ...] | None = None

    def _object_hash(self) -> ContentHash:
        """Key a read-only blueprint object by its recorded graph identity."""
        if self._function_pod is None:
            return ContentHash.from_string(self._descriptor["content_hash"])
        return super()._object_hash()

    def _identity_inputs(self) -> tuple[StreamProtocol, ...]:
        """Retain a restored blueprint node's input for its identity walk."""
        if self._saved_identity_inputs is not None:
            return self._saved_identity_inputs
        return super()._identity_inputs()

    def _identity_leaf(self, walk: IdentityWalkProtocol) -> None:
        """A blueprint function remains a computation when its pod is unavailable."""
        return None

    def __init__(
        self,
        function_pod: FunctionPodProtocol,
        input_stream: StreamProtocol,
        tracker_manager: TrackerManagerProtocol | None = None,
        label: str | None = None,
        config: OrcapodConfig | None = None,
        table_scope: Literal["pipeline_hash", "content_hash"] = "pipeline_hash",
        ephemeral: bool = False,
    ):
        super().__init__(
            function_pod=function_pod,
            input_stream=input_stream,
            tracker_manager=tracker_manager,
            label=label,
            config=config,
            table_scope=table_scope,
            ephemeral=ephemeral,
        )
        # Blueprint nodes have no in-memory output table cache
        self._cached_output_table: "pa.Table | None" = None
        self._cached_content_hash_column: "pa.Array | None" = None

    def set_ephemeral_database(self, database: "ArrowDatabaseProtocol | None") -> None:
        """No-op — blueprint nodes carry no database references."""

    # ------------------------------------------------------------------
    # from_descriptor — reconstruct from a serialized pipeline descriptor
    # ------------------------------------------------------------------

    @classmethod
    def from_descriptor(
        cls,
        descriptor: dict[str, Any],
        function_pod: FunctionPodProtocol | None,
        input_stream: StreamProtocol | None,
        databases: dict[str, Any],
        *,
        function_unavailable: bool = False,
    ) -> "FunctionNode":
        """Construct a FunctionNode from a serialized descriptor.

        When *function_pod* and *input_stream* are both provided the node
        operates in full mode -- constructed normally via ``__init__``.
        When *function_pod* is ``None`` the node is created in read-only
        mode with metadata from the descriptor; computation methods will
        raise ``PipelineJobRequiredError``.

        Args:
            descriptor: The serialized node descriptor dict.
            function_pod: An optional live function pod.  ``None`` for
                read-only mode.
            input_stream: An optional live input stream.  ``None`` for
                read-only mode.
            databases: Mapping of database role names (``"pipeline"``,
                ``"result"``) to database instances.
            function_unavailable: A full load could not restore the function.

        Returns:
            A new ``FunctionNode`` instance.
        """
        from orcapod.pipeline.serialization import LoadStatus

        if "table_scope" not in descriptor:
            raise ValueError(
                f"FunctionNode descriptor is missing required 'table_scope' field: "
                f"{descriptor.get('label', '<unlabeled>')}"
            )
        raw_table_scope = descriptor["table_scope"]
        if raw_table_scope not in ("pipeline_hash", "content_hash"):
            raise ValueError(
                f"FunctionNode descriptor has invalid 'table_scope' value "
                f"{raw_table_scope!r} for {descriptor.get('label', '<unlabeled>')}; "
                f"expected one of ('pipeline_hash', 'content_hash')"
            )
        table_scope = cast(Literal["pipeline_hash", "content_hash"], raw_table_scope)
        ephemeral = saved_ephemeral_flag(descriptor)

        if function_pod is not None and input_stream is not None:
            # Full / READ_ONLY / CACHE_ONLY mode: construct normally via __init__.
            node = cls(
                function_pod=function_pod,
                input_stream=input_stream,
                label=descriptor.get("label"),
                config=OrcapodConfig.from_node_descriptor(descriptor),
                table_scope=table_scope,
                ephemeral=ephemeral,
            )
            node._descriptor = descriptor

            # Determine mode based on upstream availability and function type.
            from orcapod.core.data_function_proxy import DataFunctionProxy

            input_unavailable = (
                hasattr(input_stream, "load_status")
                and input_stream.load_status == LoadStatus.UNAVAILABLE
            )
            if input_unavailable:
                node._load_status = LoadStatus.CACHE_ONLY
            elif isinstance(function_pod.data_function, DataFunctionProxy):
                node._load_status = LoadStatus.READ_ONLY
            else:
                node._load_status = LoadStatus.FULL
            return node

        # Read-only mode: bypass __init__, set minimum required state
        node = cls.__new__(cls)

        # From LabelableMixin
        node._label = descriptor.get("label")

        # From DataContextMixin
        node._data_context = contexts.resolve_saved_context(
            descriptor.get("data_context_key")
        )
        node._orcapod_config = OrcapodConfig.from_node_descriptor(descriptor)

        # From ContentIdentifiableBase
        node._content_hash_cache = {}
        node._cached_int_hash = None

        # From PipelineElementBase
        node._pipeline_hash_cache = {}

        # From TemporalMixin
        node._modified_time = None

        # From FunctionNodeBase
        node._function_pod = None
        node._data_function = None
        node._input_stream = None
        node._saved_identity_inputs = () if input_stream is None else (input_stream,)
        node.tracker_manager = DEFAULT_TRACKER_MANAGER

        # Blueprint-level table caches
        node._cached_output_table = None
        node._cached_content_hash_column = None

        # Descriptor metadata for read-only access
        node._stored_content_hash = None
        node._descriptor = descriptor
        node._stored_schema = descriptor.get("output_schema", {})
        node._stored_pipeline_hash = descriptor.get("pipeline_hash")
        node._stored_pipeline_path = tuple(descriptor.get("pipeline_path", ()))
        node._stored_node_uri = tuple(descriptor.get("node_uri") or [])
        node._stored_result_record_path = tuple(
            descriptor.get("result_record_path", ())
        )
        node._table_scope = table_scope
        node._node_identity_path_cache = None
        node._ephemeral = ephemeral

        node._load_status = (
            LoadStatus.READ_ONLY if function_unavailable else LoadStatus.UNAVAILABLE
        )

        node._node_type = descriptor["node_type"]
        if node._node_type == "side_effect_function":
            warn_provisional_pod(CONTEXT_FUNCTION_POD)

        return node

    # ------------------------------------------------------------------
    # iter_data — raises PipelineJobRequiredError
    # ------------------------------------------------------------------

    def iter_data(self) -> Iterator[tuple[TagProtocol, DataProtocol]]:
        """Raise ``PipelineJobRequiredError`` — blueprint nodes cannot produce data.

        Raises:
            PipelineJobRequiredError: Always.
        """
        raise PipelineJobRequiredError(
            f"FunctionNode '{self.label}' is a blueprint — it carries no database "
            "references and cannot produce data directly.  "
            "Wrap the containing Pipeline in a PipelineJob to obtain an executable "
            "FunctionJobNode."
        )
        # yield is needed to satisfy the Iterator return type annotation
        return  # pragma: no cover
        yield  # pragma: no cover

    def as_node(self) -> FunctionNode:
        """Return the lightweight blueprint equivalent of this node.

        Returns a fresh ``FunctionNode`` with the same function pod, input
        stream, label, table scope, and tracker manager.  Its
        ``content_hash()`` / ``pipeline_hash()`` are identical to those of
        this node.

        Returns:
            A new equivalent ``FunctionNode``.

        Raises:
            RuntimeError: If this node is in UNAVAILABLE state (no live
                function pod).  UNAVAILABLE nodes cannot be cloned into a
                usable blueprint — callers must handle this status before
                invoking ``as_node()``.
        """
        if self._function_pod is None:
            raise RuntimeError(
                f"Cannot clone FunctionNode {self._label!r} into a blueprint: "
                "the node is UNAVAILABLE (no live function pod was provided when "
                "it was loaded). Only FULL or READ_ONLY nodes support as_node()."
            )
        return FunctionNode(
            function_pod=self._function_pod,
            input_stream=self._input_stream,
            label=self._label,
            table_scope=self._table_scope,
            tracker_manager=self.tracker_manager,
            ephemeral=self._ephemeral,
        )


# ---------------------------------------------------------------------------
# _ResultDatabaseReader — minimal result accessor for read-only stubs
# ---------------------------------------------------------------------------


class _ResultDatabaseReader:
    """Minimal result-database accessor for read-only ``FunctionJobNode`` stubs.

    Used by ``FunctionJobNode.attach_databases()`` when ``_function_pod`` is
    ``None`` (i.e., nodes loaded from a saved job without a live function pod).
    Provides the ``result_database`` and ``record_path`` attributes that
    ``get_all_records()`` and ``_load_cached_entries()`` require, without
    needing a ``CachedFunctionPod``.
    """

    def __init__(
        self,
        result_database: ArrowDatabaseProtocol,
        record_path: tuple[str, ...],
        *,
        versioned: bool = False,
    ) -> None:
        self.result_database = result_database
        self._record_path = record_path
        self._versioned = versioned

    @property
    def record_path(self) -> tuple[str, ...]:
        """Path to cached records in the result database (versioned).

        ``_record_path + (revision, RESULT_DB_SCHEMA_VERSION)``, as
        ``CachedFunctionPod.record_path``, so that stub nodes (loaded from a saved job)
        resolve to the same storage location as live nodes. ``_record_path`` is the
        saved uri, whose last part is the data function type and its major; the
        revision is the one this version of Orcapod declares for that type (ITL-1259).
        """
        if self._versioned or not self._record_path:
            return self._record_path
        revision = declaration_for(self._record_path[-1]).revision_component
        return self._record_path + (revision, RESULT_DB_SCHEMA_VERSION)


# ---------------------------------------------------------------------------
# FunctionJobNode — DB-backed execution node
# ---------------------------------------------------------------------------


class _JoinedRecords(NamedTuple):
    """Internal result type returned by ``_fetch_joined_records``.

    Attributes:
        table: The joined ``pa.Table`` for rows that matched in the result DB.
            Always includes a ``INSTANCE_ID_COL`` column.
        taginfo_columns: Column names from the pipeline database fetch,
            captured before the join. Used by ``_load_cached_entries`` to
            derive tag keys in the CACHE_ONLY fallback path.
        empty_data_tokens: Mapping from ``instance_id`` bytes to an
            ``EmptyData`` token for each ephemeral tag row whose result
            was not found in either database (cross-session miss). Empty dict
            when no ephemeral misses occurred.
        empty_taginfo_rows: Mapping from ``instance_id`` bytes to the raw
            taginfo row dict for each entry in ``empty_data_tokens``: its
            bookkeeping columns (the recording time) are read from it.
        empty_taginfo_tables: Mapping from ``instance_id`` bytes to the same
            taginfo row as a one-row Arrow table, with its stored Arrow types.
            ``_load_cached_entries`` builds the tag of each token from it, never
            from Python values (ITL-1298).
        data_tags: The data-tags the pipeline table marks (ITL-1019),
            checked against the node's pod when it has one.
    """

    table: pa.Table
    taginfo_columns: tuple[str, ...]
    empty_data_tokens: dict[bytes, EmptyData]
    empty_taginfo_rows: dict[bytes, dict]
    empty_taginfo_tables: dict[bytes, pa.Table]
    data_tags: tuple[str, ...]


# ``_fetch_joined_records`` decides which stored rows belong together with Polars,
# and takes every column of its result from the stored Arrow tables (ITL-1295):
# Polars changed some types on the way through (a ``date64`` value came back at
# midnight) and panicked on others (``decimal256``). Polars sees only the
# bookkeeping columns below and a row number per table; the row-number columns are
# meta-prefixed, so no stored column has their names.
_TAGINFO_ROW = "__fetch_taginfo_row"
_RESULT_ROW = "__fetch_result_row"
_EPHEMERAL_RESULT_ROW = "__fetch_ephemeral_result_row"

# Logged for inputs with persistent records and no matching result in either store.
_NO_STORED_RESULT_MESSAGE = (
    "%d inputs have persistent pipeline records but no stored result matching their "
    "records in either result database (the results may have been deleted externally). "
    "A full run takes the result the store holds for the input, or computes it when "
    "there is none; a load-only run skips it."
)

# The pipeline-table columns the fetch filters, joins and reads entries by.
_TAGINFO_MATCH_COLUMNS = (
    constants.NODE_CONTENT_HASH_COL,
    constants.NODE_HASH_COL,
    constants.IS_EPHEMERAL_COL,
    constants.DATA_RECORD_ID,
    INSTANCE_ID_COL,
)


def _row_frame(table: "pa.Table", columns: Sequence[str], row: str) -> "pl.DataFrame":
    """Return a Polars frame of some of a table's columns and its row numbers.

    Args:
        table: A stored table.
        columns: The columns to include; those the table lacks are left out.
        row: The name of the row-number column (``int64``).

    Returns:
        The frame: the present ``columns``, in their order, then ``row``.
    """
    names = [name for name in columns if name in table.column_names]
    arrays = [table.column(name) for name in names]
    arrays.append(pa.chunked_array([pa.array(range(table.num_rows), pa.int64())]))
    return cast(
        "pl.DataFrame", pl.from_arrow(pa.Table.from_arrays(arrays, names=[*names, row]))
    )


def _joined_from_stored(
    matched: "pl.DataFrame",
    taginfo: "pa.Table",
    parts: Sequence[tuple[str, "pa.Table"]],
) -> "pa.Table":
    """Build the joined records from the stored tables, by the rows Polars matched.

    Pipeline columns come first, followed by result columns in order of first
    appearance across ``parts``. The result's copy of the record id is skipped.
    Overlaps take the suffix ``_right``. Input and output tokens already have
    distinct names. A column a part lacks is null in that part's rows.

    Args:
        matched: The matched rows, in output order: a ``_TAGINFO_ROW`` column and,
            per part, its row-number column (null in the other parts' rows). The
            rows of each part are contiguous, in the order of ``parts``.
        taginfo: The stored pipeline table.
        parts: Per result table, in concatenation order: its row-number column in
            ``matched`` and the table.

    Returns:
        The joined table, every value taken from the stored tables.
    """
    taginfo_rows = matched.get_column(_TAGINFO_ROW).to_arrow()
    names = list(taginfo.column_names)
    columns: list[Any] = [taginfo.column(name).take(taginfo_rows) for name in names]
    # Output name -> stored column name, per part.
    result_names: dict[str, str] = {}
    for _, results in parts:
        for name in results.column_names:
            if name == constants.DATA_RECORD_ID:
                continue
            out = f"{name}_right" if name in names else name
            result_names.setdefault(out, name)
    part_rows = []
    for row_column, _ in parts:
        rows = matched.get_column(row_column)
        part_rows.append(rows.drop_nulls().to_arrow())
    for out, name in result_names.items():
        chunks: list[Any] = []
        arrow_type = next(
            results.schema.field(name).type
            for _, results in parts
            if name in results.column_names
        )
        for (_, results), rows in zip(parts, part_rows):
            if name in results.column_names:
                chunks.extend(results.column(name).take(rows).chunks)
            else:
                chunks.append(pa.nulls(len(rows), arrow_type))
        names.append(out)
        columns.append(pa.chunked_array(chunks, type=arrow_type))
    return pa.Table.from_arrays(columns, names=names)


class FunctionJobNode(ProvenanceMethods, RunHoldingNode, FunctionNodeBase):
    """DB-backed execution node for function pod invocations.

    Created by ``PipelineJob`` at run time; never recorded inside a plain
    ``Pipeline``.  Carries all persistence logic: ``CachedFunctionPod``
    wrapping, pipeline records, and two-phase ``iter_data()`` / async
    execution.
    """

    # Set once a read has reported the stored rows it skipped (rows of another data
    # context); a class default so nodes rebuilt from a saved descriptor start unset.
    _skipped_rows_reported: bool = False
    # The job file's expected row count and whether it was checked (ITL-1043); class
    # defaults so a node attached before ``from_descriptor`` sets them has them.
    _expected_row_count: int | None = None
    _row_count_checked: bool = False
    # Set once stored rows of other generations have been accounted for. A node
    # that delivers side effects unsets it at the start of every run.
    _stale_tables_checked: bool = False
    # Set once the rows of the current tables were counted by data context.
    _current_tables_checked: bool = False
    # Preflight the first miss before invoking user code. Each commit checks again.
    _pipeline_preflight_checked: bool = False
    # The Arrow type of each source-info column this node's pipeline table holds
    # (stored, or recorded by this node since); ``None`` until first needed.
    _token_column_types: "dict[str, pa.DataType] | None" = None
    # Set once a database that cannot list its tables was reported.
    _unlisted_store_reported: bool = False
    # Instance ids of the inputs of the last completed run in this process, each with
    # its number of inputs; None when no run completed (ITL-1093). A class default so
    # nodes rebuilt from a saved descriptor start without a run.
    _run_entry_counts: Counter[bytes] | None = None
    # The same instance ids in the order the run emitted its rows (ITL-1432): the
    # order the rows are held in, so a read gives them as downstream received them.
    _run_entry_order: tuple[bytes, ...] = ()
    # Whether the last completed run was load-only, and how many of its inputs had no
    # stored result (ITL-1095). Class defaults for nodes rebuilt from a descriptor.
    _run_load_only: bool = False
    _run_not_stored: int = 0
    # Rows of the last completed run whose function raised (error_policy "continue"):
    # such a run is never current, so the next run retries them (ITL-1095).
    _run_failed: int = 0
    # Instance ids whose in-memory entry a load-only run chose differently from a full
    # run: an older matched record that a newer record, its result missing from the
    # selected result database, would hide in a full run (ITL-2217). A full run drops
    # these entries before it looks anything up, so it selects as it always has.
    _load_only_choices: frozenset[bytes] = frozenset()
    # A restored node's latest committed run, independent of held output and
    # of later bindings: its content hash, its path (which can differ from the
    # descriptor's path) and the node hash its rows were written under.
    _committed_run: tuple[ContentHash, tuple[str, ...], ContentHash] | None = None
    # The writer of the saved run of a reopened node.
    _saved_node_hash: str | None = None

    def _live_node_hash(self) -> ContentHash:
        """Identify the current wiring, or the writer of a read-only node's rows."""
        if self._function_pod is None and self._saved_node_hash is not None:
            return ContentHash.from_string(self._saved_node_hash)
        return self.node_hash()

    def _stored_view_node_hash(self) -> ContentHash:
        """Return the node hash of the rows the stored view reads (ITL-2237).

        The run this node committed in this process is read under the node hash
        it was written with; a reopened node's saved run under the node hash
        saved with it; any other node's under its live node hash.
        """
        if self._committed_run is not None:
            return self._committed_run[2]
        if self._saved_node_hash is not None:
            return ContentHash.from_string(self._saved_node_hash)
        return self._live_node_hash()

    def _own_row_values(self, saved_hash: ContentHash | None) -> dict[str, bytes]:
        """Return the stored values that make a pipeline row this node's (ITL-2237).

        A row is this node's when it holds both this node's content hash and
        node hash (the live ones, or the selected saved run's): one table holds the rows of
        every node with one pipeline hash, also of nodes bound to the same
        sources under other slot names.

        Args:
            saved_hash: The saved run's content hash, or ``None`` for the live one.
        """
        node_hash = (
            self._live_node_hash()
            if saved_hash is None
            else self._stored_view_node_hash()
        )
        return {
            constants.NODE_CONTENT_HASH_COL: (
                saved_hash or self.content_hash()
            ).to_prefixed_digest(),
            constants.NODE_HASH_COL: node_hash.to_prefixed_digest(),
        }

    @property
    def _stored_run_content_hash(self) -> ContentHash | None:
        """Resolve the stored view's key independently of the live inputs."""
        if self._committed_run is not None:
            return self._committed_run[0]
        if self._stored_content_hash is not None:
            return ContentHash.from_string(self._stored_content_hash)
        return None

    def _stage_committed_run(self, publication: RunPublication) -> None:
        """Prepare to select the completed full run for stored reads."""
        if self._descriptor and self._function_pod is not None:
            with self._identity_lock:
                previous_hash = self._stored_run_content_hash
                run_hash = self.content_hash()
                publication.stage(
                    self,
                    _committed_run=(
                        run_hash,
                        self._versioned_pipeline_path,
                        self._live_node_hash(),
                    ),
                    _expected_row_count=None,
                )
                if run_hash != previous_hash:
                    publication.invalidations.append(self._invalidate_identity_chains)

    def __init__(
        self,
        function_pod: FunctionPodProtocol,
        input_stream: StreamProtocol,
        tracker_manager: TrackerManagerProtocol | None = None,
        label: str | None = None,
        config: OrcapodConfig | None = None,
        # Optional DB params for persistent mode:
        pipeline_database: ArrowDatabaseProtocol | None = None,
        result_database: ArrowDatabaseProtocol | None = None,
        ephemeral_database: ArrowDatabaseProtocol | None = None,
        table_scope: Literal["pipeline_hash", "content_hash"] = "pipeline_hash",
        ephemeral: bool = False,
    ):
        super().__init__(
            function_pod=function_pod,
            input_stream=input_stream,
            tracker_manager=tracker_manager,
            label=label,
            config=config,
            table_scope=table_scope,
            ephemeral=ephemeral,
        )

        # stream-level caching state
        self._cached_output_datas: dict[
            bytes, tuple[TagProtocol, DataProtocol | None]
        ] = {}
        self._cached_output_table: "pa.Table | None" = None
        self._cached_content_hash_column: "pa.Array | None" = None
        self._run_entry_counts = None
        self._run_entry_order = ()

        # DB persistence state (initially None; set via __init__ params or attach_databases)
        self._pipeline_database: ArrowDatabaseProtocol | None = None
        self._cached_function_pod: CachedFunctionPod | None = None

        # Ephemeral result database (None until set_ephemeral_database() is called by the pipeline)
        self._ephemeral_result_database: "ArrowDatabaseProtocol | None" = None
        self._ephemeral_cached_pod: CachedFunctionPod | None = None

        # Set by from_descriptor() for a loaded node whose job file records how many
        # pipeline records its run had in the database (ITL-1043); checked once per
        # database, with a warning only: the database is the source of truth.
        self._expected_row_count: int | None = None
        self._row_count_checked: bool = False
        # Batched commits, set only while PipelineJob.run runs the node (ITL-919).
        self._commit_every_rows: int | None = None
        self._results_in_order = False
        self._rows_since_commit = 0
        self._commit_failed = False
        # Pipeline records waiting for their outputs' hashes, while a sync run holds
        # a batch whose outputs fetch; ``finish`` inside ``_execute_fetching_outputs``
        # records them and empties the list (ITL-1789).
        self._deferred_records: list[_DeferredRecord] | None = None

        self.attach_databases(
            pipeline_database=pipeline_database,
            result_database=result_database,
            ephemeral_database=ephemeral_database,
        )
        if ephemeral and ephemeral_database is None:
            # An ephemeral node always has somewhere to hold its results (ITL-2184):
            # its own in-memory database, until a job or the caller gives another.
            from orcapod.databases import InMemoryArrowDatabase

            self.set_ephemeral_database(InMemoryArrowDatabase())
        # A node that has not run in this process holds nothing and is stale (ITL-1095).
        self._set_modified_time(None)

    @property
    def _versioned_pipeline_path(self) -> tuple[str, ...]:
        """Pipeline DB path with schema version suffix appended.

        All pipeline DB reads and writes use this path (not ``node_identity_path``
        directly) so that v0 and v1 schema data live at physically separate locations.
        """
        if self._discovered_storage is not None:
            return self._discovered_storage.pipeline_path
        return self.node_identity_path + (PIPELINE_DB_SCHEMA_VERSION,)

    @property
    def _stored_data_context_key(self) -> str:
        """Key of the data context this node writes on its rows and reads back.

        If the function pod is unavailable, the context comes from the descriptor.
        """
        context = (
            self._data_context if self._function_pod is None else self.data_context
        )
        return context.context_key

    @property
    def _delivers_side_effects(self) -> bool:
        """Whether running this node is an external action.

        True for a function pod that takes the invocation context (``ctx_arg``):
        its call is a side effect, and its completions are its function tables.
        """
        return (
            self._function_pod is not None
            and self._function_pod.ctx_arg_name is not None
        )

    def _begin_run(self) -> None:
        """Reset schema preflight and refresh the stored tables for this run.

        The stored tables are read from the store's current version
        (``_refresh_stored_tables``), so the run reuses every result committed before
        it started, also through another database handle or by another job sharing
        the result database, and the stale-completion check below reads what is
        stored now (ITL-1408).

        Tables written before v0.3, and completions of another data context, can
        appear in a database between two runs of one node object. A node that
        delivers side effects must find them before it delivers anything, so it looks
        for them at the start of every run, its current tables included, also when
        every input is already held in memory; other nodes report once, when they
        first read the database.

        Raises:
            SideEffectLogDataContextError: If this node delivers side effects and
                completions it cannot match exist; nothing has been delivered then.
        """
        self._pipeline_preflight_checked = False
        self._token_column_types = None
        self._drop_load_only_choices()
        self._refresh_stored_tables()
        if self._delivers_side_effects:
            self._stale_tables_checked = False
            self._current_tables_checked = False
            self._account_for_stale_tables()

    def _invocation_write_database(self) -> contextlib.AbstractContextManager[None]:
        """Register the pipeline store when the node can deliver side effects."""
        if self._delivers_side_effects:
            return invocation_write_database(self._pipeline_database)
        return contextlib.nullcontext()

    def _refresh_stored_tables(self, *, saved_run: bool = False) -> None:
        """Read this node's stored tables from the store's current version (ITL-1408).

        The one place a node looks at its stored tables again: its pipeline table and
        its result tables (persistent and ephemeral), every table its reads and its
        stale-completion check read. Called at the start of every run (``_begin_run``,
        and a load-only run) and at every read of what is stored
        (``get_all_records``, so ``stored_source()``): once per run or per read call and
        per table, never per row. Each node refreshes its own tables, so two nodes
        of one job that share a result table each look at it once in a run.

        Every database implements ``refresh_table`` (``ArrowDatabaseProtocol``). A
        handle that keeps what it loaded of a table (the Delta database) would otherwise miss rows
        committed since through another handle; for it this costs one read of each
        table's log, and the table's index is rebuilt only when its version moved.
        Other databases read the store on every read: their ``refresh_table`` does
        nothing.
        """
        saved_hash = self._saved_view_hash if saved_run else None
        tables: list[tuple[ArrowDatabaseProtocol, tuple[str, ...]]] = []
        if self._pipeline_database is not None:
            tables.append(
                (self._pipeline_database, self._saved_view_pipeline_path(saved_hash))
            )
        for pod in (self._cached_function_pod, self._ephemeral_cached_pod):
            if pod is not None and pod.record_path:
                path = (
                    pod.record_path
                    if saved_hash is None
                    else self._saved_view_result_path(pod.result_database, saved_hash)
                )
                tables.append((pod.result_database, path))
        for database, record_path in tables:
            database.refresh_table(record_path)

    def _account_for_stale_tables(self) -> None:
        """Report or refuse stored rows of other generations.

        Done once per node object; a node that delivers side effects does it at
        the start of every run (``_begin_run``), its current tables included: they are
        read and counted by data context at every run, as they are stored then (the
        run refreshes them first), so completions marked with another data context
        since the last run are found before anything is delivered (ITL-1408). Other
        nodes read their current tables the first time only.

        A pipeline table at another layout than this version's (``pdb_v3``) was written
        by another version of Orcapod: its rows are not read as results and are left
        unchanged, and their number is reported (ITL-944). Such tables are looked for
        at this node's own path and, because the hashes in a path can differ between
        versions, anywhere under the function's name in the database (ITL-954). A node
        that delivers side effects fails instead, and for it the result tables and
        rows of another data context in the current tables count too: none of them
        can be matched with current inputs, so every side effect would be delivered
        again.

        Raises:
            SideEffectLogDataContextError: If this node delivers side effects and
                such rows exist; nothing has been delivered or written then.
        """
        if (
            self._discovered_storage is not None
            or self._stale_tables_checked
            or self._pipeline_database is None
        ):
            return
        context_key = self._stored_data_context_key
        delivers = self._delivers_side_effects
        found = find_stale_tables(
            self._pipeline_database,
            current=(self._versioned_pipeline_path, context_key)
            if delivers and not self._current_tables_checked
            else None,
            name_path=self.node_name_path or None,
        )
        if delivers:
            for cached_pod in (self._cached_function_pod, self._ephemeral_cached_pod):
                if cached_pod is not None:
                    found.include(
                        cached_pod.stale_result_tables(
                            include_current=not self._current_tables_checked
                        )
                    )
            if found.unlisted:
                # That the database cannot list its tables is reported once per node
                # object and attached database, not at every run.
                if self._unlisted_store_reported:
                    found = StaleTables(tables=found.tables)
                self._unlisted_store_reported = True
        try:
            account_for_stale_tables(
                found, delivers_side_effects=delivers, current_context=context_key
            )
        except OrcapodDatabaseError as exc:
            exc.add_context(node_label=self.label)
            raise
        if delivers:
            for cached_pod in (self._cached_function_pod, self._ephemeral_cached_pod):
                if cached_pod is not None:
                    cached_pod.stale_result_tables_accounted_for()
        self._stale_tables_checked = True
        self._current_tables_checked = True

    # ------------------------------------------------------------------
    # attach_databases
    # ------------------------------------------------------------------

    def require_storable_tables(
        self,
        pipeline_database: ArrowDatabaseProtocol,
        result_database: ArrowDatabaseProtocol | None = None,
    ) -> None:
        """Refuse databases that cannot store this node's tables (ITL-1162).

        Checks the result table (``CachedFunctionPod.require_storable_results``)
        against ``result_database`` and the pipeline records' own columns against
        ``pipeline_database``. Nothing is computed and nothing changes. A node
        loaded without its function stores nothing and is not checked.

        Args:
            pipeline_database: The database for pipeline records.
            result_database: The database for results; defaults to
                ``pipeline_database.at("_result")``, as in ``attach_databases``.

        Raises:
            InputValidationError: If the node passes data-tags through and
                ``pipeline_database`` cannot keep their marker (ITL-1019).
            UnstorableColumnError: If a database cannot store a column, naming
                this node.
        """
        self._refuse_if_job_marked("read a node of")
        if self._function_pod is None:
            return
        require_storable_path(
            pipeline_database,
            lambda: self._versioned_pipeline_path,
            node_label=self.label,
        )
        # A table must state its data-tags (ITL-1019): a database that cannot
        # is refused first, with the two ways out, as ``attach_databases`` refuses it.
        require_database_keeps_marker(
            pipeline_database, fall_through_tags(self._function_pod)
        )
        if result_database is None:
            result_database = pipeline_database.at("_result")
        self.require_storable_results(result_database)
        from orcapod.databases.spiraldb_keyed.write_scope import writable_connectors

        try:
            require_storable(pipeline_database, _pipeline_meta_schema())
            if writable_connectors((pipeline_database,)) and not schema_requires_io(
                self._input_stream, ColumnConfig()
            ):
                tags, _ = typed_arrow_schemas(self._input_stream)
                require_storable(pipeline_database, tags)
        except UnstorableColumnError as exc:
            exc.add_context(node_label=self.label)
            raise

    def attach_databases(
        self,
        pipeline_database: ArrowDatabaseProtocol | None = None,
        result_database: ArrowDatabaseProtocol | None = None,
        ephemeral_database: ArrowDatabaseProtocol | None = None,
    ) -> None:
        """Attach databases for persistent caching and pipeline records.

        For live nodes (``_function_pod`` is set), creates a
        ``CachedFunctionPod`` wrapping the original function pod for result
        caching.  For read-only stubs (``_function_pod`` is ``None``, e.g.
        nodes loaded from a saved job), creates a ``_ResultDatabaseReader``
        using the record path stored in the descriptor so that
        ``get_all_records()`` and ``_load_cached_entries()`` still work.

        When ``pipeline_database`` is ``None``, the persistent-DB portion of
        setup is skipped entirely — no ``CachedFunctionPod`` is created and
        ``_pipeline_database`` is left as ``None``.  Only
        ``ephemeral_database`` wiring proceeds in that case.

        The databases are expected to be pre-scoped by the pipeline (via
        ``db.at(*pipeline_name).at("_result")`` etc.) so no additional path
        prefix is needed here.

        Args:
            pipeline_database: Database for pipeline records. Pass ``None``
                to skip persistent-DB setup (ephemeral-only or deferred
                wiring).
            result_database: Database for cached results. Defaults to
                ``pipeline_database.at("_result")`` when ``pipeline_database``
                is not ``None``.
            ephemeral_database: Optional ephemeral database to attach immediately
                via ``set_ephemeral_database()``. Equivalent to calling
                ``set_ephemeral_database(ephemeral_database)`` after
                ``attach_databases()``.
        """
        self._refuse_if_job_marked("change a node of")
        if pipeline_database is not None:
            # A database that cannot store this node's tables refuses them now,
            # before anything runs or changes (ITL-1162).
            self.require_storable_tables(pipeline_database, result_database)
        if ephemeral_database is not None:
            self.require_storable_results(ephemeral_database)
        # A node a job owns changes its job: the job is marked first and unmarked
        # only when the whole installation (the ephemeral database included) ends
        # normally, so an interruption at any later line leaves the job refusing
        # every use (ITL-2210). A node no job owns has no job to mark: its
        # installation is atomic instead, every new value stored by one call,
        # so an interruption leaves the previous databases or the new
        # ones, never a writer of one beside a pipeline database of another.
        job = self._pipeline_job() if self._pipeline_job is not None else None
        mark_interrupted = getattr(job, "_mark_interrupted", None)
        with (
            mark_interrupted("attaching databases to a node")
            if mark_interrupted is not None
            else contextlib.nullcontext()
        ):
            self._attach_databases(
                pipeline_database, result_database, ephemeral_database
            )

    def _attach_databases(
        self,
        pipeline_database: ArrowDatabaseProtocol | None,
        result_database: ArrowDatabaseProtocol | None,
        ephemeral_database: ArrowDatabaseProtocol | None = None,
    ) -> None:
        """Install the validated databases, every new value in one call.

        Everything is built first; the writers and the database references are
        then stored by one dictionary update, so a stop at any line leaves either
        the previous set or the new one (ITL-2210).
        """
        from orcapod.pipeline.serialization import LoadStatus

        cached_pod: Any = self._cached_function_pod
        load_status = self._load_status
        new_pipeline_database = self._pipeline_database
        if pipeline_database is not None:
            if result_database is None:
                # Default result database is pipeline_database scoped to "_result"
                # so that results are stored separately from pipeline-level records.
                result_database = pipeline_database.at("_result")
            if self._function_pod is not None:
                # Normal path: wrap in CachedFunctionPod for compute + cache.
                # A fall-through pod's results are its plain pod's (ITL-1023).
                cached_pod = CachedFunctionPod(
                    result_pod(self._function_pod),
                    result_database=result_database,
                )
                load_status = LoadStatus.FULL
            else:
                # Read-only stub path (loaded job without a live function pod).
                # Use the record path stored from the descriptor so that
                # get_all_records() / _load_cached_entries() can query the DB.
                storage = self._discovered_storage
                cached_pod = _ResultDatabaseReader(
                    result_database=result_database,
                    record_path=(
                        self._stored_result_record_path
                        if storage is None
                        else storage.result_path
                    ),
                    versioned=storage is not None,
                )
                # With a database attached, the stub can serve the results its saved
                # run stored, though it still cannot compute.
                load_status = LoadStatus.READ_ONLY
            new_pipeline_database = pipeline_database
        ephemeral_pod = self._ephemeral_cached_pod
        new_ephemeral_database = self.ephemeral_result_database
        if ephemeral_database is not None:
            ephemeral_pod = self._ephemeral_writer(ephemeral_database)
            new_ephemeral_database = ephemeral_database
        ephemeral_changes = new_ephemeral_database is not self.ephemeral_result_database

        # Another database has its own tables of other generations to account for.
        self._stale_tables_checked = False
        self._current_tables_checked = False
        self._pipeline_preflight_checked = False
        self._token_column_types = None
        self._unlisted_store_reported = False
        self._skipped_rows_reported = False
        # ... and its own rows to compare with the job file's expected count.
        self._row_count_checked = False
        if pipeline_database is not None or ephemeral_changes:
            # What the node holds was read with the previous databases: it is
            # dropped before any reference moves, so no stop leaves it beside the
            # new ones.
            self._node_identity_path_cache = None
            self.clear_cache()
        if ephemeral_changes:
            # As in ``_switch_ephemeral_database``: every change of ephemeral
            # database is a change a source over the node sees (ITL-2184).
            self._update_modified_time()
        # One call: the new values are stored by one dictionary update, with no
        # Python line between two of its stores, so a stop (or a signal) leaves
        # the previous set or the new one. Assigning them one by one, or by a
        # tuple assignment over several lines, would let a stop fall between two.
        vars(self).update(
            {
                "_cached_function_pod": cached_pod,
                "_load_status": load_status,
                "_pipeline_database": new_pipeline_database,
                "_ephemeral_cached_pod": ephemeral_pod,
                "_ephemeral_result_database": new_ephemeral_database,
            }
        )
        if pipeline_database is not None:
            self._invalidate_content_hash_cache()
            self._invalidate_pipeline_hash_cache()

    # ------------------------------------------------------------------
    # from_descriptor — read-only stub for loaded jobs
    # ------------------------------------------------------------------

    @classmethod
    def from_descriptor(
        cls,
        descriptor: dict[str, Any],
        input_stream: StreamProtocol | None = None,
        databases: dict[str, Any] | None = None,
        job_content_hash: str | None = None,
        expected_row_count: int | None = None,
        *,
        stored_tables: StoredFunctionTables | None = None,
        function_pod: FunctionPodProtocol | None = None,
        job_node_hash: str | None = None,
    ) -> "FunctionJobNode":
        """Restore a function job node and its saved run's database metadata.

        Args:
            descriptor: Serialized node descriptor dict (as produced by
                ``Pipeline.save()``).
            input_stream: Optional upstream stream.  May be ``None`` for
                read-only stubs where execution is not needed.
            databases: Optional mapping ``{"pipeline": db, "result": db}``.
                When ``"pipeline"`` is present, ``attach_databases()`` is
                called immediately so the stub is ready for DB queries.
            job_content_hash: Optional live (data-inclusive) content hash
                from the run that produced the records being loaded.  When
                provided, overrides the blueprint hash stored in *descriptor*
                so that ``content_hash()`` matches the ``_node_content_hash``
                column written to the DB at execution time.  Required for
                ``get_all_records()`` to correctly filter DB rows when
                ``table_scope="pipeline_hash"`` (the default).
            expected_row_count: How many pipeline records of this node (with its
                run's content hash) the database held when the job was saved, from the
                job file's optional ``run.expected_rows``; ``None`` when not recorded.
                Advisory: a read always returns what the database holds and only warns
                (``OrcapodDatabaseContentWarning``) when the database holds another number.
            stored_tables: Paths and schemas recovered directly from a database.
            function_pod: The restored function pod, if available.
            job_node_hash: The labelled node hash of the writer of the saved rows.

        Returns:
            A runnable node or a node that can only replay stored results.
        """
        from orcapod.pipeline.serialization import LoadStatus

        if "table_scope" not in descriptor:
            raise ValueError(
                f"FunctionJobNode descriptor missing required 'table_scope' field: "
                f"{descriptor.get('label', '<unlabeled>')}"
            )
        raw_table_scope = descriptor["table_scope"]
        if raw_table_scope not in ("pipeline_hash", "content_hash"):
            raise ValueError(
                f"FunctionJobNode descriptor has invalid 'table_scope' value "
                f"{raw_table_scope!r} for {descriptor.get('label', '<unlabeled>')}; "
                "expected one of ('pipeline_hash', 'content_hash')"
            )

        ephemeral = saved_ephemeral_flag(descriptor)
        if function_pod is not None and input_stream is not None:
            node = cls(
                function_pod=function_pod,
                input_stream=input_stream,
                label=descriptor.get("label"),
                config=OrcapodConfig.from_node_descriptor(descriptor),
                table_scope=raw_table_scope,
                pipeline_database=(databases or {}).get("pipeline"),
                result_database=(databases or {}).get("result"),
                ephemeral=ephemeral,
            )
            node._descriptor = descriptor
            node._stored_content_hash = job_content_hash
            node._saved_node_hash = job_node_hash
            node._stored_schema = descriptor.get("output_schema", {})
            node._expected_row_count = expected_row_count
            if node._pipeline_database is None:
                node._load_status = LoadStatus.UNAVAILABLE
            return node

        node: FunctionJobNode = cls.__new__(cls)

        # From LabelableMixin
        node._label = descriptor.get("label")

        # From DataContextMixin
        node._data_context = contexts.resolve_saved_context(
            descriptor.get("data_context_key")
        )
        node._orcapod_config = OrcapodConfig.from_node_descriptor(descriptor)

        # From ContentIdentifiableBase
        node._content_hash_cache = {}
        node._cached_int_hash = None

        # From PipelineElementBase
        node._pipeline_hash_cache = {}

        # From TemporalMixin
        node._modified_time = None

        # From FunctionNodeBase
        node._function_pod = None
        node._data_function = None
        node._input_stream = input_stream
        node.tracker_manager = DEFAULT_TRACKER_MANAGER

        # FunctionNodeBase descriptor fields (normally set by __init__)
        node._ephemeral = ephemeral
        node._load_status = LoadStatus.UNAVAILABLE
        # A run hash names historical rows. An unbound branch has no run hash.
        node._stored_content_hash = job_content_hash
        node._saved_node_hash = job_node_hash
        node._discovered_storage = stored_tables
        node._stored_pipeline_hash = descriptor.get("pipeline_hash")
        node._stored_schema = descriptor.get("output_schema", {})
        node._stored_node_uri = tuple(descriptor.get("node_uri") or ())
        node._node_type = descriptor["node_type"]
        # The file records the data function URI. Context-taking pods prefix
        # their pipeline paths, and new files also record their result path.
        pod_uri = node._stored_node_uri
        if node._node_type == "side_effect_function":
            warn_provisional_pod(CONTEXT_FUNCTION_POD)
            pod_uri = ("side_effect_function",) + pod_uri
        node._stored_result_record_path = tuple(
            descriptor.get("result_record_path", pod_uri)
        )
        node._descriptor = descriptor
        node._table_scope = raw_table_scope
        node._node_identity_path_cache = None

        # Compute _stored_pipeline_path from the pod URI + pipeline_hash so that
        # node_identity_path (used by get_all_records and _load_cached_entries)
        # resolves to the correct DB path.  This mirrors the live computation:
        #   path = function_pod.uri + (f"schema:{pipeline_hash}",)
        # The descriptor stores hashes as labelled values; a path holds bare digests.
        pipeline_hash_str = descriptor.get("pipeline_hash", "")
        node._stored_pipeline_path = pod_uri + (
            f"schema:{_bare_digest(pipeline_hash_str)}",
        )

        # FunctionJobNode — stream-level caching state
        node._cached_output_datas = {}
        node._cached_output_table = None
        node._cached_content_hash_column = None

        # FunctionJobNode — orchestrator config
        node._expected_row_count = expected_row_count
        node._row_count_checked = False
        node._commit_every_rows = None
        node._results_in_order = False
        node._rows_since_commit = 0
        node._commit_failed = False

        # FunctionJobNode — DB persistence state (wired by attach_databases)
        node._pipeline_database = None
        node._cached_function_pod = None

        # FunctionJobNode — ephemeral result database (same defaults as __init__).
        # A loaded node has no function pod, so it never gets an ephemeral pod;
        # _fetch_joined_records reads it to resolve ephemeral pipeline records.
        node._ephemeral_result_database = None
        node._ephemeral_cached_pod = None

        # Wire databases if provided
        pipeline_db = (databases or {}).get("pipeline")
        result_db = (databases or {}).get("result")
        if pipeline_db is not None:
            node.attach_databases(
                pipeline_database=pipeline_db,
                result_database=result_db,
            )

        return node

    # ------------------------------------------------------------------
    # Override clear_cache to also clear DB caches
    # ------------------------------------------------------------------

    def clear_cache(self) -> None:
        """Clear in-memory output caches, content hash cache, and node identity path cache.

        The node then holds no run: it is stale and reads empty, as before its first run
        in this process (ITL-1095). Its stored results stay stored (``stored_source()``).
        """
        self._refuse_if_job_marked("change a node of")
        super().clear_cache()
        self._cached_output_datas.clear()
        self._cached_output_table = None
        self._cached_content_hash_column = None
        self._run_entry_counts = None
        self._run_entry_order = ()
        self._run_load_only = False
        self._run_not_stored = 0
        self._run_failed = 0
        self._load_only_choices = frozenset()
        # No content established: the node, and every node downstream, is stale.
        self._set_modified_time(None)

    def _held_pairs(self) -> Iterator[tuple[TagProtocol, DataProtocol]]:
        """Yield the (tag, data) rows this node holds; every read of them goes through here.

        After a completed run, the rows are those of that run's inputs: one per input
        (two equal inputs give two rows, as downstream received them). The in-memory
        cache may hold more (results of other inputs, read from the database), which stay
        cached for reuse but are not rows of this run (ITL-1093). Without a completed
        run in this process there are no rows, whatever the cache or the database holds
        (ITL-1095). Rows come in the order the run passed them downstream, a stored
        result and a computed one alike, one row per input (a repeated input's row at
        each of its places), so every read (``iter_data``, ``as_table``, ``head``, the
        data frames, a downstream node's own ``run()``) gives what downstream received
        (ITL-1441). A synchronous run passes them in input order, also over a partly
        stored history, load-only (the stored inputs) and after ``clear_cache()``. An
        asynchronous run promises no order (ITL-1437): its rows are held in the order
        that run emitted them. An input without output (an inactive function) is not a
        row.
        """
        if self._run_entry_counts is None:
            return
        cache = self._cached_output_datas
        for eid in self._run_entry_order:
            pair = cache.get(eid)
            if pair is not None and pair[1] is not None:
                yield pair[0], pair[1]

    def held_instance_ids(self) -> list[bytes]:
        """The instance id of each row this node holds, in the order it holds them.

        One id per row of ``iter_data`` / ``as_table``: the id the row was looked
        up and recorded under (``compute_instance_id`` of its input). A trace reads
        it to find the stored record of a held row (``pipeline/provenance.py``).

        Returns:
            The labelled digests, or ``[]`` when the node holds no run.
        """
        self._refuse_if_job_marked("read a node of")
        if self._run_entry_counts is None:
            return []
        cache = self._cached_output_datas
        return [
            eid
            for eid in self._run_entry_order
            if (pair := cache.get(eid)) is not None and pair[1] is not None
        ]

    def _set_run_rows(
        self,
        entry_ids: list[bytes],
        *,
        load_only: bool = False,
        not_stored: int = 0,
        failed: int = 0,
    ) -> None:
        """Make the inputs of a completed run, by instance id, the rows this node holds.

        Args:
            entry_ids: The instance ids of the run's inputs whose rows the node holds,
                in the order the run emitted them.
            load_only: Whether the run was load-only (ITL-1095).
            not_stored: How many inputs of a load-only run had no stored result.
            failed: How many rows of the run failed (error policy ``"continue"``).
        """
        self._run_entry_counts = Counter(entry_ids)
        self._run_entry_order = tuple(entry_ids)
        self._run_load_only = load_only
        self._run_not_stored = not_stored
        self._run_failed = failed
        self._cached_output_table = None
        self._cached_content_hash_column = None

    def _read_finds_stale(self) -> bool:
        """Whether a read finds the rows held out of date; never for ``CACHE_ONLY``,
        whose input is unavailable (``head`` and ``iter_data`` judge it the same way)."""
        from orcapod.pipeline.serialization import LoadStatus

        return self.load_status != LoadStatus.CACHE_ONLY and self.is_stale

    def _holds_run(self, *, load_only: bool) -> bool:
        """Whether the node holds a completed run that a run need not redo.

        A load-only run's rows are good only for another load-only run. A run that left
        failed rows is never good: the next run retries them, reading the rest from the
        database (ITL-1095).
        """
        return (
            self._run_entry_counts is not None
            and self._run_failed == 0
            and (load_only or not self._run_load_only)
        )

    @property
    def last_run_not_stored(self) -> int:
        """Inputs the node's last completed run skipped because nothing was stored.

        Non-zero only after a load-only run (``run(load_only=True)``); 0 before a run.
        """
        return self._run_not_stored

    def _stored_entry(
        self, entry_id: bytes
    ) -> tuple[TagProtocol, DataProtocol | None] | None:
        """The result held for ``entry_id`` after a lookup, or ``None`` if none is stored.

        A placeholder for a result kept in an ephemeral database that is gone is not a
        stored result.
        """
        entry = self._cached_output_datas.get(entry_id)
        if entry is None or isinstance(entry[1], EmptyData):
            return None
        return entry

    @property
    def unavailable_function(self) -> str:
        """Name this node and the saved callable whose code is unavailable."""
        from orcapod.pipeline.serialization import saved_function_name

        return f"{self.label!r} (function {saved_function_name(self._descriptor)!r})"

    def has_missing_stored_results(
        self, rows: Iterable[tuple[TagProtocol, DataProtocol]]
    ) -> bool:
        """Check the inputs of a read-only node against its stored entries."""
        self._refuse_if_job_marked("read a node of")
        self._refresh_stored_tables()
        with self._input_entries(rows) as (inputs, _):
            ids = [eid for _, _, eid in inputs if isinstance(eid, bytes)]
            stored = self._load_cached_entries(ids) if ids else {}
        return any(
            isinstance(eid, SpiralDBEntryMissingError)
            or eid not in stored
            or isinstance(stored[eid][1], EmptyData)
            for _, _, eid in inputs
        )

    def _has_missing_stored_inputs(
        self,
        inputs: Iterable[
            tuple[TagProtocol, DataProtocol, bytes | SpiralDBEntryMissingError]
        ],
    ) -> bool:
        return any(
            isinstance(entry_id, SpiralDBEntryMissingError)
            or self._stored_entry(entry_id) is None
            for _, _, entry_id in inputs
        )

    def _lookup_stored_inputs(
        self,
        inputs: Iterable[
            tuple[TagProtocol, DataProtocol, bytes | SpiralDBEntryMissingError]
        ],
        *,
        load_only: bool,
    ) -> None:
        """Load the stored entries of inputs with a valid instance ID.

        Args:
            inputs: The input rows with their instance ids.
            load_only: Whether the run is load-only, which selects among an
                instance's records as ``_stored_rows_stream`` describes.
        """
        if not load_only:
            # A full run selects as it always has, also on a node without a function
            # (ITL-2217); ``_begin_run`` does the same for a computing run.
            self._drop_load_only_choices()
        entries = [eid for _, _, eid in inputs if isinstance(eid, bytes)]
        _ = self.get_cached_results(instance_ids=entries, load_only=load_only)

    def _execute_stored_results(
        self,
        input_stream: StreamProtocol,
        observer: ExecutionObserverProtocol | None,
        *,
        load_only: bool,
    ) -> list[tuple[TagProtocol, DataProtocol]]:
        """Fill the node with the stored results of ``input_stream``'s rows; compute nothing.

        The load-only form of ``execute`` (ITL-1095): each input's entry is looked up
        among the node's own stored entries (its pipeline records under its content
        hash, the lookup a run makes before computing). Reused rows report
        ``on_data_end(cached=True)``. A full run requires a stored result for every
        input, while a load-only run skips and counts misses (``last_run_not_stored``).

        Returns:
            The loaded (tag, output data) rows, excluding ``None`` outputs.

        Raises:
            RuntimeError: If no database is attached (``UNAVAILABLE``), or if a full
                run has an input with no stored result.
            InputValidationError: If the input stream is of another data context.
        """
        from orcapod.pipeline.observer import NoOpObserver
        from orcapod.pipeline.serialization import LoadStatus

        node_label = self.label
        node_hash = self.content_hash().to_string()
        obs = observer if observer is not None else NoOpObserver()
        ctx_obs = obs.contextualize(*self.node_identity_path)
        output: list[tuple[TagProtocol, DataProtocol]] = []
        loaded_ids: list[bytes] = []
        not_stored = 0
        try:
            if self.load_status == LoadStatus.UNAVAILABLE:
                raise self._no_database_error()
            self._refresh_stored_tables()
            require_same_data_context(
                input_stream.data_context_key, self._stored_data_context_key
            )
            tag_schema = input_stream.output_schema(columns={"system_tags": True})[0]
            ctx_obs.on_node_start(node_label, node_hash, tag_schema=tag_schema)
            with self._input_entries(input_stream.iter_data()) as (inputs, _):
                self._lookup_stored_inputs(inputs, load_only=load_only)
            if not load_only and self._has_missing_stored_inputs(inputs):
                raise self._cannot_compute_error()
            for tag, data, entry_id in inputs:
                if isinstance(entry_id, SpiralDBEntryMissingError):
                    # No input hash, so nothing stored can be its result.
                    not_stored += 1
                    continue
                entry = self._stored_entry(entry_id)
                if entry is None:
                    not_stored += 1
                    continue
                _RowReport(tag, data).replay(ctx_obs, node_label, entry[1])
                loaded_ids.append(entry_id)
                if entry[1] is not None:
                    output.append((entry[0], entry[1]))
            self._set_run_rows(loaded_ids, load_only=load_only, not_stored=not_stored)
            # Current before the observer hears the end, so a read there sees the rows.
            self._update_modified_time()
            ctx_obs.on_node_end(node_label, node_hash)
        except BaseException:
            # A run that raised (an observer at the node's end included) defines no rows.
            self.clear_cache()
            raise
        return output

    async def _async_execute_stored_results(
        self,
        input_channel: ReadableChannel[tuple[TagProtocol, DataProtocol]],
        output: WritableChannel[tuple[TagProtocol, DataProtocol]],
        observer: ExecutionObserverProtocol | None,
        *,
        load_only: bool,
    ) -> None:
        """The async form of ``_execute_stored_results``.

        The node reads its whole input before it looks the entries up, then sends the
        loaded rows; it stamps itself before its output closes (ITL-1042), and closes
        the output whatever happens.
        """
        from orcapod.pipeline.observer import NoOpObserver
        from orcapod.pipeline.serialization import LoadStatus

        try:
            if self.load_status == LoadStatus.UNAVAILABLE:
                raise self._no_database_error()
            self._refresh_stored_tables()
            require_same_data_context(
                self._input_stream.data_context_key, self._stored_data_context_key
            )
            node_label = self.label
            node_hash = self.content_hash().to_string()
            obs = observer if observer is not None else NoOpObserver()
            ctx_obs = obs.contextualize(*self.node_identity_path)
            tag_schema = self._input_stream.output_schema(
                columns={"system_tags": True}
            )[0]
            ctx_obs.on_node_start(node_label, node_hash, tag_schema=tag_schema)
            inputs = await self._input_entries_of_channel(input_channel)
            self._lookup_stored_inputs(inputs, load_only=load_only)
            if not load_only and self._has_missing_stored_inputs(inputs):
                raise self._cannot_compute_error()
            loaded_ids: list[bytes] = []
            not_stored = 0
            for tag, data, entry_id in inputs:
                if isinstance(entry_id, SpiralDBEntryMissingError):
                    # No input hash, so nothing stored can be its result.
                    not_stored += 1
                    continue
                entry = self._stored_entry(entry_id)
                if entry is None:
                    not_stored += 1
                    continue
                _RowReport(tag, data).replay(ctx_obs, node_label, entry[1])
                loaded_ids.append(entry_id)
                if entry[1] is not None:
                    await output.send((entry[0], entry[1]))
            self._set_run_rows(loaded_ids, load_only=load_only, not_stored=not_stored)
            # Current before the observer hears the end, so a read there sees the rows.
            self._update_modified_time()
            ctx_obs.on_node_end(node_label, node_hash)
        except BaseException:
            # A run that raised or was cancelled defines no rows.
            self.clear_cache()
            raise
        finally:
            try:
                await output.close()
            except BaseException:
                # A close that raises or is cancelled fails the run: no rows.
                self.clear_cache()
                raise

    @property
    def pipeline_database(self) -> "ArrowDatabaseProtocol | None":
        """The database this node writes its pipeline records to, read-only (ITL-2267).

        The ``pipeline_database`` given to ``attach_databases``; in a job, the view
        of the job's database at the job's name (``database.at(*job.name)``).
        ``None`` until databases are attached.
        """
        return self._pipeline_database

    @property
    def result_database(self) -> "ArrowDatabaseProtocol | None":
        """The database this node stores its function results in, read-only (ITL-2267).

        The ``result_database`` given to ``attach_databases`` (in a job, the job's
        separate result database when it has one), by default
        ``pipeline_database.at("_result")``.
        Not the ephemeral database (``ephemeral_result_database``), and not a result
        database the function pod carries itself (``function_pod(result_database=)``).
        ``None`` until databases are attached.
        """
        cached_pod = self._cached_function_pod
        return None if cached_pod is None else cached_pod.result_database

    @property
    def ephemeral_result_database(self) -> "ArrowDatabaseProtocol | None":
        """The database that holds this node's ephemeral results for the session.

        Read-only: set through ``set_ephemeral_database`` (ITL-2267). ``None`` when
        none is set.
        """
        return self._ephemeral_result_database

    def set_ephemeral_database(self, database: "ArrowDatabaseProtocol | None") -> None:
        """Assign or remove the ephemeral result database.

        When *database* is not ``None``, creates a ``CachedFunctionPod`` backed by
        *database* so that ephemeral writes use the same format as persistent writes.
        When *database* is ``None``, clears both the database and the ephemeral pod.

        Note:
            For deserialized read-only nodes where ``_function_pod`` is ``None``,
            ``ephemeral_result_database`` is assigned but ``_ephemeral_cached_pod``
            remains ``None``. Such nodes cannot compute new results anyway, so
            ``_process_data_internal`` must guard against this by checking
            ``_ephemeral_cached_pod is not None`` before attempting ephemeral writes.

        Args:
            database: The ``ArrowDatabaseProtocol`` to use for ephemeral result
                storage, or ``None`` to detach it from a node that is not ephemeral.

        Raises:
            ValueError: If *database* is ``None`` and the node is ephemeral: it would
                have nowhere to hold its results (ITL-2184).
            UnstorableColumnError: If *database* cannot store the result table.
        """
        self._refuse_if_job_marked("change a node of")
        if database is None and self._ephemeral:
            raise ValueError(
                f"Function node {self.label!r} is ephemeral and needs an ephemeral "
                "database; set_ephemeral_database(None) is refused. Give another "
                "database to replace the current one."
            )
        if database is not None:
            # A database that cannot store the result table refuses it now, before
            # anything runs or changes (ITL-1162).
            self.require_storable_results(database)
        # A node a job owns changes its job: the job is marked first and unmarked
        # only when this setter ends normally, so an interruption at any later line
        # leaves the job refusing every run and save (ITL-2184; INTERRUPT-B).
        job = self._pipeline_job() if self._pipeline_job is not None else None
        mark_interrupted = getattr(job, "_mark_interrupted", None)
        with (
            mark_interrupted("changing the ephemeral database of a node")
            if mark_interrupted is not None
            else contextlib.nullcontext()
        ):
            self._switch_ephemeral_database(database)

    def _switch_ephemeral_database(
        self, database: "ArrowDatabaseProtocol | None"
    ) -> None:
        """Put the writer and the reference on *database*, the checks done."""
        if self.ephemeral_result_database is not database:
            # What the node holds (its run, its in-memory results) was read with
            # the previous database, or with none: it is dropped, as
            # ``clear_cache()`` drops it, so the next run never loads from the
            # previous database (the job's own result database still serves what
            # it holds), and a source over the node reads again (ITL-2184).
            self.clear_cache()
            # ``clear_cache()`` leaves no modified time, and a second switch would
            # leave ``None`` again: a source that saw ``None`` would take the node as
            # unchanged and keep the previous database's rows. Every change of
            # database moves the time to a new one, so each switch is a change; the
            # node still holds no run, so it reads empty until it runs.
            self._update_modified_time()
        # Another database has its own tables of other generations to account for,
        # as in ``attach_databases``.
        self._stale_tables_checked = False
        self._current_tables_checked = False
        self._unlisted_store_reported = False
        # The writer is replaced before the reference is published: until the
        # reference names *database*, a caller that compares it (the job's
        # ephemeral attachment) applies this setter again, so an interruption at
        # any line never leaves the reference naming *database* while the writer
        # still writes to the previous one (ITL-2184).
        self._ephemeral_cached_pod = (
            None if database is None else self._ephemeral_writer(database)
        )
        self._ephemeral_result_database = database

    def _ephemeral_writer(
        self, database: "ArrowDatabaseProtocol"
    ) -> CachedFunctionPod | None:
        """The pod that writes this node's results to ephemeral *database*.

        Returns:
            ``None`` for a read-only node, which computes nothing.
        """
        if self._function_pod is None:
            return None
        return CachedFunctionPod(
            result_pod(self._function_pod), result_database=database
        )

    def _require_ephemeral_pod(self) -> CachedFunctionPod:
        """Return the pod that computes and stores this ephemeral node's results.

        An ephemeral node always has an ephemeral database (its own in-memory one
        unless one was given; ITL-2184), so the pod is missing only on a node loaded
        without its function, which cannot compute.

        Raises:
            RuntimeError: If the node has no function pod to compute with.
        """
        if self._ephemeral_cached_pod is None:
            raise RuntimeError(
                f"FunctionJobNode {self.label!r} cannot compute a result: it was "
                "loaded without its function pod."
            )
        return self._ephemeral_cached_pod

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _no_database_error(self) -> RuntimeError:
        """Return the error for reading a loaded node that has no database attached.

        Only a node loaded by ``PipelineJob.load`` can be ``UNAVAILABLE``: it has no
        function pod, so its results can come only from the database.
        """
        return RuntimeError(
            f"FunctionJobNode {self.label!r} was loaded without a database, so its stored "
            "results cannot be read. Pass a database to PipelineJob.load(path, "
            "database=...) or call job.bind(database=...)."
        )

    def _cannot_compute_error(self) -> RuntimeError:
        """Return the error for a read-only node with an input to compute."""
        from orcapod.pipeline.node_run import missing_function_results_error

        return missing_function_results_error([self])

    def _stored_record_count(self) -> int:
        """Return how many pipeline records of this node the attached database holds.

        A record belongs to this node when its ``__node_content_hash`` is this
        node's content hash and its ``__node_hash`` this node's node hash: the
        rows ``iter_data()`` and ``get_all_records()`` read back. Records of other runs or data contexts do not count.
        """
        if self._pipeline_database is None:
            return 0
        saved_hash = self._saved_view_hash
        path = self._saved_view_pipeline_path(saved_hash)
        if not self._pipeline_database.table_exists(path):
            return 0
        own_records = self._pipeline_database.get_records_with_column_value(
            path,
            {
                **self._own_row_values(saved_hash),
                constants.DATA_CONTEXT_COL: self._stored_data_context_key,
            },
        )
        return 0 if own_records is None else own_records.num_rows

    def _expected_row_count_to_save(self, run_finished: bool) -> int | None:
        """Return the count ``PipelineJob.save`` records for this node, if certain.

        A loaded node keeps the count its file recorded, or none. A node of a job
        whose last run finished (its writes committed) records the pipeline records
        the database holds under its run's key; otherwise nothing is certain.

        Args:
            run_finished: Whether the job's last run finished and committed.
        """
        if self._function_pod is None or (
            self._descriptor and self._committed_run is None
        ):
            return self._expected_row_count
        if not run_finished or self._pipeline_database is None:
            return None
        return self._stored_record_count()

    def _require_readable_stub(self) -> None:
        """Raise unless this loaded node can read its stored results.

        Raises:
            RuntimeError: If no database is attached.
        """
        from orcapod.pipeline.serialization import LoadStatus

        if self.load_status == LoadStatus.UNAVAILABLE:
            raise self._no_database_error()
        self._check_expected_rows()

    @property
    def _saved_view_hash(self) -> ContentHash | None:
        """The stored run selected independently of a restored function's inputs."""
        return self._stored_run_content_hash if self._function_pod is not None else None

    def _stored_source_pipeline_hash(self) -> str:
        """Return the schema identity of the pipeline table read by a derived source."""
        if self._saved_view_hash is not None and self._committed_run is None:
            return self._descriptor["pipeline_hash"]
        return self.pipeline_hash().to_string()

    def _saved_view_pipeline_path(
        self, saved_hash: ContentHash | None
    ) -> tuple[str, ...]:
        """Locate the pipeline records of the selected run."""
        if saved_hash is None:
            return self._versioned_pipeline_path
        if self._committed_run is not None:
            return self._committed_run[1]
        descriptor = self._descriptor
        uri = tuple(descriptor["function_config"]["uri"])
        path = uri + (f"schema:{_bare_digest(self._stored_source_pipeline_hash())}",)
        if self._table_scope == "content_hash":
            path += (f"instance:{saved_hash.to_hex()}",)
        return path + (PIPELINE_DB_SCHEMA_VERSION,)

    def _saved_view_result_path(
        self, result_db: ArrowDatabaseProtocol, saved_hash: ContentHash | None
    ) -> tuple[str, ...]:
        """Locate the function results of the selected run."""
        if saved_hash is None or self._committed_run is not None:
            assert self._cached_function_pod is not None
            return self._cached_function_pod.record_path
        path = (
            self._descriptor.get("result_record_path") or self._descriptor["node_uri"]
        )
        return _ResultDatabaseReader(result_db, tuple(path)).record_path

    def _check_expected_rows(self) -> None:
        """Warn, once per database, if the database holds another number of rows than recorded.

        The database is the source of truth: the read goes on and returns what it holds
        (ITL-1043). Only a job file that records the node's count is checked.
        """
        if (
            self._expected_row_count is None
            or self._row_count_checked
            or (self._function_pod is not None and self._saved_view_hash is None)
        ):
            return
        self._row_count_checked = True
        if self._pipeline_database is None:
            return
        found = self._stored_record_count()
        if found != self._expected_row_count:
            report_unexpected_row_count(
                f"FunctionJobNode {self.label!r}",
                describe_database_table(
                    self._pipeline_database,
                    self._saved_view_pipeline_path(self._saved_view_hash),
                ),
                self._expected_row_count,
                found,
            )

    def _require_pipeline_database(self) -> ArrowDatabaseProtocol:
        """Return the attached pipeline database, raising if there is none.

        Called at the top of methods that unconditionally access
        ``self._pipeline_database``.  Provides an actionable error message
        instead of an opaque ``AttributeError: 'NoneType' object has no
        attribute ...`` when a definition-level pipeline is executed without
        supplying a database.

        Returns:
            The attached pipeline database.

        Raises:
            RuntimeError: If no pipeline database is attached.
        """
        if self._pipeline_database is None:
            raise RuntimeError(
                f"FunctionJobNode '{self.label}' has no pipeline database attached. "
                "Either construct the pipeline with a pipeline_database argument, "
                "or supply one via Pipeline.load(..., pipeline_database=<db>)."
            )
        return self._pipeline_database

    # ------------------------------------------------------------------
    # Batched commits (ITL-919)
    # ------------------------------------------------------------------

    def _committed_databases(self) -> list[ArrowDatabaseProtocol]:
        """The databases this node's commits write: its pipeline database, its result
        database, and its ephemeral result database when its results are ephemeral."""
        databases: list[ArrowDatabaseProtocol] = []
        if self._pipeline_database is not None:
            databases.append(self._pipeline_database)
        pod = self._cached_function_pod
        if isinstance(pod, CachedFunctionPod):
            databases.append(pod.result_database)
        ephemeral = self._ephemeral_cached_pod
        if self._ephemeral and isinstance(ephemeral, CachedFunctionPod):
            databases.append(ephemeral.result_database)
        return databases

    @contextlib.contextmanager
    def _batched_commits(
        self, rows_per_commit: int, *, results_in_order: bool = False
    ) -> Iterator[None]:
        """Commit this node's writes every ``rows_per_commit`` rows inside the block.

        ``PipelineJob.run`` runs each function node inside this block. Its result
        caches stop committing after every stored result, and the node commits its
        pending writes (ephemeral results, then its result table, then the pipeline
        records) every ``rows_per_commit`` rows and at its end. A node run uses the
        same block when ``node_run.batches_node_commits`` says so. Outside it every
        result is committed as it is stored.

        Args:
            rows_per_commit: How many processed rows' writes one commit holds.
            results_in_order: Retry failed result and pipeline-record appends one
                row at a time up to the first failure, where the store supports
                ordered retry (``InOrderFlushProtocol``).

        Yields:
            Nothing; the node commits in batches while the block runs.
        """
        pods = [
            pod
            for pod in (self._cached_function_pod, self._ephemeral_cached_pod)
            if isinstance(pod, CachedFunctionPod)
        ]
        self._commit_every_rows = rows_per_commit
        self._results_in_order = results_in_order
        self._rows_since_commit = 0
        self._commit_failed = False
        for pod in pods:
            pod.set_auto_flush(False)
        try:
            yield
        finally:
            self._commit_every_rows = None
            self._results_in_order = False
            for pod in pods:
                pod.set_auto_flush(True)

    def _flush_node_table(
        self,
        database: ArrowDatabaseProtocol,
        path: tuple[str, ...],
        *,
        result: bool = False,
        publish_records: bool = True,
    ) -> None:
        """Flush one batch and withdraw dependent records if a result write fails."""
        try:
            if (
                result
                and self._results_in_order
                and isinstance(database, InOrderFlushProtocol)
            ):
                database.flush_result_batch_in_order(
                    path, publish_records=publish_records
                )
            elif result:
                database.flush_result_batch(path, publish_records=publish_records)
            elif self._results_in_order and isinstance(database, InOrderFlushProtocol):
                database.flush_batch_in_order(path)
            else:
                database.flush_batch(path)
        except BaseException as exc:
            if result:
                database.fail_pending_result(path)
            if not isinstance(exc, Exception) or isinstance(exc, OrcapodDatabaseError):
                raise
            raise OrcapodDatabaseWriteError(
                database_write_path(database, path),
                node_label=self.label,
                flush=True,
                table_flush=True,
            ) from exc
        if result and not publish_records:
            exclude_unpublished_result(database, path)

    def _commit_pending_writes(self) -> None:
        """Commit results before publishing any records that depend on them."""
        try:
            pipeline_database = self._require_pipeline_database()
            ephemeral = self._ephemeral_cached_pod
            if self._ephemeral and ephemeral is not None:
                self._flush_node_table(
                    ephemeral.result_database, ephemeral.record_path, result=True
                )
            pod = self._cached_function_pod
            if isinstance(pod, CachedFunctionPod):
                self._flush_node_table(
                    pod.result_database,
                    pod.record_path,
                    result=True,
                    publish_records=pipeline_database.stores_records,
                )
            self._flush_node_table(pipeline_database, self._versioned_pipeline_path)
        except BaseException as exc:
            self._commit_failed = True
            if isinstance(exc, OrcapodDatabaseError):
                exc.add_context(node_label=self.label)
            raise
        self._rows_since_commit = 0

    def _write_pipeline_record(
        self,
        row_key: bytes,
        record: pa.Table,
        result_id: bytes,
        is_ephemeral: bool,
    ) -> None:
        """Queue a readable record with a dependency on its result's commit.

        Args:
            row_key: The row's key in the table: its record id, with its label.
            record: The row.
            result_id: The id of the result the row points at.
            is_ephemeral: Whether the result is in the ephemeral database.
        """
        database = self._require_pipeline_database()
        path = self._versioned_pipeline_path
        pod = self._ephemeral_cached_pod if is_ephemeral else self._cached_function_pod
        dependency = None
        if self._commit_every_rows is not None and isinstance(pod, CachedFunctionPod):
            result_database = pod.result_database
            try:
                dependency = result_database.pending_result(pod.record_path, result_id)
            except OrcapodDatabaseError:
                raise
            except Exception as exc:
                raise OrcapodDatabaseWriteError(
                    database_write_path(result_database, pod.record_path),
                    node_label=self.label,
                    flush=True,
                    table_flush=True,
                ) from exc
        check = partial(self._check_pipeline_write_schema, database, path)
        result_guard = (
            contextlib.nullcontext()
            if dependency is None
            else database.guard_record(path, row_key, dependency)
        )
        with (
            database.guard_table_schema(path, check),
            result_guard,
            track_database_write(database, path, function=True),
        ):
            database.add_record(path, row_key, record, skip_duplicates=True)

    def _row_processed(self) -> None:
        """Count a processed row; commit once a batch is full (only inside a job run)."""
        if self._commit_every_rows is None:
            return
        self._rows_since_commit += 1
        if self._rows_since_commit >= self._commit_every_rows:
            self._commit_pending_writes()

    def _commit_at_node_end(self) -> None:
        """Commit what is still pending when the node finishes (only inside a job run)."""
        if self._commit_every_rows is not None:
            self._commit_pending_writes()

    def _commit_after_failure(self, run_error: BaseException) -> None:
        """Commit what succeeded before a failure, never replacing the run's error.

        A node that already tried its commit withdrew records whose results
        failed. The job can still retry pending writes through its database.
        A failure here is noted on the run's original error.

        Args:
            run_error: The error the node is failing with.
        """
        if self._commit_every_rows is None or self._commit_failed:
            return
        commit_best_effort(run_error, self._commit_pending_writes)

    @staticmethod
    def _commit_or_end_node(
        commit: Any, ctx_obs: Any, node_label: str, node_hash: str
    ) -> None:
        """Run a commit step; if it fails, end the node for the observer and re-raise.

        Args:
            commit: ``_row_processed`` or ``_commit_at_node_end``.
            ctx_obs: The node's contextualized observer.
            node_label: The node's label, for the observer.
            node_hash: The node's content hash, for the observer.
        """
        try:
            commit()
        except OrcapodDatabaseError as exc:
            with keep_run_error(exc, "Observer on_node_end"):
                ctx_obs.on_node_end(node_label, node_hash)
            raise

    # ------------------------------------------------------------------
    # as_node — return the lightweight FunctionNode equivalent
    # ------------------------------------------------------------------

    def as_node(self) -> FunctionNode:
        """Return the lightweight ``FunctionNode`` equivalent of this job node.

        Returns:
            A new ``FunctionNode`` with the same function pod, input stream,
            label, table scope, and tracker manager.  Its ``content_hash()`` /
            ``pipeline_hash()`` are identical to those of this ``FunctionJobNode``.
        """
        self._refuse_if_job_marked("read a node of")
        return FunctionNode(
            function_pod=self._function_pod,
            input_stream=self._input_stream,
            label=self._label,
            table_scope=self._table_scope,
            tracker_manager=self.tracker_manager,
            ephemeral=self._ephemeral,
        )

    # ------------------------------------------------------------------
    # Data processing
    # ------------------------------------------------------------------

    def _output_stream(
        self, rows: list[tuple[TagProtocol, DataProtocol]], bindings: OutputBindings
    ) -> StreamProtocol:
        """The output stream of a run whose output rows are ``rows``.

        The rows, their table built when read by ``main``'s row path
        (``RowsOnRead``): the sync orchestrator builds it where a successor reads it,
        as ``main`` rebuilt the rows there, and a leaf's is never built (ITL-1347).
        """
        return rows_as_output_stream(rows, self, bindings=bindings)

    def execute_data(
        self,
        tag: TagProtocol,
        data: DataProtocol,
    ) -> tuple[TagProtocol, DataProtocol | None]:
        """Execute a single data: compute, persist, and cache.

        Internal method for orchestrators. The caller must guarantee that
        the tag and data conform to the expected input schema (matching
        ``self._input_stream``). No validation is performed.

        Args:
            tag: The tag associated with the data.
            data: The input data to process.

        Returns:
            A ``(tag, output_data)`` tuple.
        """
        self._refuse_if_job_marked("run")
        tag_out, result = self._process_data_internal(tag, data)
        return tag_out, result

    def execute(
        self,
        input_stream: StreamProtocol,
        *,
        observer: ExecutionObserverProtocol | None = None,
        error_policy: Literal["continue", "fail_fast"] = "continue",
        run_id: str | None = None,
        load_only: bool = False,
    ) -> StreamProtocol:
        """Execute all data from a stream: compute, persist, and cache.

        For each data: fire ``on_data_start``, check the in-memory cache
        (populated from DB if needed), compute if missing, fire
        ``on_data_end`` or ``on_data_crash``.

        Afterwards the node's rows (``iter_data``, ``as_table``, ``head``) are those
        of this run's inputs. If the run raises, it defines no rows: the node drops
        its in-memory rows and reads as a node with no run in this process; what was
        stored stays stored.

        Args:
            input_stream: The input stream to process.
            observer: Optional execution observer for hooks.
            error_policy: ``"continue"`` skips failed data;
                ``"fail_fast"`` re-raises on the first failure.
            run_id: Optional pipeline run identifier threaded through to
                ``InvocationContext.pipeline_run_id``.
            load_only: Fill the node with the results already stored for the
                stream's rows and compute nothing (ITL-1095): no function call, no
                write; inputs without a stored result are skipped and counted
                (``last_run_not_stored``). A full run of a read-only node requires
                every input to have a stored result.

        Returns:
            The node's output stream: its output rows (no row for a ``None`` output or
            a failed row) as the table ``_rows_to_table`` builds from them, with this
            node's identity (``StaticOutputOperatorPod._materialize_upstream``). The sync
            orchestrator hands it to every successor (ITL-1347, stage 2).

        Raises:
            RuntimeError: If a read-only node has an input that needs computation
                in a full run, or cannot read its database.
            InputValidationError: If the input stream is of another data context
                than this node; raised before any row is processed, whatever the
                error policy.
        """
        self._refuse_if_job_marked("run")
        from orcapod.databases.spiraldb_keyed.write_scope import invocation_writes
        from orcapod.pipeline.observer import NoOpObserver

        try:
            bindings = capture_output_bindings(self, input_stream)
        except BaseException:
            self.clear_cache()
            raise
        if load_only or self._function_pod is None:
            return self._output_stream(
                self._execute_stored_results(
                    input_stream, observer, load_only=load_only
                ),
                bindings,
            )

        try:
            self._begin_run()
            # A whole-input condition, not a row failure: the error policy does not
            # apply.
            require_same_data_context(
                input_stream.data_context_key, self._stored_data_context_key
            )
        except BaseException:
            # A run that raised defines no rows, also when it was refused at once.
            self.clear_cache()
            raise
        node_label = self.label
        node_hash = self.content_hash().to_string()

        obs = observer if observer is not None else NoOpObserver()
        ctx_obs = obs.contextualize(*self.node_identity_path)

        tag_schema = input_stream.output_schema(columns={"system_tags": True})[0]
        ctx_obs.on_node_start(node_label, node_hash, tag_schema=tag_schema)

        output: list[tuple[TagProtocol, DataProtocol]] = []
        projected_inputs: dict[int, DataProtocol] = {}
        outputs_fetch = False
        outstanding: dict[_RowReport, None] = {}
        try:
            # Keep the same prefetch active for instance IDs and for the projected
            # inputs of rows that still need a result after the instance lookup.
            with self._input_entries(
                input_stream.iter_data(), stop_at_missing=error_policy == "fail_fast"
            ) as (upstream_entries, prefetched):
                instance_ids = [
                    eid for _, _, eid in upstream_entries if isinstance(eid, bytes)
                ]
                # The in-memory cache also holds None outputs, which are cache hits.
                _ = self.get_cached_results(instance_ids=instance_ids)
                if (
                    prefetched
                    and (self._cached_function_pod is not None or self._ephemeral)
                    and fall_through_tags(self._function_pod)
                ):
                    for index, (tag, data, eid) in enumerate(upstream_entries):
                        if isinstance(eid, SpiralDBEntryMissingError) or isinstance(
                            data, EmptyData
                        ):
                            continue
                        cached = self._cached_output_datas.get(eid)
                        if cached is not None and not isinstance(cached[1], EmptyData):
                            continue
                        try:
                            projected_inputs[id(data)] = self._prefetch_function_input(
                                data
                            )
                        except SpiralDBEntryMissingError as exc:
                            upstream_entries[index] = (tag, data, exc)
                            if error_policy == "fail_fast":
                                del upstream_entries[index + 1 :]
                                break

            # Instance ids of the inputs that gave a row (a cache hit or a
            # successful computation), one per input: the node's rows afterwards.
            emitted_entry_ids: list[bytes] = []
            failed_rows = 0
            execution_pod = (
                self._ephemeral_cached_pod
                if self._ephemeral
                else self._cached_function_pod or self._function_pod
            )
            databases = [
                self._pipeline_database,
                *result_databases_of_pods(execution_pod),
            ]
            outputs_fetch = self._outputs_fetch()
            if outputs_fetch:
                with invocation_writes(databases):
                    # The results' values fetch when hashed (ITL-1789): batches.
                    failed_rows = self._execute_fetching_outputs(
                        upstream_entries,
                        projected_inputs=projected_inputs,
                        ctx_obs=ctx_obs,
                        node_label=node_label,
                        node_hash=node_hash,
                        error_policy=error_policy,
                        run_id=run_id,
                        output=output,
                        emitted_entry_ids=emitted_entry_ids,
                    )
            else:
                for tag, data, instance_id in upstream_entries:
                    report = _RowReport(tag, data)
                    if error_policy == "fail_fast" and isinstance(
                        instance_id, SpiralDBEntryMissingError
                    ):
                        with keep_run_error(instance_id, "Observer on_data_start"):
                            report.start(ctx_obs, node_label, outstanding)
                    else:
                        report.start(ctx_obs, node_label, outstanding)

                    if isinstance(instance_id, SpiralDBEntryMissingError):
                        # The row has no input hash: a failed row, as one whose function
                        # raised (ITL-1789).
                        logger.debug(
                            "Data execution failed in %s, skipping: %s",
                            node_label,
                            instance_id,
                        )
                        if error_policy == "fail_fast":
                            with keep_run_error(instance_id, "Observer on_data_crash"):
                                report.crash(ctx_obs, node_label, instance_id)
                            with keep_run_error(instance_id, "Observer on_node_end"):
                                ctx_obs.on_node_end(node_label, node_hash)
                            raise instance_id
                        report.crash(ctx_obs, node_label, instance_id)
                        failed_rows += 1
                        continue

                    if instance_id in self._cached_output_datas and not isinstance(
                        self._cached_output_datas[instance_id][1], EmptyData
                    ):
                        tag_out, result = self._cached_output_datas[instance_id]
                        report.end(ctx_obs, node_label, result, cached=True)
                        emitted_entry_ids.append(instance_id)
                        if result is not None:
                            output.append((tag_out, result))
                        continue

                    pkt_logger = ctx_obs.create_data_logger(tag, data)
                    # Let the fatal database handler see a lock refusal before the
                    # enclosing scope restores the provider's original exception.
                    with invocation_writes(databases):
                        try:
                            tag_out, result = self._process_data_internal(
                                tag,
                                data,
                                logger=pkt_logger,
                                run_id=run_id,
                                instance_id=instance_id,
                                projected_input=projected_inputs.get(id(data)),
                            )
                        except OrcapodDatabaseError as exc:
                            # A failed database read or write fails the run whatever the error
                            # policy: error_policy only decides about rows whose function
                            # raised.
                            exc.add_context(node_label=node_label, tag=tag.as_dict())
                            with keep_run_error(exc, "Observer on_data_crash"):
                                report.crash(ctx_obs, node_label, exc)
                            with keep_run_error(exc, "Observer on_node_end"):
                                ctx_obs.on_node_end(node_label, node_hash)
                            raise
                        except TypeIdentityError as exc:
                            # A stored row that cannot be decoded as its class is never
                            # skipped as a row failure, whatever the error policy (ITL-881).
                            with keep_run_error(exc, "Observer on_data_crash"):
                                report.crash(ctx_obs, node_label, exc)
                            with keep_run_error(exc, "Observer on_node_end"):
                                ctx_obs.on_node_end(node_label, node_hash)
                            raise
                        except Exception as exc:
                            # Reported at the end of a job run (RunSummary, RowFailuresWarning),
                            # so one traceback per failed row is only for debugging.
                            logger.debug(
                                "Data execution failed in %s, skipping: %s",
                                node_label,
                                exc,
                                exc_info=True,
                            )
                            with keep_run_error(
                                exc if error_policy == "fail_fast" else None,
                                "Observer on_data_crash",
                            ):
                                report.crash(ctx_obs, node_label, exc)
                            if error_policy == "fail_fast":
                                with keep_run_error(exc, "Observer on_node_end"):
                                    ctx_obs.on_node_end(node_label, node_hash)
                                raise
                            failed_rows += 1
                            continue

                    report.end(ctx_obs, node_label, result, cached=False)
                    emitted_entry_ids.append(instance_id)
                    if result is not None:
                        output.append((tag_out, result))
                    self._commit_or_end_node(
                        self._row_processed, ctx_obs, node_label, node_hash
                    )

            self._commit_or_end_node(
                self._commit_at_node_end, ctx_obs, node_label, node_hash
            )
            # The node's rows are those of this run's inputs, whatever else it caches.
            self._set_run_rows(emitted_entry_ids, failed=failed_rows)
            # Mark this node as freshly computed before the observer hears the end, so
            # a read there (and every later one) serves this run's rows instead of
            # finding the node stale and clearing them (ITL-1121).
            self._update_modified_time()
            ctx_obs.on_node_end(node_label, node_hash)
        except BaseException as run_error:
            if not isinstance(run_error, asyncio.CancelledError):
                for report in tuple(outstanding):
                    with keep_run_error(run_error, "Observer on_data_crash"):
                        report.crash(ctx_obs, node_label, run_error)
            if isinstance(run_error, Exception) or outputs_fetch:
                with keep_run_error(run_error, "Committing submitted records"):
                    self._commit_after_failure(run_error)
            # A run that raised defines no rows: the node reads as one with no run.
            self.clear_cache()
            raise

        return self._output_stream(output, bindings)

    def _persistent_result_in_ephemeral_mode(
        self, data: DataProtocol
    ) -> DataProtocol | None:
        """Return the persistent store's result for ``data``, for a node in ephemeral mode.

        STOPGAP (ITL-1503), replaced by the design of layered result-cache
        wrappers (ITL-1516). In ephemeral mode the order is: the persistent result
        store, then the ephemeral one, then the function; a fresh result is saved
        to the ephemeral store only. The ephemeral wrapper knows its own store
        alone, so the node makes the first step itself, with a read-only lookup
        by input data hash. A hit is recorded as a persistent result that was not
        computed, and nothing is written to either result store.

        A persistent result that this node's own pipeline record points to was
        served in ephemeral mode before, through the lookup by instance id. What
        this adds is reuse by input data hash when no pipeline record supplies
        a result. A persistent hit takes precedence over an ephemeral hit and
        avoids calling the function when the ephemeral store would miss too.

        Args:
            data: The function's input, with fall-through columns removed.

        Returns:
            The stored result, or ``None`` on a miss or when the node has no
            persistent result store it can compute over.
        """
        pod = self._cached_function_pod
        if not isinstance(pod, CachedFunctionPod):
            return None
        return pod.lookup_cached_data(data)

    def _empty_data_cache_hit(
        self, tag: TagProtocol, data: EmptyData, instance_id: bytes
    ) -> tuple[TagProtocol, DataProtocol]:
        """Return the stored result for an ``EmptyData`` input, or raise.

        An ``EmptyData`` input stands for an upstream ephemeral result that is gone:
        no computation can run, only the result cache answers. A node whose pod lets
        data-tags fall through (ITL-1023) refuses the hit: the result store holds
        the function's plain output, and the data columns of the data-tags come
        from the input row, which is gone with their source info. Returning the
        plain output would give a row without the data columns the node declares
        (CodeRabbit on PR #342); the refusal is the same error as a miss.

        What looks up what (ITL-1471). The placeholder carries the tokens of the
        result that is gone, with a sentinel where its result id stood, so its
        instance id is not the one stored when the real result flowed through
        this node: the lookup by instance id (``get_cached_results``) misses, and
        the row arrives here. The result store is then asked by the input's
        content hash, which the placeholder keeps (``lookup_cached_data``). The
        function is not called.

        This node writes no pipeline row for a placeholder input (developer,
        November 26, 2026, ITL-1471: "no pipeline row for a placeholder input, for
        now"). Recording the instance (a row whose source-info columns hold the
        sentinel tokens) is the other choice, to be reconsidered in ITL-1475; it
        needs no layout change. This method is the one place that holds the
        choice.

        Args:
            tag: The input row's tag.
            data: The ``EmptyData`` input.
            instance_id: The row's instance id.

        Returns:
            The tag and the stored result.

        Raises:
            EphemeralResultMissingError: On a cache miss, and on every input of a
                node that lets data-tags fall through.
        """
        if passed := fall_through_tags(self._function_pod):
            raise EphemeralResultMissingError(
                tag=tag,
                cached_content_hash=data.cached_content_hash,
                node_identity_path=self.node_identity_path,
                message=(
                    "EmptyData input for a node that lets the data-tags "
                    f"{list(passed)} fall through: their data columns come from the "
                    "input row, which is gone with the ephemeral upstream result, "
                    "so the stored result alone cannot give the node's output. "
                    "Recompute the upstream node."
                ),
            )
        if self._cached_function_pod is not None:
            cached = self._cached_function_pod.lookup_cached_data(data)
            if cached is not None:
                self._cached_output_datas[instance_id] = (tag, cached)
                self._cached_output_table = None
                self._cached_content_hash_column = None
                return tag, cached
        raise EphemeralResultMissingError(
            tag=tag,
            cached_content_hash=data.cached_content_hash,
            node_identity_path=self.node_identity_path,
            message=(
                "Downstream cache miss for EmptyData input — "
                "ephemeral result is gone and downstream has not yet computed "
                "a result for this input hash."
            ),
        )

    def _execute_fetching_outputs(
        self,
        upstream_entries: Sequence[
            tuple[TagProtocol, DataProtocol, bytes | SpiralDBEntryMissingError]
        ],
        *,
        projected_inputs: dict[int, DataProtocol],
        ctx_obs: Any,
        node_label: str,
        node_hash: str,
        error_policy: str,
        run_id: str | None,
        output: list[tuple[TagProtocol, DataProtocol]],
        emitted_entry_ids: list[bytes],
    ) -> int:
        """Run the rows of a sync run whose results' values fetch when hashed (a
        function that returns SpiralDB entry references; ITL-1789).

        Each row starts, and its function runs and its result is stored, as on the
        other path; its pipeline record (which holds its result's hash), its end and
        its place in the node's rows wait until up to ``_PREFETCH_ROWS`` rows (cache
        hits and repeats included) are held. The remaining commit interval bounds
        how many non-cached rows can be held. Their results' references are fetched
        together, one scan per table version. The rows keep their input order. Under ``fail_fast`` each row
        is finished before the next one runs. Side-effecting functions also finish
        each row before delivering the next. A repeated input whose first occurrence is
        still held ends with that occurrence's outcome. Only a result that names a
        missing entry is a failed row; any other error raised while hashing a result
        stops the run, after the rows held before it are finished.

        Returns:
            How many rows failed.
        """
        failed = 0
        finish_each_row = error_policy == "fail_fast" or self._delivers_side_effects
        held: list[_HeldRow] = []
        held_processed = 0
        pending_results: dict[bytes, _HeldRow] = {}
        outstanding: dict[_RowReport, None] = {}
        retained_hashes = RetainedOutputHashes()
        # The node's end is reported once, by whichever failure ends the run first.
        node_ended = False
        # The row whose database or identity error the run raises, while the rows held
        # before it are finished: its crash is reported before the node's end.
        fatal: tuple[_RowReport, Exception] | None = None
        waiting_failure: tuple[_RowReport, BaseException] | None = None
        active_row: _RowReport | None = None
        finishing_after_error: BaseException | None = None

        def end_node(
            run_error: BaseException,
        ) -> None:
            """Report the failed node's end once, preserving its error."""
            nonlocal node_ended
            if node_ended:
                return
            node_ended = True
            with keep_run_error(run_error, "Observer on_node_end"):
                ctx_obs.on_node_end(node_label, node_hash)

        def crash(report: _RowReport, exc: Exception) -> None:
            """Report a failed row; raise under ``fail_fast`` (the caller re-raises
            what this does not)."""
            logger.debug(
                "Data execution failed in %s, skipping: %s",
                node_label,
                exc,
                exc_info=True,
            )
            if error_policy == "fail_fast":
                with keep_run_error(exc, "Observer on_data_crash"):
                    report.crash(ctx_obs, node_label, exc)
                end_node(exc)
                raise exc
            report.crash(ctx_obs, node_label, exc)

        def run_error_for(exc: BaseException) -> BaseException:
            """The error the run raises when ``exc`` ends it: the fatal row's, when
            one waits (finishing the rows held before it raised), else ``exc``."""
            if fatal is not None:
                return fatal[1]
            return finishing_after_error if finishing_after_error is not None else exc

        def abort(exc: BaseException) -> None:
            """End the run for the observer: each started row held behind the failure
            crashes with ``exc``, the waiting failed row with its own error, then
            the node ends, once. An observer that raises cannot interrupt the reports
            or replace the error the run raises."""
            nonlocal fatal, waiting_failure
            run_error = run_error_for(exc)
            waiting = fatal if fatal is not None else waiting_failure
            for report in tuple(outstanding):
                if waiting is not None and report is waiting[0]:
                    continue
                with keep_run_error(run_error, "Observer on_data_crash"):
                    report.crash(ctx_obs, node_label, exc)
            if waiting is not None:
                report, failed_exc = waiting
                fatal = None
                waiting_failure = None
                if isinstance(failed_exc, OrcapodDatabaseError):
                    with keep_run_error(run_error, "Adding row context"):
                        failed_exc.add_context(
                            node_label=node_label, tag=report.tag.as_dict()
                        )
                with keep_run_error(run_error, "Observer on_data_crash"):
                    report.crash(ctx_obs, node_label, failed_exc)
            end_node(run_error)

        def finish(
            interruption: BaseException | None = None, *, recovering: bool = False
        ) -> None:
            """Fetch the held results' references together, then record, end and
            emit the held rows in order."""
            nonlocal held_processed
            pending = self._deferred_records or []
            self._deferred_records = []
            rows = list(held)
            held.clear()
            held_processed = 0
            pending_results.clear()
            # The instances whose held result names a missing entry, with the error.
            missing: dict[bytes, SpiralDBEntryMissingError] = {}
            next_to_record = 0
            records_recovered = False
            prefetched = False

            def record_row(row: _HeldRow) -> SpiralDBEntryMissingError | None:
                if row.record is None:
                    return missing.get(row.instance_id)
                deferred = pending[row.record]
                try:
                    deferred.record(
                        output_data_hash=deferred.output_data.content_hash()
                    )
                except SpiralDBEntryMissingError as exc:
                    # A repeat of this input fails with the same error.
                    missing[row.instance_id] = exc
                    return exc
                except OrcapodDatabaseError as exc:
                    with keep_run_error(run_error_for(exc), "Adding row context"):
                        exc.add_context(
                            node_label=node_label, tag=row.report.tag.as_dict()
                        )
                    raise
                self._cache_output_data(row.instance_id, row.tag_out, row.result)
                return None

            def report_row(
                row: _HeldRow, row_error: SpiralDBEntryMissingError | None
            ) -> None:
                nonlocal failed
                if row_error is not None:
                    crash(row.report, row_error)
                    failed += 1
                    return
                row.report.end(ctx_obs, node_label, row.result, cached=row.cached)

            def emit_row(row: _HeldRow) -> None:
                """Keep a row after its successful end report."""
                emitted_entry_ids.append(row.instance_id)
                if row.result is not None:
                    output.append((row.tag_out, row.result))
                if not row.cached:
                    self._row_processed()

            def record_remaining_rows(
                tail: Sequence[_HeldRow], error: BaseException
            ) -> list[tuple[_HeldRow, BaseException | None]]:
                """Submit remaining records even if another row fails to record."""
                recorded: list[tuple[_HeldRow, BaseException | None]] = []
                for row in tail:
                    with keep_run_error(error, "Recording a held row after failure"):
                        try:
                            recorded.append((row, record_row(row)))
                        except BaseException as exc:
                            recorded.append((row, exc))
                            raise
                return recorded

            def recover_records(error: BaseException) -> None:
                """Submit the tail while the batch's hashes are still available."""
                nonlocal records_recovered
                if records_recovered:
                    return
                records_recovered = True
                original = run_error_for(error)
                with keep_run_error(original, "Recovering held records"):
                    tail = rows[next_to_record:]
                    unhashed = [
                        pending[row.record].output_data
                        for row in tail
                        if row.record is not None and not prefetched
                    ]
                    with _recovery_output_hashes(
                        retained_hashes, unhashed, self.data_context, original
                    ):
                        _ = record_remaining_rows(tail, original)

            def recover_from_callback(error: BaseException) -> None:
                """Recover from a failing observer unless the run is cancelled."""
                if not isinstance(error, asyncio.CancelledError):
                    recover_records(error)

            prefetch = contextlib.ExitStack()
            try:
                _ = prefetch.enter_context(
                    retained_hashes.active(
                        recovering=recovering or interruption is not None
                    )
                )
                _ = prefetch.enter_context(
                    prefetched_rows(
                        [record.output_data for record in pending],
                        self.data_context.type_converter,
                        self.data_context.semantic_hasher,
                    )
                )
                prefetched = True
                if interruption is None:
                    for index, row in enumerate(rows):
                        next_to_record = index + 1
                        row_error = record_row(row)
                        with (
                            without_retained_output_hashes(),
                            _recover_observer_batch(recover_from_callback),
                        ):
                            report_row(row, row_error)
                        if row_error is None:
                            emit_row(row)
                else:
                    # Submit every deferred record before invoking any callbacks.
                    records_recovered = True
                    for row, row_error in record_remaining_rows(rows, interruption):
                        with (
                            without_retained_output_hashes(),
                            keep_run_error(
                                interruption, "Reporting an interrupted batch row"
                            ),
                        ):
                            if row_error is not None and not isinstance(
                                row_error, SpiralDBEntryMissingError
                            ):
                                row.report.crash(ctx_obs, node_label, row_error)
                            else:
                                report_row(row, row_error)
                                if row_error is None:
                                    emit_row(row)
                prefetch.close()
            except Exception as exc:
                run_error = run_error_for(exc)
                try:
                    recover_records(run_error)
                finally:
                    try:
                        with without_retained_output_hashes():
                            abort(exc)
                    finally:
                        with keep_run_error(run_error, "Closing the output prefetch"):
                            prefetch.close()
                raise
            except BaseException as exc:
                with keep_run_error(exc, "Closing the output prefetch"):
                    prefetch.close()
                if not isinstance(exc, asyncio.CancelledError):
                    # Observer interruptions have already recovered the tail.
                    # A raw interruption reports the tail without recording it.
                    abort(run_error_for(exc))
                raise
            finally:
                prefetch.close()
                retained_hashes.clear()

        def finish_before_crash(report: _RowReport, exc: Exception) -> None:
            """Report this row after finishing, or during abort if finishing fails."""
            nonlocal waiting_failure
            waiting_failure = (report, exc)
            try:
                finish()
            finally:
                waiting_failure = None
            crash(report, exc)

        def recover_before_input(error: BaseException) -> None:
            """Finish rows already held when the next input's observer fails."""
            nonlocal finishing_after_error, waiting_failure
            if isinstance(error, asyncio.CancelledError):
                return
            if active_row is not None:
                waiting_failure = (active_row, error)
            finishing_after_error = error
            try:
                with keep_run_error(error, "Finishing the held rows"):
                    if held:
                        if isinstance(error, Exception):
                            finish(recovering=True)
                        else:
                            finish(interruption=error)
            finally:
                if not node_ended:
                    abort(error)

        self._deferred_records = []
        try:
            for tag, data, instance_id in upstream_entries:
                report = _RowReport(tag, data)
                active_row = report
                if error_policy == "fail_fast" and isinstance(
                    instance_id, SpiralDBEntryMissingError
                ):
                    with _report_during_batch_failure(
                        recover_before_input, instance_id, "Observer on_data_start"
                    ):
                        report.start(ctx_obs, node_label, outstanding)
                else:
                    with _recover_observer_batch(recover_before_input):
                        report.start(ctx_obs, node_label, outstanding)
                if isinstance(instance_id, SpiralDBEntryMissingError):
                    # No input hash: a failed row (see ``execute``).
                    active_row = None
                    finish_before_crash(report, instance_id)
                    failed += 1
                    continue
                pending_result = pending_results.get(instance_id)
                cached_result = (
                    (pending_result.tag_out, pending_result.result)
                    if pending_result is not None
                    else self._cached_output_datas.get(instance_id)
                )
                if cached_result is not None and not isinstance(
                    cached_result[1], EmptyData
                ):
                    tag_out, result = cached_result
                    held.append(
                        _HeldRow(report, instance_id, tag_out, result, None, True)
                    )
                    active_row = None
                    if finish_each_row or len(held) >= _PREFETCH_ROWS:
                        finish()
                    continue
                with _recover_observer_batch(recover_before_input):
                    pkt_logger = ctx_obs.create_data_logger(tag, data)
                before = len(self._deferred_records)
                try:
                    tag_out, result = self._process_data_internal(
                        tag,
                        data,
                        logger=pkt_logger,
                        run_id=run_id,
                        instance_id=instance_id,
                        projected_input=projected_inputs.get(id(data)),
                    )
                except (OrcapodDatabaseError, TypeIdentityError) as exc:
                    # The rows held before it are recorded first; this error is the
                    # one the run raises. When finishing them ends the run, this row's
                    # crash is reported there, before the node's end.
                    active_row = None
                    fatal = (report, exc)
                    with keep_run_error(exc, "Finishing the rows held before it"):
                        finish()
                    if fatal is not None:
                        abort(exc)
                    raise
                except Exception as exc:
                    active_row = None
                    finish_before_crash(report, exc)
                    failed += 1
                    continue
                record = before if len(self._deferred_records) > before else None
                row = _HeldRow(report, instance_id, tag_out, result, record, False)
                held.append(row)
                held_processed += 1
                active_row = None
                if record is not None:
                    pending_results[instance_id] = row
                if (
                    finish_each_row
                    or len(held) >= _PREFETCH_ROWS
                    or (
                        self._commit_every_rows is not None
                        and self._rows_since_commit + held_processed
                        >= self._commit_every_rows
                    )
                ):
                    finish()
            finish()
        except Exception as exc:
            if not node_ended:
                # A failure outside row processing still owes the held rows their
                # records and terminal events. A secondary failure cannot replace it.
                with keep_run_error(exc, "Finishing the held rows"):
                    recover_before_input(exc)
                if not node_ended:
                    abort(exc)
            raise
        except BaseException as exc:
            if not node_ended and not isinstance(exc, asyncio.CancelledError):
                if active_row is not None:
                    waiting_failure = (active_row, exc)
                abort(exc)
            raise
        finally:
            self._deferred_records = None
        return failed

    def _record_cached_result(
        self,
        tag: TagProtocol,
        input_data: DataProtocol,
        instance_id: bytes,
        stored_result: DataProtocol,
        *,
        is_ephemeral: bool,
        run_id: str | None = None,
    ) -> DataProtocol:
        """Restore fall-through columns and record the emitted row's hash.

        The stored function output supplies the result ID and computed flag.
        A sync run that batches output hashing queues the record until its batch is ready.
        """
        emitted = cast(
            DataProtocol,
            with_fall_through(self._function_pod, input_data, stored_result),
        )
        if self._pipeline_database is not None:
            record = functools.partial(
                self._add_pipeline_record,
                tag,
                input_data,
                instance_id,
                data_record_id=stored_result.datagram_uuid,
                computed=bool(
                    stored_result.get_meta_value(
                        CachedFunctionPod.RESULT_COMPUTED_FLAG, False
                    )
                ),
                is_ephemeral=is_ephemeral,
                run_id=run_id,
            )
            if self._deferred_records is None:
                record(output_data_hash=emitted.content_hash())
            else:
                self._deferred_records.append(_DeferredRecord(emitted, record))
        return emitted

    def _outputs_fetch(self) -> bool:
        """Whether hashing the emitted rows needs to fetch values they reference."""
        if self._function_pod is None:
            return False
        converter = self.data_context.type_converter
        output_schema = self._function_pod.data_function.output_data_schema
        if fall_through_tags(self._function_pod):
            output_schema = result_data_schema(
                self._function_pod, self._input_stream.output_schema()[1]
            )
        schema = converter.python_schema_to_arrow_schema(output_schema)
        return bool(
            prefetched_columns(schema, converter, self.data_context.semantic_hasher)
        )

    def _process_data_internal(
        self,
        tag: TagProtocol,
        data: DataProtocol,
        *,
        logger: DataExecutionLoggerProtocol | None = None,
        run_id: str | None = None,
        instance_id: bytes | None = None,
        projected_input: DataProtocol | None = None,
    ) -> tuple[TagProtocol, DataProtocol | None]:
        """Core compute + persist + cache.

        Used by ``execute_data`` and ``execute``.
        Caches the result by instance id once its record is written, or immediately
        when there is no pipeline record to write.
        Exceptions propagate to the caller — no error handling here.

        Args:
            tag: The tag associated with the data.
            data: The input data to process.
            logger: Optional data execution logger.
            run_id: Optional pipeline run identifier threaded through to
                ``InvocationContext.pipeline_run_id``.
            instance_id: The row's ``compute_instance_id``, when the caller
                already has it; computed here otherwise.
            projected_input: The function's input already hashed during prefetch.

        When the node is ``ephemeral``:
        - Uses ``_ephemeral_cached_pod`` for both compute and storage.

        When it is not (the default):
        - Uses ``_cached_function_pod`` (persistent DB) or raw function pod.

        When a pipeline database is attached, a result produced here is recorded
        under its record id; a row with that record id already stored is skipped.

        Returns:
            A ``(tag, output_data)`` 2-tuple.
        """
        # A node that delivers side effects must not run on completions it cannot match.
        self._account_for_stale_tables()
        require_same_data_context(data.data_context_key, self._stored_data_context_key)
        # A placeholder input computes nothing and records nothing: see
        # ``_empty_data_cache_hit``.
        if instance_id is None:
            instance_id = self.compute_instance_id(tag, data)
        if isinstance(data, EmptyData):
            return self._empty_data_cache_hit(tag, data, instance_id)

        self._preflight_pipeline_write_schema()
        ephemeral_result = bool(self._ephemeral)
        records_before = len(self._deferred_records or ())
        from_persistent = False

        if ephemeral_result:
            ephemeral_pod = self._require_ephemeral_pod()
            # Stopgap (ITL-1503, until ITL-1516): the persistent store is asked first.
            projected_input = (
                function_input(self._function_pod, data)
                if projected_input is None
                else projected_input
            )
            output_data = self._persistent_result_in_ephemeral_mode(projected_input)
            from_persistent = output_data is not None
            if from_persistent:
                tag_out = tag
            else:
                with self._invocation_write_database():
                    tag_out, output_data = ephemeral_pod._process_data(  # pyright: ignore[reportPrivateUsage]  # delegated work in the same execution
                        tag,
                        projected_input,
                        logger=logger,
                        run_id=run_id,
                    )
        elif self._cached_function_pod is not None:
            with self._invocation_write_database():
                tag_out, output_data = self._cached_function_pod._process_data(  # pyright: ignore[reportPrivateUsage]  # delegated work in the same execution
                    tag,
                    function_input(self._function_pod, data)
                    if projected_input is None
                    else projected_input,
                    logger=logger,
                    run_id=run_id,
                )
        else:
            with self._invocation_write_database():
                pod = self._function_pod
                process = (
                    pod._row_processor  # pyright: ignore[reportPrivateUsage]  # delegated work in the same execution
                    if isinstance(pod, _FunctionPodBase)
                    else pod.process_data
                )
                tag_out, output_data = process(tag, data, logger=logger, run_id=run_id)

        if output_data is not None and (
            ephemeral_result or self._cached_function_pod is not None
        ):
            output_data = self._record_cached_result(
                tag,
                data,
                instance_id,
                output_data,
                is_ephemeral=ephemeral_result and not from_persistent,
                run_id=run_id,
            )

        if len(self._deferred_records or ()) == records_before:
            self._cache_output_data(instance_id, tag_out, output_data)

        return tag_out, output_data

    def _cache_output_data(
        self, instance_id: bytes, tag_out: TagProtocol, output_data: DataProtocol | None
    ) -> None:
        """Store the result in memory and invalidate its derived views."""
        self._cached_output_datas[instance_id] = (tag_out, output_data)
        self._cached_output_table = None
        self._cached_content_hash_column = None

    def _drop_load_only_choices(self) -> None:
        """Drop the in-memory entries a load-only run chose differently (ITL-2217)."""
        if not self._load_only_choices:
            return
        for instance_id in self._load_only_choices:
            _ = self._cached_output_datas.pop(instance_id, None)
        self._load_only_choices = frozenset()
        self._cached_output_table = None
        self._cached_content_hash_column = None

    def get_cached_results(
        self, instance_ids: list[bytes], *, load_only: bool = False
    ) -> dict[bytes, tuple[TagProtocol, DataProtocol]]:
        """Public cache façade: return already-computed results for the given instance ids.

        Serves hits directly from the in-memory cache (``_cached_output_datas``).
        For IDs not yet cached, delegates to ``_load_cached_entries`` which calls
        ``_fetch_joined_records`` to load from the pipeline and result databases.
        Add-only semantics: existing in-memory entries are never cleared or
        overwritten.

        Does NOT apply user-facing column filtering — see ``get_all_records``
        for that.

        Args:
            instance_ids: Stable instance ids (from ``compute_instance_id``)
                to look up.
            load_only: Select as a load-only run does (``_stored_rows_stream``,
                ITL-2217). A requested placeholder held in memory is looked up again
                then, since a load-only run may serve a matched record for it. A
                lookup never drops an entry held in memory: a full run drops the
                entries a load-only run chose when it starts
                (``_drop_load_only_choices``), so it selects as it always has. Only
                the requested ids are added to the in-memory cache.

        Returns:
            Mapping from instance_id to ``(tag, output_data)`` for found entries.
            Empty dict if no DB is attached, ``instance_ids`` is empty, or no
            matches are found.
        """
        self._refuse_if_job_marked("read a node of")
        if self._cached_function_pod is None or not instance_ids:
            return {}

        if load_only:
            missing = [
                eid
                for eid in instance_ids
                if eid not in self._cached_output_datas
                or isinstance(self._cached_output_datas[eid][1], EmptyData)
            ]
        else:
            missing = [
                eid for eid in instance_ids if eid not in self._cached_output_datas
            ]
        if missing:
            requested = set(missing)
            # The loader may return placeholders of ids outside the request; a lookup
            # changes no held row it was not asked for.
            loaded = {
                eid: entry
                for eid, entry in self._load_cached_entries(
                    missing, load_only=load_only
                ).items()
                if eid in requested
            }
            self._cached_output_datas.update(loaded)
            if loaded:
                self._cached_output_table = None
                self._cached_content_hash_column = None

        return {
            eid: self._cached_output_datas[eid]
            for eid in instance_ids
            if eid in self._cached_output_datas
            and self._cached_output_datas[eid][1] is not None
        }

    async def _async_process_data_internal(
        self,
        tag: TagProtocol,
        data: DataProtocol,
        *,
        logger: DataExecutionLoggerProtocol | None = None,
        instance_id: bytes | None = None,
    ) -> tuple[TagProtocol, DataProtocol | None]:
        """Async counterpart of ``_process_data_internal``.

        Mirrors the sync ephemeral/persistent branch logic using async variants
        of ``process_data``. See ``_process_data_internal`` for full behaviour
        documentation, including ``instance_id``.

        Returns:
            A ``(tag, output_data)`` 2-tuple.
        """
        # A node that delivers side effects must not run on completions it cannot match.
        self._account_for_stale_tables()
        require_same_data_context(data.data_context_key, self._stored_data_context_key)
        # Guard: same logic as sync _process_data_internal — see inline comment there.
        if instance_id is None:
            instance_id = self.compute_instance_id(tag, data)
        if isinstance(data, EmptyData):
            return self._empty_data_cache_hit(tag, data, instance_id)

        self._preflight_pipeline_write_schema()
        ephemeral_result = bool(self._ephemeral)
        from_persistent = False

        if ephemeral_result:
            ephemeral_pod = self._require_ephemeral_pod()
            # Stopgap (ITL-1503, until ITL-1516): the persistent store is asked first.
            projected = function_input(self._function_pod, data)
            output_data = self._persistent_result_in_ephemeral_mode(projected)
            from_persistent = output_data is not None
            if from_persistent:
                tag_out = tag
            else:
                with self._invocation_write_database():
                    (
                        tag_out,
                        output_data,
                    ) = await ephemeral_pod._async_process_data(  # pyright: ignore[reportPrivateUsage]  # delegated work in the same execution
                        tag, projected, logger=logger
                    )
        elif self._cached_function_pod is not None:
            with self._invocation_write_database():
                (
                    tag_out,
                    output_data,
                ) = await self._cached_function_pod._async_process_data(  # pyright: ignore[reportPrivateUsage]  # delegated work in the same execution
                    tag, function_input(self._function_pod, data), logger=logger
                )
        else:
            with self._invocation_write_database():
                pod = self._function_pod
                process = (
                    pod._async_row_processor  # pyright: ignore[reportPrivateUsage]  # delegated work in the same execution
                    if isinstance(pod, _FunctionPodBase)
                    else pod.async_process_data
                )
                tag_out, output_data = await process(
                    tag, data, logger=logger, run_id=None
                )

        if output_data is not None and (
            ephemeral_result or self._cached_function_pod is not None
        ):
            output_data = self._record_cached_result(
                tag,
                data,
                instance_id,
                output_data,
                is_ephemeral=ephemeral_result and not from_persistent,
            )

        self._cache_output_data(instance_id, tag_out, output_data)

        return tag_out, output_data

    def _prefetched_inputs(
        self, rows: Sequence[DataProtocol]
    ) -> contextlib.AbstractContextManager[None]:
        """Fetch together what hashing ``rows`` needs; hash them inside the block
        (ITL-1789).

        A value whose hash is the content of something stored elsewhere (a SpiralDB
        entry) is fetched for all the rows at once, one SpiralDB scan per table
        version, and the rows hashed one by one inside the block use what was fetched.
        Placeholders hold nothing.
        """
        return prefetched_rows(
            [row for row in rows if not isinstance(row, EmptyData)],
            self.data_context.type_converter,
            self.data_context.semantic_hasher,
        )

    def _inputs_fetch(self, row: DataProtocol) -> bool:
        """Whether hashing ``row`` fetches what a column's values name (a SpiralDB
        entry): a column whose values are prefetched (``prefetched_columns``). Rows of
        one stream share their schema."""
        return bool(
            prefetched_columns(
                row.arrow_schema(),
                self.data_context.type_converter,
                self.data_context.semantic_hasher,
            )
        )

    @contextlib.contextmanager
    def _input_entries(
        self,
        rows: Iterable[tuple[TagProtocol, DataProtocol]],
        *,
        stop_at_missing: bool = False,
    ) -> Iterator[
        tuple[
            list[tuple[TagProtocol, DataProtocol, bytes | SpiralDBEntryMissingError]],
            bool,
        ]
    ]:
        """Yield the inputs with their instance IDs and whether prefetch is active.

        Decided from the first row with a payload, as the async router decides: when
        its hash fetches (``_inputs_fetch``), the rest of the input is read first,
        under either policy, and the rows' entries fetched together
        (``_instance_ids_of``); otherwise each row's
        id is computed as the row arrives, before the next row is asked for, so an
        error hashing a row is raised before anything after it is read (ITL-1789).
        With ``stop_at_missing`` (a ``fail_fast`` run), the rows end at the first one
        whose entry is missing: the run stops there, so no later row is hashed and no
        later error can take its place; an error reading the input after that row is
        not raised either, as the row-by-row path would never have read on. Otherwise
        an error reading the input is raised after the rows read before it are hashed.
        """
        entries: list[
            tuple[TagProtocol, DataProtocol, bytes | SpiralDBEntryMissingError]
        ] = []
        rows = iter(rows)
        fetching: bool | None = None
        for tag, data in rows:
            if fetching is None and not isinstance(data, EmptyData):
                fetching = self._inputs_fetch(data)
                if fetching:
                    pairs = [(tag, data)]
                    read_error: Exception | None = None
                    try:
                        pairs.extend(rows)
                    except Exception as exc:
                        read_error = exc
                    with self._prefetched_inputs([data for _, data in pairs]):
                        ids = self._instance_ids_of(
                            pairs, stop_at_missing=stop_at_missing
                        )
                        entries += [
                            (pair_tag, pair_data, eid)
                            for (pair_tag, pair_data), eid in zip(
                                pairs[: len(ids)], ids, strict=True
                            )
                        ]
                        stopped = stop_at_missing and any(
                            isinstance(eid, SpiralDBEntryMissingError) for eid in ids
                        )
                        if read_error is not None and not stopped:
                            raise read_error
                        yield entries, True
                    return
            entry_id = self._instance_id_or_missing(tag, data)
            entries.append((tag, data, entry_id))
            if stop_at_missing and isinstance(entry_id, SpiralDBEntryMissingError):
                break
        yield entries, False

    async def _input_entries_of_channel(
        self, rows: ReadableChannel[tuple[TagProtocol, DataProtocol]]
    ) -> list[tuple[TagProtocol, DataProtocol, bytes | SpiralDBEntryMissingError]]:
        """The async form of ``_input_entries``, over a channel."""
        entries: list[
            tuple[TagProtocol, DataProtocol, bytes | SpiralDBEntryMissingError]
        ] = []
        pairs: list[tuple[TagProtocol, DataProtocol]] = []
        fetching: bool | None = None
        async for tag, data in rows:
            if fetching is None and not isinstance(data, EmptyData):
                fetching = self._inputs_fetch(data)
            if fetching:
                pairs.append((tag, data))
            else:
                entries.append((tag, data, self._instance_id_or_missing(tag, data)))
        with self._prefetched_inputs([data for _, data in pairs]):
            entries += [
                (tag, data, eid)
                for (tag, data), eid in zip(
                    pairs, self._instance_ids_of(pairs), strict=True
                )
            ]
        return entries

    def _instance_ids_of(
        self,
        pairs: Sequence[tuple[TagProtocol, DataProtocol]],
        *,
        stop_at_missing: bool = False,
    ) -> list[bytes | SpiralDBEntryMissingError]:
        """Return each row's instance ID within the caller's prefetch scope.

        A row that names a SpiralDB entry its table version does not hold has no input
        hash: its place holds the ``SpiralDBEntryMissingError``, which the caller treats
        as that row's failure. Any other error raises, as from ``compute_instance_id``,
        at the first row it concerns. With ``stop_at_missing``, the ids end at the first
        missing entry: no later row is hashed.
        """
        ids: list[bytes | SpiralDBEntryMissingError] = []
        for tag, data in pairs:
            entry_id = self._instance_id_or_missing(tag, data)
            ids.append(entry_id)
            if stop_at_missing and isinstance(entry_id, SpiralDBEntryMissingError):
                break
        return ids

    def _instance_id_or_missing(
        self, tag: TagProtocol, data: DataProtocol
    ) -> bytes | SpiralDBEntryMissingError:
        """Keep an unresolved entry as a row outcome while other hash errors raise."""
        try:
            return self.compute_instance_id(tag, data)
        except SpiralDBEntryMissingError as exc:
            return exc

    def _prefetch_function_input(self, data: DataProtocol) -> DataProtocol:
        """Keep a projected input's hash on the object that will reach the result cache."""
        projected = function_input(self._function_pod, data)
        if projected is not data:
            _ = projected.content_hash()
        return projected

    def compute_instance_id(
        self,
        tag: TagProtocol,
        input_data: DataProtocol,
    ) -> bytes:
        """Compute the instance id of a (tag, data) pair, the id a row is looked up by.

        The instance id is the hash of the row's entry id (its tags, system tags
        and input data hash) and the source-info tokens of its data
        (``row_ids.instance_id``). It is stored in ``INSTANCE_ID_COL`` and is the
        key of the in-memory cache. Every result recorded for one instance (a
        recompute after its result was lost) has this id.

        Args:
            tag: The tag datagram for the input row.
            input_data: The data datagram for the input row.

        Returns:
            A bytes value in ``b"{method}:{digest}"`` format.

        Raises:
            RuntimeError: If the node's job was marked by an interrupted operation
                (ITL-2210). Hashing the input data can fetch a payload (a cold
                SpiralDB entry reference scans its table), so the check comes
                first. The run paths call this method too, so a subclass's
                override is used; the check is cheap per row.
        """
        self._refuse_if_job_marked("read a node of")
        return row_ids.instance_id(
            self.data_context.arrow_hasher, tag, input_data
        ).to_prefixed_digest()

    def add_pipeline_record(
        self,
        tag: TagProtocol,
        input_data: DataProtocol,
        data_record_id: uuid.UUID,
        computed: bool,
        is_ephemeral: bool = False,
        output_data_hash: ContentHash | None = None,
        *,
        run_id: str | None = None,
    ) -> None:
        """Add a pipeline record for a row that produced output.

        The row is named by its record id, the hash of this node's content hash,
        the row's instance id and the id of its result (``row_ids.record_id``),
        and kept under it; nothing is read before the write. The database skips a row whose key is already stored, so the same
        instance recorded again by this node with the same result is one row,
        with its first recording time. Another node that shares the table (the
        same pipeline hash) has another record id for the same instance and
        result, so it keeps its own row. A recompute has a new result id, so it is a new row. An
        input whose tokens changed is a new instance: its row is new, and its
        result normally comes from the result store, so nothing is computed
        (ITL-1471).

        The pipeline record stores:

        - Tag columns (including system tags)
        - All source columns of the input data (provenance, not data values)
        - Output data record ID (for joining with result records)
        - Instance id (``INSTANCE_ID_COL``)
        - Whether the result is stored in the ephemeral database
        - Input data context key
        - Whether the result was freshly computed or cached
        - The run ID and the UTC recording time
        - Output data content hash (``OUTPUT_DATA_HASH_COL``) — used by downstream
          ``EmptyData`` flow-through to look up the downstream result cache.

        Args:
            tag: The tag associated with the input data.
            input_data: The input data that was processed.
            data_record_id: UUID of the result record in the result database.
            computed: Whether the result was freshly computed (``True``) or
                served from a cache (``False``).
            is_ephemeral: Whether the result is stored in the ephemeral database.
            output_data_hash: Content hash of the output produced by processing
                ``input_data``. When provided, stored as ``OUTPUT_DATA_HASH_COL``
                so that downstream ``EmptyData`` flow-through can locate its cached
                result keyed by the same hash (= the downstream's ``INPUT_DATA_HASH_COL``).
            run_id: ID of the run recording the entry, if any.
        """
        self._refuse_if_job_marked("change a node of")
        self._add_pipeline_record(
            tag,
            input_data,
            self.compute_instance_id(tag, input_data),
            data_record_id=data_record_id,
            computed=computed,
            is_ephemeral=is_ephemeral,
            output_data_hash=output_data_hash,
            run_id=run_id,
        )

    def _add_pipeline_record(
        self,
        tag: TagProtocol,
        input_data: DataProtocol,
        instance_id: bytes,
        data_record_id: uuid.UUID,
        computed: bool,
        is_ephemeral: bool = False,
        output_data_hash: ContentHash | None = None,
        *,
        run_id: str | None = None,
    ) -> None:
        """``add_pipeline_record`` with the row's instance id already computed.

        Args:
            tag: The tag associated with the input data.
            input_data: The input data that was processed.
            instance_id: ``compute_instance_id(tag, input_data)``.
            data_record_id: UUID of the result record in the result database.
            computed: Whether the result was freshly computed.
            is_ephemeral: Whether the result is stored in the ephemeral database.
            output_data_hash: Content hash of the output, if any.
            run_id: ID of the run recording the entry, if any.
        """
        self._require_pipeline_database()
        # The row key combines the input's hash with this node's hasher: an input
        # of another data context would be stored under a mixed key.
        require_same_data_context(
            input_data.data_context_key, self._stored_data_context_key
        )
        self._account_for_stale_tables()
        self._preflight_pipeline_write_schema()

        # The table is shared by the nodes of one pipeline hash: the record id
        # covers this node's content hash and node hash (ITL-2237), so another
        # node's record of the same instance and result is another row, also one
        # bound to the same sources under other slot names. The record id is the
        # row's key.
        node_content_hash = self.content_hash()
        node_hash = self._live_node_hash()
        record = row_ids.record_id(
            self.data_context.arrow_hasher,
            node_content_hash,
            ContentHash.from_prefixed_digest(instance_id),
            data_record_id,
            node_hash=node_hash,
        )
        row_key = record.to_prefixed_digest()

        # The input's source-info columns, exactly as the instance id read them
        # (``row_ids.instance_id_preimage`` takes the same table): a stored row
        # gives its instance id again from its own columns, whatever their types
        # (ITL-1471). Never typed again from the token values.
        input_source_table = row_ids.input_source_info_table(input_data)

        # Build the meta columns table.
        meta_table = pa.Table.from_pydict(
            {
                constants.DATA_RECORD_ID: [data_record_id.bytes],
                constants.NODE_CONTENT_HASH_COL: [
                    node_content_hash.to_prefixed_digest()
                ],
                constants.NODE_HASH_COL: [node_hash.to_prefixed_digest()],
                constants.INPUT_DATA_HASH_COL: [
                    input_data.content_hash().to_prefixed_digest()
                ],
                constants.OUTPUT_DATA_HASH_COL: [
                    output_data_hash.to_prefixed_digest()
                    if output_data_hash is not None
                    else None
                ],
                constants.DATA_CONTEXT_COL: [self._stored_data_context_key],
                f"{constants.META_PREFIX}computed": [computed],
                constants.IS_EPHEMERAL_COL: [is_ephemeral],
                INSTANCE_ID_COL: [instance_id],
                RECORD_ID_COL: [row_key],
                PIPELINE_RUN_ID_COL: [run_id],
                PIPELINE_RECORDED_AT_COL: [datetime.now(timezone.utc)],
            },
            schema=_pipeline_meta_schema(),
        )

        # Combine: tag (with system tags) + input source columns + meta columns. The
        # table states which tags are data-tags: the ones that fall through this
        # node's pod, marked on their stored column (ITL-1019).
        combined_record = mark_data_tags(
            arrow_utils.hstack_tables(
                tag.as_table(columns={"system_tags": True}),
                # A row with no token has no source-info column to store.
                *((input_source_table,) if input_source_table.num_columns else ()),
                meta_table,
            ),
            fall_through_tags(self._function_pod),
        )

        try:
            self._require_one_type_per_token_column(input_source_table)
            self._write_pipeline_record(
                row_key, combined_record, data_record_id.bytes, is_ephemeral
            )
        except OrcapodDatabaseError:
            # The stored table could not be read: report the read failure itself.
            raise
        except Exception as exc:
            raise OrcapodDatabaseWriteError(
                self._versioned_pipeline_path,
                node_label=self.label,
                tag=tag.as_dict(),
            ) from exc

    def _require_one_type_per_token_column(self, tokens: "pa.Table") -> None:
        """Refuse a row whose token column has another type than the rows recorded.

        A pipeline table has one Arrow type per column. A token column's type is
        determined by the pipeline (ITL-1491), so in a pipeline built through
        sources every row of one table gives a column the same type; this is the
        safety net for a hand-built raw stream given straight to a node, and for
        an implementation bug. A null token is recorded as a ``large_string`` null
        whatever its column declares (``Data.source_info_table``), so a column
        that mixes null and list tokens is refused here too. The types are those
        of the stored table (read once, by
        ``_preflight_pipeline_write_schema``) and of the rows this node recorded
        since.

        Args:
            tokens: The row's source-info columns, as it is about to be recorded.

        Raises:
            InputValidationError: Naming the column and both types.
        """
        # The stored table's types were read by the preflight, with its one read of
        # the table's schema.
        self._preflight_pipeline_write_schema()
        known = self._token_column_types
        if known is None:
            known = self._token_column_types = {}
        for field in tokens.schema:
            row_type = arrow_utils.normalize_to_large_types(field.type, keep_null=True)
            recorded = known.setdefault(field.name, row_type)
            if recorded != row_type:
                raise InputValidationError(
                    f"Function node {self.label!r}: the source-info column "
                    f"{field.name!r} of this row has Arrow type "
                    f"{arrow_utils.describe_arrow_type(row_type)}, and the rows "
                    "already recorded in its pipeline table have "
                    f"{arrow_utils.describe_arrow_type(recorded)}. A pipeline "
                    "table keeps one type per column, and a token's type follows "
                    "its value: a null token is a large_string null, a list of "
                    "tokens a list. Give every row of this column tokens of one "
                    "kind (for example an empty list in place of a null)."
                )

    def _preflight_pipeline_write_schema(self) -> None:
        """Refuse an incompatible table before the first computation in this run."""
        database = self._pipeline_database
        if database is None or self._pipeline_preflight_checked:
            return
        path = self._versioned_pipeline_path
        existing = database.get_table_schema(path)
        if existing is not None:
            self._check_pipeline_source_columns(database, path, existing)
            self._check_pipeline_write_schema(database, path, existing)
        # The type of each token column the table holds, for
        # ``_require_one_type_per_token_column``.
        self._token_column_types = {
            field.name: arrow_utils.normalize_to_large_types(field.type, keep_null=True)
            for field in existing or ()
            if field.name.startswith(constants.INPUT_SOURCE_PREFIX)
        }
        self._pipeline_preflight_checked = True

    def _check_pipeline_source_columns(
        self,
        database: ArrowDatabaseProtocol,
        path: tuple[str, ...],
        schema: pa.Schema,
    ) -> None:
        """Refuse pre-rename input tokens stored at the same layout path."""
        old_columns = [
            name for name in schema.names if name.startswith(constants.SOURCE_PREFIX)
        ]
        if old_columns:
            raise StoredTableSchemaError(
                f"Incompatible input source-info columns in the "
                f"{describe_database_table(database, path)}: {old_columns}. "
                f"Expected {constants.INPUT_SOURCE_PREFIX}<column>. "
                "Rebuild the pipeline table with the current version of Orcapod.",
                node_label=self.label,
            )

    def _check_pipeline_write_schema(
        self,
        database: ArrowDatabaseProtocol,
        path: tuple[str, ...],
        schema: pa.Schema,
    ) -> None:
        """Report missing or incompatible recording columns and name their table."""
        issues: list[str] = []
        for expected in _PIPELINE_RECORDING_FIELDS:
            index = schema.get_field_index(expected.name)
            if index < 0:
                issues.append(f"missing {expected.name}")
                continue
            actual = schema.field(index)
            actual_type = arrow_utils.normalize_to_large_types(
                actual.type, keep_null=True
            )
            if actual_type != expected.type:
                issues.append(
                    f"{expected.name} has type {actual_type}, expected {expected.type}"
                )
            if actual.nullable != expected.nullable:
                actual_nullability = "nullable" if actual.nullable else "non-nullable"
                expected_nullability = (
                    "nullable" if expected.nullable else "non-nullable"
                )
                issues.append(
                    f"{expected.name} is {actual_nullability}, expected {expected_nullability}"
                )
        if issues:
            raise StoredTableSchemaError(
                f"Cannot append a pipeline record to the "
                f"{describe_database_table(database, path)}: "
                f"{', '.join(issues)}. Rebuild the pipeline table "
                "with the current version of Orcapod.",
                node_label=self.label,
            )

    # ------------------------------------------------------------------
    # Records and sources
    # ------------------------------------------------------------------

    def get_all_records(
        self,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> pa.Table | None:
        """Public table view: return all computed results joined with their pipeline records.

        Calls ``_fetch_joined_records`` to obtain the raw joined table, then
        applies ``ColumnConfig``-driven column dropping to produce a
        user-facing result. When source info is requested, input tokens use
        ``_input_source_`` and output tokens and fall-through data-tags use
        ``_source_``. ``NODE_CONTENT_HASH_COL``, ``NODE_HASH_COL``,
        ``RECORD_ID_COL`` and ``INSTANCE_ID_COL``
        are always dropped — they are internal discriminator columns, not
        user-facing data. These columns are listed explicitly to ensure they are
        dropped even when ``all_info=True`` (which skips the meta-prefix sweep).

        Does NOT populate the in-memory cache — see ``get_cached_results``
        for that.

        Args:
            columns: Column configuration controlling which groups are
                included. Accepts a ``ColumnConfig`` instance or a dict
                shorthand (e.g. ``{"meta": True}``).
            all_info: If ``True``, equivalent to enabling all column groups.

        Returns:
            A ``pa.Table`` of joined results, or ``None`` if no database is
            attached, either DB fetch returns ``None``, or the join produces
            no rows.

        Raises:
            RuntimeError: If the node was loaded by ``PipelineJob.load`` and no
                database is attached.

        Warns:
            OrcapodDatabaseContentWarning: Once per database, if the node was loaded from a job file
                that records another number of pipeline records for its run than the
                database holds. The database is the source of truth.
        """
        self._refuse_if_job_marked("read a node of")
        self._require_readable_stub()
        if self._saved_view_hash is not None and self._committed_run is None:
            _ = self._read_saved_output_schema()
        # A read of what is stored reads the store as it is now (ITL-1408).
        self._refresh_stored_tables(saved_run=True)
        fetched = self._fetch_joined_records(saved_run=True)
        if fetched is None:
            return None

        joined = fetched.table
        column_config = ColumnConfig.handle_config(columns, all_info=all_info)

        # Always drop internal discriminator columns regardless of column_config.
        # Listing them explicitly ensures they are dropped even when all_info=True,
        # which skips the meta-prefix sweep.
        drop_columns = [
            constants.NODE_CONTENT_HASH_COL,
            constants.NODE_HASH_COL,
            RECORD_ID_COL,
            INSTANCE_ID_COL,
        ]
        if not column_config.meta and not column_config.all_info:
            drop_columns.extend(
                c for c in joined.column_names if c.startswith(constants.META_PREFIX)
            )
        if not column_config.source and not column_config.all_info:
            drop_columns.extend(
                c
                for c in joined.column_names
                if c.startswith(
                    (constants.SOURCE_PREFIX, constants.INPUT_SOURCE_PREFIX)
                )
            )
        if not column_config.system_tags and not column_config.all_info:
            drop_columns.extend(
                c
                for c in joined.column_names
                if c.startswith(constants.SYSTEM_TAG_PREFIX)
            )
        if drop_columns:
            # pa.Table.drop() requires no duplicate names in its input list.
            # Guard against duplicates that arise when RECORD_ID_COL (which
            # starts with META_PREFIX) ends up in both the always-drop seed and the
            # meta-prefix sweep extension.
            unique_drop = list(
                dict.fromkeys(c for c in drop_columns if c in joined.column_names)
            )
            if unique_drop:
                joined = joined.drop(unique_drop)

        return joined if joined.num_rows > 0 else None

    def _stored_source_schema(self) -> "pa.Schema | None":
        """Inspect the stored tags' field metadata without fetching function rows."""
        if self._pipeline_database is None:
            return None
        return self._pipeline_database.get_table_schema(
            self._saved_view_pipeline_path(self._saved_view_hash)
        )

    def _stored_source_unavailable_reason(self) -> str | None:
        """Return why the node cannot present a stored source, without reading rows."""
        if self._stored_run_content_hash is None:
            return "no run key was saved for the function"
        if self._pipeline_database is None:
            return "no pipeline and result database binding is available"
        return None

    def stored_source(
        self,
        tags_as_data: "Mapping[str, str] | None" = None,
        *,
        source_id: str | None = None,
    ):
        """Return a DerivedSource backed by the DB records of this node.

        The default id in both forms is
        ``derived_v1:<job path>:<label>:<hex>:<label>:<hex>``, using the job name,
        the content hash and the writer's node hash.

        Args:
            tags_as_data: Maps a tag column of this node to the name of a data
                column that receives a copy of it. When given, the result is a
                new root source with its own provenance.

                :::caution[Provisional]
                `tags_as_data` may change or be removed in a later version. Start
                with a data-tag at the source, or start with data and promote it
                to a data-tag if needed.
                :::
            source_id: The source's name. Required when there is no usable job name.

        Raises:
            ValueError: If neither an explicit name nor a default is available.
            RuntimeError: If no database is attached.
            InputValidationError: If ``tags_as_data`` is not valid for this
                node's columns.
        """
        self._refuse_if_job_marked("read a node of")
        if self._pipeline_database is None:
            raise RuntimeError("Cannot create a DerivedSource without a database")

        from orcapod.core.sources.derived_source import DerivedSource

        return DerivedSource(
            origin=self,
            source_id=source_id,
            tags_as_data=tags_as_data,
            data_context=self.data_context_key,
            config=self.orcapod_config,
            _tags_as_data_route="node.stored_source()",
        )

    # ------------------------------------------------------------------
    # Cache-only helpers (PLT-1156)
    # ------------------------------------------------------------------

    def _stored_provenance(
        self, *, results: bool = True
    ) -> tuple[pa.Table | None, pa.Table | None]:
        """Read this node's stored pipeline entries and results with every column.

        The provenance reader (ITL-1432). Unlike ``get_all_records``, nothing is joined
        and nothing is dropped: the pipeline entries keep their key
        (``__pipeline_record_id``), ``__pipeline_instance_id``,
        ``__node_content_hash`` and ``__computed``; the results keep their key
        as ``__data_id``, the column the pipeline entries name it by. Only this node's
        entries are kept (``__node_content_hash`` and ``__node_hash``, when the
        table is shared by the nodes of one pipeline hash), and only rows of the current data context, of
        both tables. Results are read from the persistent result database and, when
        one is attached, the ephemeral one. Each table read is first refreshed to the
        store's current version, and only the tables read (``results=False`` touches no
        result table). Nothing is computed or written.

        Args:
            results: Whether to read the result tables too; ``False`` reads the pipeline
                entries only (a question about which inputs reached the function).

        Returns:
            The pipeline entries and the results, each ``None`` when nothing is
            stored or no database is attached.
        """
        if self._pipeline_database is None or self._cached_function_pod is None:
            return None, None
        # A read of what is stored: the store's current version (ITL-1408), of each
        # table this read fetches and of no other (entries only: no result table).
        saved_hash = self._saved_view_hash
        path = self._saved_view_pipeline_path(saved_hash)
        self._pipeline_database.refresh_table(path)
        context_key = self._stored_data_context_key
        entries = self._pipeline_database.get_all_records(path)
        if entries is not None:
            self._check_pipeline_source_columns(
                self._pipeline_database, path, entries.schema
            )
            entries = keep_rows_of_data_context(entries, context_key)
            entries = _own_rows(entries, self._own_row_values(saved_hash))
        if not results:
            return entries, None
        found: list[pa.Table] = []
        places: list[tuple[ArrowDatabaseProtocol, tuple[str, ...]]] = [
            (
                self._cached_function_pod.result_database,
                self._saved_view_result_path(
                    self._cached_function_pod.result_database, saved_hash
                ),
            )
        ]
        if self._ephemeral_cached_pod is not None:
            places.append(
                (
                    self._ephemeral_cached_pod.result_database,
                    self._ephemeral_cached_pod.record_path,
                )
            )
        elif self.ephemeral_result_database is not None:
            # A loaded node has no pod to build an ephemeral cached pod from; its
            # results are at the same path in the ephemeral database.
            places.append(
                (self.ephemeral_result_database, self._cached_function_pod.record_path)
            )
        for database, path in places:
            database.refresh_table(path)
            stored = read_stored_result_table(
                database, path, record_id_column=constants.DATA_RECORD_ID
            )
            if stored is not None:
                if path[-3:-2] == (PYTHON_FUNCTION.type_id,):
                    stored = with_recorded_output_keys(stored)
                found.append(keep_rows_of_data_context(stored, context_key))
        result_table = (
            None
            if not found
            else found[0]
            if len(found) == 1
            else pa.concat_tables(found, promote_options="default")
        )
        return entries, result_table

    def _fetch_joined_records(
        self,
        instance_ids: list[bytes] | None = None,
        *,
        saved_run: bool = False,
    ) -> _JoinedRecords | None:
        """Join pipeline records to their results and collect missing-result placeholders.

        Partition the pipeline rows by ``IS_EPHEMERAL_COL`` and join each group
        to its result database by the exact result id. Keep all matched rows
        from both databases. Warn for inputs with persistent records and no
        match in either database. For ephemeral rows with a missing result,
        keep a placeholder per instance from the latest record, breaking ties
        by the greater result id.

        If ``instance_ids`` is provided, filter joined rows to matching
        ``INSTANCE_ID_COL`` values before conversion to Arrow.

        Args:
            instance_ids: If given, keep only joined rows whose
                ``INSTANCE_ID_COL`` value is in this list.
            saved_run: Read the saved run if the restored node has yet to compute.

        Returns:
            The joined table with its ``INSTANCE_ID_COL`` column and any
            placeholders. The table can be empty even when placeholders exist.
            Returns ``None`` when the pipeline database, cached function pod,
            or pipeline table is absent.
        """
        if self._cached_function_pod is None or self._pipeline_database is None:
            return None

        saved_hash = self._saved_view_hash if saved_run else None
        if saved_hash is None:
            self._account_for_stale_tables()
        discovered = self._discovered_storage is not None
        database = self._pipeline_database
        pipeline_path = self._saved_view_pipeline_path(saved_hash)
        taginfo = (
            database.get_committed_records(pipeline_path)
            if discovered
            else database.get_all_records(pipeline_path)
        )

        if taginfo is None:
            return None

        self._check_pipeline_source_columns(
            self._pipeline_database, pipeline_path, taginfo.schema
        )

        # Rows written under another data context are not this node's current
        # entries: they stay in the table untouched (ITL-944). Result rows are
        # reached only through the pipeline rows kept here.
        context_key = self._stored_data_context_key
        stored_rows = taginfo.num_rows
        taginfo = keep_rows_of_data_context(taginfo, context_key)
        if taginfo.num_rows < stored_rows and not self._skipped_rows_reported:
            self._skipped_rows_reported = True
            report_rows_of_other_data_contexts(
                self._pipeline_database.base_path + pipeline_path,
                stored_rows - taginfo.num_rows,
            )

        taginfo_columns = tuple(taginfo.column_names)
        taginfo_schema = taginfo.schema
        # Both table scopes keep only this node's rows (ITL-2237): in content_hash
        # scope two jobs that bind the same sources under other slot names share
        # the table (one content hash) and are told apart by the node hash.
        own_values = self._own_row_values(saved_hash)
        if discovered:
            try:
                require_discoverable_pipeline_records(taginfo, own=own_values)
            except InputValidationError as exc:
                raise InputValidationError(
                    f"Cannot read stored pipeline table {database.base_path + pipeline_path!r}: {exc}"
                ) from exc
        data_tags = self._stored_data_tags(taginfo_schema)

        is_ephemeral_col = constants.IS_EPHEMERAL_COL
        # Polars sees only the bookkeeping columns and row numbers (ITL-1295).
        taginfo_df = _row_frame(taginfo, _TAGINFO_MATCH_COLUMNS, _TAGINFO_ROW)

        # Per-node isolation: filter to rows written by this node to prevent
        # cross-node contamination.
        taginfo_df = taginfo_df.filter(
            *(pl.col(column) == value for column, value in own_values.items())
        )

        # Partition by IS_EPHEMERAL_COL (backward-compat: missing col → all persistent)
        if is_ephemeral_col in taginfo.column_names:
            persistent_taginfo_df = taginfo_df.filter(
                ~pl.col(is_ephemeral_col).fill_null(False)
            )
            ephemeral_taginfo_df = taginfo_df.filter(
                pl.col(is_ephemeral_col).fill_null(False)
            )
        else:
            persistent_taginfo_df = taginfo_df
            ephemeral_taginfo_df = pl.DataFrame()

        # ------------------------------------------------------------------
        # Persistent join
        # ------------------------------------------------------------------
        record_path = self._saved_view_result_path(
            self._cached_function_pod.result_database, saved_hash
        )
        has_output_keys = record_path[-3:-2] == (PYTHON_FUNCTION.type_id,)
        results_schema = None
        results: pa.Table | None = None
        eph_results: pa.Table | None = None
        persistent_df = pl.DataFrame()
        if persistent_taginfo_df.height > 0:
            results = read_stored_result_table(
                self._cached_function_pod.result_database,
                record_path,
                record_id_column=constants.DATA_RECORD_ID,
                committed_only=discovered,
            )
            if results is not None:
                # A result row of another data context is not this entry's result,
                # even when a current pipeline row names its record id: it is left
                # out and the entry counts as having no stored result.
                num_results = results.num_rows
                results = keep_rows_of_data_context(results, context_key)
                if (
                    self._discovered_storage is not None
                    and results.num_rows < num_results
                ):
                    result_db = self._cached_function_pod.result_database
                    report_rows_of_other_data_contexts(
                        result_db.base_path + record_path,
                        num_results - results.num_rows,
                    )
                results = results.drop([constants.DATA_CONTEXT_COL])
                if has_output_keys:
                    results = with_recorded_output_keys(results)
                results_schema = results.schema
                persistent_df = persistent_taginfo_df.join(
                    _row_frame(results, (constants.DATA_RECORD_ID,), _RESULT_ROW),
                    on=constants.DATA_RECORD_ID,
                    how="inner",
                )

        # ------------------------------------------------------------------
        # Ephemeral join
        # ------------------------------------------------------------------
        ephemeral_df = pl.DataFrame()
        empty_data_tokens: dict[bytes, EmptyData] = {}
        empty_taginfo_rows: dict[bytes, dict] = {}
        empty_taginfo_tables: dict[bytes, pa.Table] = {}

        if ephemeral_taginfo_df.height > 0:
            eph_frame: pl.DataFrame | None = None
            if self._ephemeral_cached_pod is not None:
                eph_results = read_stored_result_table(
                    self._ephemeral_cached_pod.result_database,
                    self._ephemeral_cached_pod.record_path,
                    record_id_column=constants.DATA_RECORD_ID,
                )
            if eph_results is not None:
                eph_results = keep_rows_of_data_context(eph_results, context_key).drop(
                    [constants.DATA_CONTEXT_COL]
                )
                if has_output_keys:
                    eph_results = with_recorded_output_keys(eph_results)
                if results_schema is None:
                    results_schema = eph_results.schema
                eph_frame = _row_frame(
                    eph_results, (constants.DATA_RECORD_ID,), _EPHEMERAL_RESULT_ROW
                )
                ephemeral_df = ephemeral_taginfo_df.join(
                    eph_frame,
                    on=constants.DATA_RECORD_ID,
                    how="inner",
                )

            # Emit EmptyData tokens for unmatched ephemeral rows
            # (cross-session miss: ephemeral data is gone).
            if eph_frame is not None:
                unmatched_df = ephemeral_taginfo_df.join(
                    eph_frame, on=constants.DATA_RECORD_ID, how="anti"
                )
            else:
                # No ephemeral database or empty database — all ephemeral rows are misses.
                unmatched_df = ephemeral_taginfo_df
            # The rows themselves are read from the pipeline table, not from Polars.
            # Each is kept as its one-row Arrow table too: its tag is built from
            # that, with the stored types (ITL-1298).
            unmatched_table = taginfo.take(
                unmatched_df.get_column(_TAGINFO_ROW).to_arrow()
            )
            for index, row in enumerate(unmatched_table.to_pylist()):
                instance = row[INSTANCE_ID_COL]
                previous = empty_taginfo_rows.get(instance)
                # Keep the newest record for the instance, even if its result is gone.
                if previous is not None and _pipeline_record_order(
                    row[PIPELINE_RECORDED_AT_COL], row[constants.DATA_RECORD_ID]
                ) <= _pipeline_record_order(
                    previous[PIPELINE_RECORDED_AT_COL],
                    previous[constants.DATA_RECORD_ID],
                ):
                    continue
                # Use OUTPUT_DATA_HASH_COL so that the downstream result cache
                # lookup in _process_data_internal finds the correct entry.
                # The downstream's result cache is keyed by the INPUT to the
                # downstream (= the OUTPUT of this ephemeral node), so we must
                # use the output hash. INPUT_DATA_HASH_COL is deliberately not
                # used as a fallback — it carries the wrong hash (the upstream's
                # input, not its output) and would silently cause cache misses.
                raw_hash = row.get(constants.OUTPUT_DATA_HASH_COL)
                if raw_hash is None:
                    label = restored_read_label.get()
                    logger.warning(
                        "%sPipeline DB row missing %r column — EmptyData will have "
                        "no cached hash; flow-through unavailable for this row.%s",
                        f"{label}: " if label is not None else "",
                        constants.OUTPUT_DATA_HASH_COL,
                        f" instance_id: {instance!r}" if label is None else "",
                    )
                    cached_hash = None
                else:
                    cached_hash = ContentHash.from_prefixed_digest(raw_hash)
                empty_data_tokens[instance] = EmptyData(
                    cached_content_hash=cached_hash,
                    source_info=self._placeholder_source_info(row, data_tags),
                    data_context=self.data_context,
                )
                empty_taginfo_rows[instance] = row
                empty_taginfo_tables[instance] = unmatched_table.slice(index, 1)

        # ------------------------------------------------------------------
        # Keep both databases' rows until the latest row of each instance is chosen.
        # ------------------------------------------------------------------
        if ephemeral_df.height > 0 and persistent_df.height > 0:
            merged_df = pl.concat([ephemeral_df, persistent_df], how="diagonal")
        elif ephemeral_df.height > 0:
            merged_df = ephemeral_df
        else:
            merged_df = persistent_df

        if persistent_taginfo_df.height > 0:
            # A match in either store serves the input (ITL-1525).
            missing_instances = persistent_taginfo_df.select(INSTANCE_ID_COL)
            if merged_df.height > 0:
                missing_instances = missing_instances.join(
                    merged_df.select(INSTANCE_ID_COL), on=INSTANCE_ID_COL, how="anti"
                )
            if missing_instances.height > 0:
                label = restored_read_label.get()
                logger.warning(
                    "%s" + _NO_STORED_RESULT_MESSAGE,
                    f"{label}: " if label is not None else "",
                    missing_instances.get_column(INSTANCE_ID_COL).n_unique(),
                )

        if merged_df.height == 0:
            # No results found in either database — return empty table preserving taginfo schema
            empty_table = taginfo.slice(0, 0)
            return _JoinedRecords(
                table=empty_table,
                taginfo_columns=taginfo_columns,
                empty_data_tokens=empty_data_tokens,
                empty_taginfo_rows=empty_taginfo_rows,
                empty_taginfo_tables=empty_taginfo_tables,
                data_tags=data_tags,
            )

        # Apply instance_id filter if requested
        if instance_ids is not None:
            merged_df = merged_df.filter(pl.col(INSTANCE_ID_COL).is_in(instance_ids))

        # Every column comes from the stored tables, by the rows Polars matched; the
        # ephemeral rows come first, as concatenated above.
        parts: list[tuple[str, pa.Table]] = []
        if ephemeral_df.height > 0:
            parts.append((_EPHEMERAL_RESULT_ROW, cast("pa.Table", eph_results)))
        if persistent_df.height > 0:
            parts.append((_RESULT_ROW, cast("pa.Table", results)))
        joined = _joined_from_stored(merged_df, taginfo, parts)
        # The table is built from arrays, with no field flags: restore them from the
        # pipeline table in every case (its data-tag marker included), and from the
        # result table when one was read.
        joined = arrow_utils.restore_schema_nullability(
            joined,
            *(
                (taginfo_schema,)
                if results_schema is None
                else (taginfo_schema, results_schema)
            ),
        )
        # A fall-through data-tag uses its input token as its output token.
        # Other input tokens keep their distinct names for the joined record view.
        fall_through_tokens = {
            constants.INPUT_SOURCE_PREFIX + name: constants.SOURCE_PREFIX + name
            for name in data_tags
        }
        joined = joined.rename_columns(
            [fall_through_tokens.get(name, name) for name in joined.column_names]
        )
        # In memory, each row names its data context in the datagram context column.
        joined = joined.append_column(
            pa.field(constants.CONTEXT_KEY, pa.large_string(), nullable=False),
            pa.array([context_key] * joined.num_rows, type=pa.large_string()),
        )
        return _JoinedRecords(
            table=joined,
            taginfo_columns=taginfo_columns,
            empty_data_tokens=empty_data_tokens,
            empty_taginfo_rows=empty_taginfo_rows,
            empty_taginfo_tables=empty_taginfo_tables,
            data_tags=data_tags,
        )

    def _placeholder_source_info(
        self, row: "Mapping[str, Any]", data_tags: Sequence[str]
    ) -> dict[str, Any]:
        """Build the source-info tokens of the placeholder of a result that is gone.

        The tokens are those the result's own row would carry (ITL-1471): for each
        output of the function, the token of a real output with the sentinel
        ``row_ids.EPHEMERAL_RESULT_GONE`` where the result id would stand, built
        by ``output_source_info`` as a real output's is; for a data-tag that falls
        through, the input's token of that column, which the stored row keeps. The
        sentinel names no row of the result table.

        Args:
            row: The stored pipeline row of the result that is gone.
            data_tags: The data-tags the pipeline table marks.

        Returns:
            The tokens by data column name, in the order of the node's data columns.
        """
        data_keys = self.keys()[1]
        gone = output_source_info(
            self.node_uri,
            row_ids.EPHEMERAL_RESULT_GONE,
            [key for key in data_keys if key not in data_tags],
        )
        return {
            key: gone[key]
            if key in gone
            else row.get(f"{constants.INPUT_SOURCE_PREFIX}{key}")
            for key in data_keys
        }

    def _stored_data_tags(self, taginfo_schema: "pa.Schema") -> tuple[str, ...]:
        """Return the data-tags the pipeline table marks, checked against the pod.

        The stored table states its bindings (developer, November 16, 2026, ITL-1019):
        a data-tag column carries the marker of ``data_tags``. The node
        reads the table only when it agrees with what the node declares
        (``declared_data_tags``: its pod's, or a loaded node's saved record, an
        independent point of verification).

        Args:
            taginfo_schema: The schema of the stored pipeline table.

        Returns:
            The data-tags, in the order the node declares them.

        Raises:
            InputValidationError: If the table's marker is invalid, or the table
                and the node disagree on which tags are data-tags.
        """
        table_path = (
            self._require_pipeline_database().base_path
            + self._saved_view_pipeline_path(self._saved_view_hash)
        )
        try:
            stored = stored_data_tags(taginfo_schema)
        except ValueError as exc:
            raise InputValidationError(
                f"Function node {self.label!r}, pipeline table {table_path}: {exc}"
            ) from exc
        expected = self.declared_data_tags()
        if set(stored) != set(expected):
            source = "saved job" if self._descriptor else "pod"
            raise InputValidationError(
                f"Function node {self.label!r}: the pipeline table {table_path} marks "
                f"the data-tags {sorted(stored)}, but the node's {source} "
                f"declares {sorted(expected)}. The table was not written by this "
                "node's pipeline; nothing was read."
            )
        return expected

    def _stored_tag_keys(self, fetched: _JoinedRecords) -> tuple[str, ...]:
        """Return the user tag columns of the records in *fetched*.

        Prefers the input stream's tag keys; falls back to excluding system columns
        from the pipeline records for CACHE_ONLY / deserialized nodes.
        """
        if self._input_stream is not None:
            return self._input_stream.keys()[0]
        return tuple(
            c
            for c in fetched.taginfo_columns
            if not c.startswith(constants.META_PREFIX)
            and not c.startswith(constants.INPUT_SOURCE_PREFIX)
            and not c.startswith(constants.SYSTEM_TAG_PREFIX)
            and c != RECORD_ID_COL
            and c != constants.NODE_CONTENT_HASH_COL
            and c != constants.NODE_HASH_COL
        )

    def _stored_rows_stream(
        self, fetched: _JoinedRecords, *, load_only: bool
    ) -> tuple[list[bytes], ArrowTableStream, list[uuid.UUID]] | None:
        """Return the persistent stored rows of *fetched* as a stream.

        The stream is built over the stored Arrow records with the internal
        columns dropped, so every column keeps the type it was stored with.
        An instance with several matched records contributes only the one with the
        latest ``__recorded_at``, breaking ties by the greater result id.

        In a full run, a newer record whose result the selected result database does
        not hold hides the older matched one: the instance is left to the placeholder
        and the lookup by input hash. In a load-only run it never does (ITL-2217): the
        matched record is served, in ephemeral mode as in persistent mode (ITL-1525),
        and the instance is noted in ``_load_only_choices``.

        Args:
            fetched: The joined pipeline and result records.
            load_only: Whether the run is load-only.

        Returns:
            The instance id of each row, in stream order, the stream, and the
            stored ``__data_id`` of each row (the id of the result record, in
            stream order); or ``None`` when no persistent row is stored.
        """
        joined = fetched.table
        if joined.num_rows == 0:
            return None
        all_instance_ids = cast(list[bytes], joined.column(INSTANCE_ID_COL).to_pylist())
        # Keep the winning record in the position where its instance first appears.
        recorded_at = cast(
            "list[datetime]", joined.column(PIPELINE_RECORDED_AT_COL).to_pylist()
        )
        result_ids = cast(
            "list[bytes]", joined.column(constants.DATA_RECORD_ID).to_pylist()
        )
        chosen_row: dict[bytes, int] = {}
        for row, instance_id in enumerate(all_instance_ids):
            current = chosen_row.get(instance_id)
            if current is None or _pipeline_record_order(
                recorded_at[row], result_ids[row]
            ) > _pipeline_record_order(recorded_at[current], result_ids[current]):
                chosen_row[instance_id] = row
        hidden = {
            instance
            for instance, row in chosen_row.items()
            if instance in fetched.empty_taginfo_rows
            and recorded_at[row]
            < fetched.empty_taginfo_rows[instance][PIPELINE_RECORDED_AT_COL]
        }
        if load_only:
            self._load_only_choices = self._load_only_choices | hidden
        else:
            chosen_row = {
                instance: row
                for instance, row in chosen_row.items()
                if instance not in hidden
            }
        if not chosen_row:
            return None
        instance_ids = list(chosen_row)
        if len(instance_ids) < joined.num_rows:
            joined = joined.take(pa.array(list(chosen_row.values()), type=pa.int64()))
        drop_cols = [
            c
            for c in joined.column_names
            if c.startswith((constants.META_PREFIX, constants.INPUT_SOURCE_PREFIX))
            or c in (constants.NODE_CONTENT_HASH_COL, constants.NODE_HASH_COL)
        ]
        data_ids = [uuid.UUID(bytes=result_ids[row]) for row in chosen_row.values()]
        # A fall-through column is the stored tag column in its data role (ITL-1023):
        # the table states which (ITL-1019). In the stream the binding is the shared
        # name, so the marker stays with the stored table.
        stream = ArrowTableStream._from_derived_table(
            without_tag_kind_marks(joined.drop(drop_cols)),
            tag_columns=self._stored_tag_keys(fetched),
            data_tags=fetched.data_tags,
        )
        return instance_ids, stream, data_ids

    def _load_cached_entries(
        self,
        instance_ids: list[bytes] | None = None,
        *,
        load_only: bool = False,
    ) -> "dict[bytes, tuple[TagProtocol, DataProtocol]]":
        """DB loader: fetch ``(tag, data)`` pairs from the pipeline and result databases.

        Calls ``_fetch_joined_records`` to obtain the raw joined table, then
        converts each row into a ``(tag, data)`` tuple keyed by instance id.

        If ``instance_ids`` is given, only those entries are fetched from DB.
        If ``None``, all records for this node are loaded.

        Does NOT read from or write to the in-memory cache
        (``_cached_output_datas``). Callers that want to populate the cache
        must call ``self._cached_output_datas.update(loaded)`` themselves.

        Does NOT apply user-facing column filtering — see ``get_all_records``
        for that.

        Args:
            instance_ids: If provided, load only these specific instance ids.
                If ``None``, load all records for this node.
            load_only: Select among an instance's records as a load-only run does
                (``_stored_rows_stream``, ITL-2217).

        Returns:
            dict mapping instance_id → ``(tag, data)``. Empty dict when either
            database is absent, either DB fetch returns ``None``, or no rows
            match after joining.
        """
        fetched = self._fetch_joined_records(instance_ids=instance_ids)
        if fetched is None:
            return {}
        if fetched.table.num_rows == 0 and not fetched.empty_data_tokens:
            return {}

        tag_keys = self._stored_tag_keys(fetched)
        loaded: dict[bytes, tuple[TagProtocol, DataProtocol]] = {}

        # --- Process normal (fully matched) rows ---
        stored = self._stored_rows_stream(fetched, load_only=load_only)
        if stored is not None:
            instance_ids_col, stream, data_ids = stored
            for instance, data_id, (tag, data) in zip(
                instance_ids_col, data_ids, stream.iter_data(), strict=True
            ):
                # A stored result is the datagram its own provenance names: it
                # carries the stored ``__data_id`` as its datagram id (ITL-1060).
                loaded[instance] = (tag, _with_datagram_id(data, data_id))

        # --- Process EmptyData tokens (ephemeral misses) ---
        for instance, empty_data in fetched.empty_data_tokens.items():
            if instance in loaded:
                # A matched result served here wins over the placeholder; in a full
                # run a newer missing result has already hidden it (ITL-2217).
                continue
            # The stored row with its stored Arrow types, never Python values: a
            # type inferred again (int8 as int64) would give the tag another hash,
            # and a struct tag could not be read at all (ITL-1298). The columns
            # keep the stored row's order, tags and system tags. The storage-only
            # data-tag mark is dropped, as for a stored row read into a stream.
            row_table = without_tag_kind_marks(fetched.empty_taginfo_tables[instance])
            tag = Tag(
                row_table.select(
                    [
                        name
                        for name in row_table.column_names
                        if name in tag_keys
                        or name.startswith(constants.SYSTEM_TAG_PREFIX)
                    ]
                ),
                data_context=self.data_context,
            )
            loaded[instance] = (tag, empty_data)

        return loaded

    async def _async_execute_cache_only(
        self,
        output: "WritableChannel[tuple[TagProtocol, DataProtocol]]",
        *,
        observer: Any | None = None,
    ) -> None:
        """Send all DB-cached (tag, data) pairs to *output*.

        Used in ``CACHE_ONLY`` mode when the upstream is unavailable.
        Does not access ``_input_stream``.
        """
        from orcapod.pipeline.observer import NoOpObserver

        obs = observer if observer is not None else NoOpObserver()
        node_label = self.label
        node_hash = self.content_hash().to_string()
        ctx_obs = obs.contextualize(*self.node_identity_path)

        ctx_obs.on_node_start(node_label, node_hash, tag_schema=None)
        try:
            loaded = self._load_cached_entries()
            self._cached_output_datas.update(loaded)
            if loaded:
                self._cached_output_table = None
                self._cached_content_hash_column = None

            sent: list[bytes] = []
            for entry_id, (tag, data) in list(self._cached_output_datas.items()):
                if data is not None and not isinstance(data, EmptyData):
                    _RowReport(tag, data).replay(ctx_obs, node_label, data)
                    await output.send((tag, data))
                    sent.append(entry_id)
            # The node holds the rows it sent: a completed load of what is stored
            # (ITL-1095), stamped before the output closes (ITL-1042).
            self._set_run_rows(sent, load_only=True)
            self._update_modified_time()
            ctx_obs.on_node_end(node_label, node_hash)
        except BaseException:
            self.clear_cache()
            raise
        finally:
            try:
                await output.close()
            except BaseException:
                self.clear_cache()
                raise

    # ------------------------------------------------------------------
    # Head
    # ------------------------------------------------------------------

    def head(
        self,
        n: int = 10,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> StreamView:
        """Return the first rows of the node's current run; never runs the function.

        After a run (or ``execute``) the rows are the node's results in memory for that
        run's inputs, the first of what ``as_table`` returns. A node that has not run in
        this process, or whose input changed since (stale), shows no rows and says so,
        pointing to ``run()`` and to ``stored_source()`` for its stored results (ITL-1095);
        the database is not read. The node has all of its rows, so with ``sort_by_tags``
        (or ``all_info``) the head is exactly ``as_table(...).slice(0, n)``, whatever
        order the rows were computed in. See ``StreamBase.head``.
        """
        self._refuse_if_job_marked("read a node of")
        from orcapod.pipeline.serialization import LoadStatus

        check_head_size(n)
        config = ColumnConfig.handle_config(columns, all_info=all_info)
        status = self.load_status
        if status == LoadStatus.UNAVAILABLE:
            return self._head_without_rows(
                config, ViewStatus.UNAVAILABLE, note="no database attached"
            )
        if self._run_entry_counts is None:
            if status != LoadStatus.CACHE_ONLY:
                self._require_live_bindings()
            return self._head_without_rows(
                config, ViewStatus.NOT_COMPUTED, note=JOB_NODE_NOT_RUN_NOTE
            )
        if status != LoadStatus.CACHE_ONLY and self.is_stale:
            return self._head_without_rows(
                config, ViewStatus.NOT_COMPUTED, note=STALE_NOTE
            )
        head = self._head_of_pairs(list(self._held_pairs()), n, config, origin="held")
        if not self._run_load_only:
            return head
        # A load-only run's rows have their own status: they may lack the inputs it
        # skipped (ITL-1095).
        note = self._load_only_note()
        if head.note:
            note += f"; {head.note}"
        return dataclasses.replace(head, status=ViewStatus.LOADED_ONLY, note=note)

    # ------------------------------------------------------------------
    # Iteration
    # ------------------------------------------------------------------

    def as_table(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> "pa.Table":
        """Return the rows of this node's current run as a PyArrow table.

        Read-only: never computes and never reads the database. Before a run in this
        process, or once the node is stale, the table has zero rows and the node's
        columns (ITL-1095); ``stored_source()`` reads what the database holds.

        Raises:
            RuntimeError: If the node was loaded and no database is attached.
        """
        self._refuse_if_job_marked("read a node of")
        from orcapod.pipeline.serialization import LoadStatus

        if self.load_status == LoadStatus.UNAVAILABLE:
            raise self._no_database_error()
        return super().as_table(columns=columns, all_info=all_info)

    def iter_data(self) -> Iterator[tuple[TagProtocol, DataProtocol]]:
        """Yield the (tag, data) rows of this node's current run.

        Strictly read-only: never computes and never reads the database. Callers must
        call ``run()`` (or run the job) first.

        After a completed run (``execute``, ``async_execute``, ``run()`` or a job run)
        the rows are exactly those of that run's inputs, on either orchestrator, even
        though results of other inputs stay cached and stored (ITL-1093). A node that
        has not run in this process, whose run raised, or that is stale (its input
        changed since its run) yields nothing (ITL-1095). ``stored_source()`` reads the most
        recent readable record for each lineage.

        Raises:
            RuntimeError: If ``load_status`` is UNAVAILABLE.
        """
        self._refuse_if_job_marked("read a node of")
        self._prepare_held_read()
        yield from self._held_pairs()

    def held_row_count(self) -> int:
        """The number of rows ``iter_data`` yields now, counted from the run's inputs.

        The same count as ``iter_data`` (one row per input of the run that has an
        output), without going through the rows (ITL-1351).

        Returns:
            The row count.

        Raises:
            RuntimeError: If ``load_status`` is UNAVAILABLE.
        """
        from orcapod.pipeline.serialization import LoadStatus

        # An inspection (ITL-2210). On an unmarked job it prepares the held read, as
        # ``iter_data`` does: a stale node drops its held run. On a marked job it
        # changes nothing: a stale node's rows read as none and stay held.
        try:
            self._refuse_if_job_marked("read a node of")
        except RuntimeError:
            status = self.load_status
            if status == LoadStatus.UNAVAILABLE:
                raise self._no_database_error() from None
            if status != LoadStatus.CACHE_ONLY and self.is_stale:
                return 0
        else:
            self._prepare_held_read()
        counts = self._run_entry_counts
        if counts is None:
            return 0
        return sum(
            counts.get(entry_id, 0)
            for entry_id, (_, data) in self._cached_output_datas.items()
            if data is not None
        )

    def _prepare_held_read(self) -> None:
        """What every read of the held rows does first: refuse a node with no database
        to read, and drop rows that went stale.

        Raises:
            RuntimeError: If ``load_status`` is UNAVAILABLE.
        """
        from orcapod.pipeline.serialization import LoadStatus

        status = self.load_status
        if status == LoadStatus.UNAVAILABLE:
            raise self._no_database_error()
        # A CACHE_ONLY node has no live input to be stale against.
        if status != LoadStatus.CACHE_ONLY and self.is_stale:
            self.clear_cache()

    def run(self, *, load_only: bool = False) -> StreamView:
        """Run the node as a job run would, and return a ``StreamView`` of its rows.

        State-driven (developer, November 13, 2026; ITL-1095): a node that holds the rows
        of a completed run and is not stale is not run again; the view shows what it
        holds, and nothing is computed, read or written. Otherwise the node runs, after
        every job node it depends on that holds no current run (each once, in
        dependency order, as ``job.run()`` would run them; ``last_run`` reports the
        counts), and the run's writes are committed. A node built over streams outside a
        job reads its input as it is.

        If an unbound source blocks this node, runnable upstream branches can still
        run and commit writes in a full run. The unavailable view does not undo them.

        Args:
            load_only: Fill the node, and the nodes it runs first, with what is already
                stored and compute nothing (as ``job.run(load_only=True)``). A node
                filled this way shows status ``loaded_only`` and is not current for a
                later full ``run()``, which computes what it skipped.

        Returns:
            A ``StreamView`` of every row ``as_table()`` then returns: status ``rows``,
            or ``loaded_only`` after a load-only run. If an unbound source blocks
            this node, the view is unavailable and ``last_run`` reports the missing
            bindings.

        Raises:
            RuntimeError: If no database is attached (``UNAVAILABLE``); if the node is
                read-only and a full run requires a missing result; or if its input is unavailable
                (``CACHE_ONLY``): read its stored rows with ``stored_source()``.
            InconsistentSourceError: If distinct source objects share a content
                hash, or sources with one ID differ in schema or key columns.
            SourceSpecMismatchError: If a bound source now depends on a bindable slot
                or the live inputs contain a cycle (ITL-1559).
        """
        self._refuse_if_job_marked("run")
        from orcapod.pipeline.node_run import refuse_interrupted_job_install
        from orcapod.pipeline.serialization import LoadStatus

        # A job an interrupted operation marked refuses first (ITL-2210).
        refuse_interrupted_job_install(self)
        status = self._load_status
        if status == LoadStatus.UNAVAILABLE:
            raise self._no_database_error()
        if status == LoadStatus.CACHE_ONLY:
            raise RuntimeError(
                f"FunctionJobNode {self.label!r}: its input is unavailable, so it has "
                "no inputs to run or look up; read its stored results with stored_source()."
            )
        skipped = run_job_node(
            self,
            load_only=load_only,
            run_alone=lambda unchecked: self._run_alone(
                load_only=load_only, unchecked_sources=unchecked
            ),
            caller=sys._getframe(1),  # pyright: ignore[reportPrivateUsage]  # the caller's line is where a failure warning is shown
        )
        return skipped if skipped is not None else self._run_view()

    def _run_alone(
        self, *, load_only: bool, unchecked_sources: tuple[str, ...] = ()
    ) -> Any:
        """Run this node over its input stream, which is not a job node; commit.

        Args:
            load_only: Whether to load stored results only.
            unchecked_sources: The sources the start-of-run check could not check.

        Returns:
            The run's ``RunSummary``.
        """
        from dataclasses import replace

        from orcapod.pipeline.node_run import batch_node_commits, commit_run
        from orcapod.pipeline.restrictions import restrictions_in_force
        from orcapod.pipeline.run_summary import RunCountingObserver, RunSummary
        from orcapod.utils.database_errors import flush_best_effort

        if self.is_stale:
            # Discard any stale in-memory entries before a fresh computation run
            # so that rerunning does not mix old cached entries with new results.
            self.clear_cache()
        counter = RunCountingObserver()
        databases = [
            database
            for database in (
                self._pipeline_database,
                getattr(self._cached_function_pod, "result_database", None),
            )
            if database is not None
        ]
        try:
            with batch_node_commits([self], load_only=load_only):
                _ = self.execute(
                    self._input_stream, observer=counter, load_only=load_only
                )
        except Exception as run_error:
            if not load_only:
                # Commit what succeeded; a load-only run writes nothing (ITL-1095).
                flush_best_effort(run_error, *databases)
            self.clear_cache()
            raise
        if not load_only:
            commit_run(databases, [self])
        node_summary = replace(
            counter.node_summary(self.label), not_stored=self.last_run_not_stored
        )
        base_path = getattr(self._pipeline_database, "base_path", ())
        return RunSummary(
            "/".join(base_path),
            [node_summary],
            load_only=load_only,
            target=self.label,
            unchecked_sources=unchecked_sources,
            restricted_sources=restrictions_in_force([self]),
        )

    def _incomplete_inputs(self) -> list[str]:
        """Labels of the function nodes above this one whose load-only run skipped inputs."""
        labels: list[str] = []
        seen: list[Any] = []
        pending: list[Any] = list(self.upstreams)
        while pending:
            node = pending.pop()
            if any(node is other for other in seen):
                continue
            seen.append(node)
            if isinstance(node, FunctionJobNode) and node._run_load_only:
                if node._run_not_stored:
                    labels.append(node.label)
            pending.extend(getattr(node, "upstreams", ()))
        return sorted(labels)

    def _load_only_note(self) -> str:
        """The caption of a node filled by a load-only run (ITL-1095)."""
        note = (
            f"loaded only: {self._run_loaded_count():,} loaded, "
            f"{self._run_not_stored:,} inputs without a stored result"
        )
        incomplete = self._incomplete_inputs()
        if incomplete:
            note += f"; inputs incomplete: {', '.join(incomplete)}"
        return note

    def _run_loaded_count(self) -> int:
        """How many inputs of the last run had a stored result (loaded)."""
        counts = self._run_entry_counts
        return 0 if counts is None else sum(counts.values())

    def _run_view(self) -> StreamView:
        """The ``run()`` view of the node's rows, with the status of its last run."""
        table = self.as_table()
        if not self._run_load_only:
            # The rows are the ones held in memory, as head() names them afterwards:
            # some may have been read from the result database rather than computed.
            return self._view_of_rows(table, "held")
        return StreamView.of_rows(
            self,
            table,
            tag_columns=self.keys()[0],
            total_rows=table.num_rows,
            status=ViewStatus.LOADED_ONLY,
            note=self._load_only_note(),
            display_all_rows=False,
        )

    # ------------------------------------------------------------------
    # Async channel execution
    # ------------------------------------------------------------------

    async def async_execute(
        self,
        input_channel: ReadableChannel[tuple[TagProtocol, DataProtocol]],
        output: WritableChannel[tuple[TagProtocol, DataProtocol]],
        *,
        observer: ExecutionObserverProtocol | None = None,
        error_policy: Literal["continue", "fail_fast"] = "continue",
        run_id: str | None = None,
        load_only: bool = False,
    ) -> None:
        """Streaming async execution for FunctionJobNode.

        When a database is attached, uses two-phase execution: replay cached
        results first, then compute missing data concurrently.  Otherwise,
        routes each data through ``async_process_data`` directly.

        In ``CACHE_ONLY`` mode the upstream is unavailable; all cached results
        are served directly from persistent storage without touching the input
        channel.

        Afterwards the node's rows are those of this run's inputs, as after
        ``execute``, although every stored result was loaded into its cache. If the
        run raises or is cancelled, it defines no rows: the node drops its in-memory
        rows and reads as a node with no run in this process.

        Args:
            input_channel: Single readable channel of (tag, data) pairs.
            output: Writable channel for output (tag, data) pairs.
            observer: Optional execution observer for hooks.
            error_policy: ``"continue"`` skips rows whose function raised;
                ``"fail_fast"`` raises the exception of the first row whose function
                raised, as ``execute`` does, and cancels the rows still in flight.
                Rows run concurrently, so that is the first row to fail, not
                necessarily the first in input order.
            run_id: Optional pipeline run identifier threaded through to
                ``InvocationContext.pipeline_run_id``.
            load_only: As for ``execute``: fill the node with the stored results of
                its input rows and compute nothing (ITL-1095).

        Raises:
            Exception: Under ``"fail_fast"``, the exception of the first row whose
                function raised, inside the ``ExceptionGroup`` of the node's task
                group. *output* is closed first.
            RuntimeError: If a read-only node has an input that needs computation
                in a full run, or cannot read its database. *output* is closed first.
        """
        try:
            self._refuse_if_job_marked("run")
        except BaseException as error:
            # The output is closed, so no reader waits on a refused run (ITL-2210).
            await clean_up_after_refusal(error, lambda: output.close())
            raise
        from orcapod.pipeline.serialization import LoadStatus

        if load_only or self._function_pod is None:
            await self._async_execute_stored_results(
                input_channel, output, observer, load_only=load_only
            )
            return
        try:
            self._begin_run()
        except OrcapodDatabaseError:
            # Nothing was delivered; downstream must not wait for rows. A run that
            # raised defines no rows.
            self.clear_cache()
            await output.close()
            raise
        status = self.load_status
        if status == LoadStatus.CACHE_ONLY:
            await self._async_execute_cache_only(output, observer=observer)
            return

        if status == LoadStatus.UNAVAILABLE:
            await output.close()
            raise self._no_database_error()

        from orcapod.pipeline.observer import NoOpObserver

        # A whole-input condition, not a row failure: the error policy does not apply.
        if self._input_stream is not None:
            try:
                require_same_data_context(
                    self._input_stream.data_context_key, self._stored_data_context_key
                )
            except InputValidationError:
                # A run that raised defines no rows, also when it was refused at once.
                self.clear_cache()
                await output.close()
                raise
        node_label = self.label
        node_hash = self.content_hash().to_string()

        obs = observer if observer is not None else NoOpObserver()
        ctx_obs = obs.contextualize(*self.node_identity_path)

        # Whether the node has started for the observer and not yet ended.
        node_open = False
        # When the results' values fetch when hashed (ITL-1789), the end events held
        # until each result is hashed, by correlation key.
        held_ends: dict[bytes, tuple[DataProtocol, bool]] = {}
        batch_observer: _BatchObserver | None = None
        outstanding: dict[_RowReport, None] = {}
        # The channel key resolves a report. Its lifetime is tracked separately,
        # since routing can fail before a row receives a channel key.
        correlated_reports: dict[bytes | int, _RowReport] = {}
        recover_fetching_outputs: Callable[[BaseException], None] | None = None
        preserve_pending: Callable[[BaseException], object] | None = None

        def report_aborted_outputs(
            original: BaseException, task_error: BaseException
        ) -> None:
            """Close each outstanding row and the node, keeping the first error."""
            cause = original
            while isinstance(cause, BaseExceptionGroup):
                cause = cause.exceptions[0]
            if recover_fetching_outputs is not None or not isinstance(
                task_error, Exception
            ):
                for report in tuple(outstanding):
                    with keep_run_error(original, "Observer on_data_crash"):
                        report.crash(ctx_obs, node_label, cause)
            with keep_run_error(original, "Observer on_node_end"):
                ctx_obs.on_node_end(node_label, node_hash)

        try:
            tag_schema = self._input_stream.output_schema(
                columns={"system_tags": True}
            )[0]
            ctx_obs.on_node_start(node_label, node_hash, tag_schema=tag_schema)
            node_open = True

            if self._cached_function_pod is not None:
                # ----------------------------------------------------------
                # DB path — 3-stage concurrent pipeline
                # ----------------------------------------------------------
                is_ephemeral = bool(self._ephemeral)
                if is_ephemeral:
                    execution_pod = self._require_ephemeral_pod()
                else:
                    execution_pod = self._cached_function_pod

                # Load pipeline DB → in-memory cache keyed by instance_id.
                loaded = self._load_cached_entries()
                self._cached_output_datas.update(loaded)
                if loaded:
                    self._cached_output_table = None
                    self._cached_content_hash_column = None
                cached_by_instance_id: dict[bytes, tuple[TagProtocol, DataProtocol]] = (
                    dict(loaded)
                )

                # Intermediate channels (bounded for backpressure).
                compute_channel: Channel[tuple[TagProtocol, DataProtocol]] = Channel(
                    buffer_size=16
                )
                result_channel: Channel[tuple[TagProtocol, DataProtocol]] = Channel(
                    buffer_size=16
                )

                # Local dict: correlation_key → (original_tag, original_input_data)
                input_store: dict[bytes, tuple[TagProtocol, DataProtocol, bytes]] = {}
                # Rows answered by the persistent store in ephemeral mode (the
                # ITL-1503 stopgap, until ITL-1516).
                persistent_hits: set[bytes] = set()
                # What the first completed lookup of each instance gave, for this
                # run: a later occurrence of the instance takes that answer, so
                # one instance gets one result in one run, also when a persistent
                # result for it is published in between. A miss (``None``) sends
                # every occurrence to the ephemeral wrapper, where the conditional
                # write keeps one result. A lookup that raised is not remembered:
                # that occurrence delivered nothing, and the next one looks again.
                persistent_lookups: dict[bytes, DataProtocol | None] = {}
                # Instance ids of this run's inputs that gave a row (a cache hit or a
                # forwarded computed row), one per input (ITL-1093).
                run_entry_ids: list[bytes] = []
                # Rows whose function raised (error policy "continue").
                failed_rows: list[int] = [0]
                # When the results' values fetch when hashed (ITL-1789), their
                # hashes are taken together in the record stage, and a row's end is
                # reported once its result is hashed, before recording: the end
                # events held meanwhile, by correlation key.
                outputs_fetch = self._outputs_fetch()
                # Keep fetched hash outcomes with the node's pending rows. The
                # record task's prefetch can close before node cleanup runs.
                prepared_results: dict[
                    bytes, tuple[DataProtocol, ContentHash] | Exception
                ] = {}
                retained_hashes = RetainedOutputHashes()

                def restore_output(
                    input_data: DataProtocol, stored: DataProtocol
                ) -> DataProtocol:
                    """Restore the fall-through columns from the correlated input."""
                    return cast(
                        DataProtocol,
                        with_fall_through(self._function_pod, input_data, stored),
                    )

                def take_result(
                    key: bytes, input_data: DataProtocol, stored: DataProtocol
                ) -> tuple[DataProtocol, ContentHash]:
                    """Take a prepared result, or restore and hash a single row."""
                    outcome = prepared_results.pop(key, None)
                    if isinstance(outcome, Exception):
                        raise outcome
                    if outcome is not None:
                        return outcome
                    emitted = restore_output(input_data, stored)
                    return emitted, emitted.content_hash()

                def restore_unhashed(
                    pending: Iterable[tuple[bytes, DataProtocol]],
                ) -> dict[bytes, DataProtocol]:
                    """Restore rows before prefetching the values their hashes need."""
                    unhashed: dict[bytes, DataProtocol] = {}
                    for key, stored in pending:
                        if key not in prepared_results:
                            try:
                                unhashed[key] = restore_output(
                                    input_store[key][1], stored
                                )
                            except Exception as exc:
                                prepared_results[key] = exc
                    return unhashed

                def hash_restored(unhashed: dict[bytes, DataProtocol]) -> None:
                    """Save each hash or error before writing records in row order."""
                    for key, emitted in unhashed.items():
                        try:
                            prepared_results[key] = emitted, emitted.content_hash()
                        except Exception as exc:
                            prepared_results[key] = exc

                def write_result_record(
                    key: bytes,
                    original_tag: TagProtocol,
                    input_data: DataProtocol,
                    instance_id: bytes,
                    output_data: DataProtocol,
                    output_hash: ContentHash,
                ) -> None:
                    """Submit a normal or recovered result's pipeline record."""
                    try:
                        self._add_pipeline_record(
                            original_tag,
                            input_data,
                            instance_id,
                            data_record_id=output_data.datagram_uuid,
                            computed=bool(
                                output_data.get_meta_value(
                                    execution_pod.RESULT_COMPUTED_FLAG, False
                                )
                            ),
                            is_ephemeral=is_ephemeral and key not in persistent_hits,
                            output_data_hash=output_hash,
                            run_id=run_id,
                        )
                    except OrcapodDatabaseError as exc:
                        exc.add_context(
                            node_label=node_label, tag=original_tag.as_dict()
                        )
                        raise
                    finally:
                        persistent_hits.discard(key)

                def recover_pending(error: BaseException) -> None:
                    """Submit every completed sibling before observer failure stops delivery."""
                    # Recovery records completed siblings without sending them
                    # downstream, and runs only when the run raises. A record
                    # requires a completed result with a valid hash.
                    pending = [
                        (key, out)
                        for key, (out, _) in held_ends.items()
                        if key in input_store
                    ]
                    with keep_run_error(error, "Recovering held records"):
                        unhashed = restore_unhashed(pending)
                        with _recovery_output_hashes(
                            retained_hashes,
                            list(unhashed.values()),
                            self.data_context,
                            error,
                        ):
                            hash_restored(unhashed)
                            for key, out in pending:
                                original_tag, inp, instance = input_store.pop(key)
                                with keep_run_error(
                                    error, "Recording a held row after failure"
                                ):
                                    try:
                                        _, output_hash = take_result(key, inp, out)
                                    except SpiralDBEntryMissingError:
                                        continue
                                    write_result_record(
                                        key,
                                        original_tag,
                                        inp,
                                        instance,
                                        out,
                                        output_hash,
                                    )

                batch_observer = (
                    _BatchObserver(ctx_obs, recover_pending) if outputs_fetch else None
                )
                if outputs_fetch:
                    recover_fetching_outputs = recover_pending
                preserve_pending = (
                    batch_observer.preserve if batch_observer is not None else None
                )
                reporting = (
                    cast(ExecutionObserverProtocol, cast(object, batch_observer))
                    if batch_observer is not None
                    else ctx_obs
                )

                def report_end(
                    report: _RowReport, result: DataProtocol | None, *, cached: bool
                ) -> None:
                    """Run the row gate only if the batch can deliver callbacks."""
                    if batch_observer is None:
                        report.end(ctx_obs, node_label, result, cached=cached)
                    else:
                        _ = batch_observer.invoke(
                            report.end, ctx_obs, node_label, result, cached=cached
                        )

                def report_crash(report: _RowReport, error: Exception) -> None:
                    """Run the row gate only if the batch can deliver callbacks."""
                    if batch_observer is None:
                        report.crash(ctx_obs, node_label, error)
                    else:
                        _ = batch_observer.invoke(
                            report.crash, ctx_obs, node_label, error
                        )

                def report_start(report: _RowReport) -> None:
                    """Register a row only if its start callback will be invoked."""
                    if batch_observer is None:
                        report.start(ctx_obs, node_label, outstanding)
                    else:
                        _ = batch_observer.invoke(
                            report.start, ctx_obs, node_label, outstanding
                        )

                def lookup_crashed(report: _RowReport, exc: Exception) -> bool:
                    """Report a row whose stored-result lookup raised, as the sync path does.

                    A database error, or a stored row that cannot be decoded, is
                    never a row failure: the run stops whatever the policy, after
                    the row's crash is reported, the database error naming the node
                    and the row. Any other error is a failed row under the row
                    failure policy.

                    Returns:
                        Whether the run goes on to the next row; ``False`` means the
                        caller re-raises ``exc``.
                    """
                    if isinstance(exc, OrcapodDatabaseError):
                        exc.add_context(node_label=node_label, tag=report.tag.as_dict())
                    if error_policy == "fail_fast" or isinstance(
                        exc, (OrcapodDatabaseError, TypeIdentityError)
                    ):
                        with _report_during_batch_failure(
                            preserve_pending, exc, "Observer on_data_crash"
                        ):
                            report.crash(ctx_obs, node_label, exc)
                        return False
                    report_crash(report, exc)
                    failed_rows[0] += 1
                    return True

                async def route_one(
                    tag: TagProtocol, data: DataProtocol, *, prefetched: bool = False
                ) -> None:
                    """Send one input row: a cache hit to output, a miss to compute."""
                    report = _RowReport(tag, data)
                    instance_id = self._instance_id_or_missing(tag, data)
                    if isinstance(instance_id, SpiralDBEntryMissingError):
                        # No input hash: a failed row (ITL-1789).
                        if error_policy == "fail_fast":
                            with _report_during_batch_failure(
                                preserve_pending, instance_id, "Observer on_data_start"
                            ):
                                report.start(ctx_obs, node_label, outstanding)
                        else:
                            report_start(report)
                        if not lookup_crashed(report, instance_id):
                            raise instance_id
                        return
                    # A cached EmptyData is a result that is gone (an
                    # ephemeral result from an earlier run): compute the row
                    # again, as the sync path does (ITL-923).
                    if instance_id in cached_by_instance_id and not (
                        isinstance(
                            cached_by_instance_id[instance_id][1],
                            EmptyData,
                        )
                    ):
                        cached_tag, cached_data = cached_by_instance_id[instance_id]
                        report_start(report)
                        report_end(report, cached_data, cached=True)
                        await output.send((cached_tag, cached_data))
                        # Recorded once the output took the row, so the held
                        # order is the order downstream received (a parked
                        # send can resume after a later one).
                        run_entry_ids.append(instance_id)
                    elif isinstance(data, EmptyData):
                        # A placeholder whose instance is not stored: the
                        # result store answers by its input hash, nothing
                        # is computed and no pipeline row is written
                        # (``_empty_data_cache_hit``). A placeholder with
                        # no stored result is a failed row under the row
                        # failure policy, with the events of the sync path:
                        # the row starts before the lookup.
                        report_start(report)
                        try:
                            found_tag, found = self._empty_data_cache_hit(
                                tag, data, instance_id
                            )
                        except Exception as exc:
                            if not lookup_crashed(report, exc):
                                raise
                            return
                        report_end(report, found, cached=False)
                        await output.send((found_tag, found))
                        run_entry_ids.append(instance_id)
                    else:
                        self._preflight_pipeline_write_schema()
                        projected = (
                            self._prefetch_function_input(data)
                            if prefetched
                            else function_input(self._function_pod, data)
                        )
                        found = None
                        if is_ephemeral:
                            if instance_id not in persistent_lookups:
                                try:
                                    persistent_lookups[instance_id] = (
                                        self._persistent_result_in_ephemeral_mode(
                                            projected
                                        )
                                    )
                                except Exception as exc:
                                    # The sync path makes this lookup
                                    # inside the row, after its start:
                                    # the same events here.
                                    if error_policy == "fail_fast" or isinstance(
                                        exc, (OrcapodDatabaseError, TypeIdentityError)
                                    ):
                                        with _report_during_batch_failure(
                                            preserve_pending,
                                            exc,
                                            "Observer on_data_start",
                                        ):
                                            report.start(
                                                ctx_obs, node_label, outstanding
                                            )
                                    else:
                                        report_start(report)
                                    if not lookup_crashed(report, exc):
                                        raise
                                    return
                            found = persistent_lookups[instance_id]
                        correlation_key = uuid.uuid4().bytes
                        input_store[correlation_key] = (
                            tag,
                            data,
                            instance_id,
                        )
                        stamped_tag = tag.with_meta_columns(
                            **{_TAG_NODE_INPUT_REF: correlation_key}
                        )
                        if found is not None:
                            # Not computed, stored in neither result store
                            # again: straight to the record stage.
                            report_start(report)
                            correlated_reports[correlation_key] = report
                            if outputs_fetch:
                                held_ends[correlation_key] = (found, False)
                            else:
                                report.end(ctx_obs, node_label, found, cached=False)
                            persistent_hits.add(correlation_key)
                            await result_channel.writer.send((stamped_tag, found))
                            return
                        # The function takes the row without its
                        # fall-through columns (ITL-1023).
                        await compute_channel.writer.send((stamped_tag, projected))

                async def route_inputs() -> None:
                    """Stage 1: send cache hits to output; stamp misses for computation."""
                    try:
                        # Whether hashing a row fetches what its values name (a
                        # SpiralDB entry), decided from the first row with a payload.
                        fetching: bool | None = None
                        async for tag, data in input_channel:
                            if fetching is None and not isinstance(data, EmptyData):
                                fetching = self._inputs_fetch(data)
                            if not fetching:
                                await route_one(tag, data)
                                continue
                            # The rows already waiting are taken together, so what
                            # hashing them needs is fetched together (ITL-1789); each
                            # is then handled on its own, in arrival order.
                            batch = await _with_waiting_rows(input_channel, (tag, data))
                            with self._prefetched_inputs([d for _, d in batch]):
                                for batch_tag, batch_data in batch:
                                    await route_one(
                                        batch_tag, batch_data, prefetched=True
                                    )
                    finally:
                        await compute_channel.writer.close()

                async def record_one(
                    output_tag: TagProtocol, output_data: DataProtocol
                ) -> None:
                    """Record one result's pipeline entry, strip its key, emit it."""
                    if (
                        batch_observer is not None
                        and batch_observer.failure is not None
                    ):
                        return
                    correlation_key = cast(
                        bytes, output_tag.get_meta_value(_TAG_NODE_INPUT_REF)
                    )
                    original_tag, input_data, instance_id = input_store.pop(
                        correlation_key
                    )
                    held_end = held_ends.pop(correlation_key, None)
                    report = correlated_reports.pop(correlation_key, None)
                    try:
                        emitted, output_hash = take_result(
                            correlation_key, input_data, output_data
                        )
                    except Exception as exc:
                        # A result that names a missing entry: a failed row under
                        # the row failure policy, as on the sync path; any other
                        # error stops the run (ITL-1789).
                        persistent_hits.discard(correlation_key)
                        if isinstance(
                            exc,
                            (
                                SpiralDBEntryMissingError,
                                OrcapodDatabaseError,
                                TypeIdentityError,
                            ),
                        ):
                            if report is None or not lookup_crashed(report, exc):
                                raise
                            return
                        with _report_during_batch_failure(
                            preserve_pending, exc, "Observer on_data_crash"
                        ):
                            if report is not None:
                                report.crash(ctx_obs, node_label, exc)
                        raise
                    if held_end is not None and report is not None:
                        result, cached = held_end
                        report_end(report, result, cached=cached)
                    write_result_record(
                        correlation_key,
                        original_tag,
                        input_data,
                        instance_id,
                        output_data,
                        output_hash,
                    )
                    # Update in-memory cache so iter_data() sees the result.
                    clean_tag = output_tag.drop_meta_columns(
                        _TAG_NODE_INPUT_REF, ignore_missing=True
                    )
                    self._cached_output_datas[instance_id] = (
                        clean_tag,
                        emitted,
                    )
                    self._cached_output_table = None
                    self._cached_content_hash_column = None
                    # Commits every commit_every_rows rows inside a job (ITL-919);
                    # no await in between, so no other row interleaves.
                    self._row_processed()
                    await output.send((clean_tag, emitted))
                    # Recorded once the output took the row (see route_inputs).
                    run_entry_ids.append(instance_id)

                async def record_and_forward() -> None:
                    """Stage 3: record pipeline entry, strip key, emit to output."""
                    # When the results' values fetch when hashed (ITL-1789), the
                    # results waiting are taken together and their references
                    # fetched together, one scan per table version.
                    async for output_tag, output_data in result_channel.reader:
                        if not outputs_fetch:
                            await record_one(output_tag, output_data)
                            continue
                        batch = await _with_waiting_rows(
                            result_channel.reader, (output_tag, output_data)
                        )
                        unhashed = restore_unhashed(
                            (cast(bytes, tag.get_meta_value(_TAG_NODE_INPUT_REF)), data)
                            for tag, data in batch
                        )
                        with (
                            retained_hashes.active(),
                            prefetched_rows(
                                list(unhashed.values()),
                                self.data_context.type_converter,
                                self.data_context.semantic_hasher,
                            ),
                        ):
                            hash_restored(unhashed)
                        for batch_tag, batch_data in batch:
                            await record_one(batch_tag, batch_data)
                        retained_hashes.clear()

                # Capture outer self so _NodeLabelObserver methods can
                # update FunctionJobNode state without shadowing with 'self'.
                fn_node = self

                # Wrap ctx_obs so that data-level events emitted by the pod
                # carry the node label, not the pod's own label — preserving
                # the observable contract of the old DB path.
                class _NodeLabelObserver:
                    """Relay all observer calls, replacing any label with node_label."""

                    def contextualize(self, *path: str) -> "_NodeLabelObserver":
                        return self

                    def on_run_start(self, run_id: str, pipeline_uri: str = "") -> None:
                        reporting.on_run_start(run_id, pipeline_uri)

                    def on_run_end(self, run_id: str) -> None:
                        reporting.on_run_end(run_id)

                    def on_node_start(self, lbl: str, h: str, **kw: Any) -> None:
                        reporting.on_node_start(node_label, h, **kw)

                    def on_node_end(self, lbl: str, h: str) -> None:
                        reporting.on_node_end(node_label, h)

                    def on_data_start(self, lbl: str, tag: Any, data: Any) -> None:
                        clean = tag.drop_meta_columns(
                            _TAG_NODE_INPUT_REF, ignore_missing=True
                        )
                        key = tag.get_meta_value(_TAG_NODE_INPUT_REF, None)
                        report = _RowReport(clean, data)
                        report_start(report)
                        correlated_reports[key if key is not None else id(tag)] = report

                    def on_data_end(
                        self, lbl: str, tag: Any, inp: Any, out: Any, *, cached: bool
                    ) -> None:
                        key = tag.get_meta_value(_TAG_NODE_INPUT_REF, None)
                        report_key = key if key is not None else id(tag)
                        report = correlated_reports.get(report_key)
                        if report is None:
                            return
                        if outputs_fetch and out is not None and key is not None:
                            # Reported by the record stage after hashing and before
                            # adding the record (see ``held_ends``).
                            held_ends[key] = (out, cached)
                            return
                        report_end(report, out, cached=cached)
                        if out is None or key is None:
                            _ = correlated_reports.pop(report_key, None)
                        if out is None:
                            # The function filtered this item (returned None).
                            # The pod does not emit to result_channel, so
                            # record_and_forward() never sees it.  Pop the
                            # input_store entry and update the in-memory cache
                            # so iter_data() (the sync path) sees a cached None
                            # result — restoring the old _async_process_data_internal
                            # behaviour of always writing (tag, None) to
                            # _cached_output_datas.
                            # Note: route_inputs() checks cached_by_instance_id
                            # (pipeline DB) and filtered items are never written
                            # to the pipeline DB, so subsequent async_execute()
                            # calls still re-send filtered inputs to the pod.
                            if key is not None:
                                original = input_store.pop(key, None)
                                if original is not None:
                                    _, _, instance_id = original
                                    fn_node._cached_output_datas[instance_id] = (
                                        report.tag,
                                        None,
                                    )
                                    fn_node._cached_output_table = None
                                    fn_node._cached_content_hash_column = None

                    def on_data_crash(
                        self, lbl: str, tag: Any, data: Any, error: Any
                    ) -> None:
                        correlation_key = tag.get_meta_value(_TAG_NODE_INPUT_REF, None)
                        report = correlated_reports.pop(
                            correlation_key if correlation_key is not None else id(tag),
                            None,
                        )
                        if report is None:
                            return
                        if isinstance(error, OrcapodDatabaseError):
                            # The pod re-raises a failed database read or write after
                            # this call; name the node it belongs to.
                            error.add_context(node_label=node_label)
                        else:
                            failed_rows[0] += 1
                        if error_policy == "fail_fast" or isinstance(
                            error, (OrcapodDatabaseError, TypeIdentityError)
                        ):
                            with _report_during_batch_failure(
                                preserve_pending, error, "Observer on_data_crash"
                            ):
                                report.crash(ctx_obs, node_label, error)
                        else:
                            report_crash(report, error)
                        # Clean up the dangling input_store entry so it doesn't
                        # accumulate memory during long-running calls with errors.
                        if correlation_key is not None:
                            input_store.pop(correlation_key, None)

                    def create_data_logger(self, tag: Any, data: Any) -> Any:
                        # Strip the correlation key before creating the logger
                        # so that internal columns never leak into log records.
                        clean = tag.drop_meta_columns(
                            _TAG_NODE_INPUT_REF, ignore_missing=True
                        )
                        return reporting.create_data_logger(clean, data)

                with self._invocation_write_database():
                    async with asyncio.TaskGroup() as tg:
                        tg.create_task(route_inputs())
                        tg.create_task(
                            execution_pod._async_execute(  # pyright: ignore[reportPrivateUsage]  # delegated work of this node's execution
                                [compute_channel.reader],
                                result_channel.writer,
                                # The adapter forwards the pod observer callbacks.
                                observer=cast(
                                    ExecutionObserverProtocol,
                                    cast(object, _NodeLabelObserver()),
                                ),
                                error_policy=error_policy,
                                run_id=run_id,
                            )
                        )
                        tg.create_task(record_and_forward())
                # Commit the last rows inside a job (ITL-919); a no-op otherwise.
                self._commit_at_node_end()
                # The node's rows are those of this run's inputs, as the sync path's:
                # the cache also holds every stored result loaded above.
                self._set_run_rows(run_entry_ids, failed=failed_rows[0])
            else:
                # No-DB path: delegate dispatch entirely to the pod. The pod closes
                # the writer it is given; that close waits for the finally below, so
                # the node is stamped before its downstream nodes see the end.
                pod = self._function_pod
                execute = (
                    pod._async_execute  # pyright: ignore[reportPrivateUsage]  # delegated work of this node's execution
                    if isinstance(pod, _FunctionPodBase)
                    and type(pod).async_execute is _FunctionPodBase.async_execute
                    else getattr(pod, "async_execute")
                )
                await execute(
                    [input_channel],
                    _CloseDeferredWriter(output),
                    observer=ctx_obs,
                    error_policy=error_policy,
                    run_id=run_id,
                )

            # The run is complete: stamp the node as the sync execute() does, before
            # the observer hears the end (a read there sees the rows, ITL-1121) and
            # before the finally closes the output, so every downstream node, which
            # stamps after it has seen that close, is newer than this one (ITL-1042).
            self._update_modified_time()
            # Ended for the observer here, also when the call raises: not again below.
            node_open = False
            ctx_obs.on_node_end(node_label, node_hash)
        except asyncio.CancelledError as cancelled:
            # Another node's failure cancelled this one: commit what it wrote, as a
            # failing node does. The job's flush commits neither a node's ephemeral
            # database nor its result table ahead of its pipeline records.
            with keep_run_error(cancelled, "Committing submitted records"):
                self._commit_after_failure(cancelled)
            # A cancelled run defines no rows: the node reads as one with no run.
            self.clear_cache()
            raise
        except Exception as run_error:
            observer_error = (
                batch_observer.failure if batch_observer is not None else None
            )
            original_error = observer_error if observer_error is not None else run_error
            try:
                try:
                    if recover_fetching_outputs is not None and not isinstance(
                        original_error, asyncio.CancelledError
                    ):
                        with keep_run_error(
                            original_error, "Recording held rows after failure"
                        ):
                            recover_fetching_outputs(original_error)
                finally:
                    if node_open:
                        report_aborted_outputs(original_error, run_error)
            finally:
                with keep_run_error(original_error, "Committing held records"):
                    self._commit_after_failure(original_error)
                # A run that raised defines no rows: the node reads as one with no
                # run, as on the sync path.
                self.clear_cache()
            raise
        except BaseException as interrupted:
            if node_open and (recover_fetching_outputs is not None or outstanding):
                report_aborted_outputs(interrupted, interrupted)
            with keep_run_error(interrupted, "Committing submitted records"):
                self._commit_after_failure(interrupted)
            self.clear_cache()
            raise
        finally:
            try:
                await output.close()
            except BaseException:
                # A close that raises or is cancelled fails the run: no rows.
                self.clear_cache()
                raise


def _last_run_failed(node: FunctionJobNode) -> int:
    """Rows of ``node``'s last completed run whose function raised.

    Set by every run of the node (the job's run and the node's own ``run()``); 0 before
    a run and after ``clear_cache()``. Internal: the pipeline diagram reads a node's
    failed state through this one helper (ITL-1197). ITL-1209 replaces it: a job node
    will keep the summary of its own last run.

    Args:
        node: The function job node.

    Returns:
        The number of failed rows of its last completed run.
    """
    return node._run_failed  # pyright: ignore[reportPrivateUsage]  # ITL-1209: the one internal reader
