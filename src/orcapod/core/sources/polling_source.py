"""Protocol-based polling source for async pipelines.

Provides ``PollingSource``, a ``RootSource`` that wraps a
``DynamicSourceProtocol`` implementation. The framework handles scheduling,
cursor tracking, cache management, error handling, and shutdown; the
implementation only supplies ``identity``, ``to_config``, ``from_config``,
``poll``, ``fetch``, and ``close``.
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import functools
import logging
import threading
import time
from collections.abc import Awaitable, Callable, Collection, Mapping
from concurrent.futures import Future
from enum import Enum, auto
from math import floor
from typing import TYPE_CHECKING, Any, ClassVar, Generic, TypeVar, cast

import polars as pl
import pyarrow as pa
from typing_extensions import override

from orcapod.core.data_tags import TagOnlyColumns, data_tags_first, source_data_tags
from orcapod.core.identity_chains import refuse_identity_io
from orcapod.core.sources.base import RootSource, saved_tag_only_columns
from orcapod.core.sources.source_ids import hash_source_name
from orcapod.core.sources.stream_builder import (
    SourceStreamBuilder,
    normalize_record_id_columns,
    require_source_column_names,
    read_arrow_frame_input,
    require_live_logical_types,
    require_supported_nullable_types,
    validate_source_table,
)
from orcapod.core.streams.arrow_table_stream import ArrowTableStream
from orcapod.core.streams.base import (
    check_head_size,
    typed_zero_row_table,
)
from orcapod.core.streams.view import (
    StreamView,
    ViewStatus,
)
from orcapod.errors import (
    CursorInvalidatedError,
    InputValidationError,
    RowIdentifierError,
    SchemaInconsistencyError,
)
from orcapod.logical_types.canonical_form import declaration_form_schema
from orcapod.core.operators.filter_mask import filter_table
from orcapod.types import (
    ColumnConfig,
    ColumnRef,
    Condition,
    ContentHash,
    Cursor,
    PollingConfig,
    Schema,
)
from orcapod.types.condition import (
    check_float_equalities,
    check_restriction,
    where_condition,
)
from orcapod.utils import arrow_utils
from orcapod.utils.arrow_utils import system_tag_column_names
from orcapod.semantic_types.narrow_float_keys import (
    require_python_schema_without_narrow_float_keys,
)
from orcapod.utils.schema_utils import (
    _normalize_column_list,
    compute_schema_hash,
    declared_arrow_schema,
)

from orcapod.semantic_types._schema_conversion import arrow_table_for_rows

if TYPE_CHECKING:
    from polars._typing import FrameInitTypes

    from orcapod.protocols.core_protocols.sources import DynamicSourceProtocol
    from orcapod.protocols.hashing_protocols import SemanticHasherProtocol
    from orcapod.types import Schema

T = TypeVar("T")

logger = logging.getLogger(__name__)


class _SyncPollResult(Enum):
    IDLE = auto()
    RETRY = auto()
    COMMITTED_ROWS = auto()


@dataclasses.dataclass
class _IdleShutdown:
    """Coordinate readers across views of a backend with ``stop_when_idle``."""

    lock: threading.Lock = dataclasses.field(default_factory=threading.Lock)
    active_reads: int = 0
    active_sync_reads: int = 0
    sync_reads_done: Future[None] | None = None
    close_requested: bool = False
    idle_close_requested: bool = False
    closing: bool = False

    def begin_read(self, *, sync: bool) -> None:
        """Register a reader before it can start backend I/O."""
        with self.lock:
            if self.closing:
                raise RuntimeError(
                    "Cannot read a PollingSource while shutdown is closing its backend."
                )
            if self.idle_close_requested and self.active_reads == 0:
                raise RuntimeError(
                    "PollingSource idle shutdown closed its backend. Use head() or rebuild."
                )
            self.active_reads += 1
            if sync:
                if self.active_sync_reads == 0:
                    self.sync_reads_done = Future()
                self.active_sync_reads += 1

    def finish_read(self, *, sync: bool, stopped_at_idle: bool = False) -> bool:
        """Release a reader and reserve any requested close for the last reader."""
        with self.lock:
            self.active_reads -= 1
            if sync:
                self.active_sync_reads -= 1
                if self.active_sync_reads == 0 and self.sync_reads_done is not None:
                    self.sync_reads_done.set_result(None)
                    self.sync_reads_done = None
            else:
                self.close_requested = True
                self.idle_close_requested |= stopped_at_idle
            if self.active_reads == 0 and self.close_requested:
                self.close_requested = False
                self.closing = True
                return True
            return False


# ---------------------------------------------------------------------------
# Module-level sync executor (mirrors data_function.py pattern)
# ---------------------------------------------------------------------------

_sync_executor = None


def _get_sync_executor():
    global _sync_executor
    if _sync_executor is None:
        from concurrent.futures import ThreadPoolExecutor

        _sync_executor = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="polling_source_sync"
        )
    return _sync_executor


def _run_sync(async_fn, *args, **kwargs):
    """Run ``async_fn(*args, **kwargs)`` synchronously.

    Safe to call from within a running event loop — uses a thread-based
    executor in that case (same pattern as ``data_function.py``). The
    coroutine is created inside the executor thread so it is always owned by
    the loop that runs it.

    Args:
        async_fn: An async callable (coroutine function).
        *args: Positional arguments forwarded to *async_fn*.
        **kwargs: Keyword arguments forwarded to *async_fn*.
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(async_fn(*args, **kwargs))
    else:
        return (
            _get_sync_executor()
            .submit(lambda: asyncio.run(async_fn(*args, **kwargs)))
            .result()
        )


async def _close_completely(close: Callable[[], Awaitable[None]]) -> None:
    """Await ``close()`` to its end, even when the caller is cancelled meanwhile.

    A cancellation that arrives while the backend closes does not interrupt the close
    (its cleanup finishes); it is raised once the close has ended, also when the close
    ended before the cancelled caller resumed, and also when the close then raised
    (that exception is logged). Without a cancellation an exception the close raises
    propagates.

    Args:
        close: The backend's ``close`` method.
    """
    task = asyncio.ensure_future(close())
    interrupted = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            interrupted = True
        except Exception:  # noqa: BLE001 - the task holds it; raised or logged below
            break
    if interrupted:
        if not task.cancelled() and task.exception() is not None:
            logger.error("PollingSource: impl.close() raised: %s", task.exception())
        raise asyncio.CancelledError
    task.result()


def _assert_schema_match(
    schema_kind: str,
    declared: Schema,
    actual: Schema,
    source_id: str | None,
) -> None:
    """Raise ``SchemaInconsistencyError`` when *actual* is incompatible with *declared*.

    Checks that every field in *declared* is present in *actual* with the same
    type. Extra fields in *actual* are allowed.

    Args:
        schema_kind: Human-readable label (``"tag"`` or ``"data"``) used in
            the error message.
        declared: The expected schema (e.g. from ``tag_schema`` / ``data_schema``
            constructor arguments, or the accumulated stream's schema).
        actual: The observed schema from the most recently fetched data.
        source_id: Source identifier for error messages.

    Raises:
        SchemaInconsistencyError: If any declared field is absent from *actual* or
            has a mismatched type.
    """
    mismatches: list[str] = []
    for field, expected_type in declared.items():
        if field not in actual:
            mismatches.append(f"{field!r} missing from fetched data")
        elif actual[field] != expected_type:
            mismatches.append(
                f"{field!r}: declared {expected_type!r}, got {actual[field]!r}"
            )
    if mismatches:
        raise SchemaInconsistencyError(
            f"PollingSource {source_id!r}: {schema_kind} schema incompatible — "
            + "; ".join(mismatches)
        )


# ColumnConfig used when concatenating streams in _combine.
# Includes the provenance columns (system_tags, source, context) that
# ArrowTableStream.__init__ knows how to parse and split into their
# respective internal tables.
# content_hash is intentionally absent: it is a synthetic, on-demand
# column produced by as_table(); including it would bake it into stored
# data and corrupt the data schema on the next combine.
_STREAM_COMBINE_COLUMNS = ColumnConfig(system_tags=True, source=True, context=True)


# ---------------------------------------------------------------------------
# PollingSource
# ---------------------------------------------------------------------------


class PollingSource(RootSource, Generic[T]):
    """A root source that continuously emits data via a polling loop.

    Provisional in data context v1 (ITL-1314, ``PROVISIONAL_SOURCES``): its default
    source id and its content hash are not frozen and may change in a later release
    (ITL-1316). Building one issues ``ProvisionalHashWarning`` once per process.

    Wraps a ``DynamicSourceProtocol`` implementation. Under async execution
    (``async_iter_data``), the framework polls the impl on a fixed interval
    and yields new rows as they arrive. Under sync execution (``iter_data``),
    a single poll+fetch cycle is performed on each access and results are
    served from an accumulated in-memory cache.

    The default ``PollingConfig()`` polls every 1 second, runs indefinitely
    (``duration=0`` means run until cancelled), allows up to 5 consecutive
    overrun intervals before terminating (an overrun interval is one that was
    consumed while the previous poll iteration was still executing — i.e. the
    loop fell behind its scheduled tick), retries up to 3 consecutive
    ``poll()``/``fetch()`` errors with 1-second exponential backoff, and
    resets error and overrun counters on every clean tick. An async run over
    such a source ends only when ``duration`` elapses, a limit is reached or the
    run is cancelled; for a backend that runs out of rows, set
    ``PollingConfig(stop_when_idle=True)`` to end at the first poll that finds
    nothing new (ITL-2253).

    Schema declaration:
        ``impl.schema()`` can declare the unified column schema as a Python
        ``Schema`` or a ``pa.Schema`` with exact Arrow types. Data-tags appear
        in both the tag and data schemas. With a declaration, ``output_schema()``
        and ``keys()`` can answer without fetching. If ``impl.schema()`` returns
        ``None``, the schema is inferred from the first non-empty batch returned
        by ``fetch()``.

    Iteration order guarantee:
        Both sync (``iter_data``) and async (``async_iter_data``) iteration
        always drain the accumulated stream first, then continue polling from
        the saved cursor. This ensures that data fetched for schema inference
        (or by a previous iteration) is never skipped or re-fetched.

    Args:
        impl: User-supplied ``DynamicSourceProtocol`` implementation that
            provides ``identity``, ``to_config``, ``from_config``, ``poll``,
            ``fetch``, ``close``, and ``schema`` methods.
        tag_columns: Column name(s) that form the tag (join key) for each
            row. All other columns become data columns.
        polling_config: Scheduling and error-handling configuration.
            See ``PollingConfig`` for field semantics and defaults.
            All fields are validated at construction — ``ValueError`` is
            raised for out-of-range values.
        source_id: Optional name of the source; its id is
            ``polling_source_v1:<name>`` (ITL-1425). The name defaults to
            ``<label>:<hex>`` of the semantic hash of ``impl.identity()``, so the
            default id is ``polling_source_v1:semantic_v1:<hex>``.
        label: Optional human-readable label shown in pipeline diagrams.
        data_context: Optional data context key or instance for type
            conversion and hashing.
        config: Optional Orcapod framework config.
        record_id_columns: Required. The key columns whose values identify a row
            (the record id), in key order. A key is polled once: a batch that
            repeats a key of its own or of an earlier batch is refused with
            ``RowIdentifierError`` and not committed.
        tag_only_columns: Tags excluded from the data schema. Give a name,
            several names, or ``True`` to keep all tags plain. By default every
            tag is also available as a data column of the same name.

    Raises:
        ValueError: If ``record_id_columns`` is missing, a declared schema is missing a
            tag column, or ``tag_only_columns`` names a column outside ``tag_columns``.

    Example::

        class MyDBSource:
            def __init__(self, db_url):
                self._db_url = db_url

            def identity(self):
                return ("MyDBSource", self._db_url)

            def to_config(self):
                return {"url": self._db_url}

            @classmethod
            def from_config(cls, config):
                return cls(config["url"])

            def schema(self):
                return Schema({"row_id": int, "value": float})

            async def poll(self, cursor=None):
                return await self._check_has_new_rows(since=cursor)

            async def fetch(self, cursor=None):
                rows, new_cursor = await self._fetch_rows(since=cursor)
                return Cursor.now(new_cursor), rows

            async def close(self):
                await self._conn.close()

        # Poll every 5 s, run for 60 s, raise after 3 consecutive errors
        src = PollingSource(
            MyDBSource("postgresql://..."),
            tag_columns="row_id",
            polling_config=PollingConfig(interval=5.0, duration=60.0),
            record_id_columns="row_id",
        )

    Note:
        Sync reads from a running event loop, such as in a Jupyter notebook,
        run the polling callbacks in a worker thread with its own event loop.

    Note:
        The accumulated in-memory cache grows unboundedly for true-delta
        implementations. No eviction policy is implemented.
    """

    SOURCE_KIND: ClassVar[str] = "polling_source"
    """Config type key and the kind in the source id's kind part (one vocabulary)."""
    SOURCE_VERSION: ClassVar[int] = 1
    """The version of this kind's implementation, in the kind part (ITL-1425)."""
    PROVISIONAL = True
    """Provisional in data context v1 (ITL-1314, ``PROVISIONAL_SOURCES``)."""
    TAKES_TAG_ONLY_COLUMNS: ClassVar[bool] = True

    def __init__(
        self,
        impl: DynamicSourceProtocol[T],
        tag_columns: str | Collection[str],
        polling_config: PollingConfig = PollingConfig(),
        source_id: str | None = None,
        label: str | None = None,
        data_context: str | Any | None = None,
        config: Any | None = None,
        record_id_columns: str | Collection[str] | None = None,
        *,
        tag_only_columns: TagOnlyColumns = (),
    ) -> None:
        # Polled rows arrive in batches built one at a time, so a position names a row
        # only within its batch: a polled row is identified by its key (ITL-1158).
        key_columns = normalize_record_id_columns(record_id_columns)
        if not key_columns:
            raise ValueError(
                "a PollingSource needs record_id_columns: rows arrive in batches, so a "
                "position does not identify a row; name the key columns whose values "
                "identify each row."
            )
        super().__init__(
            source_id=source_id,
            label=label,
            data_context=data_context,
            config=config,
        )
        self._impl: DynamicSourceProtocol[T] = impl
        self._record_id_columns: tuple[str, ...] = key_columns
        self._key_columns = key_columns
        self._tag_columns: tuple[str, ...] = tuple(_normalize_column_list(tag_columns))
        self._data_tags = source_data_tags(self._tag_columns, tag_only_columns)
        self._tag_only_columns = tuple(
            name for name in self._tag_columns if name not in self._data_tags
        )
        self._polling_config = polling_config
        self._cursor: Cursor[T] | None = None
        self._batches: list[ArrowTableStream] = []
        # Every record id committed so far: a polled row is identified by its key
        # alone, so a key polled again is refused (ITL-1154).
        self._committed_record_ids: set[str] = set()
        self._state_lock: threading.Lock = threading.Lock()
        self._idle_shutdown = _IdleShutdown()
        self._canonical_arrow_schema: pa.Schema | None = None
        # The restriction (``where``, ITL-2254): applied to every polled batch before
        # its rows are committed. Part of no identity.
        self._condition: Condition = Condition()
        # The default name is the semantic hash of the impl's identity: a hash, never
        # the identity's repr, which is not stable (ITL-1154).
        if self._source_name is None:
            self._source_name = hash_source_name(
                self.data_context.semantic_hasher.hash_object(self._impl.identity())
            )
        # Split impl.schema() into tag/data schemas
        self._tag_schema: Schema | None = None
        self._data_schema: Schema | None = None
        # The declared Arrow schema (ITL-640): given as a pa.Schema, or the converter's
        # schema of the declared Python types; it fixes the source's identity.
        self._declared_arrow: pa.Schema | None = None
        unified_schema = self._impl.schema()
        if unified_schema is not None:
            names = (
                unified_schema.names
                if isinstance(unified_schema, pa.Schema)
                else tuple(unified_schema.keys())
            )
            require_source_column_names(names)
        if isinstance(unified_schema, pa.Schema):
            require_supported_nullable_types(unified_schema)
            require_live_logical_types(unified_schema)
            # Canonicalize the declaration for comparison to batch schemas (ITL-640).
            self._declared_arrow = declaration_form_schema(
                pa.schema(
                    [
                        field.with_type(
                            arrow_utils.normalize_to_large_types(field.type)
                        )
                        for field in unified_schema
                    ]
                ),
                self.data_context.type_converter,
            )
            unified_schema = Schema(
                self.data_context.type_converter.arrow_schema_to_python_schema(
                    self._declared_arrow
                )
            )
        if unified_schema is not None:
            tag_cols_set = set(self._tag_columns)
            missing = tag_cols_set - set(unified_schema.keys())
            if missing:
                raise ValueError(
                    f"PollingSource: impl.schema() is missing tag columns "
                    f"{sorted(missing)!r}. All tag_columns must be present "
                    f"in the schema declared by impl.schema()."
                )
            self._tag_schema = Schema(
                {name: unified_schema[name] for name in self._tag_columns}
            )
            self._data_schema = data_tags_first(
                self._tag_schema,
                Schema(
                    {
                        k: v
                        for k, v in unified_schema.items()
                        if k not in self._tag_only_columns
                    }
                ),
            )
            if self._declared_arrow is None:
                require_python_schema_without_narrow_float_keys(
                    unified_schema, self.data_context.type_converter
                )
                self._declared_arrow = declared_arrow_schema(
                    unified_schema, self.data_context.type_converter
                )
                require_supported_nullable_types(self._declared_arrow)

    # -------------------------------------------------------------------------
    # Schema helpers — fetch-free schema computation from declared schemas
    # -------------------------------------------------------------------------

    @functools.cached_property
    def _declared_schema_hash(self) -> str | None:
        """Schema hash used to derive system-tag column names without fetching data.

        When ``SourceStreamBuilder`` materialises a source stream it embeds a
        schema hash in the two system-tag column names::

            _tag_source_id::<HASH>  →  source-ID column (large_string)
            _tag_record_id::<HASH>  →  record-ID column (large_string)

        where ``<HASH>`` is produced by ``compute_schema_hash(tag_schema,
        data_schema, data_context)``.

        Callers such as ``FunctionJobNode.async_execute`` ask for these column
        names up-front (via ``output_schema(columns={"system_tags": True})`` /
        ``keys(columns={"system_tags": True})``) before any data has been
        fetched.  ``_declared_schema_hash`` computes this hash from the schemas
        declared by ``impl.schema()`` via the shared ``compute_schema_hash``
        helper, so those callers can get the correct column names and Arrow types
        without triggering a poll+fetch cycle.

        Returns:
            Hex schema-hash string, or ``None`` if ``impl.schema()`` returned
            ``None`` (schema not yet known).
        """
        declared = self._declared_arrow_pair()
        if declared is None:
            return None
        return compute_schema_hash(*declared, self.data_context)

    def _declared_arrow_pair(self) -> "tuple[pa.Schema, pa.Schema] | None":
        """The declared tag and data Arrow schemas, or ``None`` with none declared."""
        if self._declared_arrow is None:
            return None
        tags = set(self._tag_columns)
        tag_only = set(self._tag_only_columns)
        return (
            pa.schema([f for f in self._declared_arrow if f.name in tags]),
            pa.schema([f for f in self._declared_arrow if f.name not in tag_only]),
        )

    def _compute_arrow_schemas(self) -> "tuple[pa.Schema, pa.Schema]":
        """The declared Arrow schemas, or, with none declared, the polled rows' (ITL-640)."""
        declared = self._declared_arrow_pair()
        if declared is not None:
            return declared
        return super()._compute_arrow_schemas()

    # -------------------------------------------------------------------------
    # Identity
    # -------------------------------------------------------------------------

    def _identity_pipeline_hash(self, hasher: SemanticHasherProtocol) -> ContentHash:
        """The source combination requires a declared schema or a committed batch."""
        if self._declared_arrow is None and not self._batches:
            raise ValueError(
                "Polling source pipeline identity is undefined: it requires a schema."
            )
        return super()._identity_pipeline_hash(hasher)

    def _identity_node_pipeline_hash(
        self, hasher: SemanticHasherProtocol
    ) -> ContentHash:
        """Use a pending-schema structure term until the first batch commits."""
        if self._declared_arrow is None and not self._batches:
            self._note_provisional_identity_use()
            return hasher.hash_object(("polling_source", None))
        return super()._identity_node_pipeline_hash(hasher)

    @property
    @override
    def _content_hash_depends_on_bindings(self) -> bool:
        """A polling implementation's identity has no upstream slot bindings."""
        return False

    def identity_structure(self) -> Any:
        """Identity from the source id, the impl's own identity, tags and key columns.

        The source id (``polling_source_v1:<name>``) comes first, as for every root
        source (ITL-1425): a given ``source_id`` now tells two polling sources apart.
        ``impl.identity()`` follows, so that the implementer still controls what makes
        two ``PollingSource`` instances distinct; then the key columns
        (``record_id_columns``), as for every root source (ITL-1154). The tag columns
        name a set: they enter in name order, so the order they are declared in
        changes no hash (ITL-1271). The key columns keep their order: it is the
        explicit order of the record id. The schema is not part of it: it may be
        known only after a poll (ITL-1316 decides this source's identity).
        """
        self._note_provisional_identity_use()  # a direct read is a use (ITL-1331)
        refuse_identity_io("this polling source requires calling its identity callback")
        return (
            self.source_id,
            self._impl.identity(),
            tuple(sorted(self._tag_columns)),
            self._key_columns,
        )

    # -------------------------------------------------------------------------
    # Restriction (ITL-2254)
    # -------------------------------------------------------------------------

    def where(
        self,
        /,
        *conditions: "Mapping[str, object] | Condition | ColumnRef | None",
        **columns: object,
    ) -> "PollingSource[T]":
        """Return a new source over the same implementation that keeps only the
        matching rows.

        A restriction, not an operator, with the conditions and rules of
        ``SpiralDBTableSource.where``: it chooses which polled rows flow and changes
        nothing else. The new source has this source's content hash, pipeline hash,
        source id, schema and system-tag columns, and every row it keeps is the row
        this source holds, record id included; it adds no step to a pipeline. A
        pipeline that must select rows as part of what it computes uses an operator
        (``SemiJoin``, ``Filter``) instead.

        Every batch ``fetch()`` returns is matched exactly, in Orcapod, before its
        rows are committed, on the sync and the async path alike; the
        implementation is not told the condition and still fetches every row. A
        batch is checked as a whole first (declared types, keys polled once, also
        keys of rows that do not match), so a restricted source refuses exactly the
        batches the unrestricted one refuses. The modified time moves only when a
        batch holds a matching row.

        All conditions must hold. A column can be equal to a value (a keyword, a
        mapping, ``col(c) == v``), a member of a nonempty set
        (``col(c).is_in(values)``; a list, tuple, set or frozenset in a mapping or
        keyword means the same), or in a range of an integer, timestamp or date
        column (``col("t") >= start``, ``col("t") < stop``, ``col("t").between(a,
        b)``). Several columns can be restricted together to a set of tuples,
        ``cols("a", "b").is_in({(1, "x"), (2, "y")})``: only rows whose ``(a, b)`` is
        one of the tuples are kept, never the cross product that two single-column
        memberships admit. A null meets no condition. Values are checked exactly
        against the declared column types and never converted; equality to ``-0.0``,
        a NaN or a float the column cannot hold exactly, float ranges, and every
        other form (``!=``, ``is_null()``, two columns, ``|``, negation) are refused,
        as by ``SpiralDBTableSource.where``. A float value equals ``-0.0`` as well as
        ``0.0``, as ``Filter`` compares floats. A column restricted to two different
        values is refused.

        The condition is checked against the declared schema, so the implementation
        must declare one (``impl.schema()``). Rows already polled are carried over,
        restricted; the copy polls from this source's cursor with the same
        implementation. Calling ``where()`` again adds conditions
        (``Condition.combined``). Each call makes a new source object: call it once
        and reuse the result where the same restriction feeds several parts of a
        pipeline.

        Args:
            *conditions: Mappings of column name to value, and conditions (built with
                ``col``, ``cols`` or ``Condition.of``). Positional only, so every
                column name can also be given as a keyword.
            **columns: Column name to value, added to ``conditions``.

        Returns:
            The restricted source; its modified time is the moment it was made.

        Raises:
            ValueError: If no condition is given, the source declares no schema, a
                column is not declared, a value is ``None``, or a column must equal
                two different values.
            TypeError: If a value has the wrong Python type or cannot be held exactly
                by its column's Arrow type, or the condition takes an unsupported form.
        """
        try:
            check_float_equalities(conditions, columns)
        except TypeError as exc:
            raise TypeError(f"PollingSource {self.source_id!r}: {exc}") from exc
        condition = where_condition(*conditions, **columns)
        if condition.is_empty:
            raise ValueError(
                f"PollingSource {self.source_id!r}: where() needs at least one condition"
            )
        restricted = self._copy()
        restricted._apply_restriction(condition)
        return restricted

    def _copy(self) -> "PollingSource[T]":
        """Return a new source over the same implementation, at this source's state.

        Shared, because immutable or meant to be shared: the implementation, the
        polling config, idle shutdown coordination, the declared schemas, the data
        context and the condition.
        Copied: the cursor, the polled batches and the record ids committed, so the
        copy holds the rows this source holds and polls on from its cursor. Reset:
        the state lock and the hash caches (recomputed, equal, on first use).
        """
        with self._state_lock:
            duplicate = copy.copy(self)
            duplicate._batches = list(self._batches)
            duplicate._committed_record_ids = set(self._committed_record_ids)
        duplicate._state_lock = threading.Lock()
        duplicate._content_hash_cache = {}
        duplicate._pipeline_hash_cache = {}
        return duplicate

    def _apply_restriction(self, condition: Condition) -> None:
        """Add ``condition`` to the condition this source keeps rows under, in place.

        Checked against the declared schema (``check_restriction``, the rule of
        every source's restriction), then combined with the one in force
        (``Condition.combined``) and checked again. The batches already polled are
        restricted to the matching rows, and the modified time moves: other rows flow
        from now on. The identity is unchanged.

        Raises:
            ValueError: If the source declares no schema, a column is not declared,
                or a column must equal two different values.
            TypeError: If the condition is not a restriction or a value does not fit
                its column.
        """
        if self._declared_arrow is None:
            raise ValueError(
                f"PollingSource {self.source_id!r}: where() checks its condition "
                "against the declared columns; declare them in impl.schema()"
            )
        try:
            check_restriction(condition, self._declared_arrow)
            combined = self._condition.combined(condition)
            check_restriction(combined, self._declared_arrow)
        except (ValueError, TypeError) as exc:
            raise type(exc)(f"PollingSource {self.source_id!r}: {exc}") from exc
        self._condition = combined
        with self._state_lock:
            self._batches = [self._matching_rows(batch) for batch in self._batches]
        self._update_modified_time()

    @property
    @override
    def condition(self) -> Condition:
        """The row conditions this source keeps polled rows under (``where``): the
        empty ``Condition`` when it keeps every row. Part of no identity."""
        return self._condition

    # -------------------------------------------------------------------------
    # Sync stream delegation
    # -------------------------------------------------------------------------

    def output_schema(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        """Return the output schema.

        Uses three levels of resolution to avoid triggering a poll+fetch cycle:

        1. **Declared-schema fast path** — when ``impl.schema()`` returned a
           non-``None`` schema at construction (populating ``_tag_schema`` and
           ``_data_schema``), answers directly from those schemas. System-tag
           column names and types (``str`` for ``source_id``, ``bytes`` for
           ``record_id``) are derived from ``_declared_schema_hash`` without
           any fetch. Applies to all ``ColumnConfig`` flags computable from
           declared schemas (``system_tags``); flags requiring actual persisted
           data (``meta``, ``source``, ``context``, ``content_hash``) fall
           through to the next level.
        2. **Cached-stream path** — if ``_batches`` is already non-empty (at
           least one batch fetched via sync or async), delegates to the first
           batch without triggering a new poll+fetch cycle.
        3. **Fallback** — calls ``_sync_poll_and_commit()`` then
           ``_get_combined_stream()``, running a synchronous poll+fetch via
           ``_run_sync``. Only reached when the impl declared no schema and no
           batch has been fetched yet.
        """
        if self._tag_schema is not None and self._data_schema is not None:
            columns_config = ColumnConfig.handle_config(columns, all_info=all_info)
            # meta / source / context / content_hash require actual stream data —
            # fall through to _batches[0] or _sync_poll_and_commit for those.
            if not (
                columns_config.meta
                or columns_config.source
                or columns_config.context
                or columns_config.content_hash
            ):
                tag_schema = self._tag_schema
                if columns_config.system_tags:
                    # _declared_schema_hash is str | None but is guaranteed non-None
                    # here because _tag_schema and _data_schema are both non-None.
                    schema_hash = self._declared_schema_hash
                    assert schema_hash is not None
                    src_col, rec_col = system_tag_column_names(schema_hash)
                    tag_schema = Schema(
                        {**dict(tag_schema), src_col: str, rec_col: str}
                    )
                return tag_schema, self._data_schema
        if self._batches:
            return self._batches[0].output_schema(columns=columns, all_info=all_info)
        refuse_identity_io()
        _ = self._sync_poll_and_commit()
        return self._get_combined_stream().output_schema(
            columns=columns, all_info=all_info
        )

    def keys(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        """Return tag and data column keys.

        Uses the same three-level resolution as ``output_schema``: impl-declared
        schemas → cached ``_batches[0]`` → ``_sync_poll_and_commit()`` fallback.
        When the impl declared a schema, system-tag column names are derived
        from ``_declared_schema_hash`` without triggering a fetch.
        """
        if self._tag_schema is not None and self._data_schema is not None:
            columns_config = ColumnConfig.handle_config(columns, all_info=all_info)
            if not (
                columns_config.meta
                or columns_config.source
                or columns_config.context
                or columns_config.content_hash
            ):
                tag_keys = tuple(self._tag_schema.keys())
                if columns_config.system_tags:
                    # _declared_schema_hash is str | None but is guaranteed non-None
                    # here because _tag_schema and _data_schema are both non-None.
                    schema_hash = self._declared_schema_hash
                    assert schema_hash is not None
                    src_col, rec_col = system_tag_column_names(schema_hash)
                    tag_keys = tag_keys + (src_col, rec_col)
                return tag_keys, tuple(self._data_schema.keys())
        if self._batches:
            return self._batches[0].keys(columns=columns, all_info=all_info)
        refuse_identity_io()
        _ = self._sync_poll_and_commit()
        return self._get_combined_stream().keys(columns=columns, all_info=all_info)

    @property
    @override
    def _generated_record_id_column(self) -> str | None:
        """Return the field generated when the first batch was built."""
        return self._batches[0].generated_record_id_column if self._batches else None

    def _typed_zero_row_table(self) -> pa.Table | None:
        """The zero-row table of the rows polled so far, or, before the first poll, of
        the declared schema; ``None`` before a poll with no schema declared.

        See ``typed_zero_row_table``. Never polls and reads no row. Before the first
        poll a source that declared its schema (``impl.schema()``) builds the zero-row
        table a poll would give, from its declared Arrow schema (ITL-1852): every
        batch is built under that schema, so the types are the rows'.
        """
        batches = list(self._batches)  # snapshot, as in ``_get_combined_stream``
        if not batches:
            declared = self._declared_zero_row_stream()
            return None if declared is None else typed_zero_row_table(declared)
        # Each batch with no rows, combined as the batches themselves are (the same
        # schema check and promotion), so the cost does not grow with the rows polled.
        result: ArrowTableStream | None = None
        for batch in batches:
            table = typed_zero_row_table(batch)
            if table is None:
                return None
            zero_rows = ArrowTableStream._from_derived_table(
                table=validate_source_table(table),
                tag_columns=self._tag_columns,
                data_tags=self._data_tags,
            )
            result = zero_rows if result is None else self._combine(result, zero_rows)
        return typed_zero_row_table(result)

    def _declared_zero_row_stream(self) -> ArrowTableStream | None:
        """The stream of zero rows a poll would give, from the declared Arrow schema.

        ``None`` when the source declared no schema. Reads and polls nothing.
        """
        declared = self._declared_arrow
        if declared is None:
            return None
        built = SourceStreamBuilder(self.data_context).build(
            declared.empty_table(),
            tag_columns=self._tag_columns,
            data_tags=self._data_tags,
            source_name=self._source_name,
            kind_part=self.kind_part(),
            record_id_columns=self._record_id_columns,
            input_schema=declared,
        )
        return built.stream

    def _schema_requires_io(self, config: ColumnConfig) -> bool:
        """Whether reading the schema with ``config`` would poll.

        True while nothing was polled and either no schema was declared, or ``config``
        asks for a column group known only from rows (source info, meta, context,
        content hashes): only a poll tells those columns then.
        """
        if self._batches:
            return False
        if self._tag_schema is None or self._data_schema is None:
            return True
        return bool(
            config.meta or config.source or config.context or config.content_hash
        )

    def head(
        self,
        n: int = 10,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> StreamView:
        """Return the first rows already polled; never polls.

        Before the first poll there are no rows. The columns are the declared schema's,
        or none when the source declared no schema (finding it would mean polling).
        """
        check_head_size(n)
        config = ColumnConfig.handle_config(columns, all_info=all_info)
        batches = list(self._batches)  # snapshot: the list is append-only
        if batches:
            # Combine only the batches that hold the first n rows (every batch when
            # sorting); count the rest.
            sizes = [batch.head(0).total_rows or 0 for batch in batches]
            needed, covered = 0, 0
            # A sorted head orders every polled batch: the first n in tag order can lie
            # in any of them. The batches are already in memory; nothing is polled.
            while needed < len(batches) and (
                covered < n or needed == 0 or config.sort_by_tags
            ):
                covered += sizes[needed]
                needed += 1
            prefix = batches[0]
            for batch in batches[1:needed]:
                prefix = self._combine(prefix, batch)
            return dataclasses.replace(
                prefix.head(n, columns=config).for_stream(self),
                total_rows=sum(sizes),
            )
        if self._tag_schema is not None and self._data_schema is not None:
            # The declared schema answers without a fetch, system tags included; the
            # column groups that need data (source info, context, ...) are left out.
            tag_schema, data_schema = self.output_schema(
                columns=ColumnConfig(system_tags=config.system_tags)
            )
            converter = self.data_context.type_converter
            table = arrow_utils.make_empty_table(
                {**tag_schema, **data_schema}, converter
            )
            if self._declared_arrow is not None:
                # The declared columns have the declared Arrow types (ITL-640; a
                # Python type means one Arrow type, but a pa.Schema declaration may
                # name another, int32 for int); only the system tags are built from
                # their Python schema.
                declared = self._declared_arrow
                table = pa.schema(
                    [
                        declared.field(name)
                        if name in declared.names
                        else table.schema.field(name)
                        for name in table.column_names
                    ]
                ).empty_table()
            tag_columns = tuple(tag_schema.keys())
        else:
            table = pa.table({})
            tag_columns = ()
        return StreamView.without_rows(
            self,
            ViewStatus.NOT_COMPUTED,
            table,
            tag_columns=tag_columns,
            note="nothing polled yet; run() polls it",
        )

    def iter_data(self):
        """Iterate over (tag, data) pairs from the current snapshot."""
        _ = self._sync_poll_and_commit()
        return self._get_combined_stream().iter_data()

    def as_table(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> pa.Table:
        """Return the accumulated rows as a PyArrow table."""
        _ = self._sync_poll_and_commit()
        return self._get_combined_stream().as_table(columns=columns, all_info=all_info)

    # -------------------------------------------------------------------------
    # Serialization
    # -------------------------------------------------------------------------

    @staticmethod
    @override
    def strip_run_restrictions(config: dict[str, object]) -> dict[str, object]:
        """Omit ``where`` as in the config of an unrestricted polling source."""
        return {key: value for key, value in config.items() if key != "where"}

    def to_config(self, db_registry: Any = None) -> dict[str, Any]:
        """Serialize this source to a JSON-compatible config dict.

        Always stores ``impl_module`` and ``impl_class`` so that
        ``from_config`` can import and reconstruct the impl class —
        analogous to how ``DataFunction`` serializes its callable. The
        ``impl_config`` key carries the result of ``impl.to_config()``:

        - Non-``None``: ``from_config`` calls ``impl_class.from_config(impl_config)``.
        - ``None``: ``from_config`` falls back to ``impl_class()`` (no-arg constructor).

        Args:
            db_registry: Unused; present for protocol compatibility.

        Returns:
            A dict suitable for passing to ``from_config``.
        """
        impl_type = type(self._impl)
        return {
            "source_type": self.SOURCE_KIND,
            "impl_module": impl_type.__module__,
            "impl_class": impl_type.__qualname__,
            "tag_columns": list(self._tag_columns),
            **self._tag_only_config(),
            "record_id_columns": list(self._record_id_columns),
            "polling_config": dataclasses.asdict(self._polling_config),
            **self._source_id_config(),
            **(
                {}
                if self._condition.is_empty
                else {"where": self._condition.to_config()}
            ),
            "impl_config": self._impl.to_config(),
        }

    @classmethod
    def from_config(
        cls, config: dict[str, Any], db_registry: Any = None
    ) -> PollingSource:
        """Reconstruct a ``PollingSource`` by importing the impl class.

        When ``config["impl_config"]`` is non-``None``, the impl is
        reconstructed via ``impl_class.from_config(impl_config)``. Otherwise
        the impl class is instantiated with no arguments.

        Args:
            config: A dict as produced by ``to_config``.
            db_registry: Unused; present for protocol compatibility.

        Returns:
            A new ``PollingSource`` wrapping the imported impl.

        Raises:
            KeyError: If ``config`` is missing a required key.
            ValueError: If the config does not state ``tag_only_columns``, or
                holds a ``where`` that is not a saved condition of at least one
                column.
            ImportError: If the impl module cannot be imported.
            AttributeError: If the impl class does not exist in the module.
            TypeError: If the impl class cannot be instantiated.
        """
        import importlib

        cls._require_no_saved_system_tags(config)
        module = importlib.import_module(config["impl_module"])
        # Walk dotted qualname to support nested classes (e.g. "Outer.Inner")
        impl_class: Any = module
        for part in config["impl_class"].split("."):
            impl_class = getattr(impl_class, part)

        impl_config = config.get("impl_config")
        if impl_config is None:
            impl = impl_class()
        else:
            impl = impl_class.from_config(impl_config)

        polling_config = PollingConfig(**config.get("polling_config", {}))
        condition = _saved_condition(config)

        def build(name: str | None) -> PollingSource[Any]:
            source = cls(
                impl=impl,
                tag_columns=config["tag_columns"],
                polling_config=polling_config,
                source_id=name,
                record_id_columns=config.get("record_id_columns"),
                tag_only_columns=saved_tag_only_columns(config),
            )
            if condition is not None:
                source._apply_restriction(condition)
            return source

        return cls._from_saved_name(config, build)

    # -------------------------------------------------------------------------
    # Internal sync helpers
    # -------------------------------------------------------------------------

    def _sync_poll_and_commit(self) -> bool:
        """Poll once, or with ``stop_when_idle`` until a poll finds nothing new.

        Without ``stop_when_idle`` one poll (``_sync_poll_once``). With it the poll and
        fetch repeat until a poll finds no new rows, as the async loop does, so a sync
        read takes in the rows an async run gives (ITL-2253); ``duration`` (when
        positive) caps the repetition in wall-clock seconds, counted from before the
        first poll, as it caps the async loop: no poll starts after it elapses, but a
        poll or fetch already started is not interrupted.

        Returns:
            Whether a batch with at least one row was committed.
        """
        if not self._polling_config.stop_when_idle:
            return self._sync_poll_once() is _SyncPollResult.COMMITTED_ROWS

        shutdown = self._idle_shutdown
        shutdown.begin_read(sync=True)
        try:
            return self._sync_poll_until_idle()
        finally:
            if shutdown.finish_read(sync=True):
                _run_sync(self._close_backend)

    def _sync_poll_until_idle(self) -> bool:
        """Drain backend batches within the duration of one sync read."""
        started = time.monotonic()
        cfg = self._polling_config
        any_found = False
        while True:
            result = self._sync_poll_once()
            if result is _SyncPollResult.IDLE:
                break
            any_found |= result is _SyncPollResult.COMMITTED_ROWS
            if cfg.duration > 0 and time.monotonic() - started >= cfg.duration:
                logger.info(
                    "PollingSource %r: duration limit (%.1fs) reached in a sync read.",
                    self.source_id,
                    cfg.duration,
                )
                break
        return any_found

    def _sync_poll_once(self) -> _SyncPollResult:
        """Poll for new data and commit a new batch under the optimistic lock.

        Implements the check-snapshot → I/O → check-and-commit protocol:
        reads the cursor snapshot under a brief lock, performs poll and fetch
        with no lock held, then commits only if the cursor has not changed.
        If another caller advanced the cursor in between (winning the commit
        race), this call discards its fetched data and reports that the drain should
        retry. A nonempty batch wholly excluded by ``where`` also warrants another poll.

        Safe to call concurrently with ``async_iter_data``.
        """
        refuse_identity_io()
        with self._state_lock:
            cursor_snapshot = self._cursor

        if cursor_snapshot is None:
            # First access — no poll needed, fetch unconditionally.
            logger.debug(
                "PollingSource %r: first sync access — fetching", self.source_id
            )
        else:
            if not _run_sync(self._impl.poll, cursor=cursor_snapshot):
                logger.debug(
                    "PollingSource %r: sync poll — cache still valid", self.source_id
                )
                return _SyncPollResult.IDLE
            logger.debug(
                "PollingSource %r: sync poll found new data — fetching", self.source_id
            )

        new_cursor, data = _run_sync(self._impl.fetch, cursor=cursor_snapshot)
        new_stream = self._try_build_stream(data)
        if new_stream is not None:
            if self._tag_schema is not None or self._data_schema is not None:
                self._validate_against_declared_schemas(new_stream)
            if cursor_snapshot is not None and self._batches:
                self._validate_combining_schemas(self._batches[0], new_stream)

        kept: ArrowTableStream | None = None
        with self._state_lock:
            if self._cursor != cursor_snapshot:
                return _SyncPollResult.RETRY
            if new_stream is not None:
                kept = self._commit_batch(new_stream)
            self._cursor = new_cursor

        if self._mark_new_rows(kept):
            return _SyncPollResult.COMMITTED_ROWS
        if new_stream is not None and new_stream.as_table().num_rows > 0:
            return _SyncPollResult.RETRY
        return _SyncPollResult.IDLE

    def _commit_batch(self, new_stream: ArrowTableStream) -> ArrowTableStream:
        """Append a polled batch, refusing a key that an earlier batch already holds.

        Called with ``_state_lock`` held. A polled row is identified by its key alone,
        so the same key polled twice would give two rows one record id (ITL-1154).
        Under a restriction (``where``, ITL-2254) only the batch's matching rows are
        appended, but every polled key is checked and recorded, matching or not: a
        restricted source refuses exactly the batches the unrestricted one refuses.

        Args:
            new_stream: The batch to commit; its own keys are already unique.

        Returns:
            The rows appended: the batch, or its matching rows under a restriction.

        Raises:
            RowIdentifierError: If a row of the batch has the record id of a row
                committed earlier. Nothing is committed and the cursor does not move.
        """
        table = new_stream.as_table(columns={"system_tags": True})
        column = new_stream.generated_record_id_column
        assert column is not None
        record_ids = cast("list[str]", table.column(column).to_pylist())
        repeated = sorted(self._committed_record_ids.intersection(record_ids))
        if repeated:
            raise RowIdentifierError(
                f"PollingSource {self.source_id!r}: a polled batch repeats the key "
                f"{repeated[0]} of a row polled earlier ({len(repeated)} repeated "
                "in all). A polled row is identified by its key alone, so a key is "
                "polled once; give the update a new key or start a new source."
            )
        kept = self._matching_rows(new_stream)
        self._committed_record_ids.update(record_ids)
        self._batches.append(kept)
        return kept

    def _matching_rows(self, stream: ArrowTableStream) -> ArrowTableStream:
        """Return the rows of a polled batch that meet this source's condition.

        Matched exactly, in Orcapod (``filter_mask``, the kernel of ``Filter``), on
        the values as polled: nothing is converted, and every column, system tags and
        source info included, is the batch's own, so a kept row is the row the
        unrestricted source holds. Without a condition the batch is returned as it is.
        """
        if self._condition.is_empty:
            return stream
        table = stream.as_table(columns=_STREAM_COMBINE_COLUMNS)
        return ArrowTableStream._from_derived_table(
            table=validate_source_table(filter_table(table, self._condition)),
            tag_columns=self._tag_columns,
            data_tags=self._data_tags,
            generated_record_id_column=stream.generated_record_id_column,
            data_context=stream.data_context,
        )

    def _get_combined_stream(self) -> ArrowTableStream:
        """Return all committed batches concatenated as a single stream.

        Takes a snapshot of ``_batches`` (no lock needed — list is append-only)
        then combines using the existing ``_combine`` helper.

        Returns:
            A single ``ArrowTableStream`` containing all rows from all batches.

        Raises:
            ValueError: If no data has been fetched yet (``_batches`` is empty),
                unless ``stop_when_idle`` is set and a schema is declared: then the
                declared zero-row stream.
        """
        batches = list(self._batches)  # snapshot — safe, list is append-only
        if not batches and self._polling_config.stop_when_idle:
            # A finite backend with no rows gives zero typed rows, as the async loop
            # ends with none (ITL-2253).
            declared = self._declared_zero_row_stream()
            if declared is not None:
                return declared
        if not batches:
            raise ValueError(
                "PollingSource: no data available yet — first fetch returned empty data."
            )
        result = batches[0]
        for batch in batches[1:]:
            result = self._combine(result, batch)
        return result

    def _try_build_stream(self, data: FrameInitTypes) -> ArrowTableStream | None:
        """Build an ``ArrowTableStream`` from raw data, returning ``None`` for empty data.

        Returns:
            ``ArrowTableStream`` if data has rows and columns, ``None`` otherwise.
        """
        # Python values (a mapping of lists, a list of rows) declare no types: Polars
        # infers them, and reads an empty list as a Null column.
        python_values = isinstance(data, (Mapping, list, tuple))
        arrow_frame = read_arrow_frame_input(data)
        input_schema = None
        if arrow_frame is not None:
            data, input_schema = arrow_frame
        df = pl.DataFrame(data)
        if len(df.columns) == 0:
            logger.debug(
                "PollingSource %r: fetch returned data with no columns — skipping stream build",
                self.source_id,
            )
            return None
        if python_values and df.height == 0:
            # Empty Python values (named empty lists) are no rows, as ``{}`` is: no
            # stream is built, so the Null columns Polars inferred are never
            # validated (ITL-2253). Their names are still checked. A typed empty
            # frame is validated as before: its types are declared.
            require_source_column_names(df.columns)
            self._require_declared_columns(df.columns)
            logger.debug(
                "PollingSource %r: fetch returned no rows — skipping stream build",
                self.source_id,
            )
            return None
        return self._build_stream_from_df(df, input_schema=input_schema)

    def _build_stream_from_df(
        self, df: pl.DataFrame, *, input_schema: pa.Schema | None
    ) -> ArrowTableStream | None:
        """Build an ``ArrowTableStream`` from a Polars DataFrame.

        Returns ``None`` on the infer-once path when the batch has zero rows and
        no canonical schema has been established yet — the frame is silently
        skipped so that a spurious all-non-nullable schema is never recorded.
        """

        require_source_column_names(df.columns)

        # Handle Object-dtype columns (same pattern as DataFrameSource)
        object_columns = [c for c in df.columns if df[c].dtype == pl.Object]
        if object_columns:
            sub_table = arrow_table_for_rows(
                self.data_context.type_converter, df.select(object_columns).to_dicts()
            )
            df = df.with_columns([pl.from_arrow(c) for c in sub_table])

        arrow_table = df.to_arrow()
        require_supported_nullable_types(arrow_table.schema)
        # An Arrow input has already been checked against its authoritative schema.
        # Polars conversion can export a live, unregistered extension as storage.
        if input_schema is None:
            input_schema = arrow_table.schema
            require_live_logical_types(input_schema)

        # Establish canonical schema on first call; apply it on every call.
        if self._canonical_arrow_schema is None:
            if self._declared_arrow is not None:
                # Declared-schema path: the declared Arrow schema (ITL-640).
                # T | None → nullable=True; plain T → nullable=False. No inference.
                self._canonical_arrow_schema = self._declared_arrow
            else:
                # Infer-once path: first non-empty batch establishes canonical nullability.
                # Skip zero-row tables: null_count is always 0 for empty tables, so
                # inference would set every field nullable=False — the original ENG-952 bug.
                if arrow_table.num_rows > 0:
                    logger.warning(
                        "PollingSource %r: no schema declared via impl.schema(); "
                        "inferring nullability from first batch. Implement impl.schema() "
                        "to avoid schema drift on zero-row polls or null-free batches.",
                        self.source_id,
                    )
                    self._canonical_arrow_schema = arrow_utils.infer_schema_nullable(
                        arrow_table
                    )

        # If _canonical_arrow_schema is still None here, this is a zero-row frame
        # on the infer-once path before any real data has arrived.  Skip it —
        # the caller (_try_build_stream) will return None and the frame is ignored.
        if self._canonical_arrow_schema is None:
            return None

        # Apply canonical nullability by column name (order-safe).
        canonical_nullable = {f.name: f.nullable for f in self._canonical_arrow_schema}
        target_schema = pa.schema(
            [
                pa.field(
                    f.name, f.type, nullable=canonical_nullable.get(f.name, f.nullable)
                )
                for f in arrow_table.schema
            ]
        )
        arrow_table = arrow_table.cast(target_schema)
        self._require_declared_types(arrow_table)

        builder = SourceStreamBuilder(self.data_context)
        result = builder.build(
            arrow_table,
            tag_columns=self._tag_columns,
            data_tags=self._data_tags,
            source_name=self._source_name,
            kind_part=self.kind_part(),
            record_id_columns=self._record_id_columns,
            input_schema=input_schema,
        )
        return result.stream

    def _require_declared_types(self, arrow_table: pa.Table) -> None:
        """Refuse a polled batch whose Arrow types are not the declared ones (ITL-640).

        The declared schema fixed this source's identity (pipeline hash, system-tag
        column names) when it was built, so a batch of another Arrow type (``int32``
        where ``int`` means ``int64``, naive timestamps where ``datetime`` means
        ``timestamp[us, tz=UTC]``) is refused, never converted, and so is a batch
        with a column the declaration does not name: the rows' system-tag names
        would be hashed from columns the declared identity does not have. Column
        order, large and non-large variants and field metadata are not compared.

        Raises:
            SchemaInconsistencyError: Naming each undeclared column, or the column and
                both types, before anything is committed.
        """
        if self._declared_arrow is None:
            return
        given = arrow_table.schema
        self._require_declared_columns(given.names)
        hasher = self.data_context.arrow_hasher
        for declared in self._declared_arrow:
            if declared.name not in given.names:
                continue
            field = given.field(declared.name)
            if hasher.hash_schema(pa.schema([field])) == hasher.hash_schema(
                pa.schema([declared])
            ):
                continue
            raise SchemaInconsistencyError(
                f"PollingSource {self.source_id!r}: the fetched column "
                f"{declared.name!r} has the Arrow type {field.type}, but the source "
                f"declares {declared.type} (its identity was fixed by the declared "
                "schema; a Python type means one Arrow type, so declare impl.schema() "
                "with a pa.Schema of the fetched types, or fetch the declared types)."
            )

    def _require_declared_columns(self, names: Collection[str]) -> None:
        """Refuse column names outside the declared schema, even on empty fetches."""
        if self._declared_arrow is None:
            return
        declared = self._declared_arrow.names
        undeclared = [name for name in names if name not in declared]
        if undeclared:
            raise SchemaInconsistencyError(
                f"PollingSource {self.source_id!r}: the fetched columns {undeclared} "
                f"are not in the declared schema {declared} (its identity was fixed "
                "by the declared schema; declare them in impl.schema(), or fetch "
                "only the declared columns)."
            )

    def _validate_against_declared_schemas(self, stream: ArrowTableStream) -> None:
        """Validate *stream*'s schema against the declared ``_tag_schema`` / ``_data_schema``.

        Called whenever a new batch is fetched and ``impl.schema()`` returned a
        non-``None`` schema at construction. Raises if the fetched data is
        incompatible with the declared schema.

        Args:
            stream: The newly built stream whose schema is to be validated.

        Raises:
            SchemaInconsistencyError: If the stream's tag or data schema is
                incompatible with the declared schemas.
        """
        actual_tag_schema, actual_data_schema = stream.output_schema()
        if self._tag_schema is not None:
            _assert_schema_match(
                "tag", self._tag_schema, actual_tag_schema, self.source_id
            )
        if self._data_schema is not None:
            _assert_schema_match(
                "data", self._data_schema, actual_data_schema, self.source_id
            )

    def _validate_combining_schemas(
        self, existing: ArrowTableStream, new_stream: ArrowTableStream
    ) -> None:
        """Validate that *new_stream*'s schema is compatible with *existing*.

        Checks that both streams have identical user-facing column sets and
        that all shared column types match exactly.

        Args:
            existing: The currently accumulated stream.
            new_stream: The newly fetched stream to be appended.

        Raises:
            SchemaInconsistencyError: If column sets differ or any column type has
                changed between batches.
        """
        old_tag_keys, old_data_keys = existing.keys()
        new_tag_keys, new_data_keys = new_stream.keys()

        old_cols = set(old_tag_keys) | set(old_data_keys)
        new_cols = set(new_tag_keys) | set(new_data_keys)

        if old_cols != new_cols:
            added = sorted(new_cols - old_cols)
            removed = sorted(old_cols - new_cols)
            raise SchemaInconsistencyError(
                f"PollingSource {self.source_id!r}: schema mismatch between batches — "
                f"added: {added!r}, removed: {removed!r}"
            )

        old_tag_schema, old_data_schema = existing.output_schema()
        new_tag_schema, new_data_schema = new_stream.output_schema()
        _assert_schema_match("tag", old_tag_schema, new_tag_schema, self.source_id)
        _assert_schema_match("data", old_data_schema, new_data_schema, self.source_id)

    def _combine(
        self, existing: ArrowTableStream, new_stream: ArrowTableStream
    ) -> ArrowTableStream:
        """Validate schemas then append *new_stream* rows to *existing*.

        Args:
            existing: The currently accumulated stream.
            new_stream: The newly fetched stream to be appended.

        Returns:
            A new ``ArrowTableStream`` containing rows from both streams.

        Raises:
            SchemaInconsistencyError: If the schemas are incompatible (see
                ``_validate_combining_schemas``).
        """
        self._validate_combining_schemas(existing, new_stream)

        combined = pa.concat_tables(
            [
                existing.as_table(columns=_STREAM_COMBINE_COLUMNS),
                new_stream.as_table(columns=_STREAM_COMBINE_COLUMNS),
            ],
            promote_options="default",
        )
        return ArrowTableStream._from_derived_table(
            table=validate_source_table(combined),
            tag_columns=self._tag_columns,
            data_tags=self._data_tags,
        )

    def _mark_new_rows(self, committed: ArrowTableStream | None) -> bool:
        """Move the modified time to now if the batch just committed holds rows.

        Developer, November 14, 2026 (ITL-1102): "polling source should update its
        modified time the moment it finds more data compared to the last time". The
        time is the moment the rows were found, never the cursor's ``modified_at``: rows
        written before a downstream node's last run but fetched after it must still
        make that node stale. A fetch that returned no rows moves nothing.

        Args:
            committed: The batch this source just committed, or ``None`` for none.

        Returns:
            Whether the batch held rows (and the time moved).
        """
        if committed is None or committed.as_table().num_rows == 0:
            return False
        self._update_modified_time()
        return True

    @override
    def check_for_new_data(self) -> bool:
        """Poll once; take in what the poll finds and move the modified time if it has rows.

        The start-of-run check (ITL-1102): one poll, and a fetch when the poll reports
        new data, as one synchronous read does (the first check fetches unconditionally;
        with ``stop_when_idle`` it repeats until a poll finds no new rows).
        A poll or fetch that raises propagates: the run warns and goes on with the rows
        already polled, and the cursor, rows and modified time stay as they were.

        Returns:
            ``True`` if a batch with at least one row was committed.
        """
        return self._sync_poll_and_commit()

    # -------------------------------------------------------------------------
    # Async mode — full polling loop
    # -------------------------------------------------------------------------

    async def _close_backend(self) -> None:
        """Close the backend and release the shutdown reservation, if held."""
        try:
            logger.debug("PollingSource %r: calling impl.close()", self.source_id)
            await self._impl.close()
            logger.info("PollingSource %r: closed.", self.source_id)
        finally:
            if self._polling_config.stop_when_idle:
                with self._idle_shutdown.lock:
                    self._idle_shutdown.closing = False

    async def async_iter_data(self):
        """Async generator that continuously emits (tag, data) pairs.

        Uses a per-iterator ``local_batch_idx`` to track the next position in
        the append-only ``_batches`` list. A drain step at the top of each
        loop iteration yields any newly committed batches (including those
        committed by concurrent sync callers) before sleeping.

        The optimistic lock protocol — snapshot cursor (brief lock) → poll and
        fetch with no lock held → commit only if cursor unchanged (brief lock)
        — prevents TOCTOU races without ever holding ``_state_lock`` across an
        ``await``.

        With ``stop_when_idle``, the last reader closes the backend when an
        async iterator has exited. An idle exit also drains rows committed by
        any sync reads still in progress.
        """
        # local_batch_idx tracks the next _batches index to yield.
        # Starting at 0 means the first drain covers any pre-existing batches
        # (the pre-seed case from the old implementation).
        local_batch_idx = 0

        cfg = self._polling_config
        loop = asyncio.get_running_loop()
        start_time = loop.time()
        deadline = start_time + cfg.duration if cfg.duration > 0 else float("inf")
        next_tick = start_time
        consecutive_misses = 0
        consecutive_errors = 0
        stopped_at_idle = False

        logger.info(
            "PollingSource %r starting (interval=%.2fs, duration=%.1fs)",
            self.source_id,
            cfg.interval,
            cfg.duration,
        )

        shutdown = self._idle_shutdown
        if cfg.stop_when_idle:
            shutdown.begin_read(sync=False)
        try:
            while True:
                # ── 1. Drain: yield any batches not yet emitted ──────────────
                # Covers pre-existing rows on first iteration AND rows committed
                # by concurrent sync callers while this iterator was polling.
                while local_batch_idx < len(self._batches):
                    for item in self._batches[local_batch_idx].iter_data():
                        yield item
                    local_batch_idx += 1

                # ── 2. Sleep to next scheduled tick ──────────────────────────
                remaining_wait = min(next_tick, deadline) - loop.time()
                if remaining_wait > 0:
                    await asyncio.sleep(remaining_wait)
                if loop.time() >= deadline:
                    logger.info(
                        "PollingSource %r: duration limit (%.1fs) reached. "
                        "Terminating source.",
                        self.source_id,
                        cfg.duration,
                    )
                    break

                # ── 3. Poll + fetch + commit (optimistic lock) ───────────────
                found_rows = False
                new_stream: ArrowTableStream | None = None
                try:
                    # Brief lock: snapshot cursor only.
                    with self._state_lock:
                        cursor_snapshot = self._cursor

                    # Poll — no lock held across await.
                    has_new = await self._impl.poll(cursor=cursor_snapshot)

                    if has_new:
                        logger.debug(
                            "PollingSource %r: new data detected, fetching",
                            self.source_id,
                        )
                        # Fetch — no lock held across await.
                        new_cursor, data = await self._impl.fetch(
                            cursor=cursor_snapshot
                        )
                        new_stream = self._try_build_stream(data)

                        if new_stream is not None:
                            if (
                                self._tag_schema is not None
                                or self._data_schema is not None
                            ):
                                self._validate_against_declared_schemas(new_stream)
                            if self._batches:
                                self._validate_combining_schemas(
                                    self._batches[0], new_stream
                                )

                        # Brief lock: check cursor then commit atomically.
                        committed = False
                        kept: ArrowTableStream | None = None
                        with self._state_lock:
                            if self._cursor == cursor_snapshot:
                                if new_stream is not None:
                                    kept = self._commit_batch(new_stream)
                                self._cursor = new_cursor
                                committed = True
                            # else: sync caller already advanced cursor —
                            # their batch is in _batches; drain step above
                            # will yield it at the top of the next iteration.

                        if committed:
                            _ = self._mark_new_rows(kept)
                            if logger.isEnabledFor(logging.DEBUG):
                                emitted_count = (
                                    kept.as_table().num_rows if kept is not None else 0
                                )
                                logger.debug(
                                    "PollingSource %r: committed %d row(s)",
                                    self.source_id,
                                    emitted_count,
                                )
                    else:
                        logger.debug(
                            "PollingSource %r: poll returned no new data",
                            self.source_id,
                        )

                    consecutive_errors = 0
                    found_rows = (
                        new_stream is not None and new_stream.as_table().num_rows > 0
                    )

                except asyncio.CancelledError:
                    raise

                except CursorInvalidatedError:
                    logger.error(
                        "PollingSource %r: cursor invalidated — previous state cannot "
                        "be reconciled with already-emitted rows. Terminating source.",
                        self.source_id,
                    )
                    raise

                except InputValidationError:
                    # Schema mismatches are not transient — propagate immediately.
                    raise

                except Exception as e:
                    consecutive_errors += 1
                    backoff = cfg.error_backoff_base * 2 ** (consecutive_errors - 1)
                    logger.error(
                        "PollingSource %r: poll/fetch error (consecutive=%d, "
                        "backoff=%.1fs): %s",
                        self.source_id,
                        consecutive_errors,
                        backoff,
                        e,
                    )
                    if consecutive_errors >= cfg.max_consecutive_errors:
                        logger.error(
                            "PollingSource %r: max consecutive errors (%d) reached. "
                            "Terminating source.",
                            self.source_id,
                            cfg.max_consecutive_errors,
                        )
                        break
                    await asyncio.sleep(min(backoff, deadline - loop.time()))
                    continue  # retry — do not advance next_tick

                # ── 3b. Idle check (``stop_when_idle``, ITL-2253) ────────────
                # A poll that found nothing new ends a finite source; rows a
                # concurrent sync caller committed are yielded by the final
                # drain below.
                if cfg.stop_when_idle and not found_rows:
                    stopped_at_idle = True
                    logger.info(
                        "PollingSource %r: no new rows and stop_when_idle is set. "
                        "Terminating source.",
                        self.source_id,
                    )
                    break

                # ── 4. Tick advancement (start-to-start) ─────────────────────
                now = loop.time()
                intervals_consumed = floor((now - next_tick) / cfg.interval)
                if intervals_consumed > 0:
                    consecutive_misses += intervals_consumed
                    logger.warning(
                        "PollingSource %r: tick overrun — consumed %d interval(s) "
                        "(consecutive_misses=%d/%d)",
                        self.source_id,
                        intervals_consumed,
                        consecutive_misses,
                        cfg.max_missed_intervals,
                    )
                    if consecutive_misses >= cfg.max_missed_intervals:
                        logger.error(
                            "PollingSource %r: overrun threshold exceeded. "
                            "Terminating source.",
                            self.source_id,
                        )
                        break
                else:
                    consecutive_misses = 0
                next_tick += (intervals_consumed + 1) * cfg.interval

            # ── Final drain ───────────────────────────────────────────────────
            # Yield any batch committed in the last iteration before a
            # duration/overrun/max-errors/idle break.  CancelledError and fatal
            # raises skip this intentionally — their consumers will not read
            # further items.
            while local_batch_idx < len(self._batches):
                for item in self._batches[local_batch_idx].iter_data():
                    yield item
                local_batch_idx += 1

        except asyncio.CancelledError:
            logger.info(
                "PollingSource %r: cancelled — shutting down cleanly.",
                self.source_id,
            )

        finally:
            if not cfg.stop_when_idle or shutdown.finish_read(
                sync=False, stopped_at_idle=stopped_at_idle
            ):
                await _close_completely(self._close_backend)

        if stopped_at_idle:
            # Include batches committed by sync readers during idle shutdown.
            with shutdown.lock:
                sync_reads_done = shutdown.sync_reads_done
            if sync_reads_done is not None:
                await asyncio.shield(asyncio.wrap_future(sync_reads_done))
            for batch_idx in range(local_batch_idx, len(self._batches)):
                for item in self._batches[batch_idx].iter_data():
                    yield item


def _saved_condition(config: Mapping[str, Any]) -> Condition | None:
    """Return the restriction a saved ``PollingSource`` config holds, if any.

    An omitted ``where`` is no restriction. A present one must be what ``to_config``
    writes: a mapping that decodes to a condition of at least one column. Anything
    else is refused, never read as no restriction, so a malformed config cannot open
    as a source that reads every row.

    Args:
        config: The saved source config.

    Returns:
        The saved condition, or ``None`` when the config holds no ``where``.

    Raises:
        ValueError: If ``where`` is present but is not a mapping, or decodes to a
            condition without any column.
    """
    if "where" not in config:
        return None
    saved = config["where"]
    if not isinstance(saved, Mapping):
        raise ValueError(
            "a saved PollingSource restriction ('where') must be a saved condition "
            f"mapping; got {type(saved).__name__} {saved!r}"
        )
    condition = Condition.from_config(cast("Mapping[str, object]", saved))
    if condition.is_empty:
        raise ValueError(
            "a saved PollingSource restriction ('where') must name at least one "
            f"column; got {dict(saved)!r}"
        )
    return condition
