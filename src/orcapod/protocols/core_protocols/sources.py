from __future__ import annotations

from collections.abc import Collection, Iterator, Sequence
from typing import TYPE_CHECKING, Any, Protocol, TypeVar, runtime_checkable

from orcapod.protocols.core_protocols.streams import StreamProtocol
from orcapod.types import ColumnConfig, Condition, Cursor

T = TypeVar("T")

if TYPE_CHECKING:
    import pyarrow as pa
    from polars._typing import FrameInitTypes

    from orcapod.protocols.database_protocols import DatabaseRegistryProtocol
    from orcapod.types import Schema


@runtime_checkable
class SourceProtocol(StreamProtocol, Protocol):
    """
    Protocol for root sources — streams with no upstream dependencies that
    expose provenance identity.

    A SourceProtocol is a StreamProtocol where:
    - ``source`` is always ``None`` (no upstream pod)
    - ``upstreams`` is always empty
    - ``source_id`` provides a canonical name for registry and provenance
    - ``condition`` and ``row_limit`` state the source's restriction (ITL-1218):
      which of its rows it reads. A restriction is part of no identity, schema or
      saved hash. Only sources answer them for now; ``StreamProtocol`` gets them
      when restrictions reach general streams (ITL-1219). The name ``limit`` is kept
      for the planned method ``source.limit(n)``, the counterpart of ``where()``
      (ITL-1219).
    """

    @property
    def source_id(self) -> str: ...

    @property
    def condition(self) -> Condition:
        """The row conditions the source reads under: the empty ``Condition`` when
        it reads every row."""
        ...

    @property
    def row_limit(self) -> int | None:
        """The most rows the source reads, or ``None`` for no limit."""
        ...

    def projected_table(
        self,
        data_columns: Collection[str],
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
    ) -> pa.Table | None:
        """The source's table read with only the columns ``data_columns`` needs.

        ``as_table(columns=columns)`` without the data columns (other than tags)
        not in ``data_columns`` and their source-info columns, or ``None`` when the
        source is read whole. An execution detail asked by a column selection on
        the source (ITL-1776): it changes no identity, schema or record id.
        """
        ...

    def projected_batch_streams(
        self, data_columns: Collection[str]
    ) -> Iterator[StreamProtocol] | None:
        """This source's rows in batches without the data columns not in
        ``data_columns``, or ``None`` when this kind reads every column.

        A job's async route sends a source node's rows from them, one batch held at a
        time, as it sends a whole read's (ITL-1798).
        """
        ...

    def snapshot_batch_streams(self) -> Iterator[StreamProtocol] | None:
        """This source's whole rows as streams of record batches, read as they are asked
        for, or ``None`` when this kind has no per-batch snapshot read.

        A kind that reads a fixed snapshot in batches (``SpiralDBTableSource``: one
        pinned version, scanned once) hands on the streams its ``async_iter_data``
        reads its rows from, in order. A job's async route sends a source node's rows
        from them, a record batch per stream, as they are read (ITL-1347, stage 5a).
        Every source kind answers for itself, a wrapper too: a wrapper answers
        ``None`` unless it reads in batches itself, never by asking what it wraps.
        """
        ...

    def pinned_snapshot(self) -> SourceProtocol | None:
        """A source that reads this source's current version, whatever a later check
        pins, or ``None`` when this kind cannot keep a version.

        A job reads a source node's source with fewer columns (``projected_table``)
        only from such a snapshot, and reads its whole rows, when asked, from the same
        snapshot: both are of the version the run used (ITL-1798).
        """
        ...

    def restricted_to_keys(
        self, columns: Sequence[str], rows: Collection[tuple[object, ...]]
    ) -> SourceProtocol | None:
        """A source that reads only this source's rows whose ``columns`` hold one of
        ``rows``, or ``None`` when this kind cannot read fewer rows that way.

        Asked by a job for the larger input of a join (ITL-2256): the join's other
        input gives the key tuples a row must have to be matched, and the job reads
        only those rows for the join. Each tuple holds one value per column, in the
        order of ``columns``. The rows read are rows of this source, unchanged (values,
        record ids, system tags, source info tokens); the restriction is an execution
        detail, in no hash, saved config, ``condition`` or run summary. A kind answers
        only when every row it reads keeps its record id under the restriction (key
        columns, never the position) and it preserves the original read's row bounds.
        """
        ...

    def to_config(
        self, db_registry: DatabaseRegistryProtocol | None = None
    ) -> dict[str, Any]:
        """Serialize source configuration to a JSON-compatible dict.

        Args:
            db_registry: Optional registry for deduplicating embedded database
                configs at save time.  Sources that do not embed database
                references ignore this parameter.
        """
        ...

    @classmethod
    def from_config(
        cls,
        config: dict[str, Any],
        db_registry: DatabaseRegistryProtocol | None = None,
    ) -> SourceProtocol:
        """Reconstruct a source instance from a config dict.

        Args:
            config: Dict as produced by ``to_config``.
            db_registry: Optional registry for resolving embedded database
                config keys at load time.  Sources that do not embed database
                references ignore this parameter.
        """
        ...


@runtime_checkable
class DynamicSourceProtocol(Protocol[T]):
    """User-supplied protocol for a polling data source.

    Implementations provide seven required methods. The framework handles
    scheduling, cursor tracking, cache management, error handling, and
    lifecycle; the implementation supplies identity information,
    serialization, schema declaration, and the core async data-access trio.

    Type parameter ``T`` is the cursor value type (e.g. ``datetime``, ``int``,
    ``str``).

    Cursor contract:
        ``poll()`` returns ``True`` if new data is available since the given
        cursor, ``False`` otherwise. Cursor advancement is tied to data
        reading — ``fetch()`` returns a ``(new_cursor, data)`` tuple, and the
        framework advances the cursor only after a successful fetch.

    Full-state invalidation:
        Raise ``CursorInvalidatedError`` from ``poll()`` or ``fetch()`` when
        previous state is no longer valid. This is a terminal condition —
        ``PollingSource`` will close its channel cleanly.

    ``schema()`` method:
        ``schema()`` returns a Python ``Schema`` mapping column names to Python
        types, a ``pa.Schema`` specifying exact Arrow types, or ``None`` if the
        schema is not known ahead of time::

            def schema(self) -> Schema | None:
                return Schema({"id": int, "val": float, "label": str})

        When ``schema()`` returns a declaration, ``PollingSource`` can report its
        tag and data schemas without fetching. Columns in ``tag_columns``
        appear in both schemas unless kept plain by ``tag_only_columns``.
        When ``schema()`` returns ``None``, the schema is inferred from the first
        non-empty batch returned by ``fetch()``.

    Example::

        class MyDBSource:
            def __init__(self, db):
                self._db = db

            def identity(self):
                return ("MyDBSource", self._db.url)

            def to_config(self):
                return {"url": self._db.url}

            @classmethod
            def from_config(cls, config):
                return cls(connect(config["url"]))

            def schema(self):
                return Schema({"row_id": int, "value": float, "label": str})

            async def poll(
                self, cursor: Cursor[datetime] | None = None
            ) -> bool:
                latest = await self._db.latest_modified_at()
                return cursor is None or latest > cursor.value

            async def fetch(
                self, cursor: Cursor[datetime] | None = None
            ) -> tuple[Cursor[datetime], pl.DataFrame]:
                since = cursor.value if cursor else None
                df = await self._db.fetch_rows_since(since)
                latest = await self._db.latest_modified_at()
                return Cursor(value=latest, modified_at=latest), df

            async def close(self) -> None:
                await self._db.disconnect()
    """

    def identity(self) -> Any:
        """Return an implementation-defined identity value for this source.

        The value must be consistent across invocations for the same logical
        source (same database, same feed, etc.). It is used by ``PollingSource``
        to establish a stable ``source_id`` and to contribute to the pipeline
        identity hash.

        Returns:
            Any hashable value that uniquely identifies this source. Typical
            choices are a string (e.g. the source URL or name), a tuple, or
            a UUID.
        """
        ...

    def to_config(self) -> dict[str, Any] | None:
        """Serialize implementation state to a JSON-compatible dict.

        Called by ``PollingSource.to_config`` to capture implementation-specific
        configuration. Return ``None`` if this implementation cannot be
        serialized (e.g. it holds live connections with no stable config).

        Returns:
            A dict suitable for passing to ``from_config``, or ``None`` if
            not serializable.
        """
        ...

    @classmethod
    def from_config(cls, config: dict[str, Any]) -> DynamicSourceProtocol[T]:
        """Reconstruct an instance from a config dict.

        Called by ``PollingSource.from_config`` when ``to_config`` previously
        returned a non-``None`` dict. The dict is the same one produced by
        ``to_config`` for this class.

        Args:
            config: Dict as produced by ``to_config``.

        Returns:
            A new instance of this class.
        """
        ...

    async def poll(self, cursor: Cursor[T] | None = None) -> bool:
        """Check whether new data is available.

        Args:
            cursor: The framework's current cursor position, or ``None`` on
                the first call.

        Returns:
            ``True`` if new data is available since *cursor*, ``False`` if
            nothing has changed.

        Raises:
            CursorInvalidatedError: If previous state is no longer valid.
        """
        ...

    async def fetch(
        self, cursor: Cursor[T] | None = None
    ) -> tuple[Cursor[T], FrameInitTypes]:
        """Fetch data from the given cursor position onward.

        Called only when ``poll()`` has returned ``True``. Returns both the
        new cursor position and the data so cursor advancement is always
        tied to a successful read.

        Args:
            cursor: The current cursor position, or ``None`` on the first
                call. Implementations that cannot filter by cursor may ignore
                this and return full state.

        Returns:
            A tuple ``(new_cursor, data)`` where *data* is anything accepted
            by ``pl.DataFrame()`` — polars DataFrame, pandas DataFrame,
            PyArrow Table, dict, list, etc.

        Raises:
            CursorInvalidatedError: If previous state is no longer valid.
        """
        ...

    async def close(self) -> None:
        """Release resources held by this source.

        Called on every termination path: normal duration expiry, pipeline
        cancellation, max error threshold exceeded, or
        ``CursorInvalidatedError``. The framework guarantees ``close()`` is
        awaited before the output channel is closed.
        """
        ...

    def schema(self) -> "Schema | pa.Schema | None":
        """Return the unified column schema for this source, or ``None``.

        When non-``None``, ``PollingSource`` uses this as the declared schema
        and splits it into tag columns (based on the ``tag_columns`` argument)
        and data columns — no schema-inference fetch is needed upfront.

        The declared schema fixes the source's identity (ITL-640): a Python
        ``Schema`` means the one Arrow type the data context converts each Python
        type to (``int`` is ``int64``, ``datetime`` is ``timestamp[us, tz=UTC]``),
        and a ``pa.Schema`` means exactly its Arrow types. A fetched batch whose
        Arrow types differ is refused before it is committed.

        When ``None``, the schema is inferred from the first non-empty batch
        returned by ``fetch()``.

        A declared schema must include all columns that ``fetch()`` will
        produce, including all columns named in ``tag_columns``. Returning a
        schema that omits a declared tag column raises ``ValueError`` at
        ``PollingSource`` construction time.

        Returns:
            A flat ``Schema`` mapping column names to Python types, or a
            ``pa.Schema``, covering all columns (both tag and data), or ``None`` if
            the schema is not known ahead of time.

        Example::

            def schema(self) -> Schema | None:
                return Schema({"row_id": int, "value": float, "label": str})
        """
        ...
