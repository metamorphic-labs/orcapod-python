"""The tables of a writable SpiralDB database, one dataset's (ITL-1840).

What ``ConnectorArrowDatabase`` does with the tables of a writable SpiralDB database,
``SpiralDBKeyedConnector(..., writable=True)`` (public and provisional in 0.4.0, ITL-1844).
The design is ``docs/dev/specs/itl-1446-round2-spiral-sdk.md`` (PR 588), section 2,
carried from PR 595 onto ``main``'s database structure.

- A table's name is computed from its full record path (``spiraldb_keyed.identity``); a
  table is found by opening that name. In a write scope, a name the run's listing of
  the dataset does not show is absent without an open (ITL-1899): the listing is updated
  as the run creates and writes tables.
- Its metadata holds its identity record and its manifest (``spiral_database_codec``):
the record
  path, layout, data context, and the logical schema with the stored names. They are
  written in one upsert before its first rows.
- A table under the name that records another path or format, or holds rows without a
  record, is refused (``SpiralTableCollisionError``). A table with no rows (a
  creation that stopped before its first rows) is new to any first writer.
- Rows are encoded on write and decoded on read by the codec; a read gives the logical
  columns, logical types live.
- Which of a set of record ids a table holds is answered by one read of the key column
  alone and a set intersection (``existing_record_ids``): never by a range of ids, which
  would rely on how the service orders binary values.
- A table is resolved by name until found and checked. Its ID is then used for
  the life of the connection. What a table holding rows records is kept by ID.
- The database's tables are listed by one listing of the dataset, narrowed by name, and
the
  metadata of each candidate (cached by table id): that is how stale layouts are found
  (ITL-954).

One writer process per dataset is assumed (ITL-1899), not checked: every write happens
inside a scope of the dataset (``spiraldb_keyed.write_scope``), a job run's or, for a write
outside a run, one of its own for that call, and at most one scope of a dataset is open
in a process. The scope's ``WriteLock`` (``write_lock``; a no-op by default) is acquired
at its first create or append. A first write still re-reads the table just before
recording it and never overwrites what that read shows, unless this write's own
exclusive create made the table.

With one writer, nothing but the scope writes the dataset, so what it read is kept for
the scope and shared by its connectors (``RunState``, ITL-1899): what each table holding
rows records, the id each name resolved to, the keys each table holds, and the rows of a
whole read of a table until an append to it starts. A table holding rows whose record is
known is opened by id only when a call needs the service (``_LazySnapshot``). All of it is
forgotten when the scope ends.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Collection, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from typing import Any, Protocol, cast

import pyarrow as pa
import pyarrow.compute as pc

import orcapod.databases.spiral_database_codec as codec
import orcapod.databases.spiraldb_keyed.identity as identity
from orcapod.databases.spiraldb_keyed.identity import SpiralTableCollisionError
from orcapod.databases.store_table_names import require_store_path_domain
from orcapod.errors import InputValidationError, SpiralDBWritePermissionError
from orcapod.logical_types.canonical_form import (
    EXTENSION_METADATA_KEY,
    EXTENSION_NAME_KEY,
    declaration_form_field,
    storage_form_field,
)
from orcapod.logical_types.identifier import arrow_type_identifier
from orcapod.system_constants import constants
from orcapod.types import ColumnInfo

DATA_CONTEXT_COLUMN = constants.DATA_CONTEXT_COL
"""The column every stored row's data context is in."""

_HOLDS_ROWS = "orcapod.holds_rows"
logger = logging.getLogger(__name__)


def _sdk_error_message(error: BaseException) -> str | None:
    """Read a message for classification without masking the SDK error."""
    try:
        return str(error)
    except Exception:  # noqa: BLE001  # an unprintable error cannot be classified
        return None


@dataclass
class _Catalog:
    """One run's view of a dataset, updated as the run creates and writes tables.

    Attributes:
        names: The listed tables' names by table id.
        records: The record of each listed table that holds rows, and the table format
            it names, by table id.
        metadata: The metadata read from each listed table of this format that holds
            rows, by table id: what it records never changes once it holds rows.
    """

    names: dict[str, str]
    records: dict[str, tuple[identity.TableRecord, str]] = field(default_factory=dict)
    metadata: dict[str, dict[str, bytes]] = field(default_factory=dict)
    _listed: set[str] = field(init=False, default_factory=set)

    def __post_init__(self) -> None:
        self._listed.update(self.names.values())

    def add(self, table_id: str, table_name: str) -> None:
        """List a table the run created or wrote (kept when listed already)."""
        if table_id not in self.names:
            self.names[table_id] = table_name
            self._listed.add(table_name)

    def shows_absent(self, table_name: str) -> bool:
        """Whether no listed table has this name."""
        return table_name not in self._listed


KEPT_ROWS_BUDGET_BYTES = 256 * 1024 * 1024
"""The most bytes (``pa.Table.nbytes``) of whole reads a scope keeps (ITL-1899): a read that does not fit is not kept, and the oldest kept reads are dropped
to make room. A dropped read is read again from the service when needed, so the budget
changes no result, only how often a table is read."""


active_run_states: ContextVar[frozenset[RunState]] = ContextVar(
    "spiraldb_active_run_states", default=frozenset()
)
"""The write scopes visible to work in the current execution context."""


@dataclass(eq=False)
class RunState:
    """A scope's state for one dataset (``spiraldb_keyed.write_scope``), shared by the
    dataset's connectors in the scope: the write lock's acquisition, the key index, the
    catalog and the kept reads. It holds only while the scope's process is the
    dataset's one writer (the single-writer assumption, ITL-1899).

    Every connector the scope attached it to reads and updates it under ``lock``, from
    whichever thread it is called on: a write from any thread in the scope is seen by
    every later lookup of the scope.

    Attributes:
        acquire_lock: Acquires the scope's write lock, on first use only. Returns
            whether it acquired a shared ``WriteLock`` and forgot the scope's reads:
            a write judged before then is judged again (ITL-2257).
        lock: Guards the key index and the catalog, and serializes writes.
        keys_by_table: The keys each table holds, by table id. A first append keeps
            its Arrow key column. The first lookup builds a set from that column,
            kept rows or a current snapshot. Later appends update the set.
        table_ids: The id of the table under each name that ``holds_record_id`` has
            looked up, ``None`` for a name that held no rows then: updated by every
            committed append, forgotten by a failed one.
        catalog: The dataset's listing, loaded on first use and updated by every
            committed append. A failed append lists its table unjudged since it may
            hold rows. The catalog is ``None`` until a listing succeeds.
        catalog_attempted: Whether a listing has already been attempted in the scope.
        commits: Counts every append's start and its end (odd while one is in
            flight): a snapshot opened at an even count equal to the count now holds
            every append the scope's connectors made. ``forget_reads`` moves it on
            (never back), so no snapshot opened before it is current after it.
        rows_by_table: The stored rows of each table a read of the run read whole
            (oldest first, within ``KEPT_ROWS_BUDGET_BYTES``),
            by table id, as the service returned them: kept only from a snapshot that
            held every append of the run, and dropped when an append to the table
            starts (ITL-1899), so a read from here is what a fresh read would give.
        found_by_id: What each table holding rows records, by table id, shared by
            the scope's connectors (a table's key, record and manifest never change once
            it holds rows).
        ids_by_name: The table id each name was resolved to in the run.
    """

    acquire_lock: Callable[[], bool]
    lock: threading.RLock = field(default_factory=threading.RLock)
    keys_by_table: dict[str, set[bytes] | pa.ChunkedArray[Any]] = field(
        default_factory=dict
    )
    table_ids: dict[str, str | None] = field(default_factory=dict)
    catalog: _Catalog | None = None
    catalog_attempted: bool = False
    commits: int = 0
    rows_by_table: dict[str, pa.Table] = field(default_factory=dict)
    found_by_id: dict[str, _Found] = field(default_factory=dict)
    ids_by_name: dict[str, str] = field(default_factory=dict)

    def get_catalog(
        self, listing: Callable[[], dict[str, str]], *, required: bool = False
    ) -> _Catalog | None:
        """List tables on first use. An explicit listing can retry a failed preload."""
        with self.lock:
            if self.catalog is None and (required or not self.catalog_attempted):
                self.catalog_attempted = True
                try:
                    self.catalog = _Catalog(listing())
                except Exception:  # noqa: BLE001  # ordinary lookups can fall back to a name
                    if required:
                        raise
            return self.catalog

    def forget_reads(self) -> None:
        """Forget everything the scope read (``RunState`` attributes): the key index,
        the catalog, the rows read and what the tables record."""
        with self.lock:
            self.keys_by_table.clear()
            self.table_ids.clear()
            self.catalog = None
            self.catalog_attempted = False
            # Never reset: a read whose snapshot was opened before now, and that ends
            # after, must not be taken for current (``_snapshot_is_current``). Two
            # keep the count even, as with no append in flight.
            self.commits += 2
            self.rows_by_table.clear()
            self.found_by_id.clear()
            self.ids_by_name.clear()


class _Scan(Protocol):
    """The part of spiral-sdk's scan the database uses."""

    def to_table(self) -> pa.Table:
        """The rows the scan reads, as one Arrow table."""
        ...


class _KeyedTable(Protocol):
    """The part of spiral-sdk's ``KeyedTable`` the database uses."""

    @property
    def resource_id(self) -> str: ...

    @property
    def version_id(self) -> str: ...

    @property
    def key_columns(self) -> tuple[str, ...]: ...

    def schema(self) -> pa.Schema: ...

    def get_metadata(self) -> dict[str, bytes]:
        """The table's metadata entries, as stored."""
        ...

    def set_metadata(self, metadata: dict[str, bytes]) -> None:
        """Record metadata entries (an upsert of the given keys)."""
        ...

    def scan(
        self,
        columns: list[str] | None = None,
        *,
        filter: Any = None,  # pyright: ignore[reportExplicitAny]  # an SDK expression
        limit: int | None = None,
    ) -> _Scan:
        """A read of the table's current snapshot: only ``columns`` when given (every
        column otherwise), the rows ``filter`` keeps, at most ``limit`` rows."""
        ...

    def append(self, data: pa.Table) -> _KeyedTable:
        """Write rows; a row whose key the table holds replaces that row. The returned
        table is not used: the database opens the table by name again."""
        ...


@dataclass(frozen=True)
class _Found:
    """A database table that holds rows, with what its metadata records.

    Attributes:
        table_id: SpiralDB's id of the table.
        record: Its identity record.
        manifest: Its manifest.
    """

    table_id: str
    record: identity.TableRecord
    manifest: codec.TableManifest


@dataclass(frozen=True)
class _Opened:
    """A database table found under its name now: what it records, and the snapshot it
    was opened as (every read and write of the call goes through that snapshot).

    Attributes:
        found: What the table records.
        table: The snapshot opened under the name.
    """

    found: _Found
    table: _KeyedTable


class _LazySnapshot:
    """A table resolved to its id, opened by id at its first use (ITL-1899).

    Used in a write scope for a table that holds rows and whose record is known:
    an operation that answers from the run's key index or rows read opens nothing. A
    snapshot opened at its first use is at least as recent as one opened when the table
    was judged, so it holds every append the judgment's snapshot held.

    Args:
        table_id: The table's id.
        open_by_id: Opens a table by id.
    """

    def __init__(self, table_id: str, open_by_id: Callable[[str], _KeyedTable]) -> None:
        self._table_id: str = table_id
        self._open_by_id: Callable[[str], _KeyedTable] = open_by_id
        self._opened: _KeyedTable | None = None

    def open(self) -> _KeyedTable:
        """Return the SDK snapshot, opening it by ID on first use."""
        if self._opened is None:
            self._opened = self._open_by_id(self._table_id)
        return self._opened

    @property
    def resource_id(self) -> str:
        """Return the known table ID without opening the snapshot."""
        return self._table_id

    @property
    def version_id(self) -> str:
        """Return the version of the snapshot, opening it on first use."""
        return self.open().version_id

    @property
    def key_columns(self) -> tuple[str, ...]:
        """Return the key columns, opening the snapshot on first use."""
        return self.open().key_columns

    def schema(self) -> pa.Schema:
        """Return the schema, opening the snapshot on first use."""
        return self.open().schema()

    def get_metadata(self) -> dict[str, bytes]:
        """The table's metadata entries, as stored."""
        return self.open().get_metadata()

    def set_metadata(self, metadata: dict[str, bytes]) -> None:
        """Record metadata entries (an upsert of the given keys)."""
        self.open().set_metadata(metadata)

    def scan(
        self,
        columns: list[str] | None = None,
        *,
        filter: Any = None,  # pyright: ignore[reportExplicitAny]  # an SDK expression
        limit: int | None = None,
    ) -> _Scan:
        """A read of the snapshot (``_KeyedTable.scan``)."""
        return self.open().scan(columns, filter=filter, limit=limit)

    def append(self, data: pa.Table) -> _KeyedTable:
        """Write rows (``_KeyedTable.append``)."""
        return self.open().append(data)


_Seen = tuple[str, object]
"""What a table recorded when judged: ``("none", None)``, ``("manifest", manifest)``, or
``("unreadable", header bytes)`` for a manifest that cannot be decoded (never equal to
anything: ``_same_seen``)."""


@dataclass(frozen=True)
class _New:
    """A database table found under its name with no rows yet: new to any first writer.

    Attributes:
        seen: What it recorded when it was judged (``_seen_manifest``): its first write
            records it only as it was then.
        record: The identity record it held when it was judged, if any: compared with
            ``seen`` before the first write records over it.
    """

    seen: _Seen
    record: identity.TableRecord | None


_Judgment = _Opened | _New | None
"""What a name was judged: a table with rows, a table with none, or no table."""


class SpiralDBTables:
    """The database tables of one SpiralDB dataset.

    Every keyed table is opened or created through the connector's callables, never
    through the SDK client here: the connector owns every call that opens a keyed table
    (spiral-sdk's keyed-table deprecation is ignored for its own calls only).

    Args:
        sdk: The spiral-sdk module (its error class).
        project_id: The project.
        dataset: The dataset.
        open_table: Opens a keyed table by name; ``None`` when there is none.
        open_table_by_id: Opens a keyed table by its id.
        create_table: Creates a keyed table in the dataset, by name and key schema,
            and returns it.
        list_tables: Lists the dataset's keyed tables: names by table id.
        service_call: A context that notes on a failing SDK call what it was doing.
        one_call_scope: Opens a scope for a direct write. Pass ``True`` to join the
            enclosing invocation's scope when it has one.
    """

    def __init__(
        self,
        sdk: Any,  # pyright: ignore[reportExplicitAny]  # the optional spiral-sdk module
        project_id: str,
        dataset: str,
        open_table: Callable[[str], _KeyedTable | None],
        open_table_by_id: Callable[[str], _KeyedTable],
        create_table: Callable[[str, pa.Schema], _KeyedTable],
        list_tables: Callable[[], dict[str, str]],
        service_call: Callable[[str], AbstractContextManager[None]],
        one_call_scope: Callable[[bool], AbstractContextManager[None]],
    ) -> None:
        self._sdk: Any = sdk  # pyright: ignore[reportExplicitAny]
        self._project_id: str = project_id
        self._dataset: str = dataset
        self._open_table: Callable[[str], _KeyedTable | None] = open_table
        self._open_table_by_id: Callable[[str], _KeyedTable] = open_table_by_id
        self._create_table: Callable[[str, pa.Schema], _KeyedTable] = create_table
        self._list_tables: Callable[[], dict[str, str]] = list_tables
        self._service_call: Callable[[str], AbstractContextManager[None]] = service_call
        # Opens a scope of these tables alone, for a write outside a run.
        self._one_call_scope: Callable[[bool], AbstractContextManager[None]] = (
            one_call_scope
        )
        self._paths: dict[str, tuple[str, ...]] = {}
        self._ids_by_name: dict[str, str] = {}
        # What a table that holds rows records, by its id: a table's key, record and
        # manifest never change once it holds rows.
        self._found_by_id: dict[str, _Found] = {}
        # The record of a listed table that holds rows and the table format it names,
        # by its id (a table that holds rows never loses them).
        self._records_by_id: dict[str, tuple[identity.TableRecord, str]] = {}
        # Within one public operation (``operation``): what each name was judged, its
        # name opened once and its handle reused. Empty outside an operation.
        # Kept per thread: an operation is one thread's call, and no other operation
        # can change what this one judged (a table with no rows stays one, and what it
        # recorded stays what its first write compares with).
        self._now: threading.local = threading.local()
        # The state of the scope these tables are written in
        # (``spiraldb_keyed.write_scope``); ``None`` outside one.
        self._attached_run: RunState | None = None

    key_column: str = codec.KEY_COLUMN
    """The key column of every database table."""

    def unstorable_column_reason(
        self, name: str, arrow_type: pa.DataType, primary_key: bool
    ) -> str | None:
        """Why the codec cannot keep a column.

        Args:
            name: The column's name.
            arrow_type: Its Arrow type.
            primary_key: Whether it is the record id column.

        Returns:
            The reason, or ``None`` when the codec keeps it.
        """
        if primary_key:
            if name == codec.KEY_COLUMN and pa.types.is_large_binary(arrow_type):
                return None
            return f"a database table's key is {codec.KEY_COLUMN!r}, large_binary"
        key = pa.field(codec.KEY_COLUMN, pa.large_binary(), nullable=False)
        try:
            _ = codec.logical_schema(pa.schema([pa.field(name, arrow_type), key]))
        except codec.UnstorableInSpiralError as exc:
            return str(exc)
        return None

    def data_context(self, records: pa.Table) -> str:
        """Return the one data context of rows to store (``_one_data_context``).

        Args:
            records: The rows.

        Returns:
            Their data context key.

        Raises:
            ValueError: If the rows hold no data context column, a null or several
                values in it.
            InputValidationError: If the data context is not one this Orcapod has.
        """
        return _one_data_context(records)

    def validate(self, records: pa.Table, table_name: str | None) -> None:
        """Check rows to buffer: their one data context, the one the table at
        ``table_name`` records when it holds rows, and the codec on the last row of each
        key, as kept.

        Args:
            records: The rows.
            table_name: A name ``table_name`` returned, or ``None`` for no table in
                particular.

        Raises:
            ValueError: If the rows hold no data context column, a null or several
                values in it.
            InputValidationError: If the data context is not one this Orcapod has,
                or not the table's.
            UnstorableInSpiralError: If the codec refuses the rows.
            SpiralTableCollisionError: If the table under the name is not this
                path's database table.
        """
        if records.num_rows == 0:
            return
        context = _one_data_context(records)
        if table_name is not None:
            opened = self._judge(table_name)
            if opened is not None:
                _require_data_context(opened.found, context)
        _ = codec.encode_rows(_last_of_each_key(records))

    # ── names ────────────────────────────────────────────────────────────────

    def table_name(self, path: tuple[str, ...]) -> str:
        """Return the table name of a full record path, and remember the path.

        Args:
            path: The full record path.

        Returns:
            The table's name.

        Raises:
            ValueError: If the path is how ``table_paths`` lists a table of another
                table format (``identity.refuse_other_format_path``), or is outside the
                database table path domain
                (``store_table_names.require_store_path_domain``), which the table's
                identity record and manifest apply too.
        """
        identity.refuse_other_format_path(path)
        components = require_store_path_domain(path)
        name = identity.spiral_table_name(components)
        self._paths[name] = components
        return name

    def _path_of(self, table_name: str) -> tuple[str, ...]:
        """The path a name was computed from (``table_name``)."""
        path = self._paths.get(table_name)
        if path is None:
            raise KeyError(
                f"{table_name!r} is not a name this database computed for a path"
            )
        return path

    @contextmanager
    def _about(self, table_name: str) -> Iterator[None]:
        """Name the table on a refusal raised inside: a collision error is raised again
        with the table, any other error gets a note naming it.

        Args:
            table_name: The table's name in the dataset.
        """
        try:
            yield
        except SpiralTableCollisionError as exc:
            if exc.table is not None:
                raise
            raise SpiralTableCollisionError(
                exc.reason, table=self._qualified(table_name)
            ) from exc
        except Exception as exc:
            exc.add_note(
                f"writable SpiralDB database table {self._qualified(table_name)}"
            )
            raise

    # ── operations ───────────────────────────────────────────────────────────

    @contextmanager
    def operation(self) -> Iterator[None]:
        """One public operation of ``ConnectorArrowDatabase`` (an add, a flush, a read):
        each table is opened and judged once inside it, and that snapshot reused for
        reads. A write opens a fresh snapshot. Operations nest and the snapshots are
        forgotten when the outermost ends. Code the database does not control runs
        ``outside_operation``.
        """
        depth = cast(int, getattr(self._now, "depth", 0))
        if depth == 0:
            self._now.judged = {}
            self._now.commits = {}
        self._now.depth = depth + 1
        try:
            yield
        finally:
            self._now.depth = depth
            if depth == 0:
                self._now.judged = None
                self._now.commits = None

    @contextmanager
    def outside_operation(self) -> Iterator[None]:
        """Give a caller's callback its own operation and discard previous snapshots."""
        depth = cast(int, getattr(self._now, "depth", 0))
        judged = self._judged_now()
        self._now.depth = 0
        self._now.judged = None
        self._now.commits = None
        try:
            yield
        finally:
            self._now.depth = depth
            self._now.judged = None if judged is None else {}
            self._now.commits = None if judged is None else {}

    def _judged_now(self) -> dict[str, _Judgment] | None:
        """What each name was judged in this thread's operation; ``None`` outside one."""
        return cast("dict[str, _Judgment] | None", getattr(self._now, "judged", None))

    def _forget_opened(self, table_name: str) -> None:
        """Forget a name's handle in the current operation: this database writes to
        it.
        """
        judged = self._judged_now()
        if judged is not None:
            _ = judged.pop(table_name, None)
        commits = self._commits_now()
        if commits is not None:
            _ = commits.pop(table_name, None)

    def _commits_now(self) -> dict[str, int | None] | None:
        """The run's commit count when each name was judged in this thread's
        operation (``RunState.commits``); ``None`` outside one."""
        return cast("dict[str, int | None] | None", getattr(self._now, "commits", None))

    def _snapshot_is_current(self, table_name: str) -> bool:
        """Whether the snapshot this operation holds for a name was opened after every
        append the scope's connectors have made (called under the scope's lock).

        Args:
            table_name: A name this operation judged.
        """
        run = self._run_state
        commits = self._commits_now()
        opened_at = None if commits is None else commits.get(table_name)
        return (
            run is not None
            and opened_at is not None
            and opened_at % 2 == 0
            and opened_at == run.commits
        )

    # ── finding a table ──────────────────────────────────────────────────────

    def _judge(self, table_name: str) -> _Opened | None:
        """Return the table under a name now if it holds rows of this path; ``None`` if
        it is absent or new: no rows yet, with or without a record (spec 2.5: any first
        writer records it again). ``_judgment`` tells the two apart.

        Args:
            table_name: A name ``table_name`` returned.

        Returns:
            The table and what it records, or ``None``.
        """
        judgment = self._judgment(table_name)
        return judgment if isinstance(judgment, _Opened) else None

    def _judgment(self, table_name: str, *, refresh: bool = False) -> _Judgment:
        """What the name holds now: a table with rows of this path, a table with none
        (``_New``, with what it recorded), or no table (``None``).

        Open a fresh snapshot per public operation, by ID after the name has been
        resolved. The record of a table holding rows is read once per table ID.

        Args:
            table_name: A name ``table_name`` returned.
            refresh: Judge the name independently of the current operation's snapshots.

        Returns:
            The judgment.

        Raises:
            SpiralTableCollisionError: If the table's key is not the database's, it
                records another path or format, or it holds rows without a manifest.
        """
        judged = None if refresh else self._judged_now()
        if judged is not None and table_name in judged:
            return judged[table_name]
        run = self._run_state
        if run is not None:
            _ = run.get_catalog(self._list_dataset)
        # Read before the snapshot is opened (``_snapshot_is_current``).
        commits_before = None if run is None else run.commits
        with self._about(table_name):
            judgment = self._judge_table(table_name, self._path_of(table_name))
        if judged is not None:
            judged[table_name] = judgment
            commits = self._commits_now()
            if commits is not None:
                commits[table_name] = commits_before
        return judgment

    def _judge_table(self, table_name: str, path: tuple[str, ...]) -> _Judgment:
        """``_judgment`` without naming the table on a refusal.

        Args:
            table_name: A name ``table_name`` returned.
            path: The full record path it was computed from.

        Returns:
            The judgment.
        """
        run = self._run_state
        resolved = self._resolved_id(table_name)
        if run is not None and resolved is not None:
            known = self._known(resolved)
            if known is not None and known.record.path == path:
                # With one writer nothing but the scope writes it: opened when used.
                return _Opened(known, _LazySnapshot(resolved, self._open_table_by_id))
        table = self._open_snapshot(table_name)
        if table is None:
            return None
        table_id = str(table.resource_id)
        known = self._known(table_id)
        if known is not None and known.record.path == path:
            self._resolve(table_name, table_id)
            return _Opened(known, table)
        _require_key(table, self._service_call)
        catalog = None if run is None else run.catalog
        listed = None if catalog is None else catalog.metadata.get(table_id)
        if listed is not None:
            # The run's listing read it, and found it holding rows.
            metadata = listed
        else:
            with self._service_call("read the metadata of a database table"):
                metadata = table.get_metadata()
        record = identity.read_table_identity_metadata(metadata)
        if record is not None:
            identity.require_table_path(record, path)
        if listed is None and not _holds_rows(
            table, self._service_call, [codec.KEY_COLUMN], metadata
        ):
            # New: its first write records it, unless what it saw here changed.
            new = _New(_seen_manifest(metadata, path), record)
            self._resolve(table_name, table_id)
            return new
        try:
            manifest = None if record is None else codec.read_manifest(metadata, path)
        except codec.ManifestError as exc:
            raise SpiralTableCollisionError(str(exc)) from exc
        if record is None or manifest is None:
            raise SpiralTableCollisionError("it holds rows but no table manifest")
        found = _Found(table_id, record, manifest)
        self._remember(found)
        self._resolve(table_name, table_id)
        return _Opened(found, table)

    def _resolved_id(self, table_name: str) -> str | None:
        """The id a name was resolved to, by this database or the run."""
        table_id = self._ids_by_name.get(table_name)
        run = self._run_state
        if table_id is None and run is not None:
            table_id = run.ids_by_name.get(table_name)
        return table_id

    def _resolve(self, table_name: str, table_id: str) -> None:
        """Record the id a name resolved to, here and for the run."""
        self._ids_by_name[table_name] = table_id
        if (run := self._run_state) is not None:
            run.ids_by_name[table_name] = table_id

    def _known(self, table_id: str) -> _Found | None:
        """What a table holding rows records, as this database or the run read it."""
        known = self._found_by_id.get(table_id)
        run = self._run_state
        if known is None and run is not None:
            known = run.found_by_id.get(table_id)
        return known

    def _remember(self, found: _Found) -> None:
        """Keep what a table holding rows records, here and for the run."""
        self._found_by_id[found.table_id] = found
        if (run := self._run_state) is not None:
            run.found_by_id[found.table_id] = found

    def _forget(self, table_id: str) -> None:
        """Forget what a table records, here and for the run."""
        _ = self._found_by_id.pop(table_id, None)
        if (run := self._run_state) is not None:
            _ = run.found_by_id.pop(table_id, None)

    def _shows_absent(self, table_name: str) -> bool:
        """Whether the run's listing shows no table under the name (ITL-1899): a
        table the run creates or writes is listed as it is made."""
        run = self._run_state
        catalog = None if run is None else run.catalog
        return catalog is not None and catalog.shows_absent(table_name)

    def _open_snapshot(self, table_name: str) -> _KeyedTable | None:
        """Open by name until it is resolved, then open snapshots by ID; nothing for a
        name the run's listing shows absent."""
        if (table_id := self._resolved_id(table_name)) is not None:
            return self._open_table_by_id(table_id)
        if self._shows_absent(table_name):
            return None
        return self._open_table(table_name)

    def has_table(self, table_name: str) -> bool:
        """Whether the database table at a computed name holds rows (and a manifest).

        Args:
            table_name: A name ``table_name`` returned.
        """
        return self._judge(table_name) is not None

    def _qualified(self, table_name: str) -> str:
        """The table as ``"<project>/<dataset>/<table>"``."""
        return f"{self._project_id}/{self._dataset}/{table_name}"

    # ── listing ──────────────────────────────────────────────────────────────

    def table_paths(
        self, prefix: tuple[str, ...], pending: Collection[tuple[str, ...]]
    ) -> list[tuple[str, ...]]:
        """Return the full paths of the database tables under ``prefix``, and of the
        pending ones.

        One listing of the dataset; the names that start as a table under ``prefix``
        must; then the record of each candidate, read once per table id. A listed table
        whose record is of a path with another name is refused, and so is a partial or
        unreadable record. A table with no rows is not listed (a first write that
        stopped after recording the table and before its rows leaves one); a pending
        path is listed all the same.

        A table whose complete, readable record names another table format, with its
        recorded path under ``prefix``, is listed as its recorded path with the last
        component ``"<recorded layout>/<format>"``
        (``identity.other_format_last_component``): no layout and no database table path
        has that component, so the table is reported as one of another layout, and
        opening that path is refused (``table_name``). Its name is not checked: another
        format may name its tables otherwise.

        Args:
            prefix: The full path prefix.
            pending: The full paths of tables with rows not written yet.

        Returns:
            The paths, sorted.
        """
        start = identity.spiral_table_name_prefix(prefix)
        found = {p for p in pending if p[: len(prefix)] == prefix}
        run = self._run_state
        with run.lock if run is not None else nullcontext():
            if run is None:
                catalog = _Catalog(self._list_dataset())
            else:
                # The run's one listing, kept with the run: every connector of the
                # dataset under it, on any thread, updates it as it writes.
                catalog = run.get_catalog(self._list_dataset, required=True)
                assert catalog is not None
            self._collect_paths(catalog, start, prefix, found)
        return sorted(found)

    def _collect_paths(
        self,
        catalog: _Catalog,
        start: str,
        prefix: tuple[str, ...],
        found: set[tuple[str, ...]],
    ) -> None:
        """Add to ``found`` the recorded paths of the catalog's tables under ``prefix``
        (``table_paths``).

        Args:
            catalog: The listing to read.
            start: The table name prefix of ``prefix``.
            prefix: The full path prefix.
            found: The paths found so far.
        """
        for table_id, table_name in tuple(catalog.names.items()):
            if not table_name.startswith(start):
                continue
            with self._about(table_name):
                read = self._record_of(table_id, table_name, catalog)
            if read is None:
                continue
            record, table_format = read
            if record.path[: len(prefix)] != prefix:
                continue
            if table_format == identity.TABLE_FORMAT:
                found.add(record.path)
            else:
                last = identity.other_format_last_component(record, table_format)
                found.add((*record.path[:-1], last))

    def _list_dataset(self) -> dict[str, str]:
        """List the dataset's table names by ID from the service."""
        with self._service_call("list the database tables"):
            return self._list_tables()

    def _record_of(
        self,
        table_id: str,
        table_name: str,
        catalog: _Catalog,
    ) -> tuple[identity.TableRecord, str] | None:
        """The record of a listed table and the table format it names, read once per
        id; ``None`` without one, or when the table holds no rows.

        For this database's format, the name it is listed under now is checked against
        its record on every call, the cached one included: a table renamed keeps its id.
        Whether it holds rows is asked until it does.

        Args:
            table_id: The listed table's id.
            table_name: The name it is listed under.
            catalog: The listing it is in, with the records already judged on
                another connector this run; the metadata read here of a table of this
                format that holds rows is kept there for the run's judgment.
        """
        run_records = catalog.records
        read = self._records_by_id.get(table_id) or run_records.get(table_id)
        if read is None and (known := self._known(table_id)) is not None:
            # Judged holding rows already (ITL-1899).
            read = (known.record, identity.TABLE_FORMAT)
        table: _KeyedTable | None = None
        metadata: dict[str, bytes] = {}
        if read is None:
            table = self._open_table_by_id(table_id)
            with self._service_call("read the metadata of a database table"):
                metadata = table.get_metadata()
            read = identity.read_table_record_of_any_format(metadata)
            if read is None:
                return None  # never kept: its record may be written later
        record, table_format = read
        if (
            table_format == identity.TABLE_FORMAT
            and identity.spiral_table_name(record.path) != table_name
        ):
            raise SpiralTableCollisionError(
                f"it records path {list(record.path)}, whose table has another name"
            )
        if table is not None:
            # Another format's key column is its own: one row of every column.
            columns = (
                [codec.KEY_COLUMN] if table_format == identity.TABLE_FORMAT else None
            )
            if not _holds_rows(
                table,
                self._service_call,
                columns,
                metadata if columns is not None else {},
            ):
                return None  # never kept: its rows may be written later
            if columns is not None:
                catalog.metadata[table_id] = metadata
        self._records_by_id[table_id] = run_records[table_id] = read
        return read

    # ── reading ──────────────────────────────────────────────────────────────

    def _require(self, table_name: str) -> _Found:
        """What the table under a name records.

        Args:
            table_name: A name ``table_name`` returned.

        Raises:
            KeyError: If no table under the name holds rows.
        """
        opened = self._judge(table_name)
        if opened is None:
            raise KeyError(f"no database table {self._qualified(table_name)}")
        return opened.found

    def recorded_schema(self, table_name: str) -> pa.Schema:
        """The logical schema the table's manifest records, exactly as recorded: a
        logical type in its storage form with the identifier bytes it was written with.

        Args:
            table_name: A name ``table_name`` returned.

        Raises:
            KeyError: If the table holds no rows.
        """
        return self._require(table_name).manifest.schema

    def recorded_data_context(self, table_name: str) -> str | None:
        """Return the recorded data context of a table with committed rows."""
        opened = self._judge(table_name)
        return None if opened is None else opened.found.record.data_context_key

    def arrow_schema(self, table_name: str) -> pa.Schema:
        """The schema rows of the table are read with: logical types live, field and
        schema metadata as recorded.

        Args:
            table_name: A name ``table_name`` returned.

        Raises:
            KeyError: If the table holds no rows.
        """
        found = self._require(table_name)
        return _live(found.manifest.schema, found.record.data_context_key)

    def column_info(self, table_name: str) -> list[ColumnInfo]:
        """The table's columns, as ``arrow_schema`` gives them.

        Args:
            table_name: A name ``table_name`` returned.
        """
        return [
            ColumnInfo(name=f.name, arrow_type=f.type, nullable=f.nullable)
            for f in self.arrow_schema(table_name)
        ]

    def scan(
        self, table_name: str, *, columns: Collection[str] | None = None
    ) -> Iterator[pa.RecordBatch]:
        """Read and decode every row, optionally projecting stored columns.

        Args:
            table_name: A name ``table_name`` returned.
            columns: Logical columns to fetch. A projection including the record
                key and at least one value column is sent to the service.

        In a write scope the rows a read returned are kept for the scope and read
        from there again, until an append to the table starts (``RunState``,
        ITL-1899): they are kept only from a snapshot that held every append the run
        made, so a read from them gives what a fresh read would.

        Raises:
            KeyError: If there is no table at the name.
        """
        opened = self._judgment(table_name)
        if opened is None:
            raise KeyError(f"no database table {self._qualified(table_name)}")
        if isinstance(opened, _New):
            return  # it exists, with no rows
        found = opened.found
        manifest = found.manifest
        projection: list[str] | None = None
        if (
            columns is not None
            and codec.KEY_COLUMN in columns
            and 1 < len(columns) < len(manifest.schema)
        ):
            positions = [manifest.schema.get_field_index(name) for name in columns]
            if -1 in positions:
                missing = set(columns) - set(manifest.schema.names)
                raise KeyError(f"Unknown projected columns: {sorted(missing)!r}")
            manifest = replace(
                manifest,
                schema=pa.schema(
                    [manifest.schema.field(i) for i in positions],
                    metadata=cast(
                        "dict[bytes | str, bytes | str] | None",
                        manifest.schema.metadata,
                    ),
                ),
                physical=pa.schema([manifest.physical.field(i) for i in positions]),
            )
            projection = manifest.physical.names
        schema = _live(manifest.schema, found.record.data_context_key)
        run = self._run_state
        stored = None
        if run is not None:
            with run.lock:
                stored = run.rows_by_table.get(found.table_id)
        if stored is None:
            with self._about(table_name), self._service_call("read a database table"):
                scan = (
                    opened.table.scan()
                    if projection is None
                    else opened.table.scan(projection)
                )
                stored = scan.to_table()
            if run is not None and projection is None:
                self._keep_read(table_name, found.table_id, stored)
        elif projection is not None:
            stored = stored.select(projection)
        if stored.num_rows == 0:
            return
        rows = codec.decode_rows(stored, manifest, schema)
        yield from rows.to_batches()

    def _keep_read(self, table_name: str, table_id: str, stored: pa.Table) -> None:
        """Keep the rows a whole read of a table returned for the run,
        when the snapshot read held every append the run made (``scan``).

        Args:
            table_name: The name the operation judged.
            table_id: The table's id.
            stored: The rows, as the service returned them.
        """
        run = self._run_state
        assert run is not None
        with run.lock:
            if not self._snapshot_is_current(table_name):
                return
            if stored.nbytes > KEPT_ROWS_BUDGET_BYTES:
                return  # read again when needed
            kept = run.rows_by_table
            _ = kept.pop(table_id, None)
            total = sum(rows.nbytes for rows in kept.values()) + stored.nbytes
            for oldest in list(kept):
                if total <= KEPT_ROWS_BUDGET_BYTES:
                    break
                total -= kept.pop(oldest).nbytes
            kept[table_id] = stored

    def existing_record_ids(
        self, table_name: str, ids: Collection[bytes]
    ) -> set[bytes]:
        """Return the ids among ``ids`` the table at ``table_name`` holds.

        One read of the key column alone, and the intersection here. Never a range or
        an ordering of the ids: how the service orders binary values is not measured,
        and a range read in another order than the service's would miss stored ids (a
        stored row would then be replaced). spiral-sdk 0.16.78 has no membership
        expression, and an equality per id is one request per id or an expression as
        long as the ids. Nothing for a table that is absent or holds no rows.

        Args:
            table_name: A name ``table_name`` returned.
            ids: Record ids.

        Returns:
            The ids the table holds.
        """
        if not ids:
            return set()
        run = self._run_state
        with (
            run.lock if run is not None else nullcontext(),
            self._about(table_name),
        ):
            judged = self._judged_now()
            reused = judged is not None and table_name in judged
            opened = self._judge(table_name)
            if opened is None and reused and run is not None:
                if (table_id := run.table_ids.get(table_name)) is not None:
                    return self._indexed_keys(run, table_id).intersection(ids)
                if not self._snapshot_is_current(table_name):
                    # An append with a lost reply can leave no key index. Recheck
                    # without replacing the operation's snapshot for other readers.
                    judgment = self._judgment(table_name, refresh=True)
                    opened = judgment if isinstance(judgment, _Opened) else None
                    reused = False
            if opened is None:
                return set()
            # A snapshot this operation opened earlier can predate another
            # connector's append; one opened now, under the lock, cannot.
            fresh = not reused or self._snapshot_is_current(table_name)
            return self._held_ids(opened.table, ids, fresh=fresh)

    def holds_record_id(self, table_name: str, record_id: bytes) -> bool | None:
        """Whether the table at ``table_name`` holds a committed row of ``record_id``,
        as the scope's key index has it; ``None`` outside a scope.

        The index is updated by every append any connector of the run commits, on
        any thread, so a row committed during the run is seen at once. A name or a key
        set the index does not hold yet is read from a snapshot opened under the
        run's lock: one open of the name, and one read of its key column when it
        holds rows.

        Args:
            table_name: A name ``table_name`` returned.
            record_id: A record id.

        Returns:
            Whether it is held, or ``None`` without a run.
        """
        run = self._run_state
        if run is None:
            return None
        with run.lock, self._about(table_name):
            if table_name not in run.table_ids:
                self._forget_opened(table_name)
                opened = self._judge(table_name)
                if opened is None:
                    run.table_ids[table_name] = None
                    return False
                run.table_ids[table_name] = opened.found.table_id
                return bool(self._held_ids(opened.table, (record_id,), fresh=True))
            table_id = run.table_ids[table_name]
            if table_id is None:
                return False
            return record_id in self._indexed_keys(run, table_id)

    def _held_ids(
        self, table: _KeyedTable, ids: Collection[bytes], *, fresh: bool
    ) -> set[bytes]:
        """The ids among ``ids`` the table holds (``existing_record_ids``).

        Under a run, the answer comes from the run-wide key index, which every
        committed append of the scope's connectors updates. On a miss the index is
        filled from kept rows or a snapshot taken under the scope's lock: ``table``
        itself when the caller opened it under that lock (``fresh``), a newly opened
        one otherwise.

        Args:
            table: The snapshot opened under the table's name.
            ids: Record ids.
            fresh: Whether ``table`` was opened while the caller held the run's lock,
                after every append the scope's connectors have committed.

        Returns:
            The ids it holds.
        """
        run = self._run_state
        if run is None:
            return self._scan_keys(table).intersection(ids)
        table_id = str(table.resource_id)
        with run.lock:
            return self._indexed_keys(
                run, table_id, table if fresh else None
            ).intersection(ids)

    def _indexed_keys(
        self, run: RunState, table_id: str, fresh: _KeyedTable | None = None
    ) -> set[bytes]:
        """Build a missing key index on demand while the caller holds the run lock."""
        keys = run.keys_by_table.get(table_id)
        if isinstance(keys, set):
            return keys
        if keys is None:
            stored = run.rows_by_table.get(table_id)
            if stored is not None:
                held = _keys_of(stored.column(codec.KEY_COLUMN))
            else:
                snapshot = (
                    fresh if fresh is not None else self._open_table_by_id(table_id)
                )
                held = self._scan_keys(snapshot)
        else:
            held = _keys_of(keys)
        run.keys_by_table[table_id] = held
        return held

    def _scan_keys(self, table: _KeyedTable) -> set[bytes]:
        """Every key a snapshot holds: one read of the key column alone."""
        with self._service_call("read the keys of a database table"):
            stored = table.scan([codec.KEY_COLUMN]).to_table()
        return _keys_of(stored.column(codec.KEY_COLUMN))

    # ── writing ──────────────────────────────────────────────────────────────

    @property
    def _run_state(self) -> RunState | None:
        state = self._attached_run
        return state if state in active_run_states.get() else None

    @contextmanager
    def write_scope(self, *, invocation: bool = False) -> Iterator[None]:
        """Use the current run scope or open one for this write call."""
        if self._run_state is not None:
            yield
        else:
            with self._one_call_scope(invocation):
                yield

    def attach_run(self, state: RunState) -> None:
        """Write these tables in a scope (``spiraldb_keyed.write_scope``).

        Args:
            state: The scope's state of this dataset.

        Raises:
            RuntimeError: If these tables are in a scope already.
        """
        if self._attached_run is not None:
            raise RuntimeError("these database tables are already in a write scope")
        # A table may have been replaced since this connector last used its name.
        self._ids_by_name.clear()
        self._attached_run = state

    def acquire_write_lock(self) -> None:
        """Acquire the scope's write lock before an invocation."""
        with self.write_scope(invocation=True):
            state = self._run_state
            assert state is not None
            _ = state.acquire_lock()

    def detach_run(self, state: RunState) -> None:
        """Leave the scope ``attach_run`` was given ``state`` for.

        Args:
            state: The state given to ``attach_run``; any other is left attached.
        """
        if self._attached_run is state:
            self._attached_run = None

    def _acquire_lock(self) -> bool:
        """Acquire the scope's write lock before a create or an append (once).

        Returns:
            Whether this call acquired a shared ``WriteLock``: what the scope read
            before then is forgotten, and the write must be judged again.
        """
        state = self._run_state
        assert state is not None  # ``write`` runs in a scope
        return state.acquire_lock()

    @contextmanager
    def _write_call(self, doing: str) -> Iterator[None]:
        """Translate the SDK's opaque 404 response to a keyed create or append."""
        try:
            with self._service_call(doing):
                yield
        except self._sdk.SpiralError as err:  # pyright: ignore[reportAny]
            opaque_404 = "remote service returned an unknown error (status 404)"
            if _sdk_error_message(err) not in (  # pyright: ignore[reportAny]
                opaque_404,
                f"Scandal:Internal (message: {opaque_404})",
            ):
                raise
            raise SpiralDBWritePermissionError(
                "The store refused the write (status 404); likely no write access to the database."
            ) from err

    def _create_or_open(self, table_name: str) -> tuple[_KeyedTable, bool]:
        """The table at a computed name, created now if absent.

        A name the run's listing shows absent is created without opening it first
        (ITL-1899): the create is exclusive, so a table made meanwhile is still found.

        Args:
            table_name: A name ``table_name`` returned.

        Returns:
            The table, and whether this call created it: then it is the table the
            create returned, new (no metadata, no rows); otherwise as opened under the
            name.

        Raises:
            KeyError: If no table is under the name even after it was created.
        """
        table = self._open_snapshot(table_name)
        if table is not None:
            return table, False
        key = pa.schema([pa.field(codec.KEY_COLUMN, pa.large_binary(), nullable=False)])
        try:
            with self._write_call(f"create {table_name}"):
                created = self._create_table(table_name, key)
        except self._sdk.SpiralError as exc:  # pyright: ignore[reportAny]
            if "status 409" not in (_sdk_error_message(exc) or ""):  # pyright: ignore[reportAny]
                raise
            # Made meanwhile: the caller compares it with what it judged.
        else:
            self._listed(str(created.resource_id), table_name)
            return created, True
        # Opened by name: a table the listing missed is resolved here.
        table = self._open_table(table_name)
        if table is None:
            raise KeyError(f"no database table {self._qualified(table_name)}")
        self._listed(str(table.resource_id), table_name)
        return table, False

    def _listed(self, table_id: str, table_name: str) -> None:
        """List a table this run created or found under a name in the run's listing."""
        run = self._run_state
        if run is not None and run.catalog is not None:
            with run.lock:
                run.catalog.add(table_id, table_name)

    def _unchanged_since_judged(
        self,
        table: _KeyedTable,
        path: tuple[str, ...],
        seen: _Seen,
        seen_record: identity.TableRecord | None,
    ) -> bool:
        """Whether a table opened to be recorded is still as it was judged new: the same
        identity record (or none), an equivalent manifest (or none; compared by name,
        never by order or bytes) and no rows.

        Read immediately before the manifest is written, so a record that read shows is
        never overwritten. It narrows, and cannot close, the window in which two
        writers race: spiral-sdk has no compare-and-set, so another writer can still
        record the table between this read and the write. Concurrent writers are not
        supported (ITL-1899: one writer process per dataset is assumed).

        Args:
            table: The table, opened under its name.
            path: The full record path the name was computed from.
            seen: What the table recorded when it was judged new.
            seen_record: The identity record it held then, if any.

        Returns:
            Whether it is unchanged.

        Raises:
            SpiralTableCollisionError: If the table's identity record, read with
                the manifest, is of another path or cannot be read: an identity is
                never recorded over.
        """
        with self._service_call("read the metadata of a database table"):
            metadata = table.get_metadata()
        record = identity.read_table_identity_metadata(metadata)
        if record is not None:
            identity.require_table_path(record, path)
        now = _seen_manifest(metadata, path)
        return (
            record == seen_record
            and _same_seen(now, seen)
            and not _holds_rows(table, self._service_call, [codec.KEY_COLUMN], metadata)
        )

    def _require_same_manifest(
        self, table: _KeyedTable, path: tuple[str, ...], manifest: codec.TableManifest
    ) -> _Found:
        """Refuse a table another writer recorded since it was judged, unless it records
        the same manifest: another writer's record is never overwritten.

        Args:
            table: The table, opened under its name.
            path: The full record path the name was computed from.
            manifest: The manifest this writer would record.

        Returns:
            The table as it is recorded: its record and manifest stay, not this
            writer's equivalent ones.

        Raises:
            SpiralTableCollisionError: If it records another path or manifest, or
                holds rows without one.
        """
        with self._service_call("read the metadata of a database table"):
            metadata = table.get_metadata()
        record = identity.read_table_identity_metadata(metadata)
        if record is not None:
            identity.require_table_path(record, path)
        try:
            current = None if record is None else codec.read_manifest(metadata, path)
        except codec.ManifestError as exc:
            raise SpiralTableCollisionError(str(exc)) from exc
        if record is None or current is None or not _same_manifest(current, manifest):
            raise SpiralTableCollisionError(
                "another writer recorded it since it was judged, with another manifest"
            )
        return _Found(str(table.resource_id), record, current)

    def write(
        self,
        table_name: str,
        records: pa.Table,
        *,
        on_append_error: Callable[[], None] | None = None,
    ) -> None:
        """Write rows whose keys the table does not hold yet; the first write creates the
        table and records its identity and manifest. The run keeps an index of the
        keys already stored and the keys appended during the run. Concurrent writes
        through different handles in one scope use the same index.

        What a table records is kept only once an append to it succeeded; a write that
        fails forgets it, so the next call judges the table again as the service has it
        (also when the service stored the rows before the error reached this client).

        Args:
            table_name: A name ``table_name`` returned.
            records: The rows, record id column included.
            on_append_error: Called if the SDK append of the rows raises.

        Raises:
            ValueError: If the rows hold no ``__data_context`` column, or several data
                contexts, their path cannot be recorded, or their columns are not the
                table's.
            UnstorableInSpiralError: If the codec refuses the rows.
            InputValidationError: If their data context is not one this Orcapod has,
                or not the one the table records (checked when they are buffered too).
            SpiralTableCollisionError: If the table under the name is not this
                path's database table.
            SpiralDBScopeOpenError: If this write needs a scope of its own and another
                scope of the dataset is open in this process; nothing is written.
            Exception: Whatever the scope's ``WriteLock`` raises, before anything is
                written.
        """
        path = self._path_of(table_name)
        context = _one_data_context(records)
        with self.write_scope():
            run = self._run_state
            assert run is not None
            with run.lock:
                self._write(table_name, path, context, records, on_append_error)

    def _write(
        self,
        table_name: str,
        path: tuple[str, ...],
        context: str,
        records: pa.Table,
        on_append_error: Callable[[], None] | None,
    ) -> None:
        """Write records while holding the run's lock."""
        # A caller's schema check may have written rows since the earlier snapshot
        # in this operation. Open a current snapshot under the resolved identity.
        self._forget_opened(table_name)
        opened = self._judgment(table_name)
        with self._about(table_name):
            if not isinstance(opened, _Opened):
                # Compared with what this write's own judgment saw, never with what
                # another call judged since.
                if isinstance(opened, _New):
                    seen, seen_record = opened.seen, opened.record
                else:
                    seen, seen_record = ("none", None), None
                self._write_first(
                    table_name,
                    path,
                    context,
                    records,
                    seen,
                    seen_record,
                    on_append_error,
                )
                return
            found = opened.found
            _require_data_context(found, context)
            difference = codec.schema_difference(found.manifest.schema, records.schema)
            if difference is not None:
                raise ValueError(
                    f"the rows are not of the table's schema ({difference}): "
                    + "schema evolution is not supported"
                )
            difference = _stored_names_difference(found.manifest, records.schema)
            if difference is not None:
                # The codec writes the stored names its rule gives; the reader reads
                # those the manifest records. Rows written under other names could not
                # be read back, so they are never written.
                raise ValueError(
                    f"the table stores its columns under other names ({difference}): "
                    + "an append would write columns its manifest does not record"
                )
            held = self._held_ids(opened.table, _ids(records), fresh=True)
            encoded = _encoded(_without_ids(records, held))
            if encoded.num_rows == 0:
                return  # a write of no rows is never sent, and takes no lock
            if self._acquire_lock():
                # Judged before a shared lock was held: another process may have
                # written these keys meanwhile. Judge again under the lock (ITL-2257).
                self._write(table_name, path, context, records, on_append_error)
                return
            self._forget_opened(table_name)
            self._append(opened.table, found, encoded, on_append_error)

    def _write_first(
        self,
        table_name: str,
        path: tuple[str, ...],
        context: str,
        records: pa.Table,
        seen: _Seen,
        seen_record: identity.TableRecord | None,
        on_append_error: Callable[[], None] | None,
    ) -> None:
        """The first write of a table judged absent or new (``write``).

        Args:
            table_name: A name ``table_name`` returned.
            path: The full record path it was computed from.
            context: The rows' data context.
            records: The rows, record id column included.
            seen: What the table recorded when this write judged it
                (``_seen_manifest``; ``("none", None)`` when it was absent).
            seen_record: The identity record it held then (``None`` when absent or
                unrecorded): a changed record is never recorded over.
            on_append_error: Called if the SDK append of the rows raises.
        """
        manifest = codec.new_manifest(path, path[-1], records.schema)
        metadata = {
            **identity.table_identity_metadata(path, context),
            **codec.manifest_entries(manifest),
        }
        encoded = _encoded(records)
        if encoded.num_rows == 0:
            return  # nothing to write, so nothing is created or locked
        if self._acquire_lock():
            # Judged before a shared lock was held: another process may have
            # created or written the table meanwhile. Judge again (ITL-2257).
            self._write(table_name, path, context, records, on_append_error)
            return
        self._forget_opened(table_name)
        table, created = self._create_or_open(table_name)
        if created and seen == ("none", None) and seen_record is None:
            # Judged absent and made by this write's exclusive create: new, with the
            # key it was given, so as judged; nothing to read back (ITL-1899).
            first_append = True
        else:
            if not created:
                _require_key(table, self._service_call)
            first_append = self._unchanged_since_judged(table, path, seen, seen_record)
        if first_append:
            with self._service_call("record a database table"):
                table.set_metadata(metadata)
            recorded = _Found(
                str(table.resource_id),
                identity.TableRecord(path, path[-1], context),
                manifest,
            )
        else:
            recorded = self._require_same_manifest(table, path, manifest)
            _require_data_context(recorded, context)
            # Another writer may have written these keys meanwhile.
            held = self._held_ids(table, _ids(records), fresh=True)
            encoded = _encoded(_without_ids(records, held))
        self._ids_by_name[table_name] = recorded.table_id
        if encoded.num_rows > 0:
            self._append(table, recorded, encoded, on_append_error)
            if first_append:
                try:
                    with self._service_call("mark a database table as holding rows"):
                        table.set_metadata({_HOLDS_ROWS: b"1"})
                except Exception:  # noqa: BLE001  # the append committed and legacy reads can check for rows
                    logger.debug(
                        "Could not mark SpiralDB table as holding rows", exc_info=True
                    )

    def _append(
        self,
        table: _KeyedTable,
        found: _Found,
        encoded: pa.Table,
        on_append_error: Callable[[], None] | None,
    ) -> None:
        """Append encoded rows; keep what the table records only once that succeeded.

        Args:
            table: The table, opened under its name.
            found: What it records.
            encoded: The rows, encoded.
            on_append_error: Called if the SDK append of the rows raises.
        """
        run = self._run_state
        assert run is not None
        # A full slice can still hold a nonzero offset on an empty string or
        # binary child of a list. Arrow's take copies the physical columns and
        # rebases their children before handing the batch to spiral-sdk 0.16.
        batch = encoded.take(pa.array(range(encoded.num_rows), pa.int64()))
        # A failed snapshot read must not trigger ordered append retries.
        if isinstance(table, _LazySnapshot):
            with self._service_call("open a database table snapshot"):
                table = table.open()
        # The rows a read kept no longer are the table's, whatever the append does.
        _ = run.rows_by_table.pop(found.table_id, None)
        run.commits += 1  # odd while the append is in flight
        try:
            with self._write_call("write a database table"):
                _ = table.append(batch)
        except BaseException:
            # The service may hold the rows, some, or none: judged again next call.
            self._forget(found.table_id)
            _ = run.keys_by_table.pop(found.table_id, None)
            _ = run.table_ids.pop(identity.spiral_table_name(found.record.path), None)
            if (catalog := run.catalog) is not None:
                # A first append that committed before its reply was lost leaves a
                # table the run's listing has not seen: list it, unjudged, so the
                # next listing asks whether it holds rows.
                catalog.add(
                    found.table_id, identity.spiral_table_name(found.record.path)
                )
            if on_append_error is not None:
                on_append_error()
            raise
        finally:
            run.commits += 1
        keys = run.keys_by_table.get(found.table_id)
        if isinstance(keys, set):
            keys.update(_ids(encoded))
        else:
            # The first append has no stored keys to merge.
            run.keys_by_table[found.table_id] = batch.column(codec.KEY_COLUMN)
        run.table_ids[identity.spiral_table_name(found.record.path)] = found.table_id
        self._remember(found)
        if (catalog := run.catalog) is not None:
            catalog.add(found.table_id, identity.spiral_table_name(found.record.path))
            catalog.records[found.table_id] = (found.record, identity.TABLE_FORMAT)


def _stored_names_difference(
    manifest: codec.TableManifest, schema: pa.Schema
) -> str | None:
    """Where the stored names ``codec.encode_rows`` gives rows of ``schema`` differ from
    those ``manifest`` records, at any depth; ``None`` when they are the same.

    Columns are matched by logical name (their order never counts). A manifest records
    the stored names it was written with, and the reader reads those; the codec always
    applies its current rule.

    Args:
        manifest: The table's manifest.
        schema: The schema of rows to append, of the manifest's logical schema.
    """
    written = dict(
        zip(codec.logical_schema(schema).names, codec.physical_schema(schema))
    )
    for logical, recorded in zip(manifest.schema, manifest.physical):
        field = written.get(logical.name)
        if field is not None and _names_of(field) != _names_of(recorded):
            return f"column {logical.name!r} is stored as {recorded}, not as {field}"
    return None


def _names_of(field: pa.Field[Any]) -> tuple[object, ...]:
    """A field's name and the names of its child fields, at every depth."""
    arrow_type = cast(Any, field.type)  # pyright: ignore[reportExplicitAny]
    children = [
        _names_of(cast("pa.Field[Any]", arrow_type.field(i)))
        for i in range(cast(int, arrow_type.num_fields))
    ]
    return (field.name, tuple(children))


def _require_key(
    table: _KeyedTable, service_call: Callable[[str], AbstractContextManager[None]]
) -> None:
    """Refuse a table whose key is not the database's: ``__record_id``, binary.

    Args:
        table: The table.
        service_call: The database's ``service_call``.

    Raises:
        SpiralTableCollisionError: If its key is another.
    """
    key_type = None
    if tuple(table.key_columns) == (codec.KEY_COLUMN,):
        with service_call("read the schema of a database table"):
            key_type = table.schema().field(codec.KEY_COLUMN).type
    if key_type is not None and (
        pa.types.is_binary(key_type) or pa.types.is_large_binary(key_type)
    ):
        return
    if tuple(table.key_columns) == (codec.KEY_COLUMN,):
        raise SpiralTableCollisionError(
            f"its key {codec.KEY_COLUMN!r} is {key_type}, not binary"
        )
    raise SpiralTableCollisionError(
        f"its key columns are {list(table.key_columns)}, not [{codec.KEY_COLUMN!r}]"
    )


def _holds_rows(
    table: _KeyedTable,
    service_call: Callable[[str], AbstractContextManager[None]],
    columns: list[str] | None,
    metadata: Mapping[str, bytes],
) -> bool:
    """Whether a keyed table has a row.

    Args:
        table: The table.
        service_call: The database's ``service_call``.
        columns: The columns of the one row read (``None`` for all of them).
        metadata: Metadata of a database table using this format.
    """
    if metadata.get(_HOLDS_ROWS) == b"1":
        # Metadata is shared across versions. A first append can set this
        # marker after the reader opened the empty, key-only snapshot.
        return table.version_id != "0"
    with service_call("read a key of a database table"):
        keys = table.scan(columns, limit=1).to_table()
    return keys.num_rows > 0


def _keys_of(column: pa.ChunkedArray[Any]) -> set[bytes]:
    """Convert a stored key column to a membership set."""
    return set(cast("list[bytes]", column.cast(pa.large_binary()).to_pylist()))


def _ids(records: pa.Table) -> list[bytes]:
    """The record ids of rows, in row order."""
    return cast("list[bytes]", records.column(codec.KEY_COLUMN).to_pylist())


def _without_ids(records: pa.Table, held: set[bytes]) -> pa.Table:
    """The rows whose id is not in ``held``."""
    if not held:
        return records
    return records.filter(
        pc.invert(
            pc.is_in(
                records.column(codec.KEY_COLUMN),
                pa.array(list(held), pa.large_binary()),
            )
        )
    )


def _last_of_each_key(records: pa.Table) -> pa.Table:
    """The last row of each key, in row order (what ``ConnectorArrowDatabase`` keeps)."""
    if codec.KEY_COLUMN not in records.column_names:
        return records  # refused by the codec, naming the key
    keys = records.column(codec.KEY_COLUMN).to_pylist()
    last = {key: i for i, key in enumerate(keys)}
    if len(last) == len(keys):
        return records
    return records.take(pa.array(sorted(last.values()), pa.int64()))


def _encoded(records: pa.Table) -> pa.Table:
    """The rows as written, or an empty table for no rows (never sent)."""
    if records.num_rows == 0:
        return records
    return codec.encode_rows(records)


def _one_data_context(records: pa.Table) -> str:
    """The one data context of rows to store (one per datagram, ITL-1359), a key this
    Orcapod resolves: a table recording another could never be read back (its logical
    types are made live with that context's converter, ``_live``).

    Raises:
        ValueError: If there is no data context column, a null in it, or two values.
        InputValidationError: If the key is not one of a data context this Orcapod
            has (an unknown, a short or an empty key), naming it.
    """
    if DATA_CONTEXT_COLUMN not in records.column_names:
        raise ValueError(
            "a writable SpiralDB database keeps rows with a "
            f"{DATA_CONTEXT_COLUMN!r} column only"
        )
    values = cast(
        "list[object]", pc.unique(records.column(DATA_CONTEXT_COLUMN)).to_pylist()
    )
    if values == [""]:
        raise InputValidationError(
            "the rows' data context '' is not one this Orcapod has: a table recording "
            "it could not be read"
        )
    if len(values) != 1 or not isinstance(values[0], str):
        raise ValueError(
            "rows of one write to a writable SpiralDB database hold one data context, "
            f"not {values}"
        )
    key = values[0]
    from orcapod.contexts import resolve_context
    from orcapod.contexts.core import ContextResolutionError

    try:
        resolved = resolve_context(key).context_key
    except ContextResolutionError as exc:
        raise InputValidationError(
            f"the rows' data context {key!r} is not one this Orcapod has: a table "
            "recording it could not be read"
        ) from exc
    if resolved != key:
        raise InputValidationError(
            f"the rows' data context {key!r} is not a full data context key "
            f"({resolved!r} is)"
        )
    return key


def _require_data_context(found: _Found, context: str) -> None:
    """Refuse rows of another data context than the table records: a table's logical
    types are read back with its data context's type converter (``_live``).

    Raises:
        InputValidationError: If ``context`` is not the table's, naming both keys
            (``contexts.stored.require_same_data_context``).
    """
    from orcapod.contexts.stored import require_same_data_context

    require_same_data_context(context, found.record.data_context_key)


def declared_keeping_identifier(
    field: pa.Field[Any],
    type_converter: Any,  # pyright: ignore[reportExplicitAny]  # a data context's converter
) -> pa.Field[Any]:
    """The one declaration rule of a writable SpiralDB database: a field in the
    declaration form (``declaration_form_field``) only when that keeps its identifier's
    bytes.

    A logical type in its storage form is made live when the live type the converter
    resolves states exactly the identifier bytes recorded. A type the converter also
    reads under other bytes (an older identifier) resolves to a live type stating the
    current bytes: such a field stays in its storage form, so the bytes it was written
    with are never replaced (ITL-1371). The same rule gives the rows to buffer and
    flush, the schema a table reports and the schema its rows are decoded under, so a
    table first written with an older identifier reads back and appends with it.

    Args:
        field: A field, live or in its storage form.
        type_converter: The type converter of the rows' data context.

    Returns:
        The field, live or in its storage form.

    Raises:
        LogicalTypeIdentifierError: If the field names a known logical type with
            metadata or storage that type does not read, naming the column.
    """
    declared = declaration_form_field(field, type_converter)
    live = declared.type
    if declared is field or not isinstance(live, pa.ExtensionType):
        return declared
    stored = storage_form_field(field)
    metadata = stored.metadata or {}
    given = (
        metadata.get(EXTENSION_NAME_KEY),
        metadata.get(EXTENSION_METADATA_KEY, b""),
    )
    identifier = arrow_type_identifier(live)
    if (identifier.name.encode("utf-8"), identifier.metadata) != given:
        return stored  # another identifier the converter reads: kept as recorded
    return declared


def declared_schema_keeping_identifier(
    schema: pa.Schema,
    type_converter: Any,  # pyright: ignore[reportExplicitAny]  # a data context's converter
) -> pa.Schema:
    """``declared_keeping_identifier`` on every field; schema metadata kept.

    Args:
        schema: A schema.
        type_converter: The type converter of the rows' data context.

    Returns:
        The schema; ``schema`` itself when nothing changes.
    """
    fields = [declared_keeping_identifier(field, type_converter) for field in schema]
    if all(new is old for new, old in zip(fields, schema)):
        return schema
    metadata = cast("dict[bytes | str, bytes | str] | None", schema.metadata)
    return pa.schema(fields, metadata=metadata)


def _live(schema: pa.Schema, data_context: str) -> pa.Schema:
    """A manifest's schema as its rows are read: logical types live where that keeps
    the recorded identifier (``declared_keeping_identifier``), by the type converter of
    the data context the table records."""
    from orcapod.contexts import resolve_context

    return declared_schema_keeping_identifier(
        schema, resolve_context(data_context).type_converter
    )


def _same_manifest(one: codec.TableManifest, other: codec.TableManifest) -> bool:
    """Whether two manifests record one table: the same path and kind, equivalent
    logical schemas (``schema_difference``) and the same stored schema. Never by their
    bytes, which differ for equivalent schemas represented differently."""
    return (
        one.record_path == other.record_path
        and one.kind == other.kind
        and codec.schema_difference(one.schema, other.schema) is None
        and _by_name(one.physical) == _by_name(other.physical)
    )


def _by_name(schema: pa.Schema) -> dict[str, pa.Field[Any]]:
    """A stored schema's fields by name: their order never counts."""
    return {field.name: field for field in schema}


def _seen_manifest(metadata: Mapping[str, bytes], path: tuple[str, ...]) -> _Seen:
    """What a table's metadata records, to compare later (``_same_seen``)."""
    try:
        manifest = codec.read_manifest(metadata, path)
    except codec.ManifestError:
        return ("unreadable", metadata.get(codec.MANIFEST_KEY))
    return ("none", None) if manifest is None else ("manifest", manifest)


def _same_seen(one: _Seen, other: _Seen) -> bool:
    """Whether two readings record the same: equivalent manifests compared by name.

    A manifest that cannot be decoded never equals anything, itself included (when in
    doubt, refuse): the write then goes through ``_require_same_manifest``, which
    refuses it."""
    if one[0] == "unreadable" or other[0] == "unreadable":
        return False
    if one[0] != other[0]:
        return False
    if one[0] == "manifest":
        return _same_manifest(
            cast(codec.TableManifest, one[1]), cast(codec.TableManifest, other[1])
        )
    return one[1] == other[1]
