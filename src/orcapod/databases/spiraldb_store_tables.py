"""The tables of a SpiralDB pipeline store, one dataset's (ITL-1840).

What ``ConnectorArrowDatabase`` does with the tables of a ``SpiralDBConnector`` opened in
store mode (a private constructor argument: nothing about the store is public yet). The
design is ``docs/dev/specs/itl-1446-round2-spiral-sdk.md`` (PR 588), section 2, carried
from PR 595 onto ``main``'s database structure.

- A table's name is computed from its full record path (``spiral_store_identity``); a
  table is found by opening that name, never by listing.
- Its metadata holds its identity record and its manifest (``spiral_store``): the record
  path, layout, data context, and the logical schema with the stored names. They are
  written in one upsert before its first rows.
- A table under the name that records another path or format, or holds rows without a
  record, is refused (``SpiralStoreTableCollisionError``). A table with no rows (a
  creation that stopped before its first rows) is new to any first writer.
- Rows are encoded on write and decoded on read by the codec; a read gives the logical
  columns, logical types live.
- Which of a set of record ids a table holds is answered by key: one read of the key
  column over the range of the asked ids (``existing_record_ids``).
- The store's tables are listed by one listing of the dataset, narrowed by name, and the
  metadata of each candidate (cached by table id): that is how stale layouts are found
  (ITL-954).

One writer at a time, and no lease yet (ITL-1452): a first write re-reads the table just
before recording it and never overwrites what that read shows, but without a
compare-and-set two concurrent writers can still race in between.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Iterator, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import Any, Protocol, cast

import pyarrow as pa
import pyarrow.compute as pc

import orcapod.databases.spiral_store as codec
import orcapod.databases.spiral_store_identity as identity
from orcapod.databases.spiral_store_identity import SpiralStoreTableCollisionError
from orcapod.databases.store_table_names import require_store_path_domain
from orcapod.errors import InputValidationError
from orcapod.logical_types.canonical_form import declaration_form_schema
from orcapod.system_constants import constants
from orcapod.types import ColumnInfo

DATA_CONTEXT_COLUMN = constants.DATA_CONTEXT_COL
"""The column every stored row's data context is in."""


class _Scan(Protocol):
    """The part of spiral-sdk's scan the store uses."""

    def to_table(self) -> pa.Table: ...


class _KeyedTable(Protocol):
    """The part of spiral-sdk's ``KeyedTable`` the store uses."""

    @property
    def resource_id(self) -> str: ...

    @property
    def key_columns(self) -> tuple[str, ...]: ...

    def schema(self) -> pa.Schema: ...

    def get_metadata(self) -> dict[str, bytes]: ...

    def set_metadata(self, metadata: dict[str, bytes]) -> None: ...

    def scan(
        self,
        columns: list[str] | None = None,
        *,
        filter: Any = None,  # pyright: ignore[reportExplicitAny]  # an SDK expression
        limit: int | None = None,
    ) -> _Scan: ...

    def append(self, data: pa.Table) -> _KeyedTable: ...


class _Project(Protocol):
    """The part of spiral-sdk's ``Project`` the store uses."""

    def create_keyed_table(
        self, dataset: str, name: str, key_schema: pa.Schema
    ) -> _KeyedTable: ...


class _Client(Protocol):
    """The part of spiral-sdk's ``Client`` the store uses."""

    def project(self, id: str) -> _Project: ...

    def keyed_table_by_id(self, table_id: str) -> _KeyedTable: ...


@dataclass(frozen=True)
class _Found:
    """A store table that holds rows, with what its metadata records."""

    table_id: str
    record: identity.StoreTableRecord
    manifest: codec.StoreManifest


class StoreTables:
    """The store tables of one SpiralDB dataset.

    Args:
        client: A spiral-sdk client.
        sdk: The spiral-sdk module (its error class and scan expressions).
        project_id: The project.
        dataset: The dataset.
        open_table: Opens a keyed table by name; ``None`` when there is none.
        list_tables: Lists the dataset's keyed tables: names by table id.
        service_call: A context that notes on a failing SDK call what it was doing.
    """

    def __init__(
        self,
        client: _Client,
        sdk: Any,  # pyright: ignore[reportExplicitAny]  # the optional spiral-sdk module
        project_id: str,
        dataset: str,
        open_table: Callable[[str], _KeyedTable | None],
        list_tables: Callable[[], dict[str, str]],
        service_call: Callable[[str], AbstractContextManager[None]],
    ) -> None:
        self._client: _Client = client
        self._sdk: Any = sdk  # pyright: ignore[reportExplicitAny]
        self._project_id: str = project_id
        self._dataset: str = dataset
        self._open_table: Callable[[str], _KeyedTable | None] = open_table
        self._list_tables: Callable[[], dict[str, str]] = list_tables
        self._service_call: Callable[[str], AbstractContextManager[None]] = service_call
        self._paths: dict[str, tuple[str, ...]] = {}
        self._found: dict[str, _Found] = {}
        self._records_by_id: dict[str, identity.StoreTableRecord] = {}
        # What each table recorded when it was last judged new (``_seen_manifest``): a
        # first write may record a table only as it was then.
        self._judged: dict[str, _Seen] = {}
        # Tables last judged to exist with no rows: new to a writer, and read as no rows.
        self._empty: set[str] = set()

    key_column: str = codec.KEY_COLUMN
    """The key column of every store table."""

    def unstorable_column_reason(
        self, name: str, arrow_type: pa.DataType, primary_key: bool
    ) -> str | None:
        """Why the codec cannot keep a column, or ``None``."""
        if primary_key:
            if name == codec.KEY_COLUMN and pa.types.is_large_binary(arrow_type):
                return None
            return f"a store table's key is {codec.KEY_COLUMN!r}, large_binary"
        key = pa.field(codec.KEY_COLUMN, pa.large_binary(), nullable=False)
        try:
            _ = codec.logical_schema(pa.schema([pa.field(name, arrow_type), key]))
        except codec.UnstorableInSpiralError as exc:
            return str(exc)
        return None

    def validate(self, records: pa.Table, table_name: str | None) -> None:
        """Check rows to buffer: their one data context, the one the table at
        ``table_name`` records when it holds rows (``None``: no table in particular),
        and the codec on the last row of each key, as kept.

        Raises:
            ValueError: If the rows hold no data context column, a null or several
                values in it.
            InputValidationError: If the data context is not one this Orcapod has,
                or not the table's.
            UnstorableInSpiralError: If the codec refuses the rows.
        """
        if records.num_rows == 0:
            return
        context = _one_data_context(records)
        if table_name is not None:
            found = self._judge(table_name)
            if found is not None:
                _require_data_context(found, context)
        _ = codec.encode_rows(_last_of_each_key(records))

    # ── names ────────────────────────────────────────────────────────────────

    def table_name(self, path: tuple[str, ...]) -> str:
        """Return the table name of a full record path, and remember the path.

        Raises:
            ValueError: If the path is outside the store path domain
                (``store_table_names.require_store_path_domain``), which the table's
                identity record and manifest apply too.
        """
        components = require_store_path_domain(path)
        name = identity.spiral_store_table_name(components)
        self._paths[name] = components
        return name

    def _path_of(self, table_name: str) -> tuple[str, ...]:
        """The path a name was computed from (``table_name``)."""
        path = self._paths.get(table_name)
        if path is None:
            raise KeyError(
                f"{table_name!r} is not a name this store computed for a path"
            )
        return path

    # ── finding a table ──────────────────────────────────────────────────────

    def _judge(self, table_name: str) -> _Found | None:
        """Return the table at a name if it holds rows of this path; ``None`` if it is
        absent or new: no rows yet, with or without a record (spec 2.5: any first
        writer records it again). Only a found table is kept.

        Raises:
            SpiralStoreTableCollisionError: If the table's key is not the store's, it
                records another path or format, or it holds rows without a manifest.
        """
        found = self._found.get(table_name)
        if found is not None:
            return found
        path = self._path_of(table_name)
        table = self._open_table(table_name)
        if table is None:
            self._judged[table_name] = ("none", None)
            self._empty.discard(table_name)
            return None
        self._require_key(table, table_name)
        with self._service_call(f"read the metadata of {table_name}"):
            metadata = table.get_metadata()
        try:
            record = identity.read_store_table_metadata(metadata)
            if record is not None:
                identity.require_store_table_path(record, path)
        except SpiralStoreTableCollisionError as exc:
            raise SpiralStoreTableCollisionError(
                exc.reason, table=self._qualified(table_name)
            ) from exc
        if not self._holds_rows(table):
            # New: its first write records it, unless what it saw here changed.
            self._judged[table_name] = _seen_manifest(metadata, path)
            self._empty.add(table_name)
            return None
        try:
            manifest = None if record is None else codec.read_manifest(metadata, path)
        except codec.ManifestError as exc:
            raise SpiralStoreTableCollisionError(
                str(exc), table=self._qualified(table_name)
            ) from exc
        if record is None or manifest is None:
            raise SpiralStoreTableCollisionError(
                "it holds rows but no store manifest",
                table=self._qualified(table_name),
            )
        found = _Found(str(table.resource_id), record, manifest)
        self._found[table_name] = found
        self._empty.discard(table_name)
        return found

    def has_table(self, table_name: str) -> bool:
        """Whether the store table at a computed name holds rows (and a manifest)."""
        return self._judge(table_name) is not None

    def _holds_rows(self, table: _KeyedTable) -> bool:
        """Whether a keyed table has a row."""
        with self._service_call("read a key of a store table"):
            keys = table.scan([codec.KEY_COLUMN], limit=1).to_table()
        return keys.num_rows > 0

    def _require_key(self, table: _KeyedTable, table_name: str) -> None:
        """Refuse a table whose key is not the store's: ``__record_id``, binary."""
        key_type = None
        if tuple(table.key_columns) == (codec.KEY_COLUMN,):
            with self._service_call(f"read the schema of {table_name}"):
                key_type = table.schema().field(codec.KEY_COLUMN).type
        if key_type is not None and (
            pa.types.is_binary(key_type) or pa.types.is_large_binary(key_type)
        ):
            return
        if tuple(table.key_columns) == (codec.KEY_COLUMN,):
            raise SpiralStoreTableCollisionError(
                f"its key {codec.KEY_COLUMN!r} is {key_type}, not binary",
                table=self._qualified(table_name),
            )
        raise SpiralStoreTableCollisionError(
            f"its key columns are {list(table.key_columns)}, "
            + f"not [{codec.KEY_COLUMN!r}]",
            table=self._qualified(table_name),
        )

    def _qualified(self, table_name: str) -> str:
        return f"{self._project_id}/{self._dataset}/{table_name}"

    # ── listing ──────────────────────────────────────────────────────────────

    def table_paths(
        self, prefix: tuple[str, ...], pending: Collection[tuple[str, ...]]
    ) -> list[tuple[str, ...]]:
        """Return the full paths of the store tables under ``prefix``, and of the
        pending ones.

        One listing of the dataset; the names that start as a table under ``prefix``
        must; then the record of each candidate, read once per table id. A listed table
        whose record is of a path with another name is refused.
        """
        start = identity.spiral_store_table_name_prefix(prefix)
        found = {p for p in pending if p[: len(prefix)] == prefix}
        with self._service_call("list the store tables"):
            listed = self._list_tables()
        for table_id, table_name in listed.items():
            if not table_name.startswith(start):
                continue
            record = self._record_of(table_id, table_name)
            if record is not None and record.path[: len(prefix)] == prefix:
                found.add(record.path)
        return sorted(found)

    def _record_of(
        self, table_id: str, table_name: str
    ) -> identity.StoreTableRecord | None:
        """The record of a listed table, read once per id; ``None`` without one.

        The name it is listed under now is checked against its record on every call,
        the cached one included: a table renamed keeps its id."""
        record = self._records_by_id.get(table_id)
        if record is None:
            with self._service_call(f"read the metadata of {table_name}"):
                metadata = self._client.keyed_table_by_id(table_id).get_metadata()
            try:
                record = identity.read_store_table_metadata(metadata)
            except SpiralStoreTableCollisionError as exc:
                raise SpiralStoreTableCollisionError(
                    exc.reason, table=self._qualified(table_name)
                ) from exc
            if record is None:
                return None  # never kept: its record may be written later
            self._records_by_id[table_id] = record
        if identity.spiral_store_table_name(record.path) != table_name:
            raise SpiralStoreTableCollisionError(
                f"it records path {list(record.path)}, whose table has another name",
                table=self._qualified(table_name),
            )
        return record

    # ── reading ──────────────────────────────────────────────────────────────

    def _require(self, table_name: str) -> _Found:
        found = self._judge(table_name)
        if found is None:
            raise KeyError(f"no store table {self._qualified(table_name)}")
        return found

    def arrow_schema(self, table_name: str) -> pa.Schema:
        """The schema rows of the table are read with: logical types live."""
        found = self._require(table_name)
        return _live(found.manifest.schema, found.record.data_context_key)

    def column_info(self, table_name: str) -> list[ColumnInfo]:
        """The table's columns, as ``arrow_schema`` gives them."""
        return [
            ColumnInfo(name=f.name, arrow_type=f.type, nullable=f.nullable)
            for f in self.arrow_schema(table_name)
        ]

    def scan(self, table_name: str) -> Iterator[pa.RecordBatch]:
        """Every row of the table, decoded; nothing for a table with no rows.

        Raises:
            KeyError: If there is no table at the name.
        """
        found = self._judge(table_name)
        if found is None:
            if table_name in self._empty:
                return  # it exists, with no rows
            raise KeyError(f"no store table {self._qualified(table_name)}")
        schema = _live(found.manifest.schema, found.record.data_context_key)
        with self._service_call(f"read {table_name}"):
            stored = self._client.keyed_table_by_id(found.table_id).scan().to_table()
        if stored.num_rows == 0:
            return
        rows = codec.decode_rows(stored, found.manifest, schema)
        yield from rows.to_batches()

    def existing_record_ids(
        self, table_name: str, ids: Collection[bytes]
    ) -> set[bytes]:
        """Return the ids among ``ids`` the table at ``table_name`` holds.

        One read of the key column over the range from the smallest to the largest id
        asked, filtered here; nothing else of the table is read. Nothing for a table
        that is absent or holds no rows.

        Args:
            table_name: A name ``table_name`` returned.
            ids: Record ids.
        """
        found = self._judge(table_name)
        if found is None or not ids:
            return set()
        asked = sorted(set(ids))
        sdk = self._sdk
        key = sdk.column(codec.KEY_COLUMN)
        # The key is stored as ``binary`` (spiral-sdk reads it in its small variant).
        low = sdk.gte(key, sdk.literal(asked[0], pa.binary()))
        high = sdk.lte(key, sdk.literal(asked[-1], pa.binary()))
        with self._service_call(f"read the keys of {table_name}"):
            stored = (
                self._client.keyed_table_by_id(found.table_id)
                .scan([codec.KEY_COLUMN], filter=sdk.and_(low, high))
                .to_table()
            )
        held = cast(
            "list[bytes]",
            stored.column(codec.KEY_COLUMN).cast(pa.large_binary()).to_pylist(),
        )
        return set(asked).intersection(held)

    # ── writing ──────────────────────────────────────────────────────────────

    def _create_or_open(self, table_name: str) -> _KeyedTable:
        """The table at a computed name, created now if absent."""
        table = self._open_table(table_name)
        if table is not None:
            return table
        key = pa.schema([pa.field(codec.KEY_COLUMN, pa.large_binary(), nullable=False)])
        project = self._client.project(self._project_id)
        try:
            with self._service_call(f"create {table_name}"):
                _ = project.create_keyed_table(self._dataset, table_name, key)
        except self._sdk.SpiralError as exc:  # pyright: ignore[reportAny]
            if "status 409" not in str(exc):  # pyright: ignore[reportAny]
                raise
            # Made meanwhile: the caller compares it with what it judged.
        table = self._open_table(table_name)
        if table is None:
            raise KeyError(f"no store table {self._qualified(table_name)}")
        return table

    def _unchanged_since_judged(
        self, table: _KeyedTable, table_name: str, path: tuple[str, ...], seen: _Seen
    ) -> bool:
        """Whether a table opened to be recorded is still as it was judged new: an
        equivalent manifest (or none; compared by name, never by order or bytes) and no
        rows.

        Read immediately before the manifest is written, so a record that read shows is
        never overwritten. It narrows, and cannot close, the window in which two
        writers race: spiral-sdk has no compare-and-set, so another writer can still
        record the table between this read and the write. Concurrent writers are not
        supported until the lease (ITL-1452).

        Raises:
            SpiralStoreTableCollisionError: If the table's identity record, read with
                the manifest, is of another path or cannot be read: an identity is
                never recorded over.
        """
        with self._service_call(f"read the metadata of {table_name}"):
            metadata = table.get_metadata()
        try:
            record = identity.read_store_table_metadata(metadata)
            if record is not None:
                identity.require_store_table_path(record, path)
        except SpiralStoreTableCollisionError as exc:
            raise SpiralStoreTableCollisionError(
                exc.reason, table=self._qualified(table_name)
            ) from exc
        now = _seen_manifest(metadata, path)
        return _same_seen(now, seen) and not self._holds_rows(table)

    def _require_same_manifest(
        self,
        table: _KeyedTable,
        table_name: str,
        path: tuple[str, ...],
        manifest: codec.StoreManifest,
    ) -> _Found:
        """Refuse a table another writer recorded since it was judged, unless it records
        the same manifest: another writer's record is never overwritten.

        Returns:
            The table as it is recorded: its record and manifest stay, not this
            writer's equivalent ones.

        Raises:
            SpiralStoreTableCollisionError: If it records another path or manifest, or
                holds rows without one.
        """
        with self._service_call(f"read the metadata of {table_name}"):
            metadata = table.get_metadata()
        try:
            record = identity.read_store_table_metadata(metadata)
            if record is not None:
                identity.require_store_table_path(record, path)
            current = None if record is None else codec.read_manifest(metadata, path)
        except (SpiralStoreTableCollisionError, codec.ManifestError) as exc:
            reason = (
                exc.reason if isinstance(exc, SpiralStoreTableCollisionError) else exc
            )
            raise SpiralStoreTableCollisionError(
                str(reason), table=self._qualified(table_name)
            ) from exc
        if record is None or current is None or not _same_manifest(current, manifest):
            raise SpiralStoreTableCollisionError(
                "another writer recorded it since it was judged, with another manifest",
                table=self._qualified(table_name),
            )
        return _Found(str(table.resource_id), record, current)

    def write(self, table_name: str, records: pa.Table) -> None:
        """Write rows whose keys the table does not hold yet; the first write creates the
        table and records its identity and manifest. Every check runs before anything is
        created or written. A stored row is never overwritten: ``ConnectorArrowDatabase``
        refuses a stored id when the rows are added (unless asked to skip it), and a key
        another writer stored since is left as that writer stored it.

        Raises:
            ValueError: If the rows hold no ``__data_context`` column, or several data
                contexts, their path cannot be recorded, or their columns are not the
                table's.
            UnstorableInSpiralError: If the codec refuses the rows.
            InputValidationError: If their data context is not one this Orcapod has,
                or not the one the table records (checked when they are buffered too).
            SpiralStoreTableCollisionError: If the table under the name is not this
                path's store table.
        """
        path = self._path_of(table_name)
        context = _one_data_context(records)
        found = self._judge(table_name)
        if found is None:
            manifest = codec.new_manifest(path, path[-1], records.schema)
            metadata = {
                **identity.store_table_metadata(path, context),
                **codec.manifest_entries(manifest),
            }
            encoded = _encoded(records)
            if encoded.num_rows == 0:
                return  # nothing to write, so nothing is created
            seen = self._judged.pop(table_name, ("none", None))
            table = self._create_or_open(table_name)
            self._require_key(table, table_name)
            if self._unchanged_since_judged(table, table_name, path, seen):
                with self._service_call(f"record {table_name}"):
                    table.set_metadata(metadata)
                recorded = _Found(
                    str(table.resource_id),
                    identity.StoreTableRecord(path, path[-1], context),
                    manifest,
                )
                self._found[table_name] = recorded
                self._empty.discard(table_name)
            else:
                recorded = self._require_same_manifest(
                    table, table_name, path, manifest
                )
                _require_data_context(recorded, context)
                self._found[table_name] = recorded
                self._empty.discard(table_name)
                # Another writer may have written these keys meanwhile.
                encoded = _encoded(self._without_stored_keys(table_name, records))
            if encoded.num_rows > 0:
                with self._service_call(f"write {table_name}"):
                    _ = table.append(encoded)
            return
        _require_data_context(found, context)
        difference = codec.schema_difference(found.manifest.schema, records.schema)
        if difference is not None:
            raise ValueError(
                f"the rows are not of the table's schema ({difference}): "
                + "schema evolution is not supported"
            )
        encoded = _encoded(self._without_stored_keys(table_name, records))
        if encoded.num_rows == 0:
            return  # a write of no rows is never sent
        table = self._client.keyed_table_by_id(found.table_id)
        with self._service_call(f"write {table_name}"):
            _ = table.append(encoded)

    def _without_stored_keys(self, table_name: str, records: pa.Table) -> pa.Table:
        """The rows whose key the table does not hold yet (``existing_record_ids``)."""
        ids = cast("list[bytes]", records.column(codec.KEY_COLUMN).to_pylist())
        held = self.existing_record_ids(table_name, ids)
        if not held:
            return records
        return records.filter(
            pc.invert(
                pc.is_in(
                    records.column(codec.KEY_COLUMN),
                    pa.array(sorted(held), pa.large_binary()),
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
            f"a SpiralDB store keeps rows with a {DATA_CONTEXT_COLUMN!r} column only"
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
            f"rows of one write to a SpiralDB store hold one data context, not {values}"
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


def _live(schema: pa.Schema, data_context: str) -> pa.Schema:
    """A manifest's schema with its logical types live, as the rows were given: by the
    type converter of the data context the table records."""
    from orcapod.contexts import resolve_context

    return declaration_form_schema(schema, resolve_context(data_context).type_converter)


def _same_manifest(one: codec.StoreManifest, other: codec.StoreManifest) -> bool:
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


_Seen = tuple[str, object]
"""What a table recorded when judged: ``("none", None)``, ``("manifest", manifest)``, or
``("unreadable", header bytes)`` for a manifest that cannot be decoded (never equal to
anything: ``_same_seen``)."""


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
            cast(codec.StoreManifest, one[1]), cast(codec.StoreManifest, other[1])
        )
    return one[1] == other[1]
