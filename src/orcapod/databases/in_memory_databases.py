from __future__ import annotations

import logging
from collections import defaultdict
from collections.abc import Callable, Collection, Mapping
from contextlib import AbstractContextManager
from typing import TYPE_CHECKING, Any, cast

import pyarrow as pa
import pyarrow.compute as pc

from orcapod.databases._pending_commits import (
    PendingCommit,
    PendingCommits,
    report_queue,
    report_records,
)
from orcapod.databases._row_index import KeyIndex, compact_tail, matching_rows
from orcapod.databases.utils import (
    coerce_record_id,
    first_changed_column,
    first_logical_identity_change,
    in_held_column_order,
)
from orcapod.errors import (
    InputValidationError,
    OrcapodDatabaseError,
    OrcapodDatabaseWriteError,
)

if TYPE_CHECKING:
    from orcapod.pipeline.serialization import DatabaseRegistry

logger = logging.getLogger(__name__)


class InMemoryArrowDatabase:
    """
    A pure in-memory implementation of the ArrowDatabaseProtocol protocol.

    Records are stored in PyArrow tables held in process memory.
    Data is lost when the process exits — intended for tests and ephemeral use.

    Supports the same pending-batch semantics as DeltaTableDatabase:
    records are buffered in a pending batch and become part of the committed
    database only after flush() is called (or flush=True is passed to a write method).

    Lookups by record ID or by a binary or string column value use hash indexes over
    the committed rows, and each flush appends without copying the stored rows, so the
    cost of a per-row write, flush or lookup does not grow with the rows already stored.
    """

    stores_records = True

    RECORD_ID_COLUMN = "__record_id"

    def preview_appended_rows(
        self,
        record_path: tuple[str, ...],
        incoming: pa.Table,
        *,
        record_id_column: str,
    ) -> pa.Table | None:
        """Run append validation and read the combined rows in their stored form."""
        self._validate_record_path(record_path)
        if incoming.num_rows:
            incoming = self._prepare_append(record_path, incoming, record_id_column)
        return self._read_all_records(record_path, record_id_column, incoming=incoming)

    @staticmethod
    def _validate_append_schema(held: list[pa.Schema], records: pa.Table) -> pa.Table:
        """Validate field identities and align the incoming columns to the held order."""
        # Check raw logical identifiers before comparing types, which may invoke
        # an extension's serializer (ITL-1371).
        identity = first_logical_identity_change(held, records)
        if identity is not None:
            raise InputValidationError(f"column {identity[0]!r}: {identity[1]}")
        # The pending schema comes last and takes precedence over the stored one
        # for column order (ITL-1367).
        records = in_held_column_order(records, list(held[-1]) if held else None)
        # A field's metadata and nested attributes must survive the append (ITL-1334).
        changed = first_changed_column(held, records.schema)
        if changed is not None:
            raise InputValidationError(f"column {changed[0]!r}: {changed[1]}")
        return records

    def __init__(
        self,
        max_hierarchy_depth: int = 10,
        _path_prefix: tuple[str, ...] = (),
        _shared_tables: "dict[str, pa.Table] | None" = None,
        _shared_pending_batches: "dict[str, pa.Table] | None" = None,
        _shared_pending_record_ids: "dict[str, set[bytes]] | None" = None,
        _shared_indexes: "dict[str, KeyIndex] | None" = None,
        _root: InMemoryArrowDatabase | None = None,
        _scoped_path: tuple[str, ...] = (),
    ):
        self._path_prefix = _path_prefix
        self._root = _root
        self._scoped_path = _scoped_path
        self.max_hierarchy_depth = max_hierarchy_depth
        self._tables: dict[str, pa.Table] = (
            _shared_tables if _shared_tables is not None else {}
        )
        self._pending_batches: dict[str, pa.Table] = (
            _shared_pending_batches if _shared_pending_batches is not None else {}
        )
        self._pending_record_ids: dict[str, set[bytes]] = (
            _shared_pending_record_ids
            if _shared_pending_record_ids is not None
            else defaultdict(set)
        )
        self._indexes: dict[str, KeyIndex] = (
            _shared_indexes if _shared_indexes is not None else {}
        )

        self._pending_commits = (
            _root._pending_commits
            if _root is not None
            else PendingCommits(
                self.RECORD_ID_COLUMN, self._pending_batches, self._pending_record_ids
            )
        )

    # ------------------------------------------------------------------
    # Path helpers
    # ------------------------------------------------------------------

    def _get_record_key(self, record_path: tuple[str, ...]) -> str:
        return "/".join(self._path_prefix + record_path)

    def _validate_record_path(self, record_path: tuple[str, ...]) -> None:
        if not record_path:
            raise ValueError("record_path cannot be empty")

        if len(self._path_prefix) + len(record_path) > self.max_hierarchy_depth:
            raise ValueError(
                f"record_path depth {len(record_path)} exceeds maximum "
                f"{self.max_hierarchy_depth - len(self._path_prefix)} "
                f"(base_path uses {len(self._path_prefix)} components)"
            )

        # Only restrict characters that break the "/".join(record_path) key scheme.
        # Unlike DeltaTableDatabase (filesystem-backed), there are no OS-level restrictions here.
        unsafe_chars = ["/", "\0"]
        for i, component in enumerate(record_path):
            if not component or not isinstance(component, str):
                raise ValueError(
                    f"record_path component {i} is invalid: {repr(component)}"
                )
            if any(char in component for char in unsafe_chars):
                raise ValueError(
                    f"record_path component {repr(component)} contains invalid characters"
                )

    # ------------------------------------------------------------------
    # Record-ID column helpers
    # ------------------------------------------------------------------

    def _ensure_record_id_column(
        self, arrow_data: "pa.Table", record_id: str | bytes
    ) -> "pa.Table":
        record_id = coerce_record_id(record_id)
        if self.RECORD_ID_COLUMN not in arrow_data.column_names:
            key_array = pa.array([record_id] * len(arrow_data), type=pa.large_binary())
            arrow_data = arrow_data.add_column(0, self.RECORD_ID_COLUMN, key_array)
        return arrow_data

    def _remove_record_id_column(self, arrow_data: "pa.Table") -> "pa.Table":
        if self.RECORD_ID_COLUMN in arrow_data.column_names:
            arrow_data = arrow_data.drop([self.RECORD_ID_COLUMN])
        return arrow_data

    def _handle_record_id_column(
        self, arrow_data: "pa.Table", record_id_column: str | None = None
    ) -> "pa.Table":
        if not record_id_column:
            return self._remove_record_id_column(arrow_data)
        if self.RECORD_ID_COLUMN in arrow_data.column_names:
            new_names = [
                record_id_column if name == self.RECORD_ID_COLUMN else name
                for name in arrow_data.schema.names
            ]
            return arrow_data.rename_columns(new_names)
        raise ValueError(
            f"Record ID column '{self.RECORD_ID_COLUMN}' not found in the table."
        )

    # ------------------------------------------------------------------
    # Deduplication
    # ------------------------------------------------------------------

    def _deduplicate_within_table(self, table: "pa.Table") -> "pa.Table":
        """Keep the last occurrence of each record ID within a single table."""
        if table.num_rows <= 1:
            return table

        ROW_INDEX = "__row_index"
        indices = pa.array(range(table.num_rows))
        table_with_idx = table.add_column(0, ROW_INDEX, indices)
        grouped = table_with_idx.group_by([self.RECORD_ID_COLUMN]).aggregate(
            [(ROW_INDEX, "max")]
        )
        max_indices = grouped[f"{ROW_INDEX}_max"].to_pylist()
        mask = pc.is_in(indices, pa.array(max_indices))
        return table.filter(mask)

    # ------------------------------------------------------------------
    # Internal helpers for duplicate detection
    # ------------------------------------------------------------------

    def _key_index(self, record_key: str, committed: "pa.Table") -> KeyIndex:
        """Return the indexes of ``committed``, the key's committed table.

        Starts them on first use; ``flush`` extends them as rows are appended.
        """
        key_index = self._indexes.get(record_key)
        if key_index is None or key_index.table is not committed:
            key_index = KeyIndex(committed)
            self._indexes[record_key] = key_index
        return key_index

    def _committed_id_index(self, record_key: str) -> dict[Any, list[int]]:
        """Return the record-ID index of the key's committed rows (empty if none)."""
        committed = self._tables.get(record_key)
        if committed is None or committed.num_rows == 0:
            return {}
        return self._key_index(record_key, committed).column(self.RECORD_ID_COLUMN)

    def _filter_existing_records(
        self, record_key: str, table: "pa.Table"
    ) -> tuple[pa.Table, set[bytes]]:
        """Filter out records whose IDs are already in pending or committed database."""
        input_ids = set(cast(list[bytes], table[self.RECORD_ID_COLUMN].to_pylist()))
        pending_ids = self._pending_record_ids[record_key]
        committed_ids = self._committed_id_index(record_key)
        durable = {
            record_id
            for record_id in input_ids
            if record_id is not None and record_id in committed_ids
        }
        all_existing = (input_ids & pending_ids) | durable
        if not all_existing:
            return table, durable
        mask = pc.invert(
            pc.is_in(table[self.RECORD_ID_COLUMN], pa.array(list(all_existing)))
        )
        return table.filter(mask), durable

    # ------------------------------------------------------------------
    # Write methods
    # ------------------------------------------------------------------

    def add_record(
        self,
        record_path: tuple[str, ...],
        record_id: str | bytes,
        record: "pa.Table",
        skip_duplicates: bool = False,
        flush: bool = False,
    ) -> None:
        data_with_id = self._ensure_record_id_column(record, record_id)
        self.add_records(
            record_path=record_path,
            records=data_with_id,
            record_id_column=self.RECORD_ID_COLUMN,
            skip_duplicates=skip_duplicates,
            flush=flush,
        )

    def add_records(
        self,
        record_path: tuple[str, ...],
        records: "pa.Table",
        record_id_column: str | None = None,
        skip_duplicates: bool = False,
        flush: bool = False,
    ) -> None:
        self._validate_record_path(record_path)

        if records.num_rows == 0:
            return

        records = self._prepare_append(record_path, records, record_id_column)
        record_key = self._get_record_key(record_path)

        # Deduplicate within the incoming batch (keep last)
        records = self._deduplicate_within_table(records)

        durable: set[bytes] = set()
        if skip_duplicates:
            records, durable = self._filter_existing_records(record_key, records)
            if records.num_rows == 0:
                report_records(record_key, added=set(), durable=durable)
                return
        else:
            # Check for conflicts in the pending batch only
            input_ids = set(
                cast(list[bytes], records[self.RECORD_ID_COLUMN].to_pylist())
            )
            pending_conflicts = input_ids & self._pending_record_ids[record_key]
            if pending_conflicts:
                raise ValueError(
                    f"Records with IDs {pending_conflicts} already exist in the "
                    f"pending batch. Use skip_duplicates=True to skip them."
                )

        # Add to pending batch
        existing_pending = self._pending_batches.get(record_key)
        if existing_pending is None:
            self._pending_batches[record_key] = records
        else:
            self._pending_batches[record_key] = pa.concat_tables(
                [existing_pending, records]
            )
        pending_ids = cast(list[bytes], records[self.RECORD_ID_COLUMN].to_pylist())
        added = set(pending_ids)
        self._pending_record_ids[record_key].update(added)
        self._pending_commits.record_receipts(record_key, added)
        report_records(record_key, added=added, durable=durable)

        if flush:
            self.flush()

    def _prepare_append(
        self,
        record_path: tuple[str, ...],
        records: pa.Table,
        record_id_column: str | None,
    ) -> pa.Table:
        """Normalize the record ID and validate the existing table's schema."""
        if record_id_column is None:
            record_id_column = records.column_names[0]

        if record_id_column not in records.column_names:
            raise ValueError(
                f"record_id_column '{record_id_column}' not found in table columns: "
                f"{records.column_names}"
            )

        # Normalise to internal column name
        if record_id_column != self.RECORD_ID_COLUMN:
            rename_map = {record_id_column: self.RECORD_ID_COLUMN}
            records = records.rename_columns(
                [rename_map.get(c, c) for c in records.column_names]
            )

        # Enforce binary record-id type — string columns are rejected to prevent
        # silent deduplication failures (set[str] & set[bytes] is always empty).
        rid_type = records[self.RECORD_ID_COLUMN].type
        if not pa.types.is_large_binary(rid_type) and not pa.types.is_binary(rid_type):
            raise TypeError(
                f"Record-id column must be pa.large_binary() or pa.binary(), "
                f"got {rid_type}. Encode the column to bytes before calling add_records()."
            )

        record_key = self._get_record_key(record_path)
        held = [
            table.schema
            for table in (
                self._tables.get(record_key),
                self._pending_batches.get(record_key),
            )
            if table is not None
        ]
        try:
            records = self._validate_append_schema(held, records)
        except InputValidationError as exc:
            raise InputValidationError(
                f"Cannot append to the table at {record_path!r}: {exc}. Nothing was written."
            ) from exc

        return records

    # ------------------------------------------------------------------
    # Flush
    # ------------------------------------------------------------------

    @property
    def keeps_field_metadata(self) -> bool:
        """Whether this database keeps Arrow field metadata: it does (ITL-1019)."""
        return True

    def pending_result(
        self, record_path: tuple[str, ...], record_id: bytes
    ) -> PendingCommit | None:
        """Return a commit dependency for a buffered result, or verify it is stored."""
        key = self._get_record_key(record_path)
        if record_id in self._pending_record_ids.get(key, ()):
            return self._pending_commits.attempt(key)
        if record_id not in self._committed_id_index(key):
            raise ValueError("The referenced result is neither stored nor pending.")
        return None

    def fail_pending_result(self, record_path: tuple[str, ...]) -> None:
        """Withdraw records depending on this table's current commit attempt."""
        self._pending_commits.finish(self._get_record_key(record_path), committed=False)

    def guard_record(
        self,
        record_path: tuple[str, ...],
        record_id: bytes,
        dependency: PendingCommit,
    ) -> AbstractContextManager[None]:
        """Prevent this record's publication until its result commits."""
        return self._pending_commits.guard(
            self._get_record_key(record_path), record_id, dependency
        )

    def guard_table_schema(
        self, record_path: tuple[str, ...], check: Callable[[pa.Schema], None]
    ) -> AbstractContextManager[None]:
        """Check the table schema when a batch queued here is promoted."""
        return self._pending_commits.guard_schema(
            self._get_record_key(record_path), check
        )

    def flush(self) -> None:
        """Promote the ready batches in the shared queue."""
        for record_key in list(self._pending_batches):
            self._flush_by_key(record_key)

    def refresh_table(self, record_path: tuple[str, ...]) -> None:
        """Nothing to refresh: every view reads the one shared store (ITL-1408).

        All views of an in-memory database share its tables, and two separate
        in-memory databases never share data, so no handle can hold an older version.
        """

    def flush_result_batch(
        self, record_path: tuple[str, ...], *, publish_records: bool
    ) -> None:
        """Promote the result table when pipeline records will reference it."""
        if publish_records:
            self.flush_pending_table(record_path)

    def flush_batch(self, record_path: tuple[str, ...]) -> None:
        """Flush the in-memory queue while honoring all pending guards."""
        try:
            self.flush()
        except OrcapodDatabaseError:
            raise
        except Exception as exc:
            raise OrcapodDatabaseWriteError(self.base_path, flush=True) from exc

    def flush_pending_table(self, record_path: tuple[str, ...]) -> None:
        """Promote one in-memory result table before publishing its references."""
        self._flush_by_key(self._get_record_key(record_path))

    def _flush_by_key(self, record_key: str) -> None:
        """Promote the ready records at one key shared by all views."""
        ready = self._pending_commits.take_ready(record_key)
        if ready is None:
            return
        pending, ids = ready
        try:
            self._promote(record_key, pending)
        except BaseException:
            self._pending_commits.fail_batch(record_key, pending, ids)
            raise
        else:
            self._pending_commits.forget(record_key, ids)
            self._pending_commits.finish(record_key, committed=True)

    def _promote(self, record_key: str, pending: "pa.Table") -> None:
        """Append the ready rows and update the committed indexes."""
        committed = self._tables.get(record_key)
        check = self._pending_commits.schema_check(record_key)
        if check is not None:
            check((pending if committed is None else committed).schema)
        if committed is None:
            self._tables[record_key] = pending.combine_chunks()
            return

        # Insert-if-not-exists: keep committed rows not overwritten by new batch,
        # then append the new batch on top.
        new_ids = pending[self.RECORD_ID_COLUMN].to_pylist()
        committed_ids = self._committed_id_index(record_key)
        if any(record_id in committed_ids for record_id in new_ids):
            mask = pc.invert(
                pc.is_in(committed[self.RECORD_ID_COLUMN], pa.array(list(new_ids)))
            )
            kept = committed.filter(mask)
            self._tables[record_key] = pa.concat_tables(
                [kept, pending]
            ).combine_chunks()
            # Rows moved: the indexes are rebuilt on the next lookup.
            self._indexes.pop(record_key, None)
            return

        appended = compact_tail(pa.concat_tables([committed, pending]))
        self._tables[record_key] = appended
        key_index = self._indexes.get(record_key)
        if key_index is not None and key_index.table is committed:
            key_index.append(pending, appended)

    # ------------------------------------------------------------------
    # Path scoping
    # ------------------------------------------------------------------

    @property
    def base_path(self) -> tuple[str, ...]:
        """The current relative root of this database view (always () for root instances)."""
        report_queue(self._pending_commits)
        return self._path_prefix

    def at(self, *path_components: str) -> "InMemoryArrowDatabase":
        """Return a new InMemoryArrowDatabase scoped to the given sub-path.

        The returned instance shares the underlying storage dicts (_tables,
        _pending_batches, _pending_record_ids) by reference, so writes
        through any view are visible to all views of the same root database.

        Raises:
            ValueError: If any path component is empty, not a str, or contains
                ``'/'`` or ``'\\0'`` (which would corrupt the ``'/'``-separated
                record key scheme).
        """
        for i, component in enumerate(path_components):
            if not component or not isinstance(component, str):
                raise ValueError(
                    f"at() path component {i} is invalid: {repr(component)}"
                )
            if "/" in component or "\0" in component:
                raise ValueError(
                    f"at() path component {repr(component)} contains an invalid character "
                    "('/' or '\\0')"
                )
        new_root = self._root if self._root is not None else self
        new_scoped_path = self._scoped_path + path_components
        return InMemoryArrowDatabase(
            max_hierarchy_depth=self.max_hierarchy_depth,
            _path_prefix=self._path_prefix + path_components,
            _shared_tables=self._tables,
            _shared_pending_batches=self._pending_batches,
            _shared_pending_record_ids=self._pending_record_ids,
            _shared_indexes=self._indexes,
            _root=new_root,
            _scoped_path=new_scoped_path,
        )

    def list_sources(self) -> list[tuple[str, ...]]:
        """Return all stored record paths under this database's prefix.

        Returns a sorted list of record path tuples, each relative to
        this instance's prefix (consistent with ``DeltaTableDatabase.list_sources``).
        """
        prefix = "/".join(self._path_prefix)
        prefix_slash = prefix + "/" if prefix else ""
        seen: set[str] = set()
        for key in list(self._tables.keys()) + list(self._pending_batches.keys()):
            if prefix == "":
                # Root instance: all keys are relative
                seen.add(key)
            elif key.startswith(prefix_slash):
                # Strip the prefix and leading slash to get relative key
                seen.add(key[len(prefix_slash) :])
        return sorted(tuple(k.split("/")) for k in seen if k)

    def list_table_paths(self, prefix: tuple[str, ...] = ()) -> list[tuple[str, ...]]:
        """List the paths of the tables stored under ``prefix``.

        Exact: every table, flushed or still pending, whose path starts with
        ``prefix``. Nothing is read.

        Args:
            prefix: Leading path components, relative to ``self.base_path``.

        Returns:
            The table paths, relative to ``self.base_path``, sorted.
        """
        full_prefix = self._path_prefix + prefix
        skip = len(self._path_prefix)
        found: set[tuple[str, ...]] = set()
        for key in list(self._tables.keys()) + list(self._pending_batches.keys()):
            path = tuple(key.split("/"))
            if path[: len(full_prefix)] == full_prefix:
                found.add(path[skip:])
        return sorted(found)

    def table_exists(self, record_path: tuple[str, ...]) -> bool:
        """Return ``True`` if a table exists at ``record_path``.

        This is a cheap existence check that does NOT load any records.

        Args:
            record_path: Path components identifying the table, relative to
                ``self.base_path``.

        Returns:
            ``True`` if a table exists at the given path, ``False`` otherwise.
        """
        key = "/".join(self._path_prefix + record_path)
        return key in self._tables or key in self._pending_batches

    # ------------------------------------------------------------------
    # Read helpers
    # ------------------------------------------------------------------

    def get_table_schema(self, record_path: tuple[str, ...]) -> pa.Schema | None:
        """Return the committed schema or the schema of a new, queued table."""
        key = self._get_record_key(record_path)
        table = self._tables.get(key)
        if table is None:
            table = self._pending_batches.get(key)
        return None if table is None else table.schema

    def _combined_table(
        self, record_key: str, incoming: pa.Table | None = None
    ) -> pa.Table | None:
        """Read the committed rows followed by the queue, including a previewed batch."""
        parts = []
        committed = self._tables.get(record_key)
        if committed is not None and committed.num_rows > 0:
            parts.append(committed)
        pending = self._pending_batches.get(record_key)
        if incoming is not None and incoming.num_rows:
            pending = (
                incoming if pending is None else pa.concat_tables([pending, incoming])
            )
        if pending is not None and pending.num_rows > 0:
            parts.append(pending)
        if not parts:
            return None
        return parts[0] if len(parts) == 1 else pa.concat_tables(parts)

    # ------------------------------------------------------------------
    # Read methods
    # ------------------------------------------------------------------

    def get_record_by_id(
        self,
        record_path: tuple[str, ...],
        record_id: str | bytes,
        record_id_column: str | None = None,
        flush: bool = False,
    ) -> "pa.Table | None":
        if flush:
            self.flush()

        record_id = coerce_record_id(record_id)
        record_key = self._get_record_key(record_path)

        # Check pending first
        if record_id in self._pending_record_ids[record_key]:
            pending = self._pending_batches[record_key]
            filtered = pending.filter(pc.field(self.RECORD_ID_COLUMN) == record_id)
            if filtered.num_rows > 0:
                return self._handle_record_id_column(filtered, record_id_column)

        # Check committed database
        committed = self._tables.get(record_key)
        if committed is None:
            return None
        filtered = committed.filter(pc.field(self.RECORD_ID_COLUMN) == record_id)
        if filtered.num_rows == 0:
            return None
        report_records(record_key, added=set(), durable={record_id})
        return self._handle_record_id_column(filtered, record_id_column)

    def get_all_records(
        self,
        record_path: tuple[str, ...],
        record_id_column: str | None = None,
    ) -> "pa.Table | None":
        return self._read_all_records(record_path, record_id_column)

    def _read_all_records(
        self,
        record_path: tuple[str, ...],
        record_id_column: str | None,
        *,
        incoming: pa.Table | None = None,
    ) -> pa.Table | None:
        """Present all rows with the requested name for their record IDs."""
        record_key = self._get_record_key(record_path)
        table = self._combined_table(record_key, incoming)
        if table is None:
            return None
        return self._handle_record_id_column(table, record_id_column)

    def get_records_by_ids(
        self,
        record_path: tuple[str, ...],
        record_ids: "Collection[str | bytes]",
        record_id_column: str | None = None,
        flush: bool = False,
    ) -> "pa.Table | None":
        if flush:
            self.flush()

        record_ids_list = [coerce_record_id(r) for r in record_ids]
        if not record_ids_list:
            return None

        record_key = self._get_record_key(record_path)
        table = self._combined_table(record_key)
        if table is None:
            return None

        filtered = table.filter(
            pc.is_in(table[self.RECORD_ID_COLUMN], pa.array(record_ids_list))
        )
        if filtered.num_rows == 0:
            return None
        return self._handle_record_id_column(filtered, record_id_column)

    def to_config(self, db_registry: DatabaseRegistry | None = None) -> dict[str, Any]:
        """Serialize database configuration to a JSON-compatible dict.

        When called on a scoped instance (``self._root is not None``) with a
        ``db_registry``, emits a compact scoped format that references the root
        database by registry key plus the scoped path.  The root config is
        registered in the registry, not inlined.

        When called without a registry, or on a root instance, emits the
        existing flat format unchanged (backward compatible).
        """
        if self._root is not None and db_registry is not None:
            root_config = (
                self._root.to_config()
            )  # root emits its own format (no registry)
            ref = db_registry.register(root_config)
            return {
                "type": "scoped",
                "ref": ref,
                "path": list(self._scoped_path),
            }
        return {
            "type": "in_memory",
            "base_path": list(self._path_prefix),
            "max_hierarchy_depth": self.max_hierarchy_depth,
        }

    @classmethod
    def from_config(cls, config: dict[str, Any]) -> "InMemoryArrowDatabase":
        """Reconstruct an InMemoryArrowDatabase from a config dict."""
        return cls(
            max_hierarchy_depth=config.get("max_hierarchy_depth", 10),
            _path_prefix=tuple(config.get("base_path", [])),
        )

    def get_records_with_column_value(
        self,
        record_path: tuple[str, ...],
        column_values: "Collection[tuple[str, Any]] | Mapping[str, Any]",
        record_id_column: str | None = None,
        flush: bool = False,
        *,
        columns: Collection[str] | None = None,
    ) -> "pa.Table | None":
        if flush:
            self.flush()

        record_key = self._get_record_key(record_path)
        committed = self._tables.get(record_key)
        if committed is not None and committed.num_rows == 0:
            committed = None
        pending = self._pending_batches.get(record_key)
        if pending is not None and pending.num_rows == 0:
            pending = None
        if committed is None and pending is None:
            return None

        pair_list: list[tuple[str, Any]]
        if isinstance(column_values, Mapping):
            pair_list = list(cast(Mapping[str, Any], column_values).items())
        else:
            pair_list = cast(list[tuple[str, Any]], list(column_values))

        expressions = [pc.field(c) == v for c, v in pair_list]
        combined_expr = expressions[0]
        for expr in expressions[1:]:
            combined_expr = combined_expr & expr

        parts = []
        if committed is not None:
            parts.append(
                self._filter_committed(record_key, committed, pair_list, combined_expr)
            )
        if pending is not None:
            parts.append(pending.filter(combined_expr))
        filtered = parts[0] if len(parts) == 1 else pa.concat_tables(parts)
        if filtered.num_rows == 0:
            return None
        if columns is not None:
            filtered = filtered.select([*columns, self.RECORD_ID_COLUMN])
        return self._handle_record_id_column(filtered, record_id_column)

    def _filter_committed(
        self,
        record_key: str,
        committed: "pa.Table",
        pair_list: list[tuple[str, Any]],
        expression: "pc.Expression",
    ) -> "pa.Table":
        """Return the committed rows matching ``expression``, in table order."""
        return matching_rows(
            self._key_index(record_key, committed), pair_list, expression
        )
