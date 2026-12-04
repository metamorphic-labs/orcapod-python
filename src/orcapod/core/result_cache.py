"""ResultCache — shared result caching logic for CachedDataFunction and CachedFunctionPod.

Owns the database, record path, lookup (with match strategy), store,
conflict resolution, and auto-flush behavior.  Both ``CachedDataFunction``
and ``CachedFunctionPod`` delegate to a ``ResultCache`` instance.
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

import pyarrow as pa

from orcapod.core.data_function_types import StoredColumn
from orcapod.core.database_writes import track_database_write
from orcapod.errors import (
    InputValidationError,
    OrcapodDatabaseReadError,
    OrcapodDatabaseWriteError,
)
from orcapod.hashing.arrow_hashers import ARROW_HASH_LABEL
from orcapod.contexts.stored import (
    StaleTables,
    keep_rows_of_data_context,
    require_same_data_context,
    account_for_stale_tables,
    find_stale_tables,
    report_rows_of_other_data_contexts,
    with_data_context,
)
from orcapod.protocols.core_protocols import DataProtocol
from orcapod.protocols.database_protocols import (
    ArrowDatabaseProtocol,
    read_committed_records,
)
from orcapod.system_constants import (
    RESULT_DB_SCHEMA_VERSION,
    constants,
)

from orcapod.utils.schema_utils import require_names_not_system

if TYPE_CHECKING:
    from orcapod.protocols.core_protocols.datagrams import DatagramProtocol

logger = logging.getLogger(__name__)


def pod_timestamp_type() -> pa.DataType:
    """The Arrow type of a result row's ``__pod_ts`` column: UTC microseconds."""
    return pa.timestamp("us", tz="UTC")


COMMON_RESULT_COLUMNS: tuple[StoredColumn, ...] = (
    StoredColumn(
        constants.INPUT_DATA_HASH_COL,
        bytes,
        "large_binary",
        True,
        "the hash of the input data: the key a result is looked up by",
        hash_label=ARROW_HASH_LABEL,
        covers="the input data's values and types, as an Arrow row "
        + "(docs/reference/hashing.md)",
    ),
    StoredColumn(
        constants.POD_TIMESTAMP,
        datetime,
        "timestamp[us, tz=UTC]",
        True,
        "when the result was stored; the newest wins, with ties broken by the greater result id",
    ),
    StoredColumn(
        constants.DATA_CONTEXT_COL,
        str,
        "large_string",
        False,
        "the key of the data context that wrote the row (std:v1:default)",
    ),
)
"""The columns every result table has besides its type's own and the outputs (ITL-1259).

Their layout is ``RESULT_DB_SCHEMA_VERSION`` (``rdb_v1``), the last component of every
result table path. The other common columns depend on the function: each output key,
with its declared type, and ``_source_<key>`` (``RESULT_TOKEN_COLUMN``), the output's
source-info token ``<uri parts joined by ":">::<result record id hex>::<key>``. The
row's record id (a UUID, 16 bytes) is kept by the database as its record id column. A
data function type's own columns (``pf_var_*``, ``pf_exec_*``) are declared by the type
(``core/data_function_types.py``).
"""

RESULT_TOKEN_COLUMN = StoredColumn(
    f"{constants.SOURCE_PREFIX}<key>",
    str,
    "large_string",
    True,
    "the output's source-info token; one string, or null",
)
"""The declared column of every output's source-info token (ITL-1563).

Stated once, for every function: the column is a nullable ``large_string`` whatever a
write holds, and a null token is a ``large_string`` null. ``ResultCache.store`` refuses
a row whose token column has any other type, so a table's token type never follows
the values of a write, and stores a null for an output whose row has no token column,
so every stored row has every declared token column. The stored field is this one
whatever the row's own field says: a row's non-nullable token field is stored
nullable. A token column that names no
output of the row is refused. Custom token types are not supported.
"""

_OUTPUT_KEYS_TYPE = pa.large_list(pa.large_string())
OUTPUT_KEYS_COLUMN = StoredColumn(
    "output_keys",
    list[str] | None,
    str(_OUTPUT_KEYS_TYPE),
    True,
    "the output names in declared order on every new row. Null means the row "
    + "predates this column. Nothing compares this column today",
)
_OUTPUT_KEYS_FIELD = pa.field(
    f"{constants.PF_VARIATION_PREFIX}{OUTPUT_KEYS_COLUMN.name}", _OUTPUT_KEYS_TYPE
)


def with_recorded_output_keys(table: pa.Table) -> pa.Table:
    """Supply null output-key metadata for rows from before the column existed."""
    index = table.schema.get_field_index(_OUTPUT_KEYS_FIELD.name)
    if index == -1:
        return table.append_column(
            _OUTPUT_KEYS_FIELD, pa.nulls(table.num_rows, type=_OUTPUT_KEYS_TYPE)
        )
    field = table.schema.field(index)
    if not field.nullable:
        return table.set_column(index, field.with_nullable(True), table.column(index))
    return table


def _with_declared_token_columns(
    data_table: pa.Table, output_keys: tuple[str, ...], carried: pa.Schema
) -> pa.Table:
    """Give a result row exactly its declared token columns, in output order.

    Every output has one token column, the declared field ``RESULT_TOKEN_COLUMN``
    whatever the row's own field says: a column the row has is wrapped again under
    the declared field (the same array, never a cast), so a non-nullable field of
    the row is stored nullable; a row that has none for an output gets it as a null.
    The columns are laid out as an ordinary result row is, the outputs and then their
    token columns in output order.

    Args:
        data_table: The output row, with the source-info columns it has.
        output_keys: The row's output keys, in order.
        carried: The schema of the row's own token columns
            (``DataProtocol.source_info_table``), checked alongside the token
            fields in ``data_table`` for the required Arrow type.

    Returns:
        The row with one token column per output.

    Raises:
        InputValidationError: If a ``_source_<key>`` column has another type than
            ``RESULT_TOKEN_COLUMN`` declares, in the row or in ``carried`` (naming
            each such column and both types), or names no output of the row.
    """
    prefix = constants.SOURCE_PREFIX
    declared_type = RESULT_TOKEN_COLUMN.arrow_type
    token_fields = [f for f in data_table.schema if f.name.startswith(prefix)]
    # The type each token column has: the row's own where it is not the declared
    # one, otherwise the table's.
    given = {field.name: field.type for field in token_fields}
    for field in carried:
        if field.name.startswith(prefix) and str(field.type) != declared_type:
            given[field.name] = field.type
    other = {name: kind for name, kind in given.items() if str(kind) != declared_type}
    if other:
        columns = ", ".join(f"{name!r} is {kind}" for name, kind in other.items())
        raise InputValidationError(
            "A function result's source-info token is one string: every token "
            f"column of a result table is {declared_type} (nullable), but "
            f"{columns}. Nothing was written. Give each output one string token, or "
            "none (a null token)."
        )
    declared = [f"{prefix}{key}" for key in output_keys]
    stray = [field.name for field in token_fields if field.name not in declared]
    if stray:
        raise InputValidationError(
            f"A function result has one source-info token column per output, but "
            f"{stray} name no output of the result (its outputs are "
            f"{list(output_keys)}). Nothing was written."
        )
    token_type = pa.large_string()
    tokens = [
        data_table.column(name)
        if name in data_table.column_names
        else pa.nulls(data_table.num_rows, type=token_type)
        for name in declared
    ]
    outputs = data_table.drop_columns([field.name for field in token_fields])
    for name, token in zip(declared, tokens):
        outputs = outputs.append_column(
            pa.field(name, token_type, nullable=RESULT_TOKEN_COLUMN.nullable), token
        )
    return outputs


def read_stored_result_table(
    database: ArrowDatabaseProtocol,
    path: tuple[str, ...],
    *,
    record_id_column: str | None = None,
    committed_only: bool = False,
) -> pa.Table | None:
    """Read a raw result table and refuse reserved user names before decoding."""
    table = (
        read_committed_records(database, path, record_id_column)
        if committed_only
        else database.get_all_records(path, record_id_column=record_id_column)
    )
    if table is not None:
        try:
            _check_result_table(table, record_id_column)
        except InputValidationError as exc:
            location = "/".join(database.base_path + path)
            raise InputValidationError(
                f"{exc} Stored result table: {location}"
            ) from exc
    return table


def _check_result_table(table: pa.Table, record_id_column: str | None) -> None:
    """Refuse reserved output names using the result table's own column roles."""
    stored_result_output_columns(table.schema, record_id_column)


def stored_result_output_columns(
    schema: pa.Schema, record_id_column: str | None
) -> tuple[str, ...]:
    """Return the user outputs, in stored order, after validating column names."""
    names = set(schema.names)
    bookkeeping = {column.name for column in COMMON_RESULT_COLUMNS}
    if record_id_column is not None:
        bookkeeping.add(record_id_column)
    bookkeeping.update(
        name
        for name in names
        if name.startswith(
            (constants.PF_VARIATION_PREFIX, constants.PF_EXECUTION_PREFIX)
        )
    )
    source_info = {
        f"{constants.SOURCE_PREFIX}{name}"
        for name in names
        if not name.startswith(constants.DATAGRAM_PREFIX)
    }
    outputs = names - bookkeeping - source_info
    require_names_not_system(outputs)
    return tuple(name for name in schema.names if name in outputs)


def context_result_path(
    uri: tuple[str, ...], context_parameter: str | None
) -> tuple[str, ...]:
    """Scope context-taking results without adding to the store's required depth."""
    if context_parameter is None:
        return uri
    *name_path, output_schema_hash, major_version, function_type = uri
    return (
        *name_path,
        f"{output_schema_hash}:{major_version}:ctx:{context_parameter}",
        function_type,
    )


class ResultCache:
    """Shared result caching backed by an ``ArrowDatabaseProtocol``.

    Provides lookup (by input data hash + optional additional constraints),
    store (output data + variation/execution metadata + timestamp), conflict
    resolution (most-recent-timestamp wins), and auto-flush.

    The match strategy is extensible: the default lookup matches on
    ``INPUT_DATA_HASH_COL`` only, but callers can supply additional
    constraints (e.g. function variation columns) to narrow the match.
    This is the hook for future match-tier support (see docs/dev/design_issues/ P6).

    Args:
        result_database: The database to store/retrieve cached results.
        record_path: The record path tuple for scoping records in the database.
        auto_flush: If True, flush the database after each database operation.
    """

    # Meta column indicating whether the result was freshly computed
    RESULT_COMPUTED_FLAG = f"{constants.META_PREFIX}computed"

    def __init__(
        self,
        result_database: ArrowDatabaseProtocol,
        record_path: tuple[str, ...],
        revision: str,
        auto_flush: bool = True,
        delivers_side_effects: bool = False,
        name_path: tuple[str, ...] | None = None,
        *,
        variation_columns: tuple[StoredColumn, ...] = (),
    ) -> None:
        """Create a result cache over one result table.

        Args:
            result_database: The store holding the result table.
            record_path: Path of the result table up to the data function type: the
                function's uri.
            revision: The revision component of the data function type's record
                (``rev1``, ``DataFunctionTypeDeclaration.revision_component``). The
                table is at ``record_path + (revision, RESULT_DB_SCHEMA_VERSION)``.
            auto_flush: Whether to flush the database after each stored result.
            delivers_side_effects: Whether computing a result is an external action
                (a function pod that takes the invocation context). Such a cache
                fails, instead of computing again, when it finds results stored
                under another data context or at an older table layout.
            name_path: The beginning of ``record_path`` up to the function's name,
                the part that holds no hash. Result tables written before v0.3 are
                looked for under it, whatever hashes their paths hold (ITL-954).
                ``None`` looks at the paths computed from ``record_path`` only.
            variation_columns: The type's declared variation columns and their
                stored nullability. Undeclared columns are nullable.
        """
        self._result_database = result_database
        self._record_path = record_path
        self._revision = revision
        self._auto_flush = auto_flush
        self._delivers_side_effects = delivers_side_effects
        self._name_path = name_path
        self._variation_nullability = {
            column.name: column.nullable for column in variation_columns
        }
        self._records_output_keys = OUTPUT_KEYS_COLUMN in variation_columns
        # Set once a read has reported the stored rows it skipped.
        self._skipped_rows_reported = False
        # Set once stored results of other generations have been accounted for.
        self._stale_tables_checked = False

    @property
    def result_database(self) -> ArrowDatabaseProtocol:
        """The underlying database."""
        return self._result_database

    @property
    def record_path(self) -> tuple[str, ...]:
        """The versioned path where records are stored.

        Returns ``_record_path + (revision, RESULT_DB_SCHEMA_VERSION)``: the actual
        storage location of result records. The type's record revision and the common
        layout are the last two components (ITL-1259).
        """
        return self._versioned_record_path

    @property
    def _versioned_record_path(self) -> tuple[str, ...]:
        """Result DB path: the uri, the type's revision, the common layout."""
        return self._record_path + (self._revision, RESULT_DB_SCHEMA_VERSION)

    def set_auto_flush(self, on: bool = True) -> None:
        """Set auto-flush behavior."""
        self._auto_flush = on

    def stale_tables(
        self, data_context_key: str, include_current: bool = True
    ) -> StaleTables:
        """Find stored results of other generations: rows this cache will not use.

        Result tables of another layout, or of another revision of the data function
        type's record (``rev1``), anywhere under its function's name (ITL-954,
        ITL-1259), and, for a cache whose function delivers side effects, rows of
        another data context in the current table (ITL-944). The tables are only read.

        Args:
            data_context_key: Key of the caller's data context.
            include_current: Whether to read the current table and count its rows
                of another data context.

        Returns:
            What ``find_stale_tables`` found; empty when there is nothing.
        """
        return find_stale_tables(
            self._result_database,
            current=(self._versioned_record_path, data_context_key)
            if self._delivers_side_effects and include_current
            else None,
            name_path=self._name_path,
            result_revision=self._revision,
        )

    def stale_tables_accounted_for(self) -> None:
        """Record that the owner of this cache accounted for what ``stale_tables`` found.

        A node that delivers side effects accounts for its result tables together
        with its pipeline table, in one error or one warning; this cache then does
        not report or refuse them a second time.
        """
        self._stale_tables_checked = True

    def check_before_side_effect(self, data_context_key: str) -> None:
        """Apply the stale-table check even when a call bypasses cache lookup."""
        if self._delivers_side_effects:
            self._account_for_stale_tables(data_context_key)

    def _account_for_stale_tables(self, data_context_key: str) -> None:
        """Report or refuse, once per cache object, stored results of other generations.

        Raises:
            SideEffectLogDataContextError: If this cache's function delivers side
                effects and such results exist; nothing has been computed then.
        """
        if self._stale_tables_checked:
            return
        account_for_stale_tables(
            self.stale_tables(data_context_key),
            delivers_side_effects=self._delivers_side_effects,
            current_context=data_context_key,
        )
        self._stale_tables_checked = True

    def lookup(
        self,
        input_data: DataProtocol,
        additional_constraints: dict[str, Any] | None = None,
        *,
        data_context_key: str,
    ) -> DataProtocol | None:
        """Look up a cached output data for *input_data*.

        The default match is by ``INPUT_DATA_HASH_COL`` among the rows written under
        the data context ``data_context_key``: a result stored under another data
        context for the same input hash is not a match (ITL-944).
        *additional_constraints* can narrow the match further (e.g. by
        function variation hash for stricter cache invalidation).

        If multiple records match, the newest stored timestamp wins. On a tie,
        the greater result id (UUIDv7, compared as bytes) wins.

        Args:
            input_data: The input data whose content hash is the
                primary lookup key.
            additional_constraints: Optional extra column-value pairs to
                include in the lookup query. Values may be ``bytes`` (for
                binary hash columns) or other scalar types (e.g. ``str``
                for ``function_name``).
            data_context_key: Key of the caller's data context. Only rows written
                under it are matched, and the returned data carries it.

        Returns:
            The cached output data with ``RESULT_COMPUTED_FLAG: False``
            in its meta, or ``None`` if no match was found.
        """
        from orcapod.core.datagrams import Data

        require_same_data_context(input_data.data_context_key, data_context_key)
        self._account_for_stale_tables(data_context_key)

        RECORD_ID_COL = "_record_id"

        constraints: dict[str, Any] = {
            constants.INPUT_DATA_HASH_COL: input_data.content_hash().to_prefixed_digest(),
        }
        if additional_constraints:
            if constants.DATA_CONTEXT_COL in additional_constraints:
                raise ValueError(
                    f"additional_constraints must not constrain "
                    f"{constants.DATA_CONTEXT_COL!r}: a lookup always matches the "
                    "caller's data context only."
                )
            constraints.update(additional_constraints)
        constraints[constants.DATA_CONTEXT_COL] = data_context_key

        result_table = self._result_database.get_records_with_column_value(
            self._versioned_record_path,
            constraints,
            record_id_column=RECORD_ID_COL,
        )

        if result_table is None or result_table.num_rows == 0:
            return None

        try:
            _check_result_table(result_table, RECORD_ID_COL)
        except InputValidationError as exc:
            path = self._result_database.base_path + self._versioned_record_path
            raise OrcapodDatabaseReadError("/".join(path), path) from exc

        if result_table.num_rows > 1:
            logger.info(
                "Cache conflict resolution: %d records for constraints %s, "
                "taking newest timestamp, with ties broken by the greater result id",
                result_table.num_rows,
                list(constraints.keys()),
            )
            result_table = result_table.sort_by(
                [(constants.POD_TIMESTAMP, "descending"), (RECORD_ID_COL, "descending")]
            ).take([0])

        record_id_bytes = result_table.to_pylist()[0][RECORD_ID_COL]
        # Convert bytes back to uuid.UUID (stored as binary(16) in the DB)
        record_uuid = (
            uuid.UUID(bytes=bytes(record_id_bytes))
            if record_id_bytes is not None
            else None
        )
        # Drop lookup columns from the returned data
        drop_cols = [RECORD_ID_COL] + [
            c for c in constraints if c in result_table.column_names
        ]
        result_table = result_table.drop_columns(drop_cols)
        if self._records_output_keys:
            result_table = with_recorded_output_keys(result_table)

        return Data(
            result_table,
            record_uuid=record_uuid,
            meta_info={self.RESULT_COMPUTED_FLAG: False},
            data_context=data_context_key,
        )

    def store(
        self,
        input_data: DataProtocol,
        output_data: DataProtocol,
        variation_datagram: "DatagramProtocol",
        execution_datagram: "DatagramProtocol",
        skip_duplicates: bool = False,
        *,
        data_context_key: str,
    ) -> None:
        """Store an output data in the cache.

        Stores the output data data alongside function variation and
        execution metadata (as Datagrams), input data hash, a timestamp and the
        key of the data context that wrote the row (``__data_context``).

        Args:
            input_data: The input data (used for its content hash).
            output_data: The computed output data to store.
            variation_datagram: Function variation metadata as a Datagram.
            execution_datagram: Execution environment metadata as a Datagram.
            skip_duplicates: If True, skip a record with the same output UUID
                already pending or stored.
            data_context_key: Key of the caller's data context, stored on the row.

        Raises:
            InputValidationError: If a source-info token column of ``output_data``
                is not a ``large_string`` (``RESULT_TOKEN_COLUMN``) or names no
                output of ``output_data``; nothing is written. An output with no
                token column is stored with a null token.
            OrcapodDatabaseWriteError: If the database refuses the write, including
                when the output UUID already exists and ``skip_duplicates=False``.
        """
        require_same_data_context(input_data.data_context_key, data_context_key)
        require_same_data_context(output_data.data_context_key, data_context_key)
        self._account_for_stale_tables(data_context_key)

        data_table = output_data.as_table(columns={"source": True})
        data_table = _with_declared_token_columns(
            data_table, output_data.keys(), output_data.source_info_table().schema
        )

        # Add variation and execution columns with prefixes.
        # Use a running counter for insertion position since add_column shifts indices.
        col_idx = 0
        var_table = variation_datagram.as_table()
        for field in var_table.schema:
            name = field.name
            data_table = data_table.add_column(
                col_idx,
                pa.field(
                    f"{constants.PF_VARIATION_PREFIX}{name}",
                    field.type,
                    nullable=self._variation_nullability.get(name, True),
                ),
                var_table.column(name),
            )
            col_idx += 1

        exec_table = execution_datagram.as_table()
        for name in exec_table.column_names:
            data_table = data_table.add_column(
                col_idx,
                f"{constants.PF_EXECUTION_PREFIX}{name}",
                exec_table.column(name),
            )
            col_idx += 1

        # Add input data hash as large_binary at position 0 (v1 schema).
        data_table = data_table.add_column(
            0,
            constants.INPUT_DATA_HASH_COL,
            pa.array(
                [input_data.content_hash().to_prefixed_digest()], type=pa.large_binary()
            ),
        )

        data_table = data_table.append_column(
            constants.POD_TIMESTAMP,
            pa.array([datetime.now(timezone.utc)], type=pod_timestamp_type()),
        )
        data_table = with_data_context(data_table, data_context_key)

        path = self._versioned_record_path
        result_id = output_data.datagram_uuid.bytes
        try:
            with track_database_write(
                self._result_database,
                path,
                function=True,
            ):
                self._result_database.add_record(
                    path,
                    result_id,
                    data_table,
                    skip_duplicates=skip_duplicates,
                )
        except OrcapodDatabaseReadError:
            # The stored table could not be read: report the read failure itself.
            raise
        except Exception as exc:
            raise OrcapodDatabaseWriteError(path) from exc
        if self._auto_flush:
            try:
                self._result_database.flush()
            except OrcapodDatabaseReadError:
                # The stored table could not be read: report the read failure itself.
                raise
            except Exception as exc:
                # Views of one database share their pending writes, so the batch that
                # failed may be an earlier row's or another table's.
                raise OrcapodDatabaseWriteError(
                    self._result_database.base_path, flush=True
                ) from exc

    def store_if_missing(
        self,
        input_data: DataProtocol,
        output_data: DataProtocol,
        variation_datagram: "DatagramProtocol",
        execution_datagram: "DatagramProtocol",
        *,
        data_context_key: str,
    ) -> DataProtocol | None:
        """Store ``output_data`` unless a result for ``input_data`` is stored (ITL-1503).

        The conditional write: the table is looked up as ``lookup`` does (input
        data hash and data context; committed and queued rows alike). When a
        result is there, nothing is written and that result is returned: the
        caller discards its own and uses the stored one. Otherwise
        ``output_data`` is stored.

        The guarantee, and its whole extent: on one event loop or one thread,
        over one database object and its views, two computations for one input
        data hash and data context store one result, when no conditional write
        for that table is made from inside a callback that runs between another
        conditional write's lookup and the end of its commit (a schema guard
        during a commit, or a custom logical-type encoder during serialization,
        are examples). The lookup and the write are synchronous with no await
        between them, and nothing more: there is no lock.

        Not covered:

        - several threads on one database object (two jobs run in threads, or a
          batch commit of the table that overlaps the lookup);
        - a conditional write for the table made from inside a callback that
          runs between another conditional write's lookup and the end of its
          commit. Two examples: a schema guard during a commit (the write's own
          flush or a separate one; the rows being committed are in neither the
          queue nor the table), and a custom logical-type encoder while the row
          is serialized (after the lookup missed, before the row is queued);
        - another database handle or another process;
        - an unconditional ``store`` (a function with its own result database,
          called with ``skip_cache_lookup=True``, stores another row).

        Args:
            input_data: The input data (its content hash is the key).
            output_data: The computed output data.
            variation_datagram: Function variation metadata as a Datagram.
            execution_datagram: Execution environment metadata as a Datagram.
            data_context_key: Key of the caller's data context.

        Returns:
            The result already stored, as ``lookup`` returns it, or ``None`` when
            ``output_data`` was stored.
        """
        stored = self.lookup(input_data, data_context_key=data_context_key)
        if stored is not None:
            return stored
        self.store(
            input_data,
            output_data,
            variation_datagram,
            execution_datagram,
            data_context_key=data_context_key,
        )
        return None

    def get_all_records(
        self, data_context_key: str, include_system_columns: bool = False
    ) -> "pa.Table | None":
        """Return the cached records written under the data context ``data_context_key``.

        Rows written under another data context are not current entries; they stay
        in the table and are not returned (ITL-944). The ``__data_context`` column is
        not part of the returned table.

        Args:
            data_context_key: Key of the caller's data context.
            include_system_columns: If True, include system columns
                (e.g. record_id) in the result.

        Returns:
            A PyArrow table of cached results, or ``None`` if empty.
        """
        self._account_for_stale_tables(data_context_key)

        record_id_column = constants.DATA_RECORD_ID if include_system_columns else None
        result_table = read_stored_result_table(
            self._result_database,
            self._versioned_record_path,
            record_id_column=record_id_column,
        )
        if result_table is None:
            return None
        stored_rows = result_table.num_rows
        result_table = keep_rows_of_data_context(result_table, data_context_key)
        if result_table.num_rows < stored_rows and not self._skipped_rows_reported:
            self._skipped_rows_reported = True
            report_rows_of_other_data_contexts(
                self._result_database.base_path + self._versioned_record_path,
                stored_rows - result_table.num_rows,
            )
        if result_table.num_rows == 0:
            return None
        if self._records_output_keys:
            result_table = with_recorded_output_keys(result_table)
        return result_table.drop([constants.DATA_CONTEXT_COL])
