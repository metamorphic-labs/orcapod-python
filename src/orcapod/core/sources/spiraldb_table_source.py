"""SpiralDBTableSource — a RootSource that streams a keyed SpiralDB table.

The source is built from the table's metadata alone (schema, key columns, SpiralDB's
table id): no row is read until one is asked for. Rows then arrive in batches, so a
read holds one of SpiralDB's batches at a time whatever the table's size. The table's
primary-key (key-schema) columns are the tag columns by default.

Requires the ``spiraldb`` optional extra: ``pip install orcapod[spiraldb]``.
Authentication is spiral-sdk's: ``SPIRAL_*`` environment variables, or the credentials
``spiral login`` saved.
The SDK client is used by every source of one service address and sign-in in a process
(ITL-1457), and by its restricted copies. Use a new source after changing the SDK
endpoint, credentials or options: it signs in again. Use the source as a context manager
or call ``close()`` after its reads and jobs have finished; no other source is affected.

Example::

    # Default dataset, PK columns become tag columns automatically
    source = SpiralDBTableSource("my-project-123456", "sensor_reading", limit=1000)

    # Only the rows of one sensor
    source = SpiralDBTableSource(
        "my-project-123456", "sensor_reading", where={"sensor_id": 106}
    )

    # The same restriction added to a built source: a new source, same identity
    source = SpiralDBTableSource("my-project-123456", "sensor_reading").where(sensor_id=106)

    # Only a window of a column, half-open: col("timestamp") >= start and < stop
    source = SpiralDBTableSource("my-project-123456", "sensor_reading").where(
        col("timestamp") >= start, col("timestamp") < stop
    )

    # The reading time is a key column (a tag); also offer it as data
    source = SpiralDBTableSource(
        "my-project-123456", "sensor_reading", tags_as_data={"timestamp": "reading_time"}
    )

    # Explicit dataset, tag columns overridden
    source = SpiralDBTableSource(
        "my-project-123456", "sensor_reading", dataset="my_dataset", tag_columns=["sensor_id"]
    )
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import os
from collections.abc import (
    AsyncIterator,
    Collection,
    Generator,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from concurrent.futures import ThreadPoolExecutor
from threading import Lock
from types import TracebackType
from typing import TYPE_CHECKING, Any, ClassVar, NamedTuple, cast

import pyarrow as pa
from typing_extensions import override

from orcapod import contexts
from orcapod.core.data_tags import TagOnlyColumns, source_data_tags
from orcapod.core.sources.base import (
    DEFINING_RESTRICTION_KEY,
    RootSource,
    saved_tag_only_columns,
)
from orcapod.core.sources.spiraldb_entries import (
    encoded_columns,
    presented_schema,
    reference_column,
    reference_keys,
    require_only_encodings,
)
from orcapod.core.sources.derived_source import validate_tags_as_data
from orcapod.core.sources.provisional import warn_provisional_tags_as_data
from orcapod.core.sources.source_ids import joined_location, location_source_name
from orcapod.core.sources.spiraldb_table_writes import (
    checked_rows,
    distinct_rows,
    key_arrays,
    matching_row_keys,
    require_primary_key,
)
from orcapod.core.sources.stream_builder import (
    SourceStreamBuilder,
    key_column_type_allowed,
    normalize_record_id_columns,
    require_live_logical_types,
    require_source_column_names,
    require_supported_nullable_types,
    row_identifiers,
)
from orcapod.core.streams.arrow_table_stream import (
    ArrowTableStream,
)
from orcapod.core.streams.base import check_head_size
from orcapod.core.streams.view import StreamView, ViewStatus
from orcapod.databases.spiraldb_keyed.connector import (
    ScanBudgetExceededError,
    SpiralDBKeyedConnector,
    SpiralDBTable,
    SpiralDBTableNotFoundError,
    is_request_budget_refusal,
    note_source_create_recovery,
    require_same_process,
)
from orcapod.errors import InputValidationError, RowIdentifierError
from orcapod.system_constants import constants
from orcapod.types import ColumnConfig, ColumnRef, Condition
from orcapod.types.condition import (
    check_float_equalities,
    check_restriction,
    col,
    cols,
    restriction_form,
    where_condition,
)
from orcapod.utils import arrow_utils
from orcapod.utils.schema_utils import _normalize_column_list

if TYPE_CHECKING:
    from orcapod.config import OrcapodConfig
    from orcapod.protocols.core_protocols import DataProtocol, TagProtocol

DEFAULT_MAX_ROWS = 100_000
DEFAULT_BATCH_ROWS = 8_192
DEFAULT_MAX_SCAN_BYTES = 512 * 1024 * 1024
"""The default ``max_scan_bytes`` (512 MiB): the SpiralDB service's budget for one
request (ITL-2259)."""
# The most rows a notebook display of the source reads.
PREVIEW_ROWS = 10
_INSERT_KEY_BATCH_SIZE = 512


class SpiralDBReadTooLargeError(ValueError):
    """Raised when a read of a ``SpiralDBTableSource`` is refused as too large.

    The base of ``SpiralDBTooManyRowsError`` (more rows than ``max_rows``) and
    ``SpiralDBScanTooLargeError`` (a scan above ``max_scan_bytes``). The message says
    what was refused and the ways to read less. A caller that has more context adds
    it with ``add_note`` (ITL-2267).

    Args:
        message: What was refused, and the remedies.
        source: The source whose read was refused.
    """

    def __init__(self, message: str, *, source: SpiralDBTableSource) -> None:
        super().__init__(message)
        self._source = source

    @property
    def source(self) -> SpiralDBTableSource:
        """The source whose read was refused (``project_id``, ``table_identifier``)."""
        return self._source


class SpiralDBTooManyRowsError(SpiralDBReadTooLargeError):
    """Raised when a read of a SpiralDB source would return more rows than ``max_rows``.

    The message gives the number of rows found or expected, the cap, and the ways to
    read fewer rows or lift the cap.
    """


class SpiralDBScanTooLargeError(SpiralDBReadTooLargeError):
    """Raised before a restricted SpiralDB read that would scan more than ``max_scan_bytes``.

    Nothing in the restriction fixes or bounds the table's leading key column, so no
    key range is planned and the whole table is scanned and filtered. The read is
    refused before any row is read, when SpiralDB's own estimate of the scan is above
    the bound (ITL-2259). The message names the leading key column, the estimate, the
    bound, and the remedies: an equality, a one-value membership or a range on that
    column, or ``max_scan_bytes=None`` for an intended full scan.

    Also raised by a read of the first rows of a keyed table (``limit`` with no
    ``where``) when SpiralDB refuses for its request memory budget even a request of
    one row, and the key-planned read of the rest cannot finish either (ITL-2331).
    That message names the table, the limit and the rows read before the refusal:
    ask for at most that many.
    """


def _is_positive_int(value: object) -> bool:
    """Return whether ``value`` is an integer of at least 1 (``True`` is not)."""
    return isinstance(value, int) and not isinstance(value, bool) and value >= 1


class _Head(NamedTuple):
    """The first rows of a source, and what is known of how many rows it reads.

    Attributes:
        rows: The rows read; zero rows (the source's columns) when ``rows_read`` is
            false.
        rows_read: Whether rows were read at all.
        total_rows: The rows the source reads or, as an estimate, the table's row count;
            ``None`` when it was not counted or is above the count bound.
        total_is_estimate: Whether the preview reports an approximate or unknown total.
        counted_to: With no ``total_rows``, the lower bound for the count; 0 when
            SpiralDB refused the count for its request memory budget (ITL-2331).
    """

    rows: "pa.Table"
    rows_read: bool
    total_rows: int | None
    total_is_estimate: bool
    counted_to: int = 0


def _reads_source_info(config: ColumnConfig) -> bool:
    """Whether a table with the column groups of ``config`` needs source-info tokens.

    The tokens are one string per row and data column, many times the size of the
    rows they describe (ITL-1464), so a read builds them only when its result shows
    them (``source``) or hashes each row (``content_hash``: a row's hash is computed
    from the row as the stream holds it).

    Args:
        config: The normalized column configuration of the read.

    Returns:
        True when the tokens must be built.
    """
    return bool(config.source or config.content_hash)


def _schema_difference(found: "pa.Schema", expected: "pa.Schema") -> str:
    """Describe how the table's columns as found differ from the ones the source expects."""
    if found.names != expected.names:
        return (
            f"the table has columns {found.names} but the source was built with "
            f"{expected.names}"
        )
    for got, want in zip(found, expected, strict=True):
        if not got.equals(want, check_metadata=True):
            return (
                f"the table has column {got.name!r} as {got} with metadata "
                f"{got.metadata} but the source was built with {want} with metadata "
                f"{want.metadata}"
            )
    return (
        f"the table has schema metadata {found.metadata} but the source was built "
        f"with {expected.metadata}"
    )


SPIRALDB_SOURCE_ID_HAS_TABLE_ID = True
"""Whether a SpiralDB default source id ends in ``@<table id>`` (ITL-1154).

The developer decides whether the table id stays part of the default; it is one
constant so the change is one line.
"""


def spiraldb_table_address(
    project_id: str, dataset: str, table_name: str, table_id: str
) -> str:
    """Return a SpiralDB table's address: ``<project>.<dataset>.<table>[@<table id>]``.

    ``<project>.<dataset>.<table>`` is Spiral's own full table identifier
    (``Table.identifier``); the table id follows when
    ``SPIRALDB_SOURCE_ID_HAS_TABLE_ID`` is set.

    Args:
        project_id: The Spiral project.
        dataset: The dataset.
        table_name: The table's name.
        table_id: SpiralDB's id of the table.

    Returns:
        The address, the location part of the default source id.

    Raises:
        ValueError: If a part contains its separator (``.`` in a name, ``@`` in
            the address or the table id), so the parts could not be told apart;
            give the source a ``source_id``.
    """
    address = joined_location(".", project_id, dataset, table_name)
    if SPIRALDB_SOURCE_ID_HAS_TABLE_ID:
        address = joined_location("@", address, table_id)
    return address


class SpiralDBTableSource(RootSource):
    """A source over a table in a SpiralDB dataset, read in batches.

    Building the source reads the table's metadata only: that the table exists, its
    key columns, its schema (with the table's row in the dataset's schema table applied) and
    SpiralDB's own id of the table. No row is read. ``output_schema``, ``keys``,
    ``content_hash``, ``pipeline_hash`` and ``to_config`` never read a row either.

    Rows are read when asked for (``iter_data``, ``async_iter_data``, ``as_table`` and
    the dataframe methods). Each read is one scan of the table in key order. SpiralDB
    sends it in batches whose sizes follow its stored fragments (they cannot be
    chosen); the source hands each on in slices of at most ``batch_rows`` rows, so
    iterating holds one SpiralDB batch, and the slice being processed, at a time.
    ``as_table`` and the dataframe methods hold every row they return. No row is
    cached: every read scans again. The table handle of the pinned version, its schema
    and its recorded schema are kept from the build and reused by every read (ITL-1774):
    a read makes no metadata round trip, and reads the pinned version only. A table
    dropped and created again under the same name is found by ``check_for_new_data``,
    which every run calls first, not by a plain read.

    Display. ``head(n)`` and the notebook display (its ``head()``) read only the first
    ``n`` rows (``PREVIEW_ROWS``, 10, by default), in one scan to which ``max_rows`` does
    not apply, and the header says how many rows the table has.

    Identity. The source is identified by where the table is, never by its rows. The
    default ``source_id`` is ``spiraldb_table_v1:<project_id>.<dataset>.<table_name>@<table
    id>`` (the name from ``spiraldb_table_address`` after the kind part, ITL-1425): Spiral's own table identifier, then the table id,
    SpiralDB's own, so a table dropped and created again under the same name is a
    different source, and a renamed table gets a new source id too. A row is
    identified by its primary key (or ``record_id_columns``) in the JSON key form.
    ``where``, ``limit`` and ``asof`` choose which rows are read and are not part of
    the source's identity. ``tags_as_data`` is: it decides what a data column holds,
    so its sorted items enter the content hash (when it is given), and its copies
    are columns of the schema, so they enter both the content and the pipeline hash.
    The source id and every row's record ID do not depend on it.

    Key columns as data. A function pod never sees tags, so a key it needs (a
    spike's time) is offered as data too with ``tags_as_data={"timestamp":
    "spike_time_us"}``. The tag keeps its name; the copy is a data column of the
    given name, after the table's own data columns in mapping order, with the key
    column's Arrow type and field metadata, non-nullable (a key is never null). It is
    copied in Arrow as each batch is read, and its source-info value has the form of
    every data column's, ``<source id>::<row token>::<copy name>``.

    Record identity. A row's token is the canonical JSON of its key columns in key
    order. By default these are the table's primary-key columns. The row has the same
    record ID whichever read returned it, and keeps it when other rows are added.

    Args:
        project_id: SpiralDB project identifier (e.g. ``"my-project-123456"``).
        table_name: Name of the SpiralDB table to expose as a source.
        dataset: Dataset within the project. Defaults to ``"default"``.
        tag_columns: Columns to use as tag columns. A bare string is accepted as a
            single column name. If ``None`` (default), the table's primary-key
            (key-schema) columns are used.
        where: Column name to value, or a ``Condition`` (``orcapod.types``) of
            equalities, set memberships and ranges. Only matching rows are returned.
            Values follow the same type and exactness rules as ``where()``.
        limit: Read at most this many rows: the first in key order (after ``where``).
        asof: Read the table as of this version (microseconds, as SpiralDB's
            transaction timestamps). If ``None`` (default), the version the table has
            when the source is built is used for every read of this source object.
        max_rows: The most rows one read may return (default 100,000); ``None``
            removes the cap. A read that would return more raises
            ``SpiralDBTooManyRowsError``. A pipeline job keeps every row it processes in
            memory, about 5 KB per row and node.
        batch_rows: The most rows handed on at once while iterating (default 8,192).
            A SpiralDB batch larger than this is held while its slices are handed on.
        max_scan_bytes: The most bytes a restricted read may scan when its
            restriction fixes and bounds nothing on the table's leading key column,
            so no key range is planned and the whole table is scanned and filtered
            (default 512 MiB, the service's budget for one request; ITL-2259).
            Before any row is read, SpiralDB's estimate of the planned scan is
            checked: above the bound, the read raises ``SpiralDBScanTooLargeError``;
            with no estimate, it warns (``SpiralDBScanEstimateWarning``) and reads.
            A read with a key range, an unrestricted read (``max_rows`` governs it)
            and ``head()`` are never checked. ``None`` allows an intended full scan.
            Keyword-only; saved in the config and kept by ``where()``; not part of
            the source's identity.
        source_id: The source's name; its id is ``spiraldb_table_v1:<name>``
            (ITL-1425). The name defaults to
            ``<project_id>.<dataset>.<table_name>@<table id>``.
        label: Human-readable label for this source node.
        data_context: Data context governing type conversion and hashing.
        config: OrcaPod configuration.
        overrides: Optional: ``{"server.url": "https://api.spiraldb.dev"}``, the
            address of the service, passed to ``SpiralDBKeyedConnector``.
        tag_only_columns: Tag columns kept as tags only, not data, exactly as in
            v0.3; ``True`` for all of them. Keyword-only. Every other tag column is
            a data-tag: also a data column of the same name (ITL-1023).
        tags_as_data: Maps a key column that is a tag column of this source to the
            name of a data column that receives a copy of it, as in
            ``DerivedSource``. ``None`` (default) or an empty mapping copies nothing.

            :::caution[Provisional]
            `tags_as_data` may change or be removed in a later version. Start
            with a data-tag at the source, or start with data and promote it
            to a data-tag if needed.
            :::
        restriction_defines_source: Keyword-only. ``True`` says that ``where=`` and
            ``limit=`` define this source: it is the dataset those rows of the table
            form, named by its own ``source_id`` (required). Publishing a job
            (``PipelineRepository.publish``) keeps this restriction, while it strips
            every other one (a later ``where()``, or ``where=`` and ``limit=`` of a
            source without this flag). A defining ``limit=`` prevents later
            ``where()`` calls. ``False`` (default): the restriction only
            chooses which rows a run reads.

    Raises:
        ValueError: If the table is not found, has no key schema, a tag column or a
            ``where`` column is not in the table, a ``where`` value is ``None``, or
            ``limit``, ``max_rows``, ``max_scan_bytes`` or ``batch_rows`` is not a
            positive integer, or ``restriction_defines_source`` is ``True`` without
            a ``source_id`` or without ``where`` or ``limit``.
        TypeError: If ``restriction_defines_source`` is not a ``bool``, or a
            ``where`` value has the wrong Python type, cannot be held
            exactly by the column's Arrow type, or uses an unsupported condition.
            Float columns without a logical type also take exactly representable
            Python ints. The refusal of inexact float equalities holds for now
            and will be revisited in ITL-1480.
        InputValidationError: If ``tags_as_data`` names a column that is not a tag
            column or not a key column, or a new name that is already a column, is
            given twice, or is reserved for system columns.
    """

    SOURCE_KIND: ClassVar[str] = "spiraldb_table"
    """Config type key and the kind in the source id's kind part (one vocabulary)."""
    SOURCE_VERSION: ClassVar[int] = 1
    """The version of this kind's implementation, in the kind part (ITL-1425)."""

    DISPLAY_PARTS: ClassVar[tuple[str, str]] = ("_dataset", "_project_id")
    TABLE_IS_ROWS: ClassVar[bool] = True
    TAKES_TAG_ONLY_COLUMNS: ClassVar[bool] = True

    # Whether a notebook display reads the first rows. False shows the schema and the
    # table's recorded row count only, with no scan (kept for the ITL-991 ruling on what
    # a preview may read).
    _preview_reads_rows: bool = True

    def __init__(
        self,
        project_id: str,
        table_name: str,
        dataset: str = "default",
        tag_columns: str | Collection[str] | None = None,
        where: "Mapping[str, object] | Condition | None" = None,
        limit: int | None = None,
        asof: int | None = None,
        max_rows: int | None = DEFAULT_MAX_ROWS,
        batch_rows: int = DEFAULT_BATCH_ROWS,
        source_id: str | None = None,
        label: str | None = None,
        data_context: "str | contexts.DataContext | None" = None,
        config: "OrcapodConfig | None" = None,
        overrides: dict[str, str] | None = None,
        tags_as_data: Mapping[str, str] | None = None,
        *,
        tag_only_columns: TagOnlyColumns = (),
        record_id_columns: str | Collection[str] | None = None,
        max_scan_bytes: int | None = DEFAULT_MAX_SCAN_BYTES,
        restriction_defines_source: bool = False,
    ) -> None:
        given_key = normalize_record_id_columns(record_id_columns)
        if restriction_defines_source is not False and (
            restriction_defines_source is not True
        ):
            raise TypeError(
                "restriction_defines_source must be True or False, got "
                f"{restriction_defines_source!r}"
            )
        if restriction_defines_source and source_id is None:
            raise ValueError(
                "restriction_defines_source=True needs a source_id: a source defined "
                "by a restriction of a table is another dataset than the table, so it "
                "cannot take the table's name."
            )
        if given_key == ():
            raise ValueError(
                "a SpiralDB table's scan order does not identify a row, so "
                "record_id_columns=() (the position) is not offered: name key "
                "columns, or leave record_id_columns unset for the primary key."
            )
        for name, value in (
            ("limit", limit),
            ("max_rows", max_rows),
            ("max_scan_bytes", max_scan_bytes),
        ):
            if value is not None and not _is_positive_int(value):
                raise ValueError(
                    f"{name} must be a positive integer or None, got {value!r}"
                )
        location = f"SpiralDB project {project_id!r}, dataset {dataset!r}"
        # Check membership before merging. Scalar equalities need the table schema.
        try:
            check_float_equalities((where,), memberships_only=True)
        except TypeError as exc:
            raise TypeError(f"{location}, table {table_name!r}: {exc}") from exc
        try:
            if isinstance(where, Condition):
                # An or of ranges becomes col(c).in_ranges, as in where() (ITL-2245).
                requested = restriction_form(where)
            else:
                requested = where_condition(where) if where else Condition()
        except (TypeError, ValueError) as exc:
            raise type(exc)(f"{location}, table {table_name!r}: {exc}") from exc
        if restriction_defines_source and requested.is_empty and limit is None:
            raise ValueError(
                "restriction_defines_source=True needs where= or limit=: there is no "
                "restriction to define the source."
            )
        if not _is_positive_int(batch_rows):
            raise ValueError(
                f"batch_rows must be a positive integer, got {batch_rows!r}"
            )

        super().__init__(
            source_id=source_id, label=label, data_context=data_context, config=config
        )
        self._project_id = project_id
        self._dataset = dataset
        self._table_name = table_name
        self._overrides = None if overrides is None else dict(overrides)
        self._connection: SpiralDBKeyedConnector | None = None
        self._connection_lock = Lock()
        # Checks of one source run one at a time: the refusal is the latest's verdict.
        self._check_lock = Lock()
        self._pid = os.getpid()
        self._closed = False
        self._condition = Condition()
        self._limit = limit
        # The restriction that defines this source (ITL-2255): set below from where=
        # and limit= when restriction_defines_source, else None. A publication keeps
        # it and strips every other restriction.
        self._defining: tuple[Condition, int | None] | None = None
        self._max_rows = max_rows
        self._max_scan_bytes = max_scan_bytes
        self._batch_rows = batch_rows
        self._given_asof = asof
        self._tags_as_data: dict[str, str] = dict(tags_as_data) if tags_as_data else {}
        if self._tags_as_data:
            warn_provisional_tags_as_data("SpiralDBTableSource")
        try:
            try:
                table = self._connector().lookup_table(table_name)
            except SpiralDBTableNotFoundError as exc:
                raise ValueError(
                    f"{location}: Table {table_name!r} not found in database."
                ) from exc
            primary_key = tuple(table.key_columns)
            self._key_columns: tuple[str, ...] = (
                given_key if given_key is not None else primary_key
            )
            if not self._key_columns:
                raise ValueError(
                    f"{location}: Table {table_name!r} has no primary key columns, so "
                    "its rows cannot be identified: name key columns with "
                    "record_id_columns=[...]."
                )
            self._table_id = table.table_id
            # The service's address, which an entry reference records (ITL-1789).
            self._service: str = self._connector().service_address()
            # The version every read scans is prepared now (its schema and schema
            # record), also a given older one, so a read makes no metadata call.
            schema = table.arrow_schema(asof=asof)
            require_source_column_names(schema.names)
            require_supported_nullable_types(schema)
            # Columns stored in a Vortex encoding are presented as references to
            # their entries, never read or decoded (ITL-1789).
            self._encoded: tuple[str, ...] = tuple(encoded_columns(schema))
            require_only_encodings(schema, self._encoded)
            self._primary_key: tuple[str, ...] = primary_key
            # One version for every read of this source object. A given version is
            # used as it is; a table that was never written has no version to pin.
            self._asof = asof if asof is not None else (table.version() or None)
            # Every read scans this handle at the pinned version: a snapshot, so it
            # serves exactly that version. A check that pins a newer one replaces it.
            self._handle = table
            # What the latest check refused the table for (replaced, other columns,
            # a schema record that cannot be read): every read refuses with it, before
            # scanning, until a check accepts the table again.
            self._refusal: ValueError | InputValidationError | None = None
            # The source a pinned snapshot was taken of (``pinned_snapshot``): its
            # snapshot batch streams refuse, before their first scan, what a read of
            # that source would refuse then. ``None`` for every other source.
            self._snapshot_of: SpiralDBTableSource | None = None
            # Whether a read joins the scan's small batches into batches of up to
            # ``batch_rows`` rows (``_coalesced``): only on a key-restricted copy
            # (``restricted_to_keys``, ITL-2256), whose scan gives one batch per
            # key range.
            self._coalesce_batches = False

            # The default tags are the primary key, whatever identifies the rows.
            resolved_tags = (
                list(primary_key or self._key_columns)
                if tag_columns is None
                else _normalize_column_list(tag_columns)
            )
            key_problems = [
                f"{c!r} is not a column"
                if c not in schema.names
                else f"{c!r} has type {schema.field(c).type}"
                for c in self._key_columns
                if c not in schema.names
                or not key_column_type_allowed(schema.field(c).type)
            ]
            if key_problems:
                raise ValueError(
                    f"{location}: table {table_name!r} cannot identify its rows by key "
                    f"columns {list(self._key_columns)}: {'; '.join(key_problems)}. A key "
                    "column must hold strings, integers, booleans, timestamps or dates."
                )
            # A reference names its row by the table's primary key (ITL-1789), so with
            # an encoded column the table needs a primary key, whatever
            # record_id_columns says, and every primary-key column must form a key
            # value.
            if self._encoded and not primary_key:
                raise ValueError(
                    f"{location}: table {table_name!r} has column(s) "
                    f"{list(self._encoded)} stored in a Vortex encoding, presented as "
                    "references that name their row by the primary key, but the table "
                    "has no primary key columns, so no reference could name its row. "
                    "record_id_columns names a source's rows, not a reference's."
                )
            if self._encoded and (
                unreferable := [
                    f"{c!r} has type {schema.field(c).type}"
                    for c in primary_key
                    if not key_column_type_allowed(schema.field(c).type)
                ]
            ):
                raise ValueError(
                    f"{location}: table {table_name!r} has column(s) "
                    f"{list(self._encoded)} stored in a Vortex encoding, presented as "
                    "references that name their row by the primary key, which cannot "
                    f"name a row: {'; '.join(unreferable)}. A primary-key column must "
                    "hold strings, integers, booleans, timestamps or dates."
                )
            if refused := sorted(
                c for c in self._encoded if c in resolved_tags or c in self._key_columns
            ):
                raise ValueError(
                    f"{location}: table {table_name!r} column(s) {refused} are stored "
                    "in a Vortex encoding and are presented as references to their "
                    "entries (SpiralDBEntry), so they cannot be tag or key columns"
                )
            self._record_id_columns = given_key
            if self._source_name is None:
                self._source_name = location_source_name(
                    spiraldb_table_address(
                        project_id, dataset, table_name, self._table_id
                    )
                )
            # Every declared tag is a data-tag unless kept tag-only (ITL-1023).
            self._data_tags = source_data_tags(resolved_tags, tag_only_columns)

            # A zero-row stream with the table's columns answers every schema question.
            self._builder = SourceStreamBuilder(self.data_context)
            presented = presented_schema(schema, self._encoded)
            # What a read scans: every column but the encoded ones (``None``: all).
            self._read_columns: tuple[str, ...] | None = (
                tuple(n for n in schema.names if n not in self._encoded)
                if self._encoded
                else None
            )
            # The table's own columns as SpiralDB reports them, which a check compares.
            self._found_schema: pa.Schema = arrow_utils.drop_system_columns(
                schema.empty_table()
            ).schema
            try:
                template = self._builder.build(
                    presented.empty_table(),
                    tag_columns=resolved_tags,
                    source_name=self._source_name,
                    kind_part=self.kind_part(),
                    data_tags=self._data_tags,
                )
            except ValueError as exc:
                raise ValueError(f"{location}, table {table_name!r}: {exc}") from exc
            self._table_schema: pa.Schema = arrow_utils.drop_system_columns(
                presented.empty_table()
            ).schema
            # The columns a read returns before the references are added.
            self._scanned_schema: pa.Schema = pa.schema(
                [f for f in self._table_schema if f.name not in self._encoded],
                metadata=cast(
                    "dict[bytes | str, bytes | str] | None", self._table_schema.metadata
                ),
            )
            if not requested.is_empty:
                try:
                    self._apply_restriction(requested)
                except (ValueError, TypeError) as exc:
                    raise type(exc)(f"{location}, table {table_name!r}: {exc}") from exc
            if restriction_defines_source:
                self._defining = (self._condition, self._limit)
            if self._tags_as_data:
                try:
                    self._check_tags_as_data(template.stream.keys())
                except InputValidationError as exc:
                    raise InputValidationError(
                        f"{location}, table {table_name!r}: {exc}"
                    ) from exc
                # The copies are columns of the schema: build the template with them.
                template = self._builder.build(
                    self._with_tag_copies(self._table_schema.empty_table()),
                    tag_columns=template.tag_columns,
                    source_name=self._source_name,
                    kind_part=self.kind_part(),
                    data_tags=self._data_tags,
                )
            self._stream = template.stream
            self._schema_hash = template.schema_hash
            self._tag_columns = template.tag_columns
            self._tag_only_columns = tuple(
                c for c in self._tag_columns if c not in self._data_tags
            )
        except BaseException:
            self.close()
            raise

    def _check_tags_as_data(
        self, keys: tuple[tuple[str, ...], tuple[str, ...]]
    ) -> None:
        """Check ``tags_as_data`` against the source's tag and data columns.

        Args:
            keys: The source's tag and data columns, without the copies.

        Raises:
            InputValidationError: If the mapping fails ``DerivedSource``'s rule, or a
                tag it names is not one of the source's key columns (the
                ``record_id_columns`` given, by default the primary key). Only a key
                column is checked for nulls by every read, so only a key column can
                be copied into a non-nullable data column.
        """
        tag_keys, data_keys = keys
        validate_tags_as_data(self._tags_as_data, tag_keys, data_keys)
        for tag in self._tags_as_data:
            if tag not in self._key_columns:
                raise InputValidationError(
                    f"tags_as_data: {tag!r} is not a key column, so it may hold a "
                    f"null. Key columns, which can be copied: {list(self._key_columns)}."
                )

    def _with_references(
        self, rows: "pa.Table", version: int | None, columns: Collection[str]
    ) -> "pa.Table":
        """Return ``rows`` with a reference column for each of ``columns`` (ITL-1789).

        Each reference names its row's entry: the table id, ``version`` (the version
        SpiralDB read, as it resolved the source's pin), the row's primary-key values
        and the column. It takes the encoded column's position in the table's schema,
        among the columns read.

        Args:
            rows: The rows read, holding every primary-key column.
            version: The version read.
            columns: The encoded columns to add.

        Raises:
            RowIdentifierError: If a primary-key value is null.
        """
        if not columns:
            return rows
        if version is None:
            raise ValueError(
                f"SpiralDB table {self._qualified!r} returned rows without a version, "
                "which a reference to its entries needs"
            )
        # Each reference goes where its column is in the table's schema, among the
        # columns read (a projected read reads only some).
        tokens = reference_keys(rows, self._primary_key)
        position = 0
        for field in self._table_schema:
            if field.name in columns:
                reference = reference_column(
                    tokens,
                    table_id=self._table_id,
                    version=version,
                    column=field.name,
                    service=self._service,
                )
                rows = rows.add_column(position, field, reference)
                position += 1
            elif field.name in rows.column_names:
                position += 1
        return rows

    def _with_tag_copies(self, table: "pa.Table") -> "pa.Table":
        """Return ``table`` with each ``tags_as_data`` copy appended, in mapping order.

        A copy is the key column's own Arrow column under a field of the new name,
        with the key's type and field metadata and declared non-nullable (a key is
        never null; a read checks it before copying).
        """
        for tag, name in self._tags_as_data.items():
            key = table.schema.field(tag)
            table = table.append_column(
                pa.field(name, key.type, nullable=False, metadata=key.metadata),
                table.column(tag),
            )
        return table

    # -------------------------------------------------------------------------
    # Identity
    # -------------------------------------------------------------------------

    @property
    def table_id(self) -> str:
        """SpiralDB's own id of the table this source reads."""
        return self._table_id

    @property
    def project_id(self) -> str:
        """The SpiralDB project the table is in, as given (ITL-2267)."""
        return self._project_id

    @property
    def table_identifier(self) -> str:
        """SpiralDB's own full name of the table, ``<project>.<dataset>.<table>``.

        Opaque display text, for messages and logs: callers never parse it. How a
        table is named depends on the connector and the table format (ITL-2267).
        """
        return f"{self._project_id}.{self._dataset}.{self._table_name}"

    def service_address(self) -> str:
        """Return the address (API URL) of the SpiralDB service this source reads.

        As ``SpiralDBKeyedConnector.service_address`` gives it: normalized, so two
        spellings of one address compare equal. A method, not a property: it may
        open this source's connector, which needs a sign-in (ITL-2267).

        Raises:
            RuntimeError: If this source has been closed.
            SpiralDBSignInError: If the connector must be opened and no sign-in is
                available.
        """
        return self._connector().service_address()

    # -------------------------------------------------------------------------
    # Restriction (ITL-1218)
    # -------------------------------------------------------------------------

    def where(
        self,
        /,
        *conditions: "Mapping[str, object] | Condition | ColumnRef | None",
        **columns: object,
    ) -> "SpiralDBTableSource":
        """Return a new source on the same table that reads only the matching rows.

        A restriction, not an operator: it chooses which of the table's rows flow and
        changes nothing else. The new source has this source's content hash, pipeline
        hash, source id, schema and system-tag columns, and every row it reads is the
        row this source reads, record id included; it adds no step to a pipeline. A
        pipeline that must select rows as part of what it computes uses an operator
        (``SemiJoin``, ``Filter``) instead. SpiralDB applies the conditions in
        the scan where possible. Both ``where()`` and the ``where=`` argument add
        conditions to any the source already has. Everything else is carried
        over (the pinned table version, ``limit``, ``max_rows``, ``max_scan_bytes``,
        tags, data-tags, ``tags_as_data``, key columns, source id, label, data context).
        With a run-only ``limit``, the new source reads the first ``limit`` rows
        that match. A defining ``limit`` fixes the dataset's first rows and
        prevents adding a condition.

        All conditions must hold. A column can be equal to a
        value (a keyword, a mapping, ``col(c) == v``; a bare ``col(c)`` of a boolean
        column is ``col(c) == True`` and ``~col(c)`` is ``col(c) == False``, sent to
        SpiralDB as those equalities, so a null row is read by neither), a member of a
        nonempty set (``col(c).is_in(values)``), or in a range of an integer,
        timestamp or date column (``col("t") >= start``, ``col("t") < stop``,
        ``col("t").between(a, b)``, which includes both ends). Write a window half-open,
        ``>= start`` and ``< stop``: adjacent windows then neither overlap nor leave a
        gap. Ranges of one column add up, and may select no row; a null meets no
        condition. Float ranges are refused for now (ITL-1477). Use ``filter`` for
        ranges of unsupported types such as floats and strings. Anything else
        (``is_null()``, ``!=``, two columns, ``|``, or negation of a comparison) is refused.

        Several columns can be restricted together to a set of tuples,
        ``cols("a", "b").is_in({(1, "x"), (2, "y")})`` (``orcapod.types``, ITL-2242):
        only rows whose ``(a, b)`` is one of the tuples are read, never the cross
        product that two single-column memberships admit. Each value follows the
        membership rules below. SpiralDB reads one point range per tuple over the
        leading key columns the conditions fix together, whatever their order (one
        per distinct prefix, narrowed by the tightest range on the next key column;
        without one, the scan may also filter on the values the tuples allow outside
        the prefix: a column's filter is left out when the SDK cannot encode its
        values or they exceed the scan's shared budget of 512 membership
        equalities); the rest of each tuple is always matched exactly after the
        read, on the stored values, before ``limit``.

        Membership uses the equality rules for each value. None and empty sets are
        refused. Order and duplicates have no effect. A leading key or a later key
        with every preceding key fixed by equality uses exact point ranges at every
        list size when the participating keys are strings, binary values, booleans,
        integers, dates or microsecond timestamps. Other memberships
        use a balanced OR of equalities when the SDK supports the literals and the
        scan has room in its shared budget of up to 512 membership equalities.
        Larger memberships or unsupported literals are checked locally before
        applying ``limit``. An integer, timestamp or date key can also use a scan range
        from its least to greatest member. With no pushed predicate, the scan may
        transfer the entire table. ``max_rows`` caps matching output. A restriction
        that fixes and bounds nothing on the leading key column plans no key range:
        SpiralDB scans the whole table and filters it, and the read is refused
        before it starts when SpiralDB estimates that scan above the source's
        ``max_scan_bytes`` (512 MiB by default; ``SpiralDBScanTooLargeError``,
        ITL-2259). Fix that column by an equality or a one-value membership, or
        bound it by a range; ``max_scan_bytes=None`` allows an intended full scan.

        For now, ``where()`` refuses float equality values that the column's Arrow
        type cannot hold exactly. For example, a plain float32 column accepts
        ``0.5`` and ``1`` and raises ``TypeError`` for ``0.1`` at the call.
        An equality sent to SpiralDB uses the service's own comparison. For a float column,
        ``0.0`` does not select the ``-0.0`` rows. Equalities and memberships containing
        ``-0.0`` or a NaN raise ``TypeError``. SpiralDB matches them by their bits, while Orcapod
        counts ``-0.0`` equal to ``0.0`` and NaN equal to NaN, so the rows read would
        depend on which of two equal values a condition kept. ITL-1480 tracks revisiting
        the float refusals. Use ``filter`` to compare these values by Orcapod's rules.

        A list, tuple, set or frozenset in a mapping or keyword also means membership.
        The source builds a ``Condition`` (``orcapod.types``), checks it against its table and
        adds it to the condition it has (``Condition.combined``). A ``Condition``
        built beforehand is accepted as it is. The source's ``limit`` is its own and
        is not changed.

        Each call to ``where()`` makes a new source object. Call it once and reuse
        the resulting object when the same restriction feeds multiple parts of a
        pipeline. A later version offers ``copy()`` and ``apply_restriction`` as
        separate steps.

        Args:
            *conditions: Mappings of column name to value, and conditions (built with
                ``col`` or ``Condition.of``). Positional only, so every column name
                can also be given as a keyword.
            **columns: Column name to value, added to ``conditions``.

        Returns:
            The restricted source; its modified time is the moment it was made.

        Raises:
            ValueError: If the source has a defining limit, no condition is given,
                a column is not in the table, a value is ``None``, or a column
                must equal two different values.
            TypeError: If the value has the wrong Python type (for example, a NumPy
                scalar or a date given as a string) or cannot be held exactly by the
                column's Arrow type (for example, ``-1`` for an unsigned column).
                Values are never converted, rounded or clamped. This error also
                applies to unsupported conditions. For now, float equalities and
                memberships with ``-0.0``, NaN, or inexact values raise this
                error (ITL-1480).
                Use ``filter`` for unsupported conditions.
        """
        try:
            # Check the original equality and membership values before merging.
            check_float_equalities(conditions, columns)
        except TypeError as exc:
            raise TypeError(f"SpiralDB table {self._qualified!r}: {exc}") from exc
        condition = where_condition(*conditions, **columns)
        restricted = self._copy()
        try:
            restricted._apply_restriction(condition)
        except (ValueError, TypeError) as exc:
            restricted.close()
            raise type(exc)(f"SpiralDB table {self._qualified!r}: {exc}") from exc
        return restricted

    def _copy(self) -> "SpiralDBTableSource":
        """Return a new source on the same table and configured client.

        The future ``copy()`` (ITL-1219). No metadata is read again, so the copy
        reads the version this source pinned. Shared, because immutable: the table
        location, table id, schema and zero-row template stream, the stream builder,
        the data context and config, the condition (immutable), read bounds, the tuples of
        tag, data-tag and key columns and the pinned version. Copied: the
        ``tags_as_data`` and ``overrides`` mappings. Reset: the content and pipeline
        hash caches (they are recomputed, equal, on first use). Each source owns
        a connector that holds the same SDK client and can be closed independently.
        The modified time is carried over until ``_apply_restriction`` moves it.
        A SpiralDB source holds no rows it read.
        """
        require_same_process(self._pid)  # before a lock inherited by a fork
        with self._connection_lock:
            connection = self._connection
            if connection is None:
                raise RuntimeError("SpiralDBTableSource is closed")
            duplicate = copy.copy(self)
            duplicate._connection = connection.share_client()
            duplicate._handle = self._handle.with_connector(duplicate._connection)
        duplicate._tags_as_data = dict(self._tags_as_data)
        duplicate._overrides = (
            None if self._overrides is None else dict(self._overrides)
        )
        duplicate._connection_lock = Lock()
        duplicate._check_lock = Lock()
        duplicate._content_hash_cache = {}
        duplicate._pipeline_hash_cache = {}
        duplicate._snapshot_of = None
        duplicate._coalesce_batches = False
        return duplicate

    def _apply_restriction(self, condition: Condition) -> None:
        """Add ``condition`` to the condition this source reads under, in place.

        The future ``apply_restriction`` (ITL-1219), used by the constructor's
        ``where=`` and by ``where()``. The condition is checked against the table's
        columns, then combined with the one in force (``Condition.combined``). The
        modified time moves: other rows flow from now on. Nothing cached from a read
        needs resetting (the source holds no row it read), and the identity is
        unchanged, so the hash caches stay valid.

        Args:
            condition: The condition to add.

        Raises:
            ValueError: If the source has a defining limit, a column is not in the
                table, is a column of entry references, or must equal two different
                values.
            TypeError: If the condition holds anything but equalities, memberships and ranges, a
                range names a column of another type, or a value is not of its
                column's type or does not fit it.
        """
        if self._defining is not None and self._defining[1] is not None:
            raise ValueError(
                "Cannot add a run restriction when the limit defines the dataset: "
                "filtering before the limit could select rows outside the defining selection"
            )
        references = sorted(condition.columns & set(self._encoded))
        if references:
            raise ValueError(
                f"column(s) {references} are stored in a Vortex encoding and read as "
                "SpiralDB entry references, which a condition cannot name"
            )
        check_restriction(condition, self._table_schema)
        combined = self._condition.combined(condition)
        # Again with the one in force: a column equals one value (ranges add up, and
        # a contradiction of ranges is kept: it reads no row).
        check_restriction(combined, self._table_schema)
        self._condition = combined
        self._update_modified_time()

    @property
    def condition(self) -> Condition:
        """The row conditions this source reads under (``where`` and ``where=``
        combined), applied by SpiralDB in the scan: the empty ``Condition`` when it
        reads every row. Part of no identity (``_restriction_identity``)."""
        return self._condition

    @property
    def row_limit(self) -> int | None:
        """The most rows this source reads (``limit=``), or ``None`` for no limit.
        Part of no identity (``_restriction_identity``)."""
        return self._limit

    @property
    def restriction_defines_source(self) -> bool:
        """Whether the restriction given when this source was built (``where=``,
        ``limit=``) defines it, so that publishing a job keeps it (ITL-2255).

        A ``where()`` copy keeps the flag and the defining restriction; the conditions
        it adds are not part of the definition."""
        return self._defining is not None

    def _restriction_identity(self) -> None:
        """Return what ``where``, ``limit`` and ``asof`` add to the source's identity.

        Nothing: a source is identified by where its table is, and a restriction
        chooses rows of that same table. This is the one place that decides it.
        """
        return None

    def identity_structure(self) -> Any:
        """Identity from the source id (``spiraldb_table_v1:`` and the table's locator),
        the schema and the key columns (the primary key, or ``record_id_columns``), as
        for every root source; no class name (ITL-1425).

        With ``tags_as_data`` given, its sorted items follow: two mappings can give
        the same schema (two key columns of one type copied to one name) while the
        copy holds different values. Without it the structure is the plain one.
        """
        extra: list[Any] = []
        restriction = self._restriction_identity()
        if restriction is not None:
            extra.append(restriction)
        if self._tags_as_data:
            extra.append(("tags_as_data", tuple(sorted(self._tags_as_data.items()))))
        base = super().identity_structure()
        return (*base, *extra) if extra else base

    @classmethod
    def create(
        cls,
        project_id: str,
        table_name: str,
        *,
        schema: pa.Schema | None = None,
        primary_key: Sequence[str],
        rows: pa.Table,
        dataset: str = "default",
        config: OrcapodConfig | None = None,
        overrides: dict[str, str] | None = None,
    ) -> SpiralDBTableSource:
        """Create a keyed table with its first rows and open it as a source.

        The dataset must already exist. An existing table name is a store error.
        Keep one writer at a time in the dataset during creation, including tools
        that write its schema registry. A refused seed is rolled back before
        schema publication. The error carries recovery instructions if the table
        may remain after a failure.

        Args:
            project_id: SpiralDB project identifier.
            table_name: A new table name in the dataset.
            schema: Arrow declaration for the table. Defaults to ``rows.schema``.
                When given, the initial rows must match the declaration before
                normalization to Arrow's large types.
            primary_key: Ordered names of the non-nullable key columns.
            rows: Nonempty Arrow table of initial rows.
            dataset: Dataset within the project.
            config: Orcapod configuration for the returned source.
            overrides: SpiralDB SDK options, as for the source constructor.

        Returns:
            The ordinary source, pinned to the newly written table.

        Raises:
            TypeError: If ``rows`` is not a ``pyarrow.Table``. Omitting ``schema``
                requires that the rows provide an Arrow table schema.
            InputValidationError: If the declaration or initial rows fail validation.
        """
        if schema is None:
            if not isinstance(rows, pa.Table):
                raise TypeError("schema is required when rows is not a pyarrow.Table")
            schema = rows.schema
        source_name = location_source_name(
            spiraldb_table_address(project_id, dataset, table_name, "table")
        )
        require_source_column_names(schema.names)
        require_supported_nullable_types(schema)
        key = normalize_record_id_columns(primary_key) or ()
        require_primary_key(schema, key)
        if len(key) == len(schema):
            raise InputValidationError(
                "the table must have a data column beside the primary key"
            )
        rows = checked_rows(rows, schema, key)
        if not rows.num_rows:
            raise InputValidationError("create requires at least one initial row")
        normalized = arrow_utils.normalize_table_to_large_types(rows, keep_null=True)
        builder = SourceStreamBuilder(contexts.resolve_context())
        builder.build(
            normalized.schema.empty_table(),
            tag_columns=key,
            source_name=source_name,
            kind_part=cls.kind_part(),
            data_tags=key,
        )
        distinct = distinct_rows(normalized, key)
        seed = normalized.take(pa.array(list(distinct.values()), pa.int64()))
        builder.build(
            seed,
            tag_columns=key,
            source_name=source_name,
            record_id_columns=key,
            kind_part=cls.kind_part(),
            data_tags=key,
        )
        with SpiralDBKeyedConnector(
            project_id, dataset=dataset, overrides=overrides
        ) as connector:
            with connector._source_write_lock():  # pyright: ignore[reportPrivateUsage]  # source write interface
                table_id = connector._create_source_table(table_name, key, seed)  # pyright: ignore[reportPrivateUsage]  # source write interface
                try:
                    source = cls(
                        project_id,
                        table_name,
                        dataset=dataset,
                        config=config,
                        overrides=overrides,
                    )
                    if source.table_id != table_id:
                        source.close()
                        raise ValueError(
                            f"SpiralDB table {table_name!r} was replaced after creation"
                        )
                except Exception as exc:
                    note_source_create_recovery(
                        exc, f"{project_id}/{dataset}/{table_name}", table_id
                    )
                    raise
        return source

    def insert(self, rows: pa.Table) -> int:
        """Insert Arrow rows, skipping exact retries and refusing changed keys.

        Pass the stored user columns with their exact Arrow types, including the
        large string, binary and list variants. The whole batch is checked before
        the append. Writers in separate processes or SDK clients must be serialized
        by the caller. The read snapshot advances through ``check_for_new_data``.

        Args:
            rows: Rows built with the table's declared Arrow schema.

        Returns:
            The number of new rows written.
        """
        connector = self._connector()
        if (
            not self.condition.is_empty
            or self.row_limit is not None
            or self._given_asof is not None
            or self._snapshot_of is not None
        ):
            raise InputValidationError(
                "insert requires an unrestricted source without asof; open an ordinary SpiralDBTableSource"
            )
        if not self._primary_key:
            raise InputValidationError(
                "insert requires a SpiralDB table with a primary key"
            )
        if self._key_columns != self._primary_key:
            raise InputValidationError(
                "insert requires record IDs based on the primary key. Open an ordinary "
                "SpiralDBTableSource without record_id_columns."
            )
        if self._encoded:
            raise InputValidationError(
                f"cannot write encoded columns {self._encoded} through the source"
            )
        with connector._source_write_lock():  # pyright: ignore[reportPrivateUsage]  # source write interface
            table = self._lookup_table()
            schema = table.arrow_schema()
            if tuple(table.key_columns) != self._primary_key or not schema.equals(
                self._found_schema, check_metadata=True
            ):
                raise InputValidationError(
                    f"SpiralDB table {self._qualified!r} changed its schema or primary key; open the source again"
                )
            declared = arrow_utils.normalize_schema_to_large_types(
                schema, keep_null=True
            )
            rows = checked_rows(rows, declared, self._primary_key)
            distinct = distinct_rows(rows, self._primary_key)
            keys = key_arrays(rows, self._primary_key, list(distinct.values()))
            date_index = next(
                (
                    i
                    for i, name in enumerate(self._primary_key)
                    if pa.types.is_date64(schema.field(name).type)
                ),
                None,
            )
            if keys and date_index is not None:
                collisions: list[list[pa.Array[Any]]] = []
                for batch in table._source_date64_keys(  # pyright: ignore[reportPrivateUsage]  # source write interface
                    keys, date_index, _INSERT_KEY_BATCH_SIZE
                ):
                    stored_keys = pa.Table.from_batches([batch])
                    indices = [
                        i
                        for i, token in enumerate(
                            row_identifiers(
                                stored_keys, self._primary_key, require_unique=False
                            )
                        )
                        if token in distinct
                    ]
                    if indices:
                        selected = stored_keys.take(pa.array(indices, pa.int64()))
                        collisions.extend(
                            key_arrays(selected, self._primary_key, range(len(indices)))
                        )
                keys = collisions
            retries: set[str] = set()
            for start in range(0, len(keys), _INSERT_KEY_BATCH_SIZE):
                lookup_keys = keys[start : start + _INSERT_KEY_BATCH_SIZE]
                held = table._source_rows_for_keys(  # pyright: ignore[reportPrivateUsage]  # source write interface
                    lookup_keys
                )
                if date_index is not None and held.num_rows != len(lookup_keys):
                    raise InputValidationError(
                        "cannot insert into a SpiralDB table with a date64 primary key "
                        "because the store did not return every matching row"
                    )
                retries.update(
                    matching_row_keys(
                        rows,
                        distinct,
                        arrow_utils.normalize_table_to_large_types(
                            held, keep_null=True
                        ),
                        self._primary_key,
                    )
                )
                del held
            new = [index for token, index in distinct.items() if token not in retries]
            if new:
                table._append_source_rows(rows.take(pa.array(new, pa.int64())))  # pyright: ignore[reportPrivateUsage]  # source write interface
            return len(new)

    # -------------------------------------------------------------------------
    # Reading
    # -------------------------------------------------------------------------

    def _connector(self) -> SpiralDBKeyedConnector:
        """Return the connector owned by this source."""
        require_same_process(self._pid)  # before a lock inherited by a fork
        with self._connection_lock:
            if self._closed:
                raise RuntimeError("SpiralDBTableSource is closed")
            if self._connection is None:
                self._connection = SpiralDBKeyedConnector(
                    project_id=self._project_id,
                    dataset=self._dataset,
                    overrides=self._overrides,
                )
            return self._connection

    def close(self) -> None:
        """Release this source's reference to the SDK client after its reads finish."""
        require_same_process(self._pid)  # before a lock inherited by a fork
        with self._connection_lock:
            self._closed = True
            if self._connection is not None:
                self._connection.close()
                self._connection = None

    def __enter__(self) -> SpiralDBTableSource:
        """Return this source for use as a context manager."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Release the client at context exit."""
        self.close()

    @property
    def _qualified(self) -> str:
        """The table as error messages name it."""
        return f"{self._project_id}/{self._dataset}.{self._table_name}"

    def _pinned_table(self) -> SpiralDBTable:
        """Return the table handle every read scans, kept from the build (ITL-1774).

        spiral-sdk's handle is an immutable snapshot, and a read scans the pinned
        version only, so no read looks the table up again; ``check_for_new_data``
        replaces the handle when it pins a newer version.

        Raises:
            RuntimeError: If the source is closed, or this is another process than
                the one that built it.
            ValueError: If the latest check refused the table: dropped and created
                again, other columns (build the source again to read it), or a schema
                record that cannot be read (``TableSchemaError``).
            InputValidationError: If the latest check refused the table for a column
                in the reserved namespace.
        """
        self._connector()  # the source is open, and in the process that made it
        refusal = self._refusal
        if refusal is not None:
            raise refusal.with_traceback(None)
        return self._handle

    def _lookup_table(self) -> SpiralDBTable:
        """Look the table up by name (a round trip) and check that it is still this
        source's table: for a check, never for a read.

        Raises:
            ValueError: If the name now identifies another table (dropped and created
                again), or none.
        """
        table = self._connector().lookup_table(self._table_name)
        table_id = table.table_id
        if table_id != self._table_id:
            raise ValueError(
                f"SpiralDB table {self._qualified!r} is now another table (id "
                f"{table_id!r}; the source reads {self._table_id!r}): it was "
                "dropped and created again. Build the source again to read it."
            )
        return table

    @property
    def row_count_estimate(self) -> int:
        """The whole table's row count, exact: every key is read to count it.

        The count is of the version this source reads (the one it was built at, or
        the given ``asof``), and is remembered while the source is open. ``where`` and
        ``limit`` are not taken into account. SpiralDB offers no recorded count, so the
        cost grows with the table.
        """
        asof = self._asof
        return self._pinned_table().row_count_estimate(asof=asof)

    @property
    def pinned_version(self) -> int | None:
        """The table version every read of this source scans (no round trip).

        The version the table had when the source was built, or the ``asof`` given;
        ``check_for_new_data`` (which every run calls first) moves it to a newer one.
        ``None`` for a table that was never written. Compare it with the table's latest
        version with ``has_newer_version``.
        """
        return self._asof

    def has_newer_version(self) -> bool:
        """Return whether the table has a version newer than ``pinned_version``.

        Tells, outside a run, whether this source's reads are behind the table: one
        metadata lookup, no row read, and nothing moves (the pin, the modified time and
        what a read returns stay as they are). ``check_for_new_data`` moves the pin, and
        every run calls it first. ``head()``, the notebook preview and the reads never
        call this.

        Returns:
            ``True`` if the table's latest version is newer than the pinned one (also
            for a source built with ``asof``, whose pin never moves).

        Raises:
            ValueError: If the table was dropped and created again under the same name
                (another table id), or is gone: build the source again to read it.
        """
        table = self._lookup_table()
        latest = table.version() or None
        if latest is None:
            return False
        return self._asof is None or latest > self._asof

    @override
    def check_for_new_data(self) -> bool:
        """Advance the pinned version when the table has a newer one (ITL-1102).

        The source holds no rows: every read scans the table at the pinned version. A
        source built without ``asof`` pinned the version the table had then; this
        check reads the table's current version (metadata only: no row is read, and
        ``max_rows`` does not apply) and, when it is newer, pins it and moves the
        modified time, so the next read returns the new rows. An ``asof`` given by the
        user never moves. Rows keep their record ids (the hash of their key), so only
        rows whose key or data changed are new entries downstream. A version that
        moved without changing the rows (if SpiralDB moves it on compaction) makes the
        nodes below run again and reuse every stored result.

        A read makes no metadata call of its own (ITL-1774), and a run checks its
        sources first: a table this check refuses (dropped and created again, other
        columns, a schema record that cannot be read) is refused by every read of this
        source too, before it scans, until a later check accepts the table. A
        column in the reserved namespace is refused and held the same way.
        A source built with ``asof`` is checked too (the table id, and its own
        version's schema record), and its pin never moves. A missing table is refused
        the same way. ``has_newer_version`` tells whether a newer version exists
        without moving anything.

        Returns:
            ``True`` if the pinned version moved.

        Raises:
            ValueError: If the table was dropped and created again (another table id)
                or its columns changed: build the source again to read it.
            TableSchemaError: If the table's row in the dataset's schema table cannot
                be read, or disagrees with the table.
            InputValidationError: If the table now has a reserved column name.
        """
        require_same_process(self._pid)  # before a lock inherited by a fork
        with self._check_lock:
            try:
                moved = self._check_table()
            # Every refusal is held: TableSchemaError and a missing table are
            # ValueErrors, a reserved system-tag column an InputValidationError.
            except (ValueError, InputValidationError) as exc:
                self._refusal = exc
                raise
            self._refusal = None
            return moved

    def _check_table(self) -> bool:
        """Look the table up and pin its newer version: ``check_for_new_data``'s work.

        Raises:
            ValueError: If the table was dropped and created again, or its columns
                changed.
            TableSchemaError: If its schema record cannot be read.
            InputValidationError: If the table now has a reserved column name.
        """
        # One lookup per check (ITL-1350): a table dropped and created again since
        # is found by this lookup, and its schema and version come from it.
        table = self._lookup_table()
        # A given asof never moves: its own version's record is read again (a new
        # handle reads it afresh) and compared, as reads used to do before ITL-1774.
        given = self._given_asof
        # The snapshot this check reads, when the pinned handle opened it, costs no
        # further round trip for its schema as SpiralDB reports it (ITL-1791). Only
        # that exact version is taken over, so a moving source keeps one snapshot.
        # Its recorded schema is still read again, so a schema recorded again since
        # is refused here.
        raw_schema = table.arrow_schema(asof=given, reuse_snapshot_of=self._handle)
        require_source_column_names(raw_schema.names)
        schema = arrow_utils.drop_system_columns(raw_schema.empty_table()).schema
        if not schema.equals(self._found_schema, check_metadata=True):
            raise ValueError(
                f"SpiralDB table {self._qualified!r}: "
                f"{_schema_difference(schema, self._found_schema)}. Build the "
                "source again to read it as it is now."
            )
        if given is not None:
            return False
        version = table.version() or None
        if version is None or (self._asof is not None and version <= self._asof):
            return False
        # The handle and the version move together: a read scans this snapshot.
        self._handle, self._asof = table, version
        self._update_modified_time()
        return True

    def _too_large(self, found: str) -> SpiralDBTooManyRowsError:
        """Return the error for a read that goes over ``max_rows``."""
        return SpiralDBTooManyRowsError(
            f"SpiralDB table {self._qualified!r}: {found}, more than "
            f"max_rows={self._max_rows}{self._under_condition()}. Read fewer rows "
            "with limit=<n> or a narrower where= or where(...) (equalities, memberships, and ranges "
            "such as col(c) >= start, col(c) < stop), or raise max_rows "
            "(max_rows=None removes the cap; a pipeline job keeps every row in memory).",
            source=self,
        )

    def _scan_refusals_named(
        self, batches: Iterator[pa.RecordBatch]
    ) -> Generator[pa.RecordBatch, None, None]:
        """Yield ``batches``, raising a refused scan as this source's error (ITL-2267)."""
        try:
            yield from batches
        except ScanBudgetExceededError as exc:
            # The cause, if any, is SpiralDB's refusal behind a refused read of the
            # first rows (ITL-2331); an estimate above the bound has none.
            raise SpiralDBScanTooLargeError(str(exc), source=self) from exc.__cause__

    def _under_condition(self) -> str:
        """Return `` under where <condition>`` for a restricted source, else nothing."""
        return (
            f" under where {self._condition.text()}"
            if not self._condition.is_empty
            else ""
        )

    def _key_tokens(self, table: "pa.Table") -> list[str]:
        """Return each row's identifier as canonical JSON of the record-ID columns.

        The same key form as every other source (``key_row_identifier``, ITL-1154).

        Raises:
            RowIdentifierError: If a key column holds a null or a type that cannot
                identify a row, or two rows of the batch have one key; the message
                names the table.
        """
        try:
            return row_identifiers(table, self._key_columns)
        except RowIdentifierError as exc:
            raise RowIdentifierError(
                f"SpiralDB table {self._qualified!r}: {exc}"
            ) from exc

    def _batch_streams(
        self,
        *,
        with_source_info: bool = True,
        table_columns: Sequence[str] | None = None,
        count_first: bool = True,
    ) -> Generator["ArrowTableStream", None, None]:
        """Scan the table once and yield its rows as streams of at most ``batch_rows`` rows.

        Each SpiralDB batch is held while its slices are yielded.

        Args:
            with_source_info: As for ``_read_batches``.
            table_columns: As for ``_read_batches``.
            count_first: As for ``_read_batches``.

        Raises:
            SpiralDBTooManyRowsError: If the read would return, or returns, more than
                ``max_rows`` rows.
            ValueError: If a batch's columns differ from the source's schema, or a
                key column holds a null.
        """
        asof = self._asof
        table = self._pinned_table()
        yield from self._read_batches(
            table,
            asof=asof,
            limit=self._limit,
            max_rows=self._max_rows,
            with_source_info=with_source_info,
            table_columns=table_columns,
            count_first=count_first,
            max_scan_bytes=self._max_scan_bytes,
        )

    def _read_batches(
        self,
        table: SpiralDBTable,
        *,
        asof: int | None,
        limit: int | None,
        max_rows: int | None,
        with_source_info: bool = True,
        table_columns: Sequence[str] | None = None,
        count_first: bool = True,
        max_scan_bytes: int | None = None,
    ) -> Generator["ArrowTableStream", None, None]:
        """Scan the table once, reading at most ``limit`` rows, in streams of ``batch_rows``.

        ``where`` and the pinned version apply as for every read.

        Args:
            table: The handle resolved for this read, also used for the count.
            asof: The pinned version for both the count and the scan.
            limit: Read at most this many rows, the first in key order.
            max_rows: Raise when the read would return more rows; ``None`` for no cap.
            with_source_info: Whether each stream holds its rows' source-info tokens.
                ``False`` only where the caller returns no source-info column and
                hashes no row (``_whole_table``): the streams then hold null tokens.
            table_columns: The table columns to scan, in the table's order; ``None``
                scans every column. Only ``projected_table`` passes them, and they
                always hold every tag and key column (ITL-1776).
            count_first: Whether an unrestricted read that ``limit`` does not keep under
                ``max_rows`` counts the table's rows before it hands any row on. A
                caller that hands no row on before the read ends (``as_table`` or
                ``projected_table``) passes ``False``: the scan then stops one row past
                ``max_rows`` and raises the same error, with no separate count (ITL-1457).
            max_scan_bytes: The bound on a restricted read with no key range
                (``SpiralDBTable.scan_batches``); ``None`` for none (``head()``).

        Raises:
            SpiralDBTooManyRowsError: If the read would return, or returns, more than
                ``max_rows`` rows.
            SpiralDBScanTooLargeError: If the read would scan more than
                ``max_scan_bytes``.
            ValueError: If a batch's columns differ from the source's schema, or a
                key column holds a null.
        """
        # Nothing but limit bounds the read, and the limit does not keep it under the
        # cap: the table's row count decides.
        cap = (
            max_rows
            if self._condition.is_empty and (limit is None or limit > (max_rows or 0))
            else None
        )
        bound = "" if limit is None else f" (limit={limit:,})"
        too_many = f"the table has more than {cap or 0:,} rows{bound}"
        scan_limit = limit
        # Whether the scan reads one row past the cap to count: a read of the whole
        # table, never one of its first rows, even when the limit equals cap + 1.
        cap_probe = cap is not None and not count_first
        if cap is not None and count_first:
            # Before any row is handed on (so no row reaches a function of a job that
            # would fail). Counting stops one past the cap.
            if table.count_rows(asof=asof, at_most=cap + 1) > cap:
                raise self._too_large(too_many)
        elif cap is not None:
            # The rows are held until the read ends: read one past the cap and count.
            scan_limit = cap + 1
        seen = 0
        # Keys must be unique across the whole read, not only within a slice.
        identifiers: set[str] = set()
        # What the scan returns: the table's columns (or ``table_columns``) without
        # the encoded ones, whose references are added after (ITL-1789). A reference
        # names its row by the primary key, which is scanned for it, and left out
        # again when a projection did not ask for it.
        references = [
            c for c in self._encoded if table_columns is None or c in table_columns
        ]
        expected_schema = self._scanned_schema
        unasked: list[str] = []
        if table_columns is not None:
            scanned = set(table_columns)
            if references:
                unasked = [c for c in self._primary_key if c not in scanned]
                scanned |= set(unasked)
            expected_schema = pa.schema(
                [f for f in self._scanned_schema if f.name in scanned],
                metadata=cast(
                    "dict[bytes | str, bytes | str] | None",
                    self._scanned_schema.metadata,
                ),
            )
        version = table.version_at(asof) if references else None
        read_columns = (
            expected_schema.names
            if table_columns is not None
            else (None if self._read_columns is None else list(self._read_columns))
        )
        scanned_batches = self._scan_refusals_named(
            table.scan_batches(
                where=None if self._condition.is_empty else self._condition,
                limit=scan_limit,
                asof=asof,
                columns=read_columns,
                max_scan_bytes=max_scan_bytes,
                limit_bounds_whole_read=cap_probe,
            )
        )
        if self._coalesce_batches:
            scanned_batches = _coalesced(scanned_batches, self._batch_rows)
        for batch in scanned_batches:
            for start in range(0, max(batch.num_rows, 1), self._batch_rows):
                raw = pa.Table.from_batches([batch.slice(start, self._batch_rows)])
                require_source_column_names(raw.column_names)
                require_supported_nullable_types(raw.schema)
                require_live_logical_types(raw.schema)
                rows = arrow_utils.drop_system_columns(raw)
                # Metadata too: field metadata is how a column's logical type is
                # recorded, and the schema hash was computed at construction.
                if not rows.schema.equals(expected_schema, check_metadata=True):
                    raise ValueError(
                        f"SpiralDB table {self._qualified!r}: "
                        f"{_schema_difference(rows.schema, expected_schema)}. "
                        "The table changed after the source was built; build the "
                        "source again to read it as it is now."
                    )
                seen += rows.num_rows
                if max_rows is not None and seen > max_rows:
                    raise self._too_large(
                        too_many
                        if cap is not None and not count_first
                        else "the read returned more rows"
                    )
                # Tokens first: they refuse a null key before it is copied into
                # a non-nullable column.
                tokens = self._key_tokens(rows)
                repeated = identifiers.intersection(tokens)
                if repeated:
                    raise RowIdentifierError(
                        f"SpiralDB table {self._qualified!r}: key "
                        f"{sorted(repeated)[0]} appears in two rows; key values "
                        "must be unique, so each row has its own identifier"
                    )
                rows = self._with_references(rows, version, references)
                if unasked:
                    rows = rows.drop_columns(unasked)
                rows = self._with_tag_copies(rows)
                if not rows.num_rows:
                    continue
                identifiers.update(tokens)
                yield self._builder._attach_provenance(
                    rows,
                    tag_columns=self._tag_columns,
                    schema_hash=self._schema_hash,
                    source_id=self.source_id,
                    row_identifiers=tokens,
                    data_tags=self._data_tags,
                    with_source_info=with_source_info,
                )

    def iter_data(self) -> Iterator["tuple[TagProtocol, DataProtocol]"]:
        """Scan the table and yield its ``(tag, data)`` pairs, one batch held at a time."""
        for stream in self._batch_streams():
            yield from stream.iter_data()

    async def async_iter_data(
        self,
    ) -> AsyncIterator["tuple[TagProtocol, DataProtocol]"]:
        """Yield the table's ``(tag, data)`` pairs, reading each batch off the event loop.

        One thread owns the reader for its whole life. When the consumer stops or is
        cancelled, that thread closes it, after a read in progress has ended.
        """
        streams = self._batch_streams()
        owner = ThreadPoolExecutor(max_workers=1, thread_name_prefix="spiraldb-read")
        loop = asyncio.get_running_loop()
        try:
            while True:
                stream = await loop.run_in_executor(owner, next, streams, None)
                if stream is None:
                    break
                for pair in stream.iter_data():
                    yield pair
        finally:
            _ = owner.submit(streams.close)
            owner.shutdown(wait=False)

    def as_table(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> "pa.Table":
        """Scan the table and return its rows as one PyArrow table (all held in memory)."""
        if self._coalesce_batches and self._snapshot_of is not None:
            _ = self._snapshot_of._pinned_table()
        config = ColumnConfig.handle_config(columns, all_info=all_info)
        return self._whole_table(
            # The rows are held until the read ends: no separate count (ITL-1457).
            self._batch_streams(
                with_source_info=_reads_source_info(config), count_first=False
            ),
            columns=columns,
            all_info=all_info,
        )

    PROJECTS_COLUMNS: ClassVar[bool] = True

    @override
    def snapshot_batch_streams(self) -> "Iterator[ArrowTableStream]":
        """The table's rows as ``async_iter_data`` reads them: streams of at most
        ``batch_rows`` rows, the pinned version scanned once, one SpiralDB batch held
        at a time, read as they are asked for (ITL-1347, stage 5a).

        Nothing is read until the first stream is asked for; the caller closes the
        generator (on the thread that reads it) when it stops early. On a pinned
        snapshot (``pinned_snapshot``), the first stream asked for first checks the
        source it was taken of as that source's own first scan would: a closed source,
        or a refusal its latest check recorded, raises before anything is scanned, as
        ``async_iter_data`` of that source raises then.
        """
        return self._snapshot_streams()

    def _snapshot_streams(
        self, *, table_columns: Sequence[str] | None = None
    ) -> Generator["ArrowTableStream", None, None]:
        """Check the origin before scanning this source's pinned handle in batches."""
        origin = self._snapshot_of
        if origin is not None:
            # Closed, another process, or a held refusal: raised as its read would.
            _ = origin._pinned_table()
        yield from self._batch_streams(table_columns=table_columns)

    @override
    def pinned_snapshot(self) -> "SpiralDBTableSource":
        """A copy of this source that reads its pinned version (``_copy``).

        Every read scans the pinned table handle, an immutable snapshot of one
        version; a later ``check_for_new_data`` on this source replaces this source's
        handle and pin, never the copy's. The copy has this source's identity, keys,
        restriction and modified time. Its full and projected batch readers refuse,
        before their first scan, what a read of this source would refuse then.
        """
        snapshot = self._copy()
        snapshot._snapshot_of = self
        return snapshot

    def _can_restrict_to_keys(self) -> bool:
        """Whether a private restriction preserves row bounds and record ID checks."""
        if self._limit is not None or self._max_rows is not None:
            return False
        primary_key = set(self._primary_key)
        record_keys = set(self._key_columns)
        if not primary_key or not primary_key <= record_keys:
            return False
        # A narrowed scan can hide out-of-range temporal IDs or null extra ID columns.
        for name in record_keys:
            field = self._table_schema.field(name)
            if pa.types.is_temporal(field.type) or (
                name not in primary_key and field.nullable
            ):
                return False
        return True

    @override
    def restricted_to_keys(
        self, columns: Sequence[str], rows: Collection[tuple[object, ...]]
    ) -> "SpiralDBTableSource | None":
        """A copy reading only the rows whose ``columns`` hold one of ``rows`` (ITL-2256).

        ``where(cols(*columns).is_in(rows))`` (``col(c).is_in`` for one column) on a
        copy of this source: SpiralDB reads one point range per distinct key prefix
        the tuples fix (ITL-2242) and matches the rest of each tuple exactly. The copy reads the
        version this source pinned (on a pinned snapshot, the snapshot's) and refuses,
        before its first scan, what a read of the origin would refuse then, as the
        snapshot does. Its record ids, system tags and source info tokens are those of
        the whole read (a SpiralDB source names its rows by key columns). The
        restriction is private to the copy: it is in no hash, saved config or run
        summary, and this source's own ``condition`` is unchanged.

        Returns:
            The restricted copy, or ``None`` when this source reads under a
            ``limit`` or ``max_rows``, its record ID columns require a whole-read
            validation, the restriction could change a scan-budget refusal, there
            is no tuple, or ``where`` refuses a value it cannot push exactly.
        """
        if not self._can_restrict_to_keys() or not rows or not columns:
            return None
        if self._max_scan_bytes is not None:
            # The budget applies only to a nonempty restriction that leaves the
            # leading key free. A private filter can introduce, bypass, or change
            # that check by changing the scan plan. Keep the original read when
            # either condition could be subject to the budget.
            leading = self._primary_key[0]
            original_columns = self._condition.columns
            if leading not in original_columns and (
                not self._condition.is_empty or leading not in columns
            ):
                return None
        try:
            if len(columns) == 1:
                condition = col(columns[0]).is_in([row[0] for row in rows])
            else:
                condition = cols(*columns).is_in(rows)
            restricted = self.where(condition)
        except (OverflowError, TypeError, ValueError):
            return None
        restricted._snapshot_of = self._snapshot_of
        restricted._coalesce_batches = True
        return restricted

    @override
    def projected_table(
        self,
        data_columns: Collection[str],
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
    ) -> "pa.Table | None":
        """Scan only the columns needed for ``data_columns`` (ITL-1776).

        The table is ``as_table(columns=columns)`` without the data columns not in
        ``data_columns`` and their source-info columns: the other columns, rows,
        values, types, record ids, system tags (named with the whole source's
        schema hash) and source-info tokens are those of the whole read. The scan
        reads every tag column, every key column (the record ids are built from
        them), the key column behind each ``tags_as_data`` copy, and the columns of
        the ``where`` condition (dropped after the comparison); of the other
        columns, only those in ``data_columns``. With no rows, the whole source's
        zero-row table without the same columns: never computed from a read.

        Returns:
            The table, or ``None`` when there are no data columns to omit or the
            column configuration requests a hash of each whole row.
        """
        config = ColumnConfig.handle_config(columns)
        if config.content_hash:
            # A row hash covers every data column, not only those read.
            return None
        scan = self._projected_scan(data_columns)
        if scan is None:
            return None
        table_columns, unread = scan
        table = self._whole_table(
            self._batch_streams(
                with_source_info=_reads_source_info(config),
                table_columns=table_columns,
                count_first=False,
            ),
            columns=columns,
            all_info=False,
        )
        dropped = unread | {f"{constants.SOURCE_PREFIX}{c}" for c in unread}
        return table.drop_columns([c for c in table.column_names if c in dropped])

    @override
    def projected_batch_streams(
        self, data_columns: Collection[str]
    ) -> "Iterator[ArrowTableStream] | None":
        """Scan only the columns needed for ``data_columns``, in batches (ITL-1798).

        As ``iter_data`` reads the table, one SpiralDB batch held at a time, the
        count first, in streams of at most ``batch_rows`` rows: each stream holds the
        rows ``iter_data`` gives for its batch, without the data columns not in
        ``data_columns`` and their source-info columns. The columns scanned are
        those of ``projected_table``.

        Returns:
            The streams, read as they are asked for, or ``None`` when there are no
            data columns to omit.
        """
        scan = self._projected_scan(data_columns)
        if scan is None:
            return None
        table_columns, unread = scan
        return self._narrowed_streams(table_columns, unread)

    def _projected_scan(
        self, data_columns: Collection[str]
    ) -> tuple[list[str], set[str]] | None:
        """The table columns a read of ``data_columns`` scans, and the data columns it
        leaves out; ``None`` when it leaves none out (see ``projected_table``)."""
        tag_columns, data_keys = self._stream.keys()
        wanted = set(data_columns)
        unread = {c for c in data_keys if c not in wanted and c not in tag_columns}
        if not unread:
            return None
        keys = set(self._key_columns)
        table_columns = [
            c for c in self._table_schema.names if c not in unread or c in keys
        ]
        return table_columns, unread

    def _narrowed_streams(
        self, table_columns: list[str], unread: set[str]
    ) -> Generator["ArrowTableStream", None, None]:
        """Snapshot batches over ``table_columns``, each without ``unread``."""
        dropped = unread | {f"{constants.SOURCE_PREFIX}{c}" for c in unread}
        enriched = {"source": True, "system_tags": True}
        for stream in self._snapshot_streams(table_columns=table_columns):
            table = stream.as_table(columns=enriched)
            yield ArrowTableStream._from_derived_table(
                table=table.drop_columns(
                    [c for c in table.column_names if c in dropped]
                ),
                tag_columns=self._tag_columns,
                data_tags=self._data_tags,
                data_context=stream.data_context,
            )

    def _whole_table(
        self,
        streams: Iterator["ArrowTableStream"],
        *,
        columns: ColumnConfig | dict[str, Any] | None,
        all_info: bool,
    ) -> "pa.Table":
        """Return the rows of ``streams`` (batches of one read) as one table."""
        # One stream over all the rows, so that a whole-table option (sorting by
        # tags) applies across batches. The source-info tokens are carried only for
        # a result that shows or hashes them (ITL-1464).
        config = ColumnConfig.handle_config(columns, all_info=all_info)
        enriched = {"source": _reads_source_info(config), "system_tags": True}
        tables = [stream.as_table(columns=enriched) for stream in streams]
        if not tables:
            return self._stream.as_table(columns=columns, all_info=all_info)
        whole = ArrowTableStream._from_derived_table(
            table=pa.concat_tables(tables),
            tag_columns=self._tag_columns,
            data_tags=self._data_tags,
        )
        return whole.as_table(columns=columns, all_info=all_info)

    def _head(
        self,
        n: int,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> "_Head":
        """Return the source's first ``n`` rows and any available total.

        At most ``n`` rows are read (fewer when the source's ``limit`` is smaller), with
        ``where`` and the pinned version applied and ``max_rows`` not, so a table of any
        size can be looked at. An unrestricted source counts up to ``max_rows``
        (at most 100,000) rows when the preview does not show all its rows.

        Args:
            n: The most rows to read.
            columns: Column configuration, as for ``as_table``.
            all_info: Include all column groups, as for ``as_table``.
        """
        asof = self._asof
        table = self._pinned_table()
        restricted = not self._condition.is_empty
        if not self._preview_reads_rows:
            schema_only = self._stream.as_table(columns=columns, all_info=all_info)
            if restricted:
                return _Head(schema_only, False, None, True)
            bound, total = self._bounded_count(PREVIEW_ROWS, table, asof=asof)
            return _Head(schema_only, False, total, True, bound)
        limit = self._limit
        head_limit = n if limit is None else min(n, limit)
        rows = self._whole_table(
            self._read_batches(table, asof=asof, limit=head_limit, max_rows=None),
            columns=columns,
            all_info=all_info,
        )
        if restricted:
            return _Head(rows, True, None, True)
        if rows.num_rows < head_limit or head_limit == limit:
            return _Head(rows, True, rows.num_rows, False)
        bound, total = self._bounded_count(n, table, asof=asof)
        if limit is not None:
            total = limit if total is None and limit <= bound else total
            total = None if total is None else min(limit, total)
        return _Head(rows, True, total, True, bound)

    def _bounded_count(
        self, shown: int, table: SpiralDBTable, *, asof: int | None
    ) -> tuple[int, int | None]:
        """Return the unrestricted preview's count bound and any known total.

        The count uses one extra key to detect a total above the bound.

        Args:
            shown: The rows the preview shows.
            table: The handle captured for the preview.
            asof: The version captured with the handle.

        Returns:
            The bound and the total (``None`` above the bound), or ``(0, None)`` when
            SpiralDB refuses the count for its request memory budget.
        """
        if shown > DEFAULT_MAX_ROWS:
            return shown, None
        allowed = min(self._max_rows or DEFAULT_MAX_ROWS, DEFAULT_MAX_ROWS)
        bound = max(allowed, shown)
        try:
            total = table.count_rows(asof=asof, at_most=bound + 1)
        except Exception as exc:
            # A large table written in many overlapping writes: SpiralDB refuses the
            # scan of its keys for its budget. The preview shows its rows with no
            # count (ITL-2331); any other failure is raised.
            if not is_request_budget_refusal(exc):
                raise
            return 0, None
        return bound, (None if total > bound else total)

    def _head_note(self, head: "_Head", sorted_by_tags: bool = False) -> str:
        """Return the words a notebook display puts after the header: the one place.

        With ``sorted_by_tags`` the rows read are in tag order, which is not the first
        rows of the table in tag order, and the words say so.
        """
        shown = head.rows.num_rows
        if not self._condition.is_empty:
            if not head.rows_read:
                return "rows not read; matching rows not counted"
            read = (
                f"{shown:,} matching rows read, sorted by tags"
                if sorted_by_tags
                else f"first {shown:,} matching rows"
            )
            return f"{read} (where {self._condition.text()}); total not counted"
        if head.total_rows is None and not head.counted_to:
            # SpiralDB refused the count (``_bounded_count``).
            if not head.rows_read:
                return "rows not read; row count not available"
            read = (
                f"{shown:,} rows read, sorted by tags"
                if sorted_by_tags
                else f"first {shown:,} rows"
            )
            return f"{read}; row count not available"
        total = (
            (
                f"at least {head.counted_to:,}"
                if head.counted_to > DEFAULT_MAX_ROWS
                else f"more than {head.counted_to:,}"
            )
            if head.total_rows is None
            else f"{head.total_rows:,}"
        )
        if head.total_rows is not None and head.total_is_estimate:
            total = f"about {total}"
        if not head.rows_read:
            return f"rows not read; the table has {total} rows"
        if not head.total_is_estimate and shown == head.total_rows:
            all_rows = f"all {shown:,} row{'' if shown == 1 else 's'}"
            return f"{all_rows}, sorted by tags" if sorted_by_tags else all_rows
        if sorted_by_tags:
            return f"{shown:,} rows read, sorted by tags, of {total}"
        return f"first {shown:,} rows of {total}"

    def head(
        self,
        n: int = PREVIEW_ROWS,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> StreamView:
        """Return the source's first ``n`` rows, read in one bounded scan.

        At most ``n`` rows are read (fewer when the source's ``limit`` is smaller), with
        ``where`` and the pinned version applied and ``max_rows`` not, so a table of any
        size can be looked at. A restricted preview leaves the matching total
        unknown. An unrestricted
        preview uses the table's row count when it needs to estimate the total.
        The notebook preview is this head. See ``StreamBase.head``.
        """
        check_head_size(n)
        config = ColumnConfig.handle_config(columns, all_info=all_info)
        head = self._head(n, columns=config)
        tag_columns = self.keys(columns=config)[0]
        if not head.rows_read:
            empty = StreamView.without_rows(
                self, ViewStatus.NOT_COMPUTED, head.rows, tag_columns=tag_columns
            )
            return dataclasses.replace(
                empty,
                total_rows=head.total_rows,
                total_is_estimate=head.total_is_estimate,
                description=self._head_note(head),
            )
        return StreamView.of_rows(
            self,
            head.rows,
            tag_columns=tag_columns,
            total_rows=head.total_rows,
            total_is_estimate=head.total_is_estimate,
            origin="read",
            description=self._head_note(
                head, config.sort_by_tags and bool(self._tag_columns)
            ),
        )

    def run(self) -> StreamView:
        """Read the whole table into memory and return a ``StreamView`` of every row.

        Does what ``as_table()`` does: one scan of every row the source reads (``where``,
        ``limit``, ``max_rows`` and the pinned version applied), held in memory. The
        source holds no rows, so every call scans again. ``head(n)`` and the notebook
        preview are the bounded read: they read only the first ``n`` rows.
        """
        return super().run()

    def _display_name(self) -> str:
        """The name a preview header shows: the label when one was given, else the
        table's name (the default source id also carries the table's id)."""
        return self.label if self.has_assigned_label else self._table_name

    # -------------------------------------------------------------------------
    # Serialization
    # -------------------------------------------------------------------------

    @staticmethod
    @override
    def strip_run_restrictions(config: dict[str, object]) -> dict[str, object]:
        """Restore the defining predicate and limit, or their unrestricted defaults."""
        saved_definition = config.get(DEFINING_RESTRICTION_KEY)
        defining = (
            cast("Mapping[str, object]", saved_definition)
            if isinstance(saved_definition, Mapping)
            else {}
        )
        stripped = config.copy()
        if "where" in stripped:
            stripped["where"] = defining.get("where") or Condition().to_config()
        if "limit" in stripped:
            stripped["limit"] = defining.get("limit")
        return stripped

    def to_config(self, db_registry=None) -> dict[str, Any]:
        """Serialize source configuration to a JSON-compatible dict.

        The table is saved by its name and by SpiralDB's table id; ``from_config``
        checks that the name still leads to that table. A version pinned by the
        source itself is not saved: a loaded source reads the table's then-current
        version. An ``asof`` the user gave is saved.
        """
        return {
            "source_type": self.SOURCE_KIND,
            "project_id": self._project_id,
            "dataset": self._dataset,
            "overrides": None if self._overrides is None else dict(self._overrides),
            "table_name": self._table_name,
            "table_id": self._table_id,
            "tag_columns": list(self._tag_columns),
            **self._tag_only_config(),
            "where": self._condition.to_config(),
            "limit": self._limit,
            **self._defining_config(),
            "asof": self._given_asof,
            "max_rows": self._max_rows,
            "max_scan_bytes": self._max_scan_bytes,
            "batch_rows": self._batch_rows,
            "tags_as_data": dict(self._tags_as_data) or None,
            "record_id_columns": None
            if self._record_id_columns is None
            else list(self._record_id_columns),
            **self._source_id_config(),
            **self._identity_config(),
        }

    def _defining_config(self) -> dict[str, Any]:
        """The defining restriction's config entry, present only when one is held."""
        if self._defining is None:
            return {}
        condition, limit = self._defining
        return {
            DEFINING_RESTRICTION_KEY: {"where": condition.to_config(), "limit": limit}
        }

    @classmethod
    def from_config(
        cls, config: dict[str, Any], db_registry=None
    ) -> "SpiralDBTableSource":
        """Reconstruct a SpiralDBTableSource from a config dict, reading no rows.

        Args:
            config: Dict as produced by ``to_config()``.

        Returns:
            A new ``SpiralDBTableSource`` instance.

        A saved defining restriction (``restriction_defines_source``) is rebuilt as
        the definition, and the saved ``where`` is applied on top of it, so the
        conditions a ``where()`` added stay outside the definition.

        Raises:
            ValueError: If the saved table name now leads to a table with another
                SpiralDB table id than the one saved (the table was dropped and
                created again, or another table took the name), the saved
                ``limit`` is not the saved defining restriction's, or a saved run
                condition accompanies a defining limit.
        """
        defining = config.get(DEFINING_RESTRICTION_KEY)
        where = Condition.from_config(config.get("where") or {})
        limit = config.get("limit")
        if defining is not None:
            if defining.get("limit") != limit:
                raise ValueError(
                    f"A saved SpiralDB source reads with limit {limit!r}, but the "
                    f"restriction that defines it has limit {defining.get('limit')!r}"
                )
        source = cls._from_saved_name(
            config,
            lambda name: cls(
                project_id=config["project_id"],
                table_name=config["table_name"],
                dataset=config.get("dataset", "default"),
                tag_columns=config.get("tag_columns"),
                tag_only_columns=saved_tag_only_columns(config),
                where=where
                if defining is None
                else Condition.from_config(defining.get("where") or {}),
                limit=limit,
                restriction_defines_source=defining is not None,
                asof=config.get("asof"),
                max_rows=config.get("max_rows", DEFAULT_MAX_ROWS),
                max_scan_bytes=config.get("max_scan_bytes", DEFAULT_MAX_SCAN_BYTES),
                record_id_columns=config.get("record_id_columns"),
                batch_rows=config.get("batch_rows", DEFAULT_BATCH_ROWS),
                tags_as_data=config.get("tags_as_data"),
                source_id=name,
                label=config.get("label"),
                data_context=config.get("data_context"),
                overrides=config.get("overrides"),
            ),
        )
        saved_id = config.get("table_id")
        if saved_id is not None and saved_id != source.table_id:
            source.close()
            raise ValueError(
                f"SpiralDB table {source._qualified!r} was saved with table id "
                f"{saved_id!r} but that name now leads to table id "
                f"{source.table_id!r}: it is a different table."
            )
        if defining is not None and not where.is_empty and where != source.condition:
            try:
                source._apply_restriction(where)
            except BaseException:
                source.close()
                raise
        return source


def _coalesced(
    batches: Iterable[pa.RecordBatch], rows: int
) -> Generator[pa.RecordBatch, None, None]:
    """``batches`` joined in order into batches of at least ``rows`` rows (the last
    may hold fewer); a batch of ``rows`` or more is handed on as it is.

    A scan over many key ranges gives one small batch per range (ITL-2256); every
    batch then pays the per-batch work of a read (record ids, provenance), which
    joined batches pay once. The rows, their order and every value are unchanged.
    """
    held: list[pa.RecordBatch] = []
    count = 0
    try:
        for batch in batches:
            if not held and batch.num_rows >= rows:
                yield batch
                continue
            held.append(batch)
            count += batch.num_rows
            if count >= rows:
                yield from _joined(held)
                held, count = [], 0
        if held:
            yield from _joined(held)
    finally:
        # The scan is closed when the read stops early, as a direct read closes it.
        close = getattr(batches, "close", None)
        if close is not None:
            close()


def _joined(batches: list[pa.RecordBatch]) -> list[pa.RecordBatch]:
    """``batches`` (one schema) as one batch: their rows in order."""
    return pa.Table.from_batches(batches).combine_chunks().to_batches()
