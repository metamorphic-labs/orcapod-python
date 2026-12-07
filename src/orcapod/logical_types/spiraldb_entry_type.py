"""orcapod.SpiralDBEntry: a reference to one entry of a SpiralDB table (ITL-1789).

A SpiralDB table can store a column in an encoding of its own (a Vortex encoding, such
as ``vortex.turboquant``, a lossy quantized vector). Orcapod does not decode or copy such
a value: ``SpiralDBTableSource`` presents the column as references, one per row, and the
value is read through spiral-sdk when it is needed (``SpiralDBEntry.read``).

A reference names exactly one entry of one version of the table: the table's id, the
version the source read, the row's primary-key values, the column and the address of the
SpiralDB service that holds it. It is stored as itself (``LogicalSpiralDBEntry``,
extension name ``orcapod.spiraldb.entry``). Those fields are provenance only: its value
hash is the hash of the entry's CONTENT (``entry_content_hash``, label
``SPIRALDB_ENTRY_HASH_LABEL``), fetched from SpiralDB when Orcapod hashes a data row that
holds it, never on a plain read.

This module imports no spiral-sdk; ``read``, ``scan``, ``content_hash`` and ``prefetch``
load the fetching code when called.
"""

from __future__ import annotations

from collections.abc import Iterable
from contextlib import AbstractContextManager
from typing import TYPE_CHECKING, Any

import polars as pl
import pyarrow as pa

from orcapod.logical_types.base_logical_type import BaseLogicalType
from orcapod.logical_types.identifier import version_metadata
from orcapod.logical_types.registry import (
    make_arrow_extension_type,
    make_polars_extension_type,
)
from orcapod.hashing.starfix_digest import digest_library_value
from orcapod.types import ContentHash

if TYPE_CHECKING:
    from orcapod.logical_types.protocols import TypeConverterProtocol


SPIRALDB_ENTRY_EXTENSION_NAME = "orcapod.spiraldb.entry"
"""The Arrow extension name of a SpiralDB entry reference."""

SPIRALDB_ENTRY_HASH_LABEL = "spiraldb_entry_v1"
"""``ContentHash.method`` of ``entry_content_hash``: the single definition."""

_ENTRY_COLUMN = "entry"
"""The fixed name an entry's column is hashed under, so its column name does not count."""


def entry_content_hash(entry_table: pa.Table) -> ContentHash:
    """Return the value hash of an entry: the digest of its content (ITL-1789).

    The content is the one value spiral-sdk returns for the entry, with its Arrow field
    (type, nullability and metadata, so a Vortex encoding's name and parameters count)
    under a fixed column name: the column's own name, the table, the version, the key
    and the service are not part of it. The digest is starfix's strict digest (every bit
    counts), as for a library value.

    Args:
        entry_table: The entry as read: one row, one column.

    Returns:
        The hash, labelled ``SPIRALDB_ENTRY_HASH_LABEL``.

    Raises:
        ValueError: If ``entry_table`` is not one row and one column.
    """
    if entry_table.num_rows != 1 or entry_table.num_columns != 1:
        raise ValueError(
            "a SpiralDB entry is one row and one column, got "
            f"{entry_table.num_rows} rows and {entry_table.num_columns} columns"
        )
    field = entry_table.schema.field(0).with_name(_ENTRY_COLUMN)
    content = pa.Table.from_arrays([entry_table.column(0)], schema=pa.schema([field]))
    digest = digest_library_value(
        content, include_metadata=True, ordered_columns=True, ordered_struct_fields=True
    )
    return ContentHash(method=SPIRALDB_ENTRY_HASH_LABEL, digest=digest)


_IDENTIFIER_METADATA = version_metadata(1, SPIRALDB_ENTRY_HASH_LABEL)
"""Version 1 of the stored layout; the value hash is the entry's content hash."""

SPIRALDB_ENTRY_STORAGE = pa.struct(
    [
        pa.field("table_id", pa.large_string(), nullable=False),
        pa.field("version", pa.int64(), nullable=False),
        pa.field("key", pa.large_string(), nullable=False),
        pa.field("column", pa.large_string(), nullable=False),
        pa.field("service", pa.large_string(), nullable=False),
    ]
)
"""The stored layout: the five fields of ``SpiralDBEntry``, none of them nullable."""


class SpiralDBEntry:
    """A reference to one entry of a SpiralDB table, at one version of the table.

    SpiralDB entry references are provisional as a whole in 0.4.0, and their API and
    behavior may change in a later release.

    ``SpiralDBTableSource`` gives one for each row of a column stored in an encoding
    Orcapod does not read (a Vortex encoding). The reference names the version the source
    read and the service that holds the table. Its fields are provenance only: its value
    hash is the hash of the entry's content (``content_hash``), so two references to the
    same bytes (at two versions of the table, say) hash alike, and an entry rewritten
    under its key hashes apart. A plain read, default ``head()`` and notebook preview
    leave the content unread. An explicit row-hash request in ``head()`` (through
    ``content_hash`` or ``all_info``) can fetch entries for the displayed rows. Orcapod
    also fetches content when hashing a reference or when ``read()`` needs the value.
    A node fetches the entries of its rows together (``prefetch``), one SpiralDB scan
    per table version. Its fields are read-only. Two references are equal when their
    five fields are.

    It is a class of its own, not a dataclass, so that it is only ever the logical type
    ``orcapod.spiraldb.entry``, never a user class.

    Args:
        table_id: SpiralDB's own id of the table (``table_...``).
        version: The table version the source read
            (``SpiralDBTableSource.pinned_version``).
        key: The row's primary-key values, in key order, as the canonical JSON Orcapod
            uses for a row's key (``{"unit":"u1","time":1700000000}``; a timestamp or
            date as ISO-8601 text).
        column: The name of the top-level column. For a struct column with an encoded
            field, the whole struct column.
        service: The address of the SpiralDB service the source read (its API URL). It
            is an address only, never a credential.

    Raises:
        TypeError: If a field is not of its type (``str``, ``int``, ``str``, ``str``,
            ``str``).
    """

    __slots__ = ("_table_id", "_version", "_key", "_column", "_service")

    def __init__(
        self, table_id: str, version: int, key: str, column: str, service: str
    ) -> None:
        for name, value, kind in (
            ("table_id", table_id, str),
            ("version", version, int),
            ("key", key, str),
            ("column", column, str),
            ("service", service, str),
        ):
            if type(value) is not kind:
                raise TypeError(
                    f"SpiralDBEntry: {name} must be a {kind.__name__}, got {value!r}"
                )
        self._table_id: str = table_id
        self._version: int = version
        self._key: str = key
        self._column: str = column
        self._service: str = service

    @property
    def table_id(self) -> str:
        """SpiralDB's own id of the table."""
        return self._table_id

    @property
    def version(self) -> int:
        """The table version the source read."""
        return self._version

    @property
    def key(self) -> str:
        """The row's primary-key values as canonical JSON, in key order."""
        return self._key

    @property
    def column(self) -> str:
        """The top-level column."""
        return self._column

    @property
    def service(self) -> str:
        """The address of the SpiralDB service that holds the table."""
        return self._service

    def _fields(self) -> tuple[str, int, str, str, str]:
        return (self._table_id, self._version, self._key, self._column, self._service)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, SpiralDBEntry):
            return NotImplemented
        return self._fields() == other._fields()

    def __hash__(self) -> int:
        return hash(self._fields())

    def __repr__(self) -> str:
        return (
            f"SpiralDBEntry(table_id={self._table_id!r}, version={self._version!r}, "
            f"key={self._key!r}, column={self._column!r}, service={self._service!r})"
        )

    def __reduce__(self) -> tuple[type[SpiralDBEntry], tuple[str, int, str, str, str]]:
        return (SpiralDBEntry, self._fields())

    def scan(self, client: Any = None) -> Any:  # pyright: ignore[reportExplicitAny, reportAny]  # an SDK object, untyped
        """Return spiral-sdk's scan of this entry: the one key, the one column.

        The table is opened by its id at exactly ``version``; the scan's key range is
        the one primary key, so it holds at most one row. The scan is lazy: for a key
        the version does not hold it yields no row, which the caller must handle. A failure
        to reach the service, or to sign in, is not a missing entry: it propagates as
        itself.

        Args:
            client: A ``spiral.Client``. ``None`` (default) makes one for ``service``
                with spiral-sdk's own sign-in (``SPIRAL_*`` environment variables, or a
                saved ``spiral login``); it never asks a person to sign in.

        Returns:
            A ``spiral.tables.Scan``.

        Raises:
            ImportError: If spiral-sdk is not installed (``orcapod[spiraldb]``).
            SpiralDBEntryMissingError: If the table or its exact ``version`` does not
                exist.
            SpiralDBUntrustedServiceError: If ``client`` is ``None`` and ``service``
                is not one this process reached.
            SpiralDBSignInError: If ``client`` is ``None`` and spiral-sdk would have
                to ask a person to sign in.
            ValueError: If the key does not fit the table's primary key.
        """
        from orcapod.core.sources.spiraldb_entries import scan_entry

        return scan_entry(self, client)  # pyright: ignore[reportAny]  # an SDK object

    def read(self, client: Any = None) -> pa.Table:  # pyright: ignore[reportExplicitAny]  # an SDK client, untyped
        """Read this entry, exactly the value its content hash was computed from.

        The value comes from this process's entry cache when the entry was fetched
        before (to hash it, for example), else from SpiralDB at ``version``. It is never
        read at another version. A failure to reach the service, or to sign in, is not a
        missing entry: it propagates as itself.

        Args:
            client: As for ``scan``.

        Returns:
            A table of one row and one column, named ``column``, holding the value as
            spiral-sdk returns it (a Vortex-encoded column keeps its Arrow extension
            name and metadata on the field).

        Raises:
            ImportError: If spiral-sdk is not installed (``orcapod[spiraldb]``).
            SpiralDBEntryMissingError: If the table or its exact ``version`` does not
                exist, or that version has no row with this key.
            SpiralDBUntrustedServiceError: If ``client`` is ``None`` and ``service``
                is not one this process reached.
            SpiralDBSignInError: If ``client`` is ``None`` and spiral-sdk would have
                to ask a person to sign in.
        """
        from orcapod.core.sources.spiraldb_entries import read_entry

        return read_entry(self, client)

    def content_hash(self) -> ContentHash:
        """Return the hash of the entry's content (``entry_content_hash``).

        The entry is fetched when hashed, unless an outcome for it is retained for
        the current sign-in (or the active batch): hashing reuses that outcome. A
        miss, after the outcome was evicted or under another sign-in, fetches the
        entry again (``prefetch`` fetches many entries together). A failure to
        reach the service, or to sign in, is not a missing entry: it propagates as
        itself.

        Raises:
            SpiralDBEntryMissingError: If the table or its exact ``version`` does not
                exist, or that version has no row with this key.
            SpiralDBUntrustedServiceError: If ``service`` is not one this process
                reached.
        """
        from orcapod.core.sources.spiraldb_entries import cached_content_hash

        return cached_content_hash(self)

    @staticmethod
    def prefetch(entries: Iterable[SpiralDBEntry]) -> None:
        """Fetch the entries this process has not fetched yet, together.

        One SpiralDB scan per (service, table, version), with one key range per entry,
        never one per entry. An entry the version does not hold is remembered as
        missing: hashing it raises ``SpiralDBEntryMissingError``, for that row only.
        Any other fetch error is left for the hash of the entry it concerns to raise.

        Args:
            entries: The references.

        Raises:
            SpiralDBUntrustedServiceError: If a reference names a service this process
                did not reach through a connector or source it built, as ``read``
                raises it: before any client is made.
        """
        from orcapod.core.sources.spiraldb_entries import prefetch_entries

        prefetch_entries(entries)

    @staticmethod
    def prefetched(entries: Iterable[SpiralDBEntry]) -> AbstractContextManager[None]:
        """Fetch ``entries`` together, and hash them from that batch inside the block.

        One SpiralDB scan per (service, table, version) for the entries the process
        has not kept. Inside the ``with`` block, hashing one of ``entries`` uses what
        this batch fetched (its content hash, that it is missing, or the error its
        fetch raised, raised where it is hashed), whatever the process cache evicts
        meanwhile.

        Args:
            entries: The references.

        Returns:
            A context manager.
        """
        from orcapod.core.sources.spiraldb_entries import prefetched_entries

        return prefetched_entries(entries)


class LogicalSpiralDBEntry(BaseLogicalType):
    """Logical type for ``SpiralDBEntry``: extension ``orcapod.spiraldb.entry``.

    Stored as a struct of the reference's five fields (``SPIRALDB_ENTRY_STORAGE``),
    with metadata ``{"value_hash":"spiraldb_entry_v1","version":1}``: a reference is
    hashed by its entry's content (``entry_content_hash``). Provisional (``provisional`` of ``contexts/logical_types.json``).
    """

    _arrow_ext_class = make_arrow_extension_type(
        SPIRALDB_ENTRY_EXTENSION_NAME, SPIRALDB_ENTRY_STORAGE, _IDENTIFIER_METADATA
    )
    _arrow_ext: pa.ExtensionType | None = None
    _polars_ext_class = make_polars_extension_type(
        SPIRALDB_ENTRY_EXTENSION_NAME,
        SPIRALDB_ENTRY_STORAGE,
        _IDENTIFIER_METADATA.decode(),
    )
    _polars_ext: pl.BaseExtension | None = None

    logical_type_name: str = SPIRALDB_ENTRY_EXTENSION_NAME
    python_type: type = SpiralDBEntry

    def get_arrow_extension_type(self) -> pa.ExtensionType:
        """Return the Arrow extension type ``orcapod.spiraldb.entry``.

        Returns:
            The one instance, over ``SPIRALDB_ENTRY_STORAGE``.
        """
        if LogicalSpiralDBEntry._arrow_ext is None:
            LogicalSpiralDBEntry._arrow_ext = LogicalSpiralDBEntry._arrow_ext_class()  # pyright: ignore[reportCallIssue]  # the synthesized class takes no arguments
        return LogicalSpiralDBEntry._arrow_ext

    def get_polars_extension_type(self) -> pl.BaseExtension:
        """Return the Polars extension type ``orcapod.spiraldb.entry``.

        Returns:
            The one instance.
        """
        if LogicalSpiralDBEntry._polars_ext is None:
            LogicalSpiralDBEntry._polars_ext = LogicalSpiralDBEntry._polars_ext_class()  # pyright: ignore[reportCallIssue]  # the synthesized class takes no arguments
        return LogicalSpiralDBEntry._polars_ext

    def python_to_storage(
        self, value: Any, converter: TypeConverterProtocol | None = None
    ) -> dict[str, object]:
        """Return a reference's stored struct value.

        Args:
            value: A ``SpiralDBEntry``.
            converter: Ignored. Present for protocol conformance.

        Returns:
            ``{"table_id": ..., "version": ..., "key": ..., "column": ...,
            "service": ...}``.
        """
        return {
            "table_id": value.table_id,
            "version": value.version,
            "key": value.key,
            "column": value.column,
            "service": value.service,
        }

    def storage_to_python(
        self, storage_value: Any, converter: TypeConverterProtocol | None = None
    ) -> SpiralDBEntry:
        """Rebuild a reference from its stored struct value.

        Args:
            storage_value: A mapping with the five fields.
            converter: Ignored. Present for protocol conformance.

        Returns:
            The ``SpiralDBEntry``.
        """
        return SpiralDBEntry(
            table_id=storage_value["table_id"],
            version=storage_value["version"],
            key=storage_value["key"],
            column=storage_value["column"],
            service=storage_value["service"],
        )
