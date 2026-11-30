"""orcapod.SpiralDBEntry: a reference to one entry of a SpiralDB table (ITL-1789).

A SpiralDB table can store a column in an encoding of its own (a Vortex encoding, such
as ``vortex.turboquant``, a lossy quantized vector). Orcapod does not decode or copy such
a value: ``SpiralDBTableSource`` presents the column as references, one per row, and the
value is read through spiral-sdk when it is needed (``SpiralDBEntry.read``).

A reference names exactly one entry of one version of the table: the table's id, the
version the source read, the row's primary-key values and the column. It is stored as
itself (``LogicalSpiralDBEntry``, extension name ``orcapod.spiraldb.entry``), and its
value hash is the hash of the reference, never of the encoded value.

This module imports no spiral-sdk; ``read`` and ``scan`` load it when called.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import polars as pl
import pyarrow as pa

from orcapod.logical_types.base_logical_type import BaseLogicalType
from orcapod.logical_types.identifier import version_metadata
from orcapod.logical_types.registry import (
    make_arrow_extension_type,
    make_polars_extension_type,
)

if TYPE_CHECKING:
    from orcapod.logical_types.protocols import TypeConverterProtocol


SPIRALDB_ENTRY_EXTENSION_NAME = "orcapod.spiraldb.entry"
"""The Arrow extension name of a SpiralDB entry reference."""

_IDENTIFIER_METADATA = version_metadata(1, "stored")
"""Version 1 of the stored layout; the value hash is that of the stored reference."""

SPIRALDB_ENTRY_STORAGE = pa.struct(
    [
        pa.field("table_id", pa.large_string(), nullable=False),
        pa.field("version", pa.int64(), nullable=False),
        pa.field("key", pa.large_string(), nullable=False),
        pa.field("column", pa.large_string(), nullable=False),
    ]
)
"""The stored layout: the four fields of ``SpiralDBEntry``, none of them nullable."""


class SpiralDBEntry:
    """A reference to one entry of a SpiralDB table, at one version of the table.

    ``SpiralDBTableSource`` gives one for each row of a column stored in an encoding
    Orcapod does not read (a Vortex encoding). The reference is exact: it names the
    version the source read, so it reads the same value whenever it is read, also
    after the table has changed. Its value hash is the hash of the reference, never of
    the value it points to. Its fields are read-only; two references are equal when
    their four fields are.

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

    Raises:
        TypeError: If a field is not of its type (``str``, ``int``, ``str``, ``str``).
    """

    __slots__ = ("_table_id", "_version", "_key", "_column")

    def __init__(self, table_id: str, version: int, key: str, column: str) -> None:
        for name, value, kind in (
            ("table_id", table_id, str),
            ("version", version, int),
            ("key", key, str),
            ("column", column, str),
        ):
            if type(value) is not kind:
                raise TypeError(
                    f"SpiralDBEntry: {name} must be a {kind.__name__}, got {value!r}"
                )
        self._table_id: str = table_id
        self._version: int = version
        self._key: str = key
        self._column: str = column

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

    def _fields(self) -> tuple[str, int, str, str]:
        return (self._table_id, self._version, self._key, self._column)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, SpiralDBEntry):
            return NotImplemented
        return self._fields() == other._fields()

    def __hash__(self) -> int:
        return hash(self._fields())

    def __repr__(self) -> str:
        return (
            f"SpiralDBEntry(table_id={self._table_id!r}, version={self._version!r}, "
            f"key={self._key!r}, column={self._column!r})"
        )

    def __reduce__(self) -> tuple[type[SpiralDBEntry], tuple[str, int, str, str]]:
        return (SpiralDBEntry, self._fields())

    def scan(self, client: Any = None) -> Any:  # pyright: ignore[reportExplicitAny, reportAny]  # an SDK object, untyped
        """Return spiral-sdk's scan of this entry: the one key, the one column.

        The table is opened by its id at ``version``; the scan's key range is the one
        primary key, so it holds at most one row.

        Args:
            client: A ``spiral.Client``. ``None`` (default) makes one with spiral-sdk's
                own sign-in (``SPIRAL_*`` environment variables, or a saved
                ``spiral login``); it never asks a person to sign in.

        Returns:
            A ``spiral.tables.Scan``.

        Raises:
            ImportError: If spiral-sdk is not installed (``orcapod[spiraldb]``).
            SpiralDBSignInError: If ``client`` is ``None`` and spiral-sdk would have
                to ask a person to sign in.
        """
        from orcapod.core.sources.spiraldb_entries import scan_entry

        return scan_entry(self, client)  # pyright: ignore[reportAny]  # an SDK object

    def read(self, client: Any = None) -> pa.Table:  # pyright: ignore[reportExplicitAny]  # an SDK client, untyped
        """Read this entry through spiral-sdk, as SpiralDB stores it.

        Args:
            client: As for ``scan``.

        Returns:
            A table of one row and one column, named ``column``, holding the value as
            spiral-sdk returns it (a Vortex-encoded column keeps its Arrow extension
            name and metadata on the field).

        Raises:
            ImportError: If spiral-sdk is not installed (``orcapod[spiraldb]``).
            LookupError: If the table at ``version`` has no row with this key.
        """
        from orcapod.core.sources.spiraldb_entries import read_entry

        return read_entry(self, client)


class LogicalSpiralDBEntry(BaseLogicalType):
    """Logical type for ``SpiralDBEntry``: extension ``orcapod.spiraldb.entry``.

    Stored as a struct of the reference's four fields (``SPIRALDB_ENTRY_STORAGE``),
    with metadata ``{"value_hash":"stored","version":1}``: a reference is hashed as
    stored. Provisional (``provisional`` of ``contexts/logical_types.json``).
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
            ``{"table_id": ..., "version": ..., "key": ..., "column": ...}``.
        """
        return {
            "table_id": value.table_id,
            "version": value.version,
            "key": value.key,
            "column": value.column,
        }

    def storage_to_python(
        self, storage_value: Any, converter: TypeConverterProtocol | None = None
    ) -> SpiralDBEntry:
        """Rebuild a reference from its stored struct value.

        Args:
            storage_value: A mapping with the four fields.
            converter: Ignored. Present for protocol conformance.

        Returns:
            The ``SpiralDBEntry``.
        """
        return SpiralDBEntry(
            table_id=storage_value["table_id"],
            version=storage_value["version"],
            key=storage_value["key"],
            column=storage_value["column"],
        )
