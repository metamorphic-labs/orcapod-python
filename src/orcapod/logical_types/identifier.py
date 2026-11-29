"""Logical type identifiers.

A logical type's identifier is the pair (Arrow extension name, Arrow extension
metadata) of the extension type it returns from ``get_arrow_extension_type``.
The type's implementer owns the metadata and declares the value hash in it.
Orcapod stores the identifier with the column, hashes all of it wherever the
type is hashed, and compares stored metadata byte for byte with what the type
says it can read.

The identifier must change whenever an existing value would be stored or hashed
differently, and only then. It is not a package version: a type that learns to
store new values keeps its identifier as long as every old value is stored and
hashed as before.

This module must stay free of heavy imports; it is used by the hashing code.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable

    import pyarrow as pa

    from orcapod.logical_types.protocols import LogicalTypeProtocol

_VALUE_HASH_LABEL = re.compile(r"[a-z][a-z0-9_]*_v[1-9][0-9]*")


@dataclass(frozen=True)
class LogicalTypeIdentifier:
    """The identifier of a logical type: Arrow extension name and metadata.

    Attributes:
        name: The Arrow extension name (``ARROW:extension:name``).
        metadata: The Arrow extension metadata bytes (``ARROW:extension:metadata``);
            empty when the type writes none.
    """

    name: str
    metadata: bytes

    @property
    def text(self) -> str:
        """The identifier as text, as it enters hashed inputs.

        ``<extension name>;<lowercase hex of the metadata bytes>``, for example
        ``orcapod.path;7b2276616c75655f68617368223a2273746f726564222c2276657273696f6e223a317d``.
        The hex and the extension name cannot contain ``;``, so the text decodes
        to exactly one pair.
        """
        return f"{self.name};{self.metadata.hex()}"


class LogicalTypeIdentifierError(ValueError):
    """A stored column's logical type identifier cannot be read by this installation.

    A logical type is identified by its Arrow extension name and extension
    metadata. This error is raised when a stored column carries a name this
    installation knows with metadata the registered logical type does not
    declare as readable. Orcapod never falls back to the storage type or to the
    current version of the type, because that could misread the values.

    Attributes:
        stored: The identifier found with the stored column.
        readable: The extension metadata values this installation reads for
            that extension name.
        column: The column name, when the raising code knows it.
    """

    def __init__(
        self,
        stored: LogicalTypeIdentifier,
        readable: tuple[bytes, ...],
        column: str | None = None,
    ) -> None:
        """Build the error and its message.

        Args:
            stored: The identifier found with the stored column.
            readable: The extension metadata values this installation reads for
                the stored extension name; may be empty.
            column: Name of the column, if the raising code knows it. When
                ``None`` the message says "A column"; ``for_column`` adds the
                name later.
        """
        self.stored = stored
        self.readable = readable
        self.column = column
        subject = f"Column {column!r}" if column is not None else "A column"
        readable_text = ", ".join(repr(m) for m in readable) or "nothing"
        super().__init__(
            f"{subject} was stored as logical type {stored.name!r} with extension "
            f"metadata {stored.metadata!r}, which this installation cannot read. "
            f"For {stored.name!r} it reads extension metadata: {readable_text}. "
            f"The data was probably written by a different version of the type; "
            f"read it with a version that supports that identifier."
        )

    def for_column(self, column: str) -> "LogicalTypeIdentifierError":
        """Return the same error naming ``column``.

        Args:
            column: The name of the column the identifier was stored with.

        Returns:
            A new ``LogicalTypeIdentifierError`` with ``column`` set and this
            error's notes.
        """
        error = LogicalTypeIdentifierError(self.stored, self.readable, column)
        for note in getattr(self, "__notes__", ()):
            error.add_note(note)
        return error


class ValueHashMismatchError(LogicalTypeIdentifierError):
    """A logical type's column value hash cannot be honored in this context.

    `stored` is the enclosing logical identifier. `element_identifier` identifies
    the type whose declaration failed. `field_path` leads from the column to that
    type, using `[*]` for a container element.
    """

    def __init__(
        self,
        identifier: LogicalTypeIdentifier,
        declared: str,
        found: str,
        column: str | None = None,
        *,
        field_path: tuple[str, ...] = (),
        element_identifier: LogicalTypeIdentifier | None = None,
    ) -> None:
        self.stored = identifier
        self.readable = ()
        self.column = column
        self.field_path: tuple[str, ...] = field_path or (
            () if column is None else (column,)
        )
        self.declared = declared
        self.found = found
        self.element_identifier = element_identifier or identifier
        subject = f"Column {column!r}" if column is not None else "Logical type"
        if len(self.field_path) > 1:
            path = ".".join(self.field_path).replace(".[*]", "[*]")
            subject += f" at {path!r}"
        detail = f"{subject} {identifier.text!r}"
        if self.element_identifier != identifier:
            detail += f", element {self.element_identifier.text!r},"
        ValueError.__init__(
            self,
            f"{detail} declares value_hash {declared!r}, "
            f"but the data context has {found}.",
        )

    def at_location(
        self,
        *path: str,
        identifier: LogicalTypeIdentifier | None = None,
        column: str | None = None,
    ) -> ValueHashMismatchError:
        """Add an enclosing field or container to a mismatch, preserving its cause."""
        if identifier is not None and not path:
            element = identifier
            while (
                element.name != self.stored.name
                and (inner := container_element_identifier(element)) is not None
            ):
                path += ("[*]",)
                element = inner
            # Use the identifier declared at this location, even if a deferred
            # lookup failed against a different readable metadata variant.
            element_identifier = element
        else:
            element_identifier = self.element_identifier
        error = ValueHashMismatchError(
            identifier or self.stored,
            self.declared,
            self.found,
            column,
            field_path=(*path, *self.field_path),
            element_identifier=element_identifier,
        )
        for note in getattr(self, "__notes__", ()):
            error.add_note(note)
        return error

    def for_column(self, column: str) -> ValueHashMismatchError:
        """Attach the top-level column name to an error raised while visiting values."""
        return self.at_location(column, column=column)


def require_value_hash_handler(
    identifier: LogicalTypeIdentifier, declared: str, handler: object
) -> None:
    """Check the declaration against the registered handler's column hash label."""
    label = getattr(handler, "HASH_LABEL", None)
    if declared == "stored" and label is None:
        return
    if declared != "stored" and label == declared:
        return
    if handler is None:
        found = "no handler"
    elif label is None:
        found = f"a handler without a column hash label ({type(handler).__name__})"
    else:
        found = f"a column handler with label {label!r}"
    raise ValueHashMismatchError(identifier, declared, found)


def require_value_hash_result(
    identifier: LogicalTypeIdentifier | Callable[[], LogicalTypeIdentifier],
    declared: str,
    method: str,
) -> None:
    """Check a returned hash label and resolve its diagnostic identifier on failure."""
    if str.__eq__(declared, method) is not True:
        raise ValueHashMismatchError(
            identifier() if callable(identifier) else identifier,
            declared,
            f"a handler returning label {method!r}",
        )


def version_metadata(version: int, value_hash: str) -> bytes:
    """Return canonical metadata for a built-in type's layout and value hash.

    Args:
        version: The version number of the type's stored layout.
        value_hash: The value hash label or ``stored``.

    Returns:
        The metadata bytes, for example ``b'{"value_hash":"stored","version":1}'``.
    """
    return json.dumps(
        {"value_hash": value_hash, "version": version}, separators=(",", ":")
    ).encode("ascii")


def read_value_hash(metadata: bytes) -> str:
    """Return the value hash declared in a non-container type's metadata.

    Args:
        metadata: The logical type's Arrow extension metadata.

    Returns:
        The value hash label or ``stored``.

    Raises:
        ValueError: If the metadata is not a JSON object or its declaration is
            missing or invalid.
    """
    parsed = _metadata_object(metadata)
    if parsed is None:
        raise ValueError("extension metadata must be a JSON object with value_hash")
    if "value_hash" not in parsed:
        raise ValueError("extension metadata is missing the value_hash declaration")
    return validate_value_hash(parsed["value_hash"])


def _metadata_object(metadata: bytes) -> dict[str, object] | None:
    """Decode JSON extension metadata, if it is an object."""
    try:
        parsed = json.loads(metadata.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, RecursionError):
        return None
    return parsed if isinstance(parsed, dict) else None


def container_element_identifier(
    identifier: LogicalTypeIdentifier,
) -> LogicalTypeIdentifier | None:
    """Return the embedded identifier of a native container of a logical element."""
    if not identifier.name.startswith(("list[", "set[")):
        return None
    parsed = _metadata_object(identifier.metadata)
    if parsed is None or "value_hash" in parsed:
        return None
    category = parsed.get("category")
    name = parsed.get("element_ext_name")
    metadata = parsed.get("element_ext_metadata")
    if (
        category in ("list", "set")
        and isinstance(name, str)
        and identifier.name == f"{category}[{name}]"
        and (isinstance(metadata, str) or metadata is None)
    ):
        return LogicalTypeIdentifier(name, (metadata or "").encode("utf-8"))
    return None


def declared_value_hash(identifier: LogicalTypeIdentifier) -> str | None:
    """Read the value hash from an identifier, following native containers.

    A native set of plain elements and an opaque Arrow extension without a
    declaration have no logical value hash.
    """
    while (element := container_element_identifier(identifier)) is not None:
        identifier = element
    parsed = _metadata_object(identifier.metadata)
    if parsed is not None and "value_hash" in parsed:
        return read_value_hash(identifier.metadata)
    return None


def validate_value_hash(value: object) -> str:
    """Return a valid value hash declaration or raise ``ValueError``."""
    from orcapod.hashing.hash_utils import SHA256_ALGORITHM

    if isinstance(value, str) and (
        value in ("stored", SHA256_ALGORITHM) or _VALUE_HASH_LABEL.fullmatch(value)
    ):
        return value
    raise ValueError(
        f"value_hash must be 'stored', {SHA256_ALGORITHM!r}, or a label of the form "
        f"<algorithm>_v<N>; got {value!r}"
    )


def arrow_type_identifier(extension_type: "pa.ExtensionType") -> LogicalTypeIdentifier:
    """Return the identifier carried by an Arrow extension type.

    Args:
        extension_type: A ``pa.ExtensionType`` instance.

    Returns:
        Its extension name and serialized metadata.
    """
    return LogicalTypeIdentifier(
        extension_type.extension_name, extension_type.__arrow_ext_serialize__()
    )


def logical_type_identifier(
    logical_type: "LogicalTypeProtocol",
) -> LogicalTypeIdentifier:
    """Return the identifier of a logical type.

    The Arrow extension type is the single place a logical type declares its
    identifier.

    Args:
        logical_type: The logical type.

    Returns:
        The identifier of its Arrow extension type.
    """
    return arrow_type_identifier(logical_type.get_arrow_extension_type())


def require_readable(
    logical_type: "LogicalTypeProtocol", stored_metadata: bytes
) -> None:
    """Raise unless ``logical_type`` reads data stored with ``stored_metadata``.

    Args:
        logical_type: The logical type registered for the stored extension name.
        stored_metadata: The extension metadata found with the stored column
            (empty bytes when none was stored).

    Raises:
        LogicalTypeIdentifierError: If ``stored_metadata`` is not one of the
            values in ``logical_type.readable_extension_metadata()``.
    """
    readable = tuple(logical_type.readable_extension_metadata())
    if stored_metadata not in readable:
        raise LogicalTypeIdentifierError(
            LogicalTypeIdentifier(
                logical_type.get_arrow_extension_type().extension_name,
                stored_metadata,
            ),
            readable,
        )
