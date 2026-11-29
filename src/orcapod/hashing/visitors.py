"""
Generic visitor pattern for traversing Arrow types and data simultaneously.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
import struct
from typing import TYPE_CHECKING, Any

import pyarrow as pa

from orcapod.logical_types.directory_type import Directory
from orcapod.logical_types.file_type import File
from orcapod.logical_types.identifier import (
    LogicalTypeIdentifier,
    ValueHashMismatchError,
    arrow_type_identifier,
    container_element_identifier,
    declared_value_hash,
    require_readable,
    require_value_hash_handler,
    require_value_hash_result,
)
from orcapod.types import ContentHash
from orcapod.logical_types.ignore_list import IgnoreListHandler, parse_ignore_metadata

if TYPE_CHECKING:
    from orcapod.semantic_types.universal_converter import UniversalTypeConverter
    from orcapod.protocols.hashing_protocols import (
        PythonTypeHandlerProtocol,
        SemanticHasherProtocol,
    )


class ArrowTypeDataVisitor(ABC):
    """Base visitor for traversing Arrow types and data simultaneously."""

    @abstractmethod
    def visit_struct(
        self, struct_type: "pa.StructType", data: dict | None
    ) -> tuple["pa.DataType", Any]:
        """Visit a struct type with its data."""
        pass

    @abstractmethod
    def visit_list(
        self, list_type: "pa.ListType", data: list | None
    ) -> tuple["pa.DataType", Any]:
        """Visit a list type with its data."""
        pass

    @abstractmethod
    def visit_map(
        self, map_type: "pa.MapType", data: dict | None
    ) -> tuple["pa.DataType", Any]:
        """Visit a map type with its data."""
        pass

    @abstractmethod
    def visit_primitive(
        self, primitive_type: "pa.DataType", data: Any
    ) -> tuple["pa.DataType", Any]:
        """Visit a primitive type with its data."""
        pass

    def visit_extension(
        self,
        extension_type: "pa.ExtensionType",
        storage_value: Any,
    ) -> tuple["pa.DataType", Any]:
        """Handle an Arrow extension type.

        Default implementation: passthrough — preserves the extension type and its
        storage value unchanged so that the downstream ``StarfixArrowHasher`` /
        ``ArrowDigester`` sees the full extension metadata when it receives the
        pre-processed table.

        Subclasses may override to convert recognised extension types to a hashed
        ``pa.large_binary()`` value.

        Args:
            extension_type: The Arrow extension type.
            storage_value: The storage-level value (result of ``to_pylist()`` on the column).

        Returns:
            Tuple of ``(new_arrow_type, new_data)``.
        """
        return extension_type, storage_value

    def visit(self, arrow_type: "pa.DataType", data: Any) -> tuple["pa.DataType", Any]:
        """Main dispatch method that routes to the appropriate visit method.

        Extension types are checked **first** — before the struct check — because
        extension types with struct storage would otherwise be incorrectly routed
        into ``visit_struct``.  After ``visit_extension``, the result is re-visited
        only if the type changed AND is no longer an extension type (enables
        composability, avoids infinite recursion).

        Args:
            arrow_type: Arrow data type to process.
            data: Corresponding data value.

        Returns:
            Tuple of ``(new_arrow_type, new_data)``.
        """
        if isinstance(arrow_type, pa.ExtensionType):
            new_type, new_data = self.visit_extension(arrow_type, data)
            if new_type is not arrow_type and not isinstance(
                new_type, pa.ExtensionType
            ):
                return self.visit(new_type, new_data)
            return new_type, new_data

        if pa.types.is_struct(arrow_type):
            return self.visit_struct(arrow_type, data)
        elif pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type):
            return self.visit_list(arrow_type, data)
        elif pa.types.is_fixed_size_list(arrow_type):
            return self.visit_list(arrow_type, data)
        elif pa.types.is_map(arrow_type):
            return self.visit_map(arrow_type, data)
        else:
            return self.visit_primitive(arrow_type, data)

    def _visit_struct_fields(
        self, struct_type: "pa.StructType", data: dict | None
    ) -> tuple["pa.StructType", dict | None]:
        """Recursively process struct fields. Default behavior for regular structs."""
        if data is None:
            return struct_type, None

        new_fields = []
        new_data = {}

        for field in struct_type:
            field_data = data.get(field.name)
            new_field_type, new_field_data = self.visit(field.type, field_data)
            new_fields.append(pa.field(field.name, new_field_type))
            new_data[field.name] = new_field_data

        return pa.struct(new_fields), new_data

    def _visit_list_elements(
        self, list_type: "pa.ListType", data: list | None
    ) -> tuple["pa.DataType", list | None]:
        """Recursively process list elements."""
        if data is None:
            return list_type, None

        element_type = list_type.value_type
        processed_elements = []
        new_element_type = None

        for item in data:
            current_element_type, processed_item = self.visit(element_type, item)
            processed_elements.append(processed_item)
            if new_element_type is None and processed_item is not None:
                new_element_type = current_element_type

        if new_element_type is None:
            new_element_type = element_type

        if pa.types.is_large_list(list_type):
            return pa.large_list(new_element_type), processed_elements
        elif pa.types.is_fixed_size_list(list_type):
            return pa.list_(new_element_type, list_type.list_size), processed_elements
        else:
            return pa.list_(new_element_type), processed_elements


class SemanticHashingError(Exception):
    """Exception raised when semantic hashing fails."""

    pass


_U64 = struct.Struct("<Q")
_NULL_ELEMENT = b"\x00"
_PRESENT_ELEMENT = b"\x01"


def _encode_container_elements(elements: "list[Any]") -> bytes:
    """Encode the hashed elements of a list/set cell without ambiguity.

    Layout: ``u64le(element count)``, then for each element either the byte
    ``00`` (a null element) or the byte ``01``, ``u64le(token length)`` and
    the token. Every field is counted or length-prefixed, so two different
    element lists never encode to the same bytes; in particular an empty
    list, ``[None]`` and ``[None, None]`` differ.

    Args:
        elements: The per-element hash tokens (``bytes``), with ``None`` for a
            null element.

    Returns:
        The encoded bytes.
    """
    parts = [_U64.pack(len(elements))]
    for element in elements:
        if element is None:
            parts.append(_NULL_ELEMENT)
        else:
            parts.append(_PRESENT_ELEMENT + _U64.pack(len(element)) + element)
    return b"".join(parts)


class SemanticHashingVisitor(ArrowTypeDataVisitor):
    """Visitor that replaces extension-typed columns with their content hashes.

    A column's identifier selects stored-form hashing or a labelled handler.
    Value-hashed cells become ``<identifier>::<label>:<digest>`` tokens. Native
    containers follow their innermost element and wrap the element tokens.
    The hashed field keeps the full identifier even when there are no values.

    Args:
        type_converter: The active ``UniversalTypeConverter`` for resolving
            extension type → Python type and storage → Python conversion.
        python_hasher: The active ``SemanticHasherProtocol`` for hashing
            Python objects.
    """

    def __init__(
        self,
        type_converter: "UniversalTypeConverter",
        python_hasher: "SemanticHasherProtocol",
    ) -> None:
        self._type_converter = type_converter
        self._python_hasher = python_hasher
        self._column_handlers: dict[
            LogicalTypeIdentifier,
            tuple[str | None, type | None, PythonTypeHandlerProtocol | None],
        ] = {}

    def hashed_field(self, field: "pa.Field[Any]") -> "pa.Field[Any]":
        """Return the field a column or nested field is hashed under.

        The result depends on the declared field only, never on the data, so one
        schema always hashes one way (ITL-942 I). A field whose extension type this
        visitor hashes by value (``visit_extension`` returns ``large_binary``)
        becomes a ``large_binary`` field that keeps the logical type's whole
        identifier, as the ``ARROW:extension:name`` and ``ARROW:extension:metadata``
        keys of its field metadata. The Arrow hasher hashes those keys, so two
        logical types never share a hash, also when a column holds no value (zero
        rows, or nulls only) and so has no cell token to carry the identifier
        (ITL-967). Struct and list types are rebuilt around their fields, each of
        which keeps its name, nullability and metadata; everything else is
        returned unchanged.

        Args:
            field: The declared Arrow field of a column or of a nested member.

        Returns:
            The Arrow field of the values ``visit`` produces for ``field.type``.
        """
        try:
            arrow_type = field.type
            if isinstance(arrow_type, pa.ExtensionType):
                if not self._hashes_extension(arrow_type):
                    return field
                identifier = arrow_type_identifier(arrow_type)
                metadata: dict[bytes | str, bytes | str] = {
                    key: value for key, value in (field.metadata or {}).items()
                }
                metadata[b"ARROW:extension:name"] = identifier.name.encode("utf-8")
                metadata[b"ARROW:extension:metadata"] = identifier.metadata
                return field.with_type(pa.large_binary()).with_metadata(metadata)
            self._check_metadata_field(field)
            return field.with_type(self.hashed_type(arrow_type))
        except ValueHashMismatchError as exc:
            raise exc.at_location(field.name, column=field.name) from exc

    def hashed_type(self, arrow_type: "pa.DataType") -> "pa.DataType":
        """Return the type the members of ``arrow_type`` are hashed under.

        Struct and list types are rebuilt around ``hashed_field`` of each of their
        fields. A value-hashed extension type becomes ``large_binary``; its
        identifier is kept by the enclosing field, see ``hashed_field``.

        Args:
            arrow_type: The declared Arrow type of a column or nested field.

        Returns:
            The Arrow type of the values ``visit`` produces for ``arrow_type``.
        """
        if isinstance(arrow_type, pa.ExtensionType):
            return (
                pa.large_binary() if self._hashes_extension(arrow_type) else arrow_type
            )
        if pa.types.is_struct(arrow_type):
            return pa.struct([self.hashed_field(field) for field in arrow_type])
        if pa.types.is_large_list(arrow_type):
            return pa.large_list(self.hashed_field(arrow_type.value_field))
        if pa.types.is_list(arrow_type):
            return pa.list_(self.hashed_field(arrow_type.value_field))
        if pa.types.is_fixed_size_list(arrow_type):
            return pa.list_(
                self.hashed_field(arrow_type.value_field), arrow_type.list_size
            )
        return arrow_type

    def _column_handler(
        self, extension_type: pa.ExtensionType
    ) -> tuple[str | None, type | None, PythonTypeHandlerProtocol | None]:
        """Validate a live column's declaration, including an empty column."""
        identifier = arrow_type_identifier(extension_type)
        if identifier in self._column_handlers:
            return self._column_handlers[identifier]
        try:
            resolution = self._resolve_column_handler(extension_type, identifier)
        except ValueHashMismatchError as exc:
            raise exc.at_location(identifier=identifier) from exc
        self._column_handlers[identifier] = resolution
        return resolution

    def _resolve_column_handler(
        self, extension_type: pa.ExtensionType, identifier: LogicalTypeIdentifier
    ) -> tuple[str | None, type | None, PythonTypeHandlerProtocol | None]:
        """Resolve the handler for the scalar logical type of a column."""
        element = identifier
        while (inner := container_element_identifier(element)) is not None:
            element = inner

        # Containers may be foreign to this context even when the element is
        # registered. Resolve their Python type only from the embedded element.
        python_type = (
            self._type_converter.arrow_type_to_python_type(extension_type)
            if element == identifier
            else None
        )
        declaration = declared_value_hash(element)
        if (declaration is not None and element != identifier) or (
            declaration is None and element.metadata == b""
        ):
            logical_type = (
                self._type_converter.get_logical_type_by_arrow_extension_name(
                    element.name
                )
            )
            if logical_type is not None:
                if element != identifier:
                    require_readable(logical_type, element.metadata)
                    python_type = logical_type.python_type
                if declaration is None:
                    # A live built-in type with readable empty metadata keeps
                    # its current declaration.
                    declaration = declared_value_hash(
                        arrow_type_identifier(logical_type.get_arrow_extension_type())
                    )

        concrete_type = (
            python_type
            if isinstance(python_type, type) and python_type is not Any
            else None
        )
        handler = None
        if declaration is not None:
            if concrete_type is not None:
                handler = (
                    self._python_hasher.type_handler_registry.get_handler_for_type(
                        concrete_type
                    )
                )
            require_value_hash_handler(element, declaration, handler)
        return declaration, concrete_type, handler

    def _hashes_extension(self, extension_type: pa.ExtensionType) -> bool:
        """Return whether the validated declaration calls for a handler."""
        declaration, _, _ = self._column_handler(extension_type)
        return declaration not in (None, "stored")

    def _check_metadata_field(self, field: pa.Field[Any]) -> None:
        """Refuse a labelled field whose values are still in storage form."""
        metadata = field.metadata or {}
        name = metadata.get(b"ARROW:extension:name")
        if name is None:
            return
        identifier = LogicalTypeIdentifier(
            name.decode("utf-8"), metadata.get(b"ARROW:extension:metadata", b"")
        )
        try:
            self._validate_storage_identifier(identifier)
        except ValueHashMismatchError as exc:
            raise exc.at_location(identifier=identifier) from exc

    def _validate_storage_identifier(self, identifier: LogicalTypeIdentifier) -> None:
        """Check whether a logical identifier permits hashing its stored field."""
        element = identifier
        while (inner := container_element_identifier(element)) is not None:
            element = inner
        declaration = declared_value_hash(element)
        if declaration is None:
            return
        # This lookup also preserves MissingOptionalDependencyError for a known
        # optional type.
        try:
            logical_type = (
                self._type_converter.get_logical_type_by_arrow_extension_name(
                    element.name
                )
            )
        except ValueHashMismatchError as exc:
            if declaration == "stored":
                raise ValueHashMismatchError(element, declaration, exc.found) from exc
            logical_type = None
        if declaration != "stored":
            raise ValueHashMismatchError(
                element, declaration, "only the Arrow storage type for this field"
            )
        if logical_type is not None and isinstance(logical_type.python_type, type):
            handler = self._python_hasher.type_handler_registry.get_handler_for_type(
                logical_type.python_type
            )
            require_value_hash_handler(element, declaration, handler)

    def visit_extension(
        self,
        extension_type: "pa.ExtensionType",
        storage_value: Any,
    ) -> tuple["pa.DataType", Any]:
        """Hash a value with the algorithm declared in its type identifier."""
        if storage_value is None:
            return extension_type, None
        declaration, python_type, handler = self._column_handler(extension_type)
        if declaration in (None, "stored"):
            return extension_type, storage_value

        identifier = arrow_type_identifier(extension_type)
        prefix = identifier.text.encode("utf-8") + b"::"
        element = container_element_identifier(identifier)
        if element is not None:
            storage_type = extension_type.storage_type
            if not pa.types.is_large_list(storage_type):
                raise ValueHashMismatchError(
                    identifier,
                    declaration,
                    f"incompatible container storage {storage_type}",
                )
            try:
                logical_type = (
                    self._type_converter.get_logical_type_by_arrow_extension_name(
                        element.name
                    )
                )
                if logical_type is not None:
                    template = logical_type.get_arrow_extension_type()
                elif container_element_identifier(element) is not None:
                    template = (
                        self._type_converter.register_logical_type_from_arrow_metadata(
                            element.name, element.metadata, storage_type.value_type
                        )
                    )
                    assert isinstance(template, pa.ExtensionType)
                else:
                    raise ValueHashMismatchError(
                        element, declaration, "no loaded logical type for the element"
                    )
                element_type = template.__arrow_ext_deserialize__(
                    storage_type.value_type, element.metadata
                )
                values = [self.visit(element_type, value)[1] for value in storage_value]
            except ValueHashMismatchError as exc:
                raise exc.at_location("[*]", identifier=identifier) from exc
            return pa.large_binary(), prefix + _encode_container_elements(values)

        assert python_type is not None and handler is not None
        python_obj = self._type_converter.storage_to_python(storage_value, python_type)
        if isinstance(python_obj, (File, Directory)):
            # Keep the semantic hasher's verification of custom path hashers.
            try:
                content_hash = self._python_hasher.hash_object(python_obj)
            except ValueHashMismatchError as exc:
                if exc.stored.name == identifier.name and exc.stored != identifier:
                    raise exc.at_location(identifier=identifier) from exc
                raise
        elif isinstance(handler, IgnoreListHandler):
            # The column's own ignore list is part of its identifier (ITL-981).
            _, ignore, _ = parse_ignore_metadata(identifier.metadata)
            content_hash = handler.hash_ignoring(python_obj, ignore)
        else:
            content_hash = handler.handle(python_obj, self._python_hasher)
        if not isinstance(content_hash, ContentHash):
            raise ValueHashMismatchError(
                identifier, declaration, "a handler that did not return a ContentHash"
            )
        require_value_hash_result(identifier, declaration, content_hash.method)
        return pa.large_binary(), prefix + content_hash.to_prefixed_digest()

    def visit_struct(
        self, struct_type: "pa.StructType", data: dict | None
    ) -> tuple["pa.DataType", Any]:
        """Regular struct (no extension identity) — recurse into fields."""
        if data is None:
            return struct_type, None
        return self._visit_struct_fields(struct_type, data)

    def visit_list(
        self, list_type: "pa.ListType", data: list | None
    ) -> tuple["pa.DataType", Any]:
        """Recurse into list elements."""
        if data is None:
            return list_type, None
        try:
            return self._visit_list_elements(list_type, data)
        except ValueHashMismatchError as exc:
            raise exc.at_location(list_type.value_field.name) from exc

    def visit_map(
        self, map_type: "pa.MapType", data: dict | None
    ) -> tuple["pa.DataType", Any]:
        """Pass map types through unchanged."""
        return map_type, data

    def visit_primitive(
        self, primitive_type: "pa.DataType", data: Any
    ) -> tuple["pa.DataType", Any]:
        """Pass primitive types through unchanged."""
        return primitive_type, data

    def _visit_struct_fields(
        self, struct_type: "pa.StructType", data: dict | None
    ) -> tuple["pa.StructType", dict | None]:
        """Override to add field path tracking for better error messages."""
        if data is None:
            return struct_type, None

        new_fields = []
        new_data = {}

        for field in struct_type:
            try:
                field_data = data.get(field.name)
                new_field_type, new_field_data = self.visit(field.type, field_data)
                new_fields.append(pa.field(field.name, new_field_type))
                new_data[field.name] = new_field_data
            except ValueHashMismatchError as exc:
                raise exc.at_location(field.name) from exc

        return pa.struct(new_fields), new_data
