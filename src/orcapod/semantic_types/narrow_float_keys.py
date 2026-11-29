"""No dict key and no set element is declared ``float32`` or ``float16`` (ITL-1591).

Developer decisions D16 and D25, November 28, 2026. A Python float stored under a
``float32`` or ``float16`` type is narrowed, and two distinct values can narrow to one
stored value (``1e-50`` and ``2e-50`` both become ``0.0``). For a plain value that is a
loss of precision; for the keys of a dict or the elements of a set it loses an entry,
because the container read back holds one of them. So a declared type whose dict key or
set element is ``float32`` or ``float16`` is refused where it is declared, in a Python
schema or annotation and in an Arrow schema or table alike. The refusal reads types
only, never a value.

What counts, at the top of a type and inside its declared containers and fields:

- the key of a dict: an Arrow ``map`` or a bare Arrow list (plain, large or fixed-size)
  of structs with exactly ``key`` and ``value`` fields, regardless of intent (D38).
  ``nested_storage.dict_entry_fields`` defines the shape;
- the element of a set: the native ``set[T]`` container (a ``ListLogicalType`` of the
  set category), as a live extension type or as its storage with the identifier in
  ``ARROW:extension:*`` field metadata.

Custom logical types own their storage, in both live and field-metadata forms. Native
containers declare an element type. An Arrow user-class type declares its fields in
its identity record, while a Python class declares fields in its annotations. Only
declared entry points use this rule (D28).

A ``float32`` or ``float16`` plain column, list element, struct field or dict VALUE is
accepted, and so is a ``float64`` key or element.

The rule applies to Python declarations and explicit Arrow inputs. Inference and
conversion of values under types that already entered bypass declaration validation.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from types import UnionType
from typing import (
    TYPE_CHECKING,
    Any,
    Literal,
    Protocol,
    Union,
    cast,
    get_args,
    get_origin,
)

from orcapod.errors import InputValidationError
from orcapod.semantic_types.nested_storage import dict_entry_fields

if TYPE_CHECKING:
    import pyarrow as pa

    from orcapod.logical_types.protocols import LogicalTypeProtocol


class _LogicalTypeLookup(Protocol):
    """Read existing Python registrations without creating new ones."""

    def get_logical_type(self, python_type: type) -> LogicalTypeProtocol | None: ...


NARROW_FLOAT_KEYS_NOT_SUPPORTED = (
    "float32 and float16 are not supported as a dict key type or a set element type"
)
"""The start of every refusal of this rule."""

_REMEDY = (
    "A float stored under such a type is narrowed, so two distinct keys or elements can "
    "become one stored value and an entry is lost. Declare the key or element as float64 "
    "(float in Python, pa.float64() in Arrow), or use another type (an integer or a "
    "string)."
)

_EXTENSION_NAME_KEY = b"ARROW:extension:name"
_EXTENSION_METADATA_KEY = b"ARROW:extension:metadata"


class NarrowFloatKeyError(InputValidationError, ValueError):
    """A declared type has a ``float32`` or ``float16`` dict key or set element."""


# The saved-source resolver owns this scope, including a separate scope for each
# nested source. Explicit schema declarations never opt into deferral.
saved_source_schema_errors: ContextVar[list[NarrowFloatKeyError] | None] = ContextVar(
    "saved_source_schema_errors", default=None
)


_converting_existing_types: ContextVar[bool] = ContextVar(
    "converting_existing_types", default=False
)


@contextmanager
def converting_existing_types() -> Iterator[None]:
    """Convert inferred or already-validated types without treating them as declarations."""
    token = _converting_existing_types.set(True)
    try:
        yield
    finally:
        _converting_existing_types.reset(token)


def checking_python_declarations() -> bool:
    """Return whether Python type conversion is checking a new declaration."""
    return not _converting_existing_types.get()


def _python_float_key(annotation: object, *, is_set: bool) -> str | None:
    """Describe a narrow Python key or element, including optional and literal types."""
    import numpy as np
    import pyarrow as pa

    origin = get_origin(annotation)
    args = get_args(annotation)
    if origin in (Union, UnionType):
        non_none = [arg for arg in args if arg is not type(None)]
        if len(non_none) != 1:
            return None
        return _python_float_key(non_none[0], is_set=is_set)
    if origin is Literal:
        value_types = {type(value) for value in args if value is not None}
        if len(value_types) != 1:
            return None
        annotation = next(iter(value_types))
    if annotation is np.float16:
        arrow_type = pa.float16()
    elif annotation is np.float32 or (
        isinstance(annotation, str) and annotation == "float32"
    ):
        arrow_type = pa.float32()
    else:
        return None
    return f"{'set element' if is_set else 'dict key'} type {arrow_type}"


def require_supported_python_float_key(annotation: object, *, is_set: bool) -> None:
    """Refuse a narrow key or element as its Python container is declared."""
    if checking_python_declarations() and (
        description := _python_float_key(annotation, is_set=is_set)
    ):
        raise NarrowFloatKeyError(
            f"{NARROW_FLOAT_KEYS_NOT_SUPPORTED}: {description}. {_REMEDY}"
        )


def _is_narrow_float(arrow_type: pa.DataType) -> bool:
    import pyarrow as pa

    return pa.types.is_float32(arrow_type) or pa.types.is_float16(arrow_type)


def _dict_key(arrow_type: pa.DataType) -> str | None:
    """Describe a narrow float key in a plain dict's storage type."""
    import pyarrow as pa

    if pa.types.is_map(arrow_type):
        key = arrow_type.key_field
    elif (entry_fields := dict_entry_fields(arrow_type)) is not None:
        # The item struct may be the storage form of a logical type.
        if _EXTENSION_NAME_KEY in (arrow_type.field(0).metadata or {}):
            return None
        key = entry_fields[0]
    else:
        return None
    if _EXTENSION_NAME_KEY not in (key.metadata or {}) and _is_narrow_float(key.type):
        return f"dict key type {key.type}"
    return None


def _python_class_fields(
    cls: type, converter: _LogicalTypeLookup
) -> Iterator[tuple[str, object]]:
    """Read the fields of a native user class, leaving custom logical classes opaque."""
    from orcapod.logical_types import user_class_identity as uci
    from orcapod.logical_types.user_class_logical_type import UserClassLogicalType

    if uci.class_kind(cls) is not None:
        registered = converter.get_logical_type(cls)
        if registered is None or isinstance(registered, UserClassLogicalType):
            hints = uci.type_hints(cls)
            for name in uci.stored_field_names(cls):
                yield name, hints.get(name, Any)


def _token_float_width(token: object) -> str | None:
    """Read a narrow float's Arrow type name from its canonical type token."""
    if isinstance(token, dict):
        if isinstance(members := token.get("union"), list):
            non_none = [member for member in members if member != "None"]
            if len(non_none) == 1:
                return _token_float_width(non_none[0])
        if isinstance(members := token.get("literal"), list):
            # Identity records store literal reprs. NumPy 2 spells out the scalar
            # type, while older NumPy reprs cannot distinguish its float widths.
            non_none = [member for member in members if member != "None"]
            for scalar, arrow_type in (("float32", "float"), ("float16", "halffloat")):
                if non_none and all(
                    isinstance(member, str)
                    and member.startswith(f"np.{scalar}(")
                    and member.endswith(")")
                    for member in non_none
                ):
                    return arrow_type
    if token == "numpy.float32":
        return "float"
    if token == "numpy.float16":
        return "halffloat"
    return None


def _walk_type_token(token: object) -> Iterator[str]:
    """Walk the declaration in an identity token without resolving Python types."""
    if not isinstance(token, dict):
        return
    if isinstance(record := token.get("class"), dict):
        yield from _walk_identity_record(record)
    elif isinstance(members := token.get("union"), list):
        for member in members:
            yield from _walk_type_token(member)
    elif (origin := token.get("generic")) in ("list", "set", "dict", "tuple"):
        args = token.get("args")
        if not isinstance(args, list):
            return
        if (
            origin in ("dict", "set")
            and args
            and (width := _token_float_width(args[0]))
        ):
            label = "dict key" if origin == "dict" else "set element"
            yield f"{label} type {width}"
        for arg in args:
            yield from _walk_type_token(arg)


def _walk_identity_record(record: dict[str, Any]) -> Iterator[str]:
    """Walk the stored field declarations of a user class."""
    class_name, fields = record.get("name"), record.get("fields")
    if not isinstance(class_name, str) or not isinstance(fields, list):
        return
    for field in fields:
        if isinstance(field, list) and len(field) == 2:
            name, token = field
            for part in _walk_type_token(token):
                yield f"{class_name}.{name}: {part}"


def _walk_logical(storage: pa.DataType, name: bytes, raw: bytes) -> Iterator[str]:
    """Walk the declarations carried by a native Arrow extension identifier."""
    import pyarrow as pa

    from orcapod.logical_types import user_class_identity as uci
    from orcapod.logical_types.list_logical_type_factory import (
        LIST_CATEGORY,
        SET_CATEGORY,
    )

    if not raw:
        return
    try:
        decoded: object = json.loads(raw)
    except ValueError:
        return
    if not isinstance(decoded, dict):
        return

    metadata = cast("dict[str, object]", decoded)
    category = metadata.get("category")
    if category in (LIST_CATEGORY, SET_CATEGORY) and (
        name.startswith(f"{category}[".encode())
        and name.endswith(b"]")
        and (pa.types.is_list(storage) or pa.types.is_large_list(storage))
    ):
        item = cast("pa.Field[pa.DataType]", storage.value_field)
        element_name = metadata.get("element_ext_name")
        if isinstance(element_name, str):
            if name != f"{category}[{element_name}]".encode():
                return
            element_raw = metadata.get("element_ext_metadata")
            item = item.with_metadata(
                {
                    _EXTENSION_NAME_KEY: element_name.encode(),
                    _EXTENSION_METADATA_KEY: (
                        element_raw.encode() if isinstance(element_raw, str) else b""
                    ),
                }
            )
        if (
            category == SET_CATEGORY
            and _EXTENSION_NAME_KEY not in (item.metadata or {})
            and _is_narrow_float(item.type)
        ):
            yield f"set element type {item.type}"
        else:
            yield from _walk(item)
        return

    identity = metadata.get("identity")
    if not isinstance(identity, dict):
        return
    record = cast("dict[str, Any]", identity)
    kind, class_name = record.get("kind"), record.get("name")
    if (
        kind not in (uci.KIND_DATACLASS, uci.KIND_PYDANTIC, uci.KIND_STRUCTURAL)
        or category != f"orcapod.{kind}"
        or not isinstance(class_name, str)
        or name != uci.identity_string(record).encode()
    ):
        return
    yield from _walk_identity_record(record)


def _walk(
    declaration: object,
    converter: _LogicalTypeLookup | None = None,
    ancestors: tuple[type, ...] = (),
    *,
    field_metadata: Mapping[bytes, bytes] | None = None,
) -> Iterator[str]:
    """Walk bare Arrow types, native containers and declared user-class fields."""
    import pyarrow as pa

    metadata = field_metadata or {}
    if isinstance(declaration, pa.Field):
        metadata = declaration.metadata or {}
        declaration = declaration.type
    if isinstance(declaration, pa.DataType):
        if isinstance(declaration, pa.ExtensionType):
            yield from _walk_logical(
                declaration.storage_type,
                declaration.extension_name.encode(),
                declaration.__arrow_ext_serialize__(),
            )
        elif isinstance(declaration, pa.BaseExtensionType):
            return
        elif name := metadata.get(_EXTENSION_NAME_KEY):
            yield from _walk_logical(
                declaration, name, metadata.get(_EXTENSION_METADATA_KEY, b"")
            )
        else:
            if part := _dict_key(declaration):
                yield part
            if pa.types.is_dictionary(declaration):
                yield from _walk(declaration.value_type)
            else:
                for index in range(declaration.num_fields):
                    yield from _walk(declaration.field(index))
        return

    origin = get_origin(declaration)
    args = get_args(declaration)
    if origin in (dict, set) and args:
        if part := _python_float_key(args[0], is_set=origin is set):
            yield part
    if origin in (list, set, dict, tuple, Union, UnionType):
        for arg in args:
            yield from _walk(arg, converter, ancestors)
    elif (
        converter is not None
        and isinstance(declaration, type)
        and declaration not in ancestors
    ):
        for name, annotation in _python_class_fields(declaration, converter):
            for part in _walk(annotation, converter, (*ancestors, declaration)):
                yield f"{declaration.__qualname__}.{name}: {part}"


def require_python_declaration_without_narrow_float_keys(
    annotation: object, converter: _LogicalTypeLookup
) -> None:
    """Refuse a Python declaration without requiring its Arrow storage to exist."""
    if found := sorted(set(_walk(annotation, converter))):
        raise NarrowFloatKeyError(
            f"{NARROW_FLOAT_KEYS_NOT_SUPPORTED}: {', '.join(found)}. {_REMEDY}"
        )


def narrow_float_keys(
    arrow_type: pa.DataType,
    field_metadata: Mapping[bytes, bytes] | None = None,
    *,
    converter: _LogicalTypeLookup | None = None,
) -> list[str]:
    """Return the refused keys and elements of a declared Arrow type."""
    return sorted(set(_walk(arrow_type, converter, field_metadata=field_metadata)))


def require_schema_without_narrow_float_keys(
    arrow_schema: pa.Schema,
    *,
    source_input: bool = False,
    converter: _LogicalTypeLookup | None = None,
) -> None:
    """Refuse an Arrow schema with a ``float32`` or ``float16`` dict key or set element.

    Applied at declared entry points (D28), including source Arrow inputs and
    explicitly declared mutations. A bare list of structs with exactly ``key``
    and ``value`` fields is a dict at these boundaries (D38). For example, Batch
    can build that shape from a struct column and carry it through the pipeline.
    Supplying the same shape as a source's Arrow input triggers the check. Operator
    results, caches and saved schemas bypass declaration validation. No value is read.

    Args:
        arrow_schema: The Arrow schema of the table.
        converter: The data context of the caller. Arrow validation reads the
            declarations carried by the schema itself.
        source_input: The schema came from the source's input data. During saved
            source reconstruction its diagnostic can wait for the identity check.

    Raises:
        NarrowFloatKeyError: If a column's type is, or contains at any depth, a dict
            keyed by, or a set of, ``float32`` or ``float16``. The message names each
            such column, in name order, with its type and each such part, and the
            remedy.
    """
    lines = [
        f"  - column {field.name!r} has type {field.type} ({', '.join(found)})"
        for field in sorted(arrow_schema, key=lambda field: field.name)
        if (found := sorted(set(_walk(field, converter))))
    ]
    if lines:
        error = NarrowFloatKeyError(
            f"{NARROW_FLOAT_KEYS_NOT_SUPPORTED}:\n" + "\n".join(lines) + f"\n{_REMEDY}"
        )
        if source_input and (errors := saved_source_schema_errors.get()) is not None:
            errors.append(error)
        else:
            raise error
