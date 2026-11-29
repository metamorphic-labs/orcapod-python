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
containers declare an element type, and user-class types declare fields in their identity
record. Only declared entry points use this rule (D28).

A ``float32`` or ``float16`` plain column, list element, struct field or dict VALUE is
accepted, and so is a ``float64`` key or element.

The rule is here once. The type converter applies it to every dict and set type it
builds from a Python declaration (``require_no_narrow_float_keys``); source ingestion and explicit Arrow declarations apply it to an Arrow schema
(``require_schema_without_narrow_float_keys``).
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from contextvars import ContextVar
from types import UnionType
from typing import TYPE_CHECKING, Literal, Union, cast, get_args, get_origin

from orcapod.errors import InputValidationError
from orcapod.semantic_types.nested_storage import dict_entry_fields

if TYPE_CHECKING:
    import pyarrow as pa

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


def require_supported_python_float_key(annotation: object, *, is_set: bool) -> None:
    """Report an unsupported NumPy half float in a key or set element declaration."""
    import numpy as np

    origin = get_origin(annotation)
    args = get_args(annotation)
    if origin in (Union, UnionType):
        non_none = [arg for arg in args if arg is not type(None)]
        if len(non_none) == 1:
            require_supported_python_float_key(non_none[0], is_set=is_set)
    if annotation is np.float16 or (
        origin is Literal
        and {type(value) for value in args if value is not None} == {np.float16}
    ):
        part = "set element" if is_set else "dict key"
        raise NarrowFloatKeyError(
            f"{NARROW_FLOAT_KEYS_NOT_SUPPORTED}: {part} type {annotation}. {_REMEDY}"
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


def _declared_fields(arrow_type: pa.DataType, record: dict[str, object]) -> set[str]:
    """Check user-class fields using the declared tokens alongside their Arrow types."""
    import pyarrow as pa

    if not pa.types.is_struct(arrow_type):
        return set()
    found: set[str] = set()
    for name, token in cast("list[tuple[str, object]]", record["fields"]):
        if arrow_type.get_field_index(name) != -1:
            found.update(_declared_field(arrow_type.field(name).type, token))
    return found


def _non_null_token(token: object) -> object:
    """Return the value type of an optional field or element."""
    if isinstance(token, dict) and "union" in token:
        members = cast("list[object]", token["union"])
        non_null = [member for member in members if member != "None"]
        if len(non_null) == 1:
            return non_null[0]
    return token


def _declared_field(arrow_type: pa.DataType, token: object) -> set[str]:
    """Follow a field declaration whose extension wrappers were stripped for storage."""
    import pyarrow as pa

    unwrapped = _non_null_token(token)
    if not isinstance(unwrapped, dict):
        return set()
    declaration = cast("dict[str, object]", unwrapped)
    if "class" in declaration:
        return _declared_fields(
            arrow_type, cast("dict[str, object]", declaration["class"])
        )
    generic = declaration.get("generic")
    if generic == "dict":
        return set(narrow_float_keys(arrow_type))
    if generic in ("list", "set") and (
        pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type)
    ):
        item = cast("pa.DataType", arrow_type.value_type)
        element = _non_null_token(cast("list[object]", declaration["args"])[0])
        if (
            generic == "set"
            and _is_narrow_float(item)
            and (
                isinstance(element, str)
                or (isinstance(element, dict) and "literal" in element)
            )
        ):
            return {f"set element type {item}"}
        return _declared_field(item, element)
    return set()


def _logical_keys(arrow_type: pa.DataType, name: bytes, raw: bytes) -> set[str]:
    """Check Orcapod containers and user classes, using their extension declarations."""
    import pyarrow as pa

    from orcapod.logical_types import user_class_identity as uci
    from orcapod.logical_types.list_logical_type_factory import (
        LIST_CATEGORY,
        SET_CATEGORY,
    )

    if not raw:
        return set()
    try:
        decoded: object = json.loads(raw)
    except ValueError:
        return set()
    if not isinstance(decoded, dict):
        return set()

    metadata = cast("dict[str, object]", decoded)
    category = metadata.get("category")
    if category in (LIST_CATEGORY, SET_CATEGORY) and (
        name.startswith(f"{category}[".encode())
        and name.endswith(b"]")
        and (pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type))
    ):
        item = cast("pa.Field[pa.DataType]", arrow_type.value_field)
        element_name = metadata.get("element_ext_name")
        if isinstance(element_name, str):
            if name != f"{category}[{element_name}]".encode():
                return set()
            element_raw = metadata.get("element_ext_metadata")
            return _logical_keys(
                item.type,
                element_name.encode(),
                element_raw.encode() if isinstance(element_raw, str) else b"",
            )
        if (
            category == SET_CATEGORY
            and _EXTENSION_NAME_KEY not in (item.metadata or {})
            and _is_narrow_float(item.type)
        ):
            return {f"set element type {item.type}"}
        return set(narrow_float_keys(item.type, item.metadata))

    identity = metadata.get("identity")
    if not isinstance(identity, dict):
        return set()
    record = cast("dict[str, object]", identity)
    if (
        record.get("kind")
        in (uci.KIND_DATACLASS, uci.KIND_PYDANTIC, uci.KIND_STRUCTURAL)
        and category == f"orcapod.{record['kind']}"
        and isinstance(record.get("name"), str)
        and isinstance(record.get("fields"), list)
        and name == uci.identity_string(record).encode()
    ):
        return _declared_fields(arrow_type, record)
    return set()


def narrow_float_keys(
    arrow_type: pa.DataType, field_metadata: Mapping[bytes, bytes] | None = None
) -> list[str]:
    """Return what the rule refuses in ``arrow_type``, at any depth.

    A bare list (plain, large or fixed-size) of structs with exactly ``key`` and
    ``value`` fields counts as a dict regardless of intent, as does an Arrow map
    (D38). A logical type, including a field annotated only in metadata, owns its
    storage. Follow Orcapod's native list and set element declarations and its
    user-class field declarations.

    Args:
        arrow_type: A declared Arrow type, or the Arrow type a declared Python type
            maps to.
        field_metadata: The metadata of the field that holds the type, which can
            identify a logical type in its storage form.

    Returns:
        A description of each refused part (``"dict key type float"``,
        ``"set element type halffloat"``), sorted, each once; empty when the type is
        accepted.
    """
    import pyarrow as pa

    if isinstance(arrow_type, pa.ExtensionType):
        return sorted(
            _logical_keys(
                arrow_type.storage_type,
                arrow_type.extension_name.encode(),
                arrow_type.__arrow_ext_serialize__(),
            )
        )
    if isinstance(arrow_type, pa.BaseExtensionType):
        return []
    metadata = field_metadata or {}
    if name := metadata.get(_EXTENSION_NAME_KEY):
        return sorted(
            _logical_keys(arrow_type, name, metadata.get(_EXTENSION_METADATA_KEY, b""))
        )

    if pa.types.is_dictionary(arrow_type):
        return narrow_float_keys(arrow_type.value_type)

    found: set[str] = set()
    if (description := _dict_key(arrow_type)) is not None:
        found.add(description)
    for index in range(arrow_type.num_fields):
        child = arrow_type.field(index)
        found.update(narrow_float_keys(child.type, child.metadata))
    return sorted(found)


def require_no_narrow_float_keys(
    arrow_type: pa.DataType, *, is_set_element: bool = False
) -> None:
    """Refuse a declared type with a ``float32`` or ``float16`` dict key or set element.

    Args:
        arrow_type: A declared Arrow type, or the Arrow type a declared Python type
            maps to.
        is_set_element: Whether the type is itself declared as a set element.

    Raises:
        NarrowFloatKeyError: If ``arrow_type`` is, or contains at any depth, a dict
            keyed by, or a set of, ``float32`` or ``float16``. The message names the
            type and each such part, and the remedy.
    """
    found = narrow_float_keys(arrow_type)
    if is_set_element and _is_narrow_float(arrow_type):
        found.insert(0, f"set element type {arrow_type}")
    if found:
        raise NarrowFloatKeyError(
            f"{NARROW_FLOAT_KEYS_NOT_SUPPORTED}: Arrow type {arrow_type} has "
            f"{', '.join(found)}. {_REMEDY}"
        )


def require_schema_without_narrow_float_keys(
    arrow_schema: pa.Schema, *, source_input: bool = False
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
        if (found := narrow_float_keys(field.type, field.metadata))
    ]
    if lines:
        error = NarrowFloatKeyError(
            f"{NARROW_FLOAT_KEYS_NOT_SUPPORTED}:\n" + "\n".join(lines) + f"\n{_REMEDY}"
        )
        if source_input and (errors := saved_source_schema_errors.get()) is not None:
            errors.append(error)
        else:
            raise error
