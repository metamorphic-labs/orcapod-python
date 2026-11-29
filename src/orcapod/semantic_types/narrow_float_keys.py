"""Reject narrow float keys and elements in declared Python types (ITL-1591)."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from types import UnionType
from typing import (
    TYPE_CHECKING,
    Annotated,
    Literal,
    Protocol,
    Union,
    get_args,
    get_origin,
    runtime_checkable,
)

import numpy as np

from orcapod.errors import InputValidationError
from orcapod.semantic_types.nested_none import with_context
from orcapod.types import SchemaLike

if TYPE_CHECKING:
    from orcapod.logical_types.protocols import (
        LogicalTypeFactoryProtocol,
        LogicalTypeProtocol,
    )

NARROW_FLOAT_KEYS_NOT_SUPPORTED = (
    "float32 and float16 are not supported as a dict key type or a set element type"
)
_REMEDY = (
    "Two distinct values can narrow to the same stored value and lose an entry. "
    "Declare the key or element as float, an integer, or a string."
)


class NarrowFloatKeyError(InputValidationError, ValueError):
    """A Python declaration has a float32 or float16 dict key or set element."""


class _LogicalTypeLookup(Protocol):
    """Look up the logical type for a Python class."""

    def get_logical_type(self, python_type: type) -> LogicalTypeProtocol | None: ...

    def get_logical_type_for_python_type(
        self, annotation: type
    ) -> LogicalTypeProtocol | None: ...


@runtime_checkable
class _FactoryLookup(Protocol):
    """Select a factory without constructing the class codec."""

    def get_logical_type_factory_for_python_class(
        self, python_type: type
    ) -> LogicalTypeFactoryProtocol | None: ...


def _float_width(annotation: object) -> str | None:
    origin = get_origin(annotation)
    args = get_args(annotation)
    if origin is Annotated:
        return _float_width(args[0])
    if origin in (Union, UnionType):
        non_none = [arg for arg in args if arg is not type(None)]
        return _float_width(non_none[0]) if len(non_none) == 1 else None
    if origin is Literal:
        value_types = {type(value) for value in args if value is not None}
        return _float_width(next(iter(value_types))) if len(value_types) == 1 else None
    if annotation is np.float16:
        return "float16"
    if annotation is np.float32 or (
        isinstance(annotation, str) and annotation == "float32"
    ):
        return "float32"
    return None


def _class_fields(
    cls: type, converter: _LogicalTypeLookup
) -> Iterable[tuple[str, object]]:
    """Read stored annotations of native user classes. Custom codecs own their types."""
    from orcapod.logical_types import user_class_identity
    from orcapod.logical_types.dataclass_logical_type_factory import (
        DataclassLogicalType,
        DataclassLogicalTypeFactory,
    )
    from orcapod.logical_types.pydantic_logical_type_factory import (
        PydanticLogicalType,
        PydanticLogicalTypeFactory,
    )
    from orcapod.logical_types.structural_logical_type_factory import (
        StructuralLogicalType,
        StructuralLogicalTypeFactory,
    )

    if user_class_identity.class_kind(cls) is None:
        return
    try:
        owner: LogicalTypeProtocol | LogicalTypeFactoryProtocol | None = (
            converter.get_logical_type(cls)
        )
        if owner is None:
            if isinstance(converter, _FactoryLookup):
                # A native factory may fail to build a codec for an unsupported
                # field (such as float16). Dispatch still identifies its owner.
                owner = converter.get_logical_type_factory_for_python_class(cls)
            else:
                owner = converter.get_logical_type_for_python_type(cls)
    except (ImportError, TypeError, ValueError):
        # Leave resolution errors to the converter at the point that needs the type.
        return
    if type(owner) not in (
        DataclassLogicalType,
        PydanticLogicalType,
        StructuralLogicalType,
        DataclassLogicalTypeFactory,
        PydanticLogicalTypeFactory,
        StructuralLogicalTypeFactory,
    ):
        return
    try:
        hints = user_class_identity.type_hints(cls)
    except ValueError:
        # Leave resolution errors to the converter at the point that needs the type.
        return
    for name in user_class_identity.stored_field_names(cls):
        if name in hints:
            yield name, hints[name]


def _violations(
    annotation: object, converter: _LogicalTypeLookup, ancestors: tuple[type, ...] = ()
) -> Iterator[str]:
    origin = get_origin(annotation)
    args = get_args(annotation)
    if origin in (dict, set) and args and (width := _float_width(args[0])):
        part = "set element" if origin is set else "dict key"
        yield f"{part} type {width}"
    if origin is Annotated:
        yield from _violations(args[0], converter, ancestors)
    elif origin in (dict, set, list, tuple, Union, UnionType):
        for arg in args:
            yield from _violations(arg, converter, ancestors)
    elif isinstance(annotation, type) and annotation not in ancestors:
        for name, field in _class_fields(annotation, converter):
            for violation in _violations(field, converter, (*ancestors, annotation)):
                yield f"{annotation.__qualname__}.{name}: {violation}"


def require_python_schema_without_narrow_float_keys(
    schema: SchemaLike, converter: _LogicalTypeLookup, *other_schemas: SchemaLike
) -> None:
    """Check the Python schemas of one declaration."""
    for declared_schema in (schema, *other_schemas):
        for name, annotation in declared_schema.items():
            if found := sorted(set(_violations(annotation, converter))):
                error = NarrowFloatKeyError(
                    f"{NARROW_FLOAT_KEYS_NOT_SUPPORTED}: {', '.join(found)}. {_REMEDY}"
                )
                raise with_context(f"Column {name!r} ({annotation})", error)
