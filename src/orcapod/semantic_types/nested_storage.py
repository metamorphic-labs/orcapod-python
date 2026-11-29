"""Which nested positions storage can keep a logical type at (ITL-1150).

A Python ``dict`` is stored as a list of key/value structs and a tuple as a struct (or a
fixed-size list), and Arrow cannot hold an extension type inside a struct field or a list
value field. A logical type or a native container (``set[int]``, ``list[set[int]]``) as a
dict key or value or a tuple field would therefore be stored as its plain storage and read
back as something else than declared (a set as a list). Until such positions are stored
faithfully, a declared type with one is refused where it is declared, so no value is stored
lossily. A field of a user class is not such a position: the class decodes each field by its
declared type.
"""

from __future__ import annotations

from collections.abc import Callable
from contextvars import ContextVar
import typing
from types import UnionType
from typing import TYPE_CHECKING, Any, ParamSpec, TypeVar, get_args, get_origin


if TYPE_CHECKING:
    import pyarrow as pa

    from orcapod.logical_types.protocols import LogicalTypeProtocol
    from orcapod.types import SchemaLike

_FOLLOW_UP = "ITL-1150"


class NestedTypeNotStorableError(ValueError):
    """A nested type is declared where storage cannot represent it faithfully."""


_checking_declarations: ContextVar[bool] = ContextVar(
    "_checking_declarations", default=True
)
_P = ParamSpec("_P")
_T = TypeVar("_T")


def checking_declarations() -> bool:
    """Return whether a constructor is receiving a new declaration."""
    return _checking_declarations.get()


def build_from_existing(
    build: Callable[_P, _T], *args: _P.args, **kwargs: _P.kwargs
) -> _T:
    """Build an object from schemas that are saved, derived or already checked."""
    token = _checking_declarations.set(False)
    try:
        return build(*args, **kwargs)
    finally:
        _checking_declarations.reset(token)


def require_supported_sets(
    resolve: Callable[[type], LogicalTypeProtocol | None],
    *schemas: SchemaLike,
    annotation: object = None,
) -> None:
    """Refuse sets of struct-stored user classes in one Python declaration (ITL-922).

    Args:
        resolve: Resolve an element using the converter's registry and factories.
        *schemas: Declared column types.
        annotation: A Python type declared directly, outside a schema.

    Raises:
        NestedTypeNotStorableError: If a set has a struct-stored user class element.
    """
    import pyarrow as pa

    from orcapod.logical_types import user_class_identity as uci
    from orcapod.logical_types.user_class_logical_type import UserClassLogicalType
    from orcapod.semantic_types.nested_none import with_context

    seen: set[type] = set()

    def visit(declared: object) -> None:
        """Check a generic's arguments or the stored fields of a user class."""
        origin: object = get_origin(declared)
        args: tuple[object, ...] = get_args(declared)
        if origin is set and args:
            element = args[0]
            if get_origin(element) in (typing.Union, UnionType):
                members = tuple(
                    arg for arg in get_args(element) if arg is not type(None)
                )
                if len(members) == 1:
                    element = members[0]
            if isinstance(element, type) and uci.class_kind(element) is not None:
                logical_type = resolve(element)
                if logical_type is not None and pa.types.is_struct(
                    logical_type.get_arrow_extension_type().storage_type
                ):
                    raise NestedTypeNotStorableError(
                        "Sets of user classes are not supported in this version. "
                        f"Use list[{element.__qualname__}] instead."
                    )
        if origin in (list, set, dict, tuple, typing.Union, UnionType):
            for arg in args:
                visit(arg)
            return
        if (
            not isinstance(declared, type)
            or declared in seen
            or uci.class_kind(declared) is None
        ):
            return
        try:
            hints = uci.type_hints(declared)
        except ValueError:
            # Class registration reports unresolved hints when it builds the type.
            return
        seen.add(declared)
        try:
            for name in uci.stored_field_names(declared):
                field: object = hints.get(name, Any)
                try:
                    visit(field)
                except NestedTypeNotStorableError as exc:
                    # A custom logical type can store a class without using its fields.
                    logical_type = resolve(declared)
                    if logical_type is not None and not isinstance(
                        logical_type, UserClassLogicalType
                    ):
                        return
                    raise with_context(
                        f"{declared.__qualname__}.{name} ({field})", exc
                    ) from exc
        finally:
            seen.remove(declared)

    if annotation is not None:
        visit(annotation)
    for schema in schemas:
        for name, declared in schema.items():
            try:
                visit(declared)
            except NestedTypeNotStorableError as exc:
                raise with_context(f"Column {name!r} ({declared})", exc) from exc


def require_storable_in_struct_field(arrow_type: pa.DataType) -> None:
    """Refuse a logical type or native container as a dict key or value or a tuple field.

    Args:
        arrow_type: The Arrow type the declared key, value or field type registers as.

    Raises:
        NestedTypeNotStorableError: If ``arrow_type`` is an extension type (a logical type
            or a native container such as ``set[int]``).
    """
    import pyarrow as pa

    if isinstance(arrow_type, pa.ExtensionType):
        raise NestedTypeNotStorableError(
            f"a value of Arrow extension type {arrow_type.extension_name!r} cannot be a "
            f"dict key or value or a tuple field yet: Arrow cannot hold an extension type "
            f"inside a struct field, so the value would not read back as declared (a set "
            f"would read as a list). Hold it in a dataclass field, where it keeps its type, "
            f"or declare the plain type (e.g. dict[str, list[int]] for "
            f"dict[str, set[int]]). Follow-up: {_FOLLOW_UP}."
        )
