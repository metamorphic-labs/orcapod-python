"""Keep declared Arrow types available across Polars' source input conversion."""

from __future__ import annotations

import ctypes
from collections.abc import Iterable, Iterator, Mapping, Sequence, Sized
from itertools import chain
from typing import TYPE_CHECKING, cast, final

import pandas as pd
import polars as pl
import pyarrow as pa

from orcapod.semantic_types.narrow_float_keys import (
    require_schema_without_narrow_float_keys,
)

if TYPE_CHECKING:
    from polars._typing import (
        ArrowArrayExportable,
        ArrowStreamExportable,
        FrameInitTypes,
    )


# The C Data and Stream interfaces allow an opaque provider to supply its schema
# without importing any arrays into PyArrow. Polars gets the original capsules.
@final
class _ArrowSchema(ctypes.Structure):
    """The stable Arrow C Data Interface schema ABI."""

    _fields_ = [
        ("format", ctypes.c_void_p),
        ("name", ctypes.c_void_p),
        ("metadata", ctypes.c_void_p),
        ("flags", ctypes.c_int64),
        ("n_children", ctypes.c_int64),
        ("children", ctypes.c_void_p),
        ("dictionary", ctypes.c_void_p),
        ("release", ctypes.c_void_p),
        ("private_data", ctypes.c_void_p),
    ]
    if TYPE_CHECKING:
        release: int | None = None


_get_capsule_pointer = ctypes.pythonapi.PyCapsule_GetPointer
_get_capsule_pointer.argtypes = [ctypes.py_object, ctypes.c_char_p]
_get_capsule_pointer.restype = ctypes.c_void_p
_GetStreamSchema = ctypes.PYFUNCTYPE(
    ctypes.c_int, ctypes.c_void_p, ctypes.POINTER(_ArrowSchema)
)


@ctypes.CFUNCTYPE(None, ctypes.POINTER(_ArrowSchema))
def _release_borrowed_schema(schema: ctypes._Pointer[_ArrowSchema]) -> None:  # noqa: SLF001
    """Mark the copied schema released while the original owns all pointers."""
    schema.contents.release = None


@final
class _InspectArrowArray:
    """Read the schema on export and hand Polars the same array and schema."""

    def __init__(self, provider: ArrowArrayExportable) -> None:
        self._provider = provider
        self.schema: pa.Schema | None = None

    def __arrow_c_array__(
        self, requested_schema: object | None = None
    ) -> tuple[object, object]:
        export = self._provider.__arrow_c_array__
        schema, array = (
            export() if requested_schema is None else export(requested_schema)
        )
        pointer = cast("int", _get_capsule_pointer(schema, b"arrow_schema"))
        borrowed = _ArrowSchema.from_buffer_copy(_ArrowSchema.from_address(pointer))
        borrowed.release = ctypes.cast(_release_borrowed_schema, ctypes.c_void_p).value
        field = pa.Field._import_from_c(ctypes.addressof(borrowed))
        if isinstance(field.type, pa.StructType):
            self.schema = pa.schema(list(field.type))
        return schema, array


@final
class _InspectArrowStream:
    """Read the schema from the same stream capsule that Polars will consume."""

    def __init__(self, provider: ArrowStreamExportable) -> None:
        self._provider = provider
        self.schema: pa.Schema | None = None

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        export = self._provider.__arrow_c_stream__
        stream = export() if requested_schema is None else export(requested_schema)
        pointer = cast("int", _get_capsule_pointer(stream, b"arrow_array_stream"))
        # get_schema is the first member. Each call returns a separately owned
        # schema and does not advance the stream.
        get_schema = ctypes.cast(
            ctypes.c_void_p.from_address(pointer), _GetStreamSchema
        )
        schema = _ArrowSchema()
        if status := get_schema(pointer, ctypes.byref(schema)):
            raise pa.ArrowInvalid(
                f"Arrow stream get_schema failed with status {status}"
            )
        self.schema = pa.Schema._import_from_c(ctypes.addressof(schema))
        return stream


def _pandas_arrow_fields(columns: Iterable[object]) -> Iterator[pa.Field[pa.DataType]]:
    """Read Arrow-backed pandas column declarations straight from their dtypes."""
    for column in columns:
        if isinstance(column, (pd.Series, pd.Index)) and isinstance(
            column.dtype, pd.ArrowDtype
        ):
            yield pa.field(str(column.name), column.dtype.pyarrow_dtype)


PolarsInputSchema = pa.Schema | Mapping[str, object] | None


def _mapping_arrow_fields(
    columns: Mapping[str, object], inferred: Iterable[pa.Field[pa.DataType]]
) -> Iterable[pa.Field[pa.DataType]]:
    """Overlay Arrow declarations on the inferred fields of a column mapping."""
    fields = {field.name: field for field in inferred}
    for name, column in columns.items():
        name = str(name)
        if isinstance(column, (pa.Array, pa.ChunkedArray)):
            fields[name] = pa.field(name, column.type)
        elif isinstance(column, (pd.Series, pd.Index)) and isinstance(
            column.dtype, pd.ArrowDtype
        ):
            fields[name] = pa.field(name, column.dtype.pyarrow_dtype)
        elif isinstance(column, dict):
            # Polars turns nested column mappings into structs. Keep original
            # Arrow types at their leaves and inferred types for their siblings.
            field = fields.get(name)
            field_type = field.type if field is not None else None
            if field_type is not None and not isinstance(field_type, pa.StructType):
                continue
            children = _mapping_arrow_fields(
                column, () if field_type is None else field_type
            )
            if children:
                struct = pa.struct(children)
                fields[name] = (
                    pa.field(name, struct) if field is None else field.with_type(struct)
                )
    return fields.values()


def dataframe_with_input_schema(
    data: FrameInitTypes,
) -> tuple[pl.DataFrame, PolarsInputSchema]:
    """Run the usual Polars constructor and retain any original Arrow declarations.

    Polars may discard a native list or set identifier while importing, so the
    source uses the incoming Arrow fields to check the declaration. For inputs
    without Arrow declarations it can check the Arrow types it inferred later.
    """
    schema: PolarsInputSchema = None
    observed = None
    fields: list[pa.Field[pa.DataType]] = []
    if isinstance(data, (pa.Table, pa.RecordBatch, pa.RecordBatchReader)):
        schema = data.schema
    elif isinstance(data, pa.StructArray):
        schema = pa.schema(list(data.type))
    elif isinstance(data, pd.DataFrame):
        fields.extend(
            pa.field(str(name), dtype.pyarrow_dtype)
            for name, dtype in data.dtypes.items()
            if isinstance(dtype, pd.ArrowDtype)
        )
    elif isinstance(data, Mapping):
        schema = data
    elif isinstance(data, Sequence):
        if len(data) and isinstance(data[0], (pd.Series, pd.Index)):
            fields.extend(_pandas_arrow_fields(data))
    elif not isinstance(data, (pl.DataFrame, pl.Series)):
        if (
            not hasattr(data, "__arrow_c_stream__")
            and isinstance(data, Iterable)
            and not isinstance(data, Sized)
        ):
            data = _observe_pandas_iterator(data, fields)
        elif callable(getattr(data, "__arrow_c_array__", None)):
            observed = data = _InspectArrowArray(cast("ArrowArrayExportable", data))
        elif callable(getattr(data, "__arrow_c_stream__", None)):
            observed = data = _InspectArrowStream(cast("ArrowStreamExportable", data))

    def original_schema() -> PolarsInputSchema:
        if observed is not None:
            return observed.schema
        return pa.schema(fields) if fields else schema

    try:
        frame = pl.DataFrame(data)
    except (pa.ArrowException, pl.exceptions.PolarsError, pl.exceptions.PanicException):
        # Polars can fail to import some types entirely (for example a union).
        # Prefer the known declaration error if a field has a prohibited key.
        if (declaration := original_schema()) is not None:
            require_polars_input_types(pa.schema([]), declaration)
        raise
    return frame, original_schema()


def _observe_pandas_iterator(
    data: Iterable[object], fields: list[pa.Field[pa.DataType]]
) -> Iterator[object]:
    """Observe schemas of streamed columns, leaving ordinary row data untouched."""
    iterator = iter(data)
    end = object()
    head = next(iterator, end)
    if head is end:
        return
    items = chain((head,), iterator)
    if isinstance(head, (pd.Series, pd.Index)):
        for column in items:
            fields.extend(_pandas_arrow_fields((column,)))
            yield column
    else:
        yield from items


def require_polars_input_types(
    inferred: pa.Schema, original: PolarsInputSchema
) -> None:
    """Check each input field once, using its original Arrow declaration if known."""
    if isinstance(original, Mapping):
        inferred = pa.schema(_mapping_arrow_fields(original, inferred))
    elif original is not None:
        known = set(original.names)
        inferred = pa.schema(
            [
                *original,
                *(field for field in inferred if field.name not in known),
            ]
        )
    require_schema_without_narrow_float_keys(inferred, source_input=True)
