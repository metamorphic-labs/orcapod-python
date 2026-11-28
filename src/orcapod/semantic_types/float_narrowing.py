"""Warn when Python inputs will be stored in a declared float32 column."""

import inspect
import warnings
from collections.abc import Mapping
from types import UnionType
from typing import Union, get_args, get_origin

import numpy as np
import pyarrow as pa

from orcapod.errors import ValueConversionWarning


def _is_float32(annotation: object) -> bool:
    if annotation is np.float32:
        return True
    if get_origin(annotation) in (Union, UnionType):
        members = get_args(annotation)
        return len(members) == 2 and np.float32 in members and type(None) in members
    return False


def float32_column_names(schema: Mapping[str, object] | None) -> set[str]:
    """Return the names of top-level float32 declarations, nullable or required."""
    if schema is None:
        return set()
    return {name for name, annotation in schema.items() if _is_float32(annotation)}


def first_value_needs_warning(
    row: Mapping[str, object], pending_columns: set[str]
) -> bool:
    """Check first non-null values as a source assembles its rows.

    Remove resolved columns so subsequent rows cannot change their warning decision.
    Once any column needs a warning, there is no need to consider any more columns.
    """
    for name in tuple(pending_columns):
        value = row.get(name)
        if value is None:
            continue
        pending_columns.remove(name)
        if issubclass(type(value), float):
            pending_columns.clear()
            return True
    return False


def array_needs_warning(values: object) -> bool | None:
    """Use the dtype for a typed float column, or defer to its Python values."""
    if isinstance(values, np.ndarray) and values.ndim == 1 and values.dtype.kind == "f":
        return values.size > 0 and issubclass(values.dtype.type, float)
    if isinstance(values, (pa.Array, pa.ChunkedArray)) and values.type == pa.float32():
        return False
    return None


def warn_float32_row(
    row: Mapping[str, object], schema: Mapping[str, object] | None
) -> None:
    """Warn when a supplied Python scalar meets a top-level float32 declaration."""
    if schema is not None and any(
        issubclass(type(value), float) and _is_float32(schema.get(name))
        for name, value in row.items()
    ):
        warn_float32_narrowing()


def warn_float32_narrowing() -> None:
    """Issue one warning at the first caller outside Orcapod."""
    stacklevel = 1
    frame = inspect.currentframe()
    while frame is not None and frame.f_back is not None:
        module_name: object = frame.f_globals.get("__name__")
        if not isinstance(module_name, str) or not module_name.startswith("orcapod."):
            break
        stacklevel += 1
        frame = frame.f_back
    warnings.warn(
        "A column declared numpy.float32 was given Python floats. Values "
        "that numpy.float32 cannot hold exactly are stored changed. Pass "
        "numpy.float32 values to control the conversion, or declare the "
        "column float to keep Python float precision.",
        ValueConversionWarning,
        stacklevel=stacklevel,
    )
