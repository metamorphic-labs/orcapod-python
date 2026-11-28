"""Warn when Python inputs will be stored in a declared float32 column."""

import inspect
import warnings
from collections.abc import Mapping, Set
from types import UnionType
from typing import Union, get_args, get_origin

import numpy as np

from orcapod.errors import ValueConversionWarning


def _is_float32(annotation: object) -> bool:
    if annotation is np.float32:
        return True
    if get_origin(annotation) in (Union, UnionType):
        members = get_args(annotation)
        return len(members) == 2 and np.float32 in members and type(None) in members
    return False


def float32_column_names(schema: Mapping[str, object] | None) -> frozenset[str]:
    """Return the names of top-level float32 declarations, nullable or required."""
    if schema is None:
        return frozenset()
    return frozenset(
        name for name, annotation in schema.items() if _is_float32(annotation)
    )


def first_value_needs_warning(row: Mapping[str, object], columns: Set[str]) -> bool:
    """Check the supplied values of declared float32 columns in one row."""
    return any(issubclass(type(row.get(name)), float) for name in columns)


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
