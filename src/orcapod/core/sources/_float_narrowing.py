"""Report Python float narrowing at the Python source boundary."""

import typing
import warnings
from collections.abc import Mapping
from types import UnionType

import numpy as np

from orcapod.core.datagrams import Datagram
from orcapod.errors import ValueConversionWarning


def _is_float32_annotation(annotation: object) -> bool:
    """Match float32 and its nullable form by type identity."""
    if annotation is np.float32:
        return True
    origin = typing.get_origin(annotation)
    # typing.Union is the origin of legacy Union and Optional annotations.
    if origin is not UnionType and origin is not typing.Union:  # pyright: ignore[reportDeprecated]
        return False
    args: tuple[object, ...] = typing.get_args(annotation)
    if len(args) != 2:
        return False
    first, second = args
    return (first is np.float32 and second is type(None)) or (
        first is type(None) and second is np.float32
    )


def float32_column_names(schema: Mapping[str, object] | None) -> tuple[str, ...]:
    """Find top-level float32 declarations in a Python schema."""
    if schema is None:
        return ()
    return tuple(
        name
        for name, annotation in schema.items()
        if _is_float32_annotation(annotation)
    )


def warn_first_python_float(
    row: Mapping[str, object],
    columns: tuple[str, ...],
    original: object,
    *,
    python_column: str | None = None,
) -> None:
    """Warn once if the first source row supplies a Python float to float32.

    Dict and list sources flatten Arrow-backed rows into Python objects. Skip
    those values using the already loaded table. A list element takes precedence
    over the same column from its tag.
    """
    if isinstance(original, Datagram) and original._data_table is not None:  # pyright: ignore[reportPrivateUsage]  # Reading the backing table avoids materializing Python rows for the warning.
        if python_column is None or python_column not in columns:
            return
        columns = (python_column,)
    for name in columns:
        value = row.get(name)
        if issubclass(type(value), float) and not isinstance(value, np.floating):
            warnings.warn(
                "Storing Python floats in numpy.float32 may round them. "
                + "Pass numpy.float32 values to control rounding or declare float to keep precision.",
                ValueConversionWarning,
                stacklevel=3,
            )
            return
