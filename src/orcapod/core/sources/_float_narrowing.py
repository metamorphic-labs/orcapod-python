"""Report Python float narrowing at the Python source boundary."""

import warnings
from collections.abc import Mapping

import numpy as np

from orcapod.core.datagrams import Datagram
from orcapod.errors import ValueConversionWarning


def float32_column_names(schema: Mapping[str, object] | None) -> tuple[str, ...]:
    """Find top-level float32 declarations in a Python schema."""
    if schema is None:
        return ()
    return tuple(
        name
        for name, annotation in schema.items()
        if annotation is np.float32 or annotation == (np.float32 | None)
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
