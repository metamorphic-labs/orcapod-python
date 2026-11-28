# Collection of functions to work with Arrow table data that underlies streams and/or datagrams
from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from typing import TYPE_CHECKING, cast

import pandas as pd
import polars as pl
import pyarrow as pa

from orcapod.semantic_types.narrow_float_keys import (
    require_schema_without_narrow_float_keys,
)
from orcapod.system_constants import constants

if TYPE_CHECKING:
    from polars._typing import (
        ArrowArrayExportable,
        ArrowStreamExportable,
        FrameInitTypes,
    )


def dataframe_from_source_input(data: FrameInitTypes) -> pl.DataFrame:
    """Check Arrow declarations before Polars can drop their extension identity."""
    if isinstance(data, Mapping):
        fields = [
            pa.field(name, cast("pa.DataType", column.type))
            for name, column in cast("Mapping[str, object]", data).items()
            if isinstance(column, (pa.Array, pa.ChunkedArray))
        ]
        if fields:
            require_schema_without_narrow_float_keys(pa.schema(fields))
    elif isinstance(data, (pa.Table, pa.RecordBatch, pa.RecordBatchReader)):
        require_schema_without_narrow_float_keys(data.schema)
    elif not isinstance(data, (pd.DataFrame, pl.DataFrame, pl.Series, Sequence)):
        # Polars handles these frame and sequence types before falling back to
        # Arrow capsules. In particular, pandas' export erases empty object dtypes.
        if hasattr(data, "__arrow_c_array__"):
            # PyArrow accepts a capsule provider without an explicit type.
            array: pa.Array[pa.Scalar[pa.DataType]] = pa.array(  # pyright: ignore[reportCallIssue]
                cast("ArrowArrayExportable", data)  # pyright: ignore[reportArgumentType]
            )
            if isinstance(array.type, pa.StructType):
                require_schema_without_narrow_float_keys(pa.schema(list(array.type)))
            return pl.DataFrame(array)
        elif hasattr(data, "__arrow_c_stream__"):
            # Import the stream once and let Polars consume that same reader.
            reader = pa.RecordBatchReader.from_stream(
                cast("ArrowStreamExportable", data)
            )
            require_schema_without_narrow_float_keys(reader.schema)
            return pl.DataFrame(reader)
    return pl.DataFrame(data)


def drop_columns_with_prefix(
    df: "pl.DataFrame",
    prefix: str | tuple[str, ...],
    exclude_columns: Collection[str] = (),
) -> "pl.DataFrame":
    """Drop columns with a specific prefix from a Polars DataFrame."""
    columns_to_drop = [
        col
        for col in df.columns
        if col.startswith(prefix) and col not in exclude_columns
    ]
    return df.drop(*columns_to_drop)


def drop_system_columns(
    df: "pl.DataFrame",
    system_column_prefix: tuple[str, ...] = (
        constants.META_PREFIX,
        constants.DATAGRAM_PREFIX,
    ),
) -> "pl.DataFrame":
    return drop_columns_with_prefix(df, system_column_prefix)


def get_system_columns(
    df: "pl.DataFrame",
    system_column_prefix: tuple[str, ...] = (
        constants.META_PREFIX,
        constants.DATAGRAM_PREFIX,
    ),
) -> "pl.DataFrame":
    """Get system columns from a Polars DataFrame."""
    return df.select(
        [col for col in df.columns if col.startswith(system_column_prefix)]
    )


def add_system_tag_column(
    df: "pl.DataFrame",
    system_tag_column_name: str,
    system_tag_values: str | Collection[str],
) -> "pl.DataFrame":
    """Add a system tags column to a Polars DataFrame."""
    if df.is_empty():
        raise ValueError("DataFrame is empty")
    if isinstance(system_tag_values, str):
        system_tag_values = [system_tag_values] * df.height
    else:
        system_tag_values = list(system_tag_values)
        if len(system_tag_values) != df.height:
            raise ValueError(
                "Length of system_tag_values must match number of rows in the DataFrame."
            )
    if not system_tag_column_name.startswith(constants.SYSTEM_TAG_PREFIX):
        system_tag_column_name = (
            f"{constants.SYSTEM_TAG_PREFIX}{system_tag_column_name}"
        )
    tags_column = pl.Series(
        system_tag_column_name, system_tag_values, dtype=pl.String()
    )
    return df.with_columns(tags_column)


def append_to_system_tags(df: "pl.DataFrame", value: str) -> "pl.DataFrame":
    """Append a value to the system tags column in an Arrow table."""
    if df.is_empty():
        raise ValueError("Table is empty")

    df.rename
    column_name_map = {
        c: f"{c}{constants.BLOCK_SEPARATOR}{value}"
        for c in df.columns
        if c.startswith(constants.SYSTEM_TAG_PREFIX)
    }
    return df.rename(column_name_map)
