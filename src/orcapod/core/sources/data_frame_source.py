from __future__ import annotations

import logging
from collections.abc import Collection, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, cast

import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa

from orcapod.core.sources.base import RootSource
from orcapod.core.data_tags import TagOnlyColumns, source_data_tags
from orcapod.core.sources.stream_builder import SourceStreamBuilder
from orcapod.core.sources.stream_builder import (
    normalize_record_id_columns,
    declare_native_custom_system_tags,
    require_custom_system_tags,
    require_custom_system_tags_values,
    require_supported_nullable_types,
)
from orcapod.errors import InputValidationError
from orcapod.utils import arrow_utils, polars_data_utils
from orcapod.utils.schema_utils import _normalize_column_list

if TYPE_CHECKING:
    from polars._typing import ArrowArrayExportable, ArrowStreamExportable

logger = logging.getLogger(__name__)


def _exports_arrow(data: object) -> bool:
    """Whether ``data`` exports an Arrow C stream or an Arrow C array."""
    return hasattr(data, "__arrow_c_stream__") or hasattr(data, "__arrow_c_array__")


def _type_name(kind: type) -> str:
    """The name a refusal gives a type: ``dict``, ``polars.Series``, ``numpy.ndarray``.

    A builtin is its own name; any other type is its top-level package and its
    qualified name, since the module a library keeps a class in changes between its
    versions.
    """
    package = kind.__module__.partition(".")[0]
    if package == "builtins":
        return kind.__qualname__
    return f"{package}.{kind.__qualname__}"


def _require_data_frame(data: object) -> None:
    """Refuse an input that is not a data frame (ITL-1330).

    A data frame is a pandas ``DataFrame``, a Polars ``DataFrame``, or an object that
    exports an Arrow C stream or array of structs (a pyarrow ``Table``, ``RecordBatch``
    or ``RecordBatchReader``, a struct array, a frame of another library). A Polars
    ``Series`` is refused even when it exports a struct stream.

    The Arrow import checks the struct schema when materializing the exporter.

    Raises:
        TypeError: When ``data`` is not a data frame. The message names the type given
            and the remedy.
    """
    if isinstance(data, (pd.DataFrame, pl.DataFrame)):
        return
    if not isinstance(data, pl.Series) and _exports_arrow(data):
        return
    raise _non_frame_error(data)


def _non_frame_error(data: object) -> TypeError:
    """Name the rejected input and suggest a source for its shape."""
    received = f"got {_type_name(type(data))}."
    arrow_remedy = (
        "Build a pyarrow.Table with named columns of supported column types "
        "and pass it to ArrowTableSource."
    )
    series_columns_remedy = (
        "For Polars Series with distinct names and supported Arrow types, use "
        "ArrowTableSource(pa.table({series.name: series for series in data}))."
    )
    if isinstance(data, (pl.Series, pd.Series)):
        remedy = "Pass series.to_frame() to DataFrameSource."
    elif isinstance(data, pl.LazyFrame):
        remedy = "Pass frame.collect() to DataFrameSource."
    elif _exports_arrow(data):
        remedy = f"The exporter contains non-struct Arrow data. {arrow_remedy}"
    elif isinstance(data, np.ndarray):
        remedy = (
            f"{arrow_remedy} "
            "Or pass pl.DataFrame(data, schema=[...]) to DataFrameSource."
        )
    elif isinstance(data, Mapping):
        remedy = (
            "For DictSource, convert the mapping of columns to Python row dictionaries. "
            "Or pass pl.DataFrame(data) to DataFrameSource."
        )
        if any(isinstance(value, np.ndarray) for value in data.values()):
            remedy = f"{arrow_remedy} {remedy}"
    elif isinstance(data, Sequence) and not isinstance(data, (str, bytes, bytearray)):
        item_types = {type(value) for value in data}
        if item_types:
            names = ", ".join(sorted({_type_name(kind) for kind in item_types}))
            received += f" Sequence item types: {names}."
        if any(issubclass(kind, np.ndarray) for kind in item_types):
            remedy = (
                f"{arrow_remedy} "
                "For DictSource, give the columns names in a mapping, convert NumPy "
                "arrays to Python lists with tolist(), then build one dictionary per row. "
                "Or pass pl.DataFrame(data, schema=[...]) to DataFrameSource."
            )
        elif item_types and all(issubclass(kind, Mapping) for kind in item_types):
            remedy = "Pass list(data) to DictSource for rows given as dictionaries."
        elif item_types and all(
            issubclass(kind, pa.RecordBatch) for kind in item_types
        ):
            remedy = "Pass pyarrow.Table.from_batches(data) to ArrowTableSource."
        elif item_types and all(issubclass(kind, pl.Series) for kind in item_types):
            remedy = (
                f"{series_columns_remedy} Or use DataFrameSource(pl.DataFrame(data))."
            )
        else:
            remedy = (
                'Use ListSource("value", list(data)) to store one value per row. '
                "Or pass pl.DataFrame(data) to DataFrameSource to infer columns."
            )
    elif isinstance(data, Iterable) and not isinstance(data, (str, bytes, bytearray)):
        # Describe the alternatives without inspecting or advancing the iterable.
        remedy = (
            'For one supported value per row, use ListSource("value", list(data)). '
            "For row dictionaries, use DictSource(list(data)). "
            "For positional rows that Polars can infer as supported Arrow columns, "
            "including mixed NumPy and Python rows, use "
            "ArrowTableSource(pl.DataFrame(data).to_arrow()). "
            f"{series_columns_remedy}"
        )
    else:
        remedy = 'To store one Python value, use ListSource("value", [data]).'
    return TypeError(
        "DataFrameSource accepts a data frame only (a pandas or Polars DataFrame, or "
        "an object that exports an Arrow C stream or array of structs, such as a pyarrow "
        f"Table); {received} {remedy}"
    )


def _import_arrow_frame(data: ArrowArrayExportable | ArrowStreamExportable) -> pa.Table:
    """Materialize an exporter once and give an actionable error for a non-frame."""
    try:
        # Like Polars, prefer the array export when both are available.
        if hasattr(data, "__arrow_c_array__"):
            batch = pa.record_batch(cast("ArrowArrayExportable", data))
            return pa.Table.from_batches([batch])
        return pa.table(cast("ArrowStreamExportable", data))
    except pa.ArrowInvalid as exc:
        if not str(exc).startswith(
            "Cannot import schema: ArrowSchema describes non-struct type "
        ):
            raise
        raise _non_frame_error(data) from exc


def _refuse_undeclared_pandas_object_columns(frame: pd.DataFrame) -> None:
    """Refuse pandas object columns when the caller supplies no schema."""
    for label, dtype in frame.dtypes.items():
        if pd.api.types.is_object_dtype(dtype):
            raise InputValidationError(
                f"Pandas column {str(label)!r} has dtype object. Declare its type with "
                "schema=, convert it to a typed dtype (for example astype('string'), "
                "pd.to_datetime, or convert_dtypes()), or use DictSource for Python values."
            )


class DataFrameSource(RootSource):
    """A source backed by a data frame.

    A data frame is a pandas ``DataFrame``, a Polars ``DataFrame``, or an object that
    exports an Arrow C stream or an Arrow C array of a struct (a pyarrow ``Table``,
    ``RecordBatch`` or ``RecordBatchReader``, a frame of another library). Its columns
    keep the types they have. It is converted to an Arrow table and enriched by
    ``SourceStreamBuilder`` (source-info, schema-hash, system tags).

    Data frames only (ITL-1330): a dict, a list or any other container of Python
    values, a NumPy array, a Polars or pandas ``Series`` and a Polars ``LazyFrame``
    are refused with a ``TypeError`` when the source is built. Python values go to
    ``DictSource`` or ``ListSource``, which type them by Orcapod's rules; a caller who
    wants Polars to infer the types passes ``pl.DataFrame(data)``.

    Pandas ``object`` columns require an explicit ``schema``. With a schema, native
    frame conversion runs before the Arrow schema cast. Polars ``Object`` columns
    use native conversion with or without a schema. For NumPy inputs, supply named
    Arrow table columns to ``ArrowTableSource``.

    Data-tags (ITL-1023): every declared tag column is a data-tag by default,
    also a data column of the same name. ``tag_only_columns`` (keyword-only) names the
    tags kept plain (tag only, not data, as in v0.3); ``True`` keeps all of them plain.

    ``hash_in_key_order`` (keyword-only, ITL-1272): when the source has key columns and
    no ``source_id``, hash its table for the default source id with the rows sorted by
    the key columns, in key order, so the same rows in any order give one default
    source id and one content hash. The rows are presented in the order given either
    way. Off by default: the rows are hashed in the order given. Refused with a
    ``source_id`` or without key columns.
    """

    TAKES_TAG_ONLY_COLUMNS: ClassVar[bool] = True

    # The config type key; also the kind in the kind part of the source id.
    SOURCE_KIND: ClassVar[str] = "data_frame"
    # The version of this kind's implementation, in the kind part (ITL-1425).
    SOURCE_VERSION: ClassVar[int] = 1
    TABLE_IS_ROWS: ClassVar[bool] = True

    def __init__(
        self,
        data: pd.DataFrame
        | pl.DataFrame
        | ArrowStreamExportable
        | ArrowArrayExportable,
        tag_columns: str | Collection[str] = (),
        system_tag_columns: Collection[str] = (),
        source_id: str | None = None,
        schema: pa.Schema | None = None,
        *,
        tag_only_columns: TagOnlyColumns = (),
        record_id_columns: str | Collection[str] | None = None,
        hash_in_key_order: bool = False,
        **kwargs: Any,
    ) -> None:
        # Check eligibility and declarations before the native frame can infer a type.
        _require_data_frame(data)
        if schema is None and isinstance(data, pd.DataFrame):
            _refuse_undeclared_pandas_object_columns(data)

        super().__init__(source_id=source_id, **kwargs)

        arrow_input_schema = None
        # Keep pandas and Polars on their native paths even if they export Arrow.
        # For Arrow inputs, materialize once before Polars drops field metadata.
        if not isinstance(data, (pd.DataFrame, pl.DataFrame)):
            arrow_input = _import_arrow_frame(data)
            if schema is None:
                require_custom_system_tags(arrow_input, system_tag_columns)
            else:
                require_custom_system_tags_values(arrow_input, system_tag_columns)
                require_custom_system_tags(
                    arrow_input, system_tag_columns, schema=schema
                )
            arrow_input_schema = arrow_input.schema
            # Polars rechunks native tables but preserves chunks on exporter inputs.
            df = cast(
                pl.DataFrame,
                pl.from_arrow(arrow_input, rechunk=isinstance(data, pa.Table)),
            )
        else:
            df = pl.DataFrame(data)

        # Convert any Object-dtype columns to Arrow-compatible types.
        object_columns = [c for c in df.columns if df[c].dtype == pl.Object]
        for name in object_columns:
            if name in system_tag_columns:
                raise InputValidationError(
                    f"Custom system-tag column {name!r} has type {pl.Object}. "
                    "Declare a non-nullable string column with no null values "
                    "and convert its values to text first."
                )
        if object_columns:
            logger.info(
                f"Converting {len(object_columns)} object column(s) to Arrow format"
            )
            sub_table = self.data_context.type_converter.python_dicts_to_arrow_table(
                df.select(object_columns).to_dicts()
            )
            df = df.with_columns([pl.from_arrow(c) for c in sub_table])

        tag_columns = _normalize_column_list(tag_columns)

        require_supported_nullable_types(
            polars_data_utils.get_system_columns(df).to_arrow().schema
        )
        df = polars_data_utils.drop_system_columns(df)

        missing = set(tag_columns) - set(df.columns)
        if missing:
            raise ValueError(f"TagProtocol column(s) not found in data: {missing}")

        arrow_table = df.to_arrow()
        if schema is not None:
            require_supported_nullable_types(schema)
            if arrow_input_schema is None:
                require_custom_system_tags_values(arrow_table, system_tag_columns)
                require_custom_system_tags(
                    arrow_table, system_tag_columns, schema=schema
                )
            arrow_table = arrow_table.cast(schema)
        elif arrow_input_schema is not None:
            arrow_table = arrow_utils.restore_schema_nullability(
                arrow_table, arrow_input_schema
            )
        else:
            arrow_table = declare_native_custom_system_tags(
                arrow_table, system_tag_columns
            )
            require_supported_nullable_types(arrow_table.schema)
            # Native frames carry no Arrow nullability declarations.
            inferred = arrow_utils.infer_schema_nullable(
                arrow_table.drop_columns(list(system_tag_columns))
            )
            arrow_table = arrow_utils.restore_schema_nullability(arrow_table, inferred)

        self._key_columns = normalize_record_id_columns(record_id_columns) or ()
        builder = SourceStreamBuilder(self.data_context)
        result = builder.build(
            arrow_table,
            tag_columns=tag_columns,
            data_tags=source_data_tags(tag_columns, tag_only_columns),
            source_name=self._source_name,
            kind_part=self.kind_part(),
            record_id_columns=self._key_columns,
            hash_in_key_order=hash_in_key_order,
            system_tag_columns=system_tag_columns,
        )

        self._stream = result.stream
        self._tag_columns = result.tag_columns
        self._tag_only_columns = tuple(
            c for c in result.tag_columns if c not in result.data_tags
        )
        if self._source_name is None:
            self._source_name = result.source_name

    def to_config(self, db_registry=None) -> dict[str, Any]:
        """Serialize metadata-only config (DataFrame is not serializable)."""
        return {
            "source_type": self.SOURCE_KIND,
            "tag_columns": list(self._tag_columns),
            **self._tag_only_config(),
            **self._source_id_config(),
            **self._identity_config(),
        }

    @classmethod
    def from_config(cls, config: dict[str, Any], db_registry=None) -> DataFrameSource:
        """Not supported — DataFrameSource cannot be reconstructed from config.

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError(
            "DataFrameSource cannot be reconstructed from config — "
            "the original DataFrame is not serializable."
        )
