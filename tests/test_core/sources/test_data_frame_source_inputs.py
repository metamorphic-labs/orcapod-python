"""What a ``DataFrameSource`` accepts: data frames only (ITL-1330).

A pandas DataFrame, a Polars DataFrame, or an object exporting an Arrow C stream or a C
array of a struct builds as before. Anything else (a dict, a list, a tuple, a generator,
a string, a NumPy array, a Polars or pandas Series, a Polars LazyFrame) is refused when
the source is built, with a ``TypeError`` that names the type given and the remedy.
"""

from __future__ import annotations

from collections import UserDict
from collections.abc import Callable
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Any, Literal

import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa
import pytest

from orcapod.core.sources import (
    ArrowTableSource,
    DataFrameSource,
    DictSource,
    ListSource,
)
from orcapod.errors import (
    InputValidationError,
    NaiveDatetimeError,
    SubMicrosecondDatetimeError,
)

# ---------------------------------------------------------------------------
# Refused inputs
# ---------------------------------------------------------------------------

_COLUMNS: dict[str, list[Any]] = {
    "g": ["a", "b"],
    "k": [1, 2],
    "x": [1.5, 2.5],
    "y": ["p", "q"],
}
_ROWS = [
    {"g": "a", "k": 1, "x": 1.5, "y": "p"},
    {"g": "b", "k": 2, "x": 2.5, "y": "q"},
]
_SCHEMA = pa.schema(
    [
        pa.field("g", pa.large_string(), nullable=False),
        pa.field("k", pa.int64(), nullable=False),
        pa.field("x", pa.float64(), nullable=False),
        pa.field("y", pa.large_string(), nullable=False),
    ]
)

# name -> (builds the refused input, its type as the error names it, text of its remedy)
REFUSED: dict[str, tuple[Callable[[], Any], str, str]] = {
    "dict_of_lists": (lambda: dict(_COLUMNS), "dict", "DictSource"),
    "empty_dict": (lambda: {}, "dict", "DictSource"),
    "list_of_dicts": (lambda: list(_ROWS), "list", "DictSource"),
    "list_of_tuples": (
        lambda: [("a", 1, 1.5, "p"), ("b", 2, 2.5, "q")],
        "list",
        "ListSource",
    ),
    "list_of_lists": (lambda: [["a", "b"], ["p", "q"]], "list", "ListSource"),
    "empty_list": (lambda: [], "list", "ListSource"),
    "tuple_of_dicts": (lambda: tuple(_ROWS), "tuple", "DictSource"),
    "generator_of_dicts": (lambda: (row for row in _ROWS), "generator", "DictSource"),
    "none": (lambda: None, "NoneType", 'ListSource("value", [data])'),
    "str": (lambda: "abc", "str", 'ListSource("value", [data])'),
    "set": (lambda: {1, 2}, "set", "ListSource"),
    # Typed columns in a Python container are still a Python container.
    "dict_of_numpy_arrays": (
        lambda: {name: np.array(values) for name, values in _COLUMNS.items()},
        "dict",
        "ArrowTableSource",
    ),
    "dict_of_polars_series": (
        lambda: {name: pl.Series(values) for name, values in _COLUMNS.items()},
        "dict",
        "pl.DataFrame(",
    ),
    "dict_of_pandas_series": (
        lambda: {name: pd.Series(values) for name, values in _COLUMNS.items()},
        "dict",
        "pl.DataFrame(",
    ),
    "dict_of_arrow_arrays": (
        lambda: {name: pa.array(values) for name, values in _COLUMNS.items()},
        "dict",
        "pl.DataFrame(",
    ),
    "list_of_polars_series": (
        lambda: [pl.Series(name, values) for name, values in _COLUMNS.items()],
        "list",
        "pl.DataFrame(",
    ),
    "list_of_arrow_record_batches": (
        lambda: pa.Table.from_pydict(_COLUMNS).to_batches(),
        "list",
        "ArrowTableSource",
    ),
    # Not a container of Python values, and not a data frame either.
    "polars_series": (
        lambda: pl.Series("x", [1.5, 2.5]),
        "polars.Series",
        "to_frame()",
    ),
    "polars_struct_series": (
        lambda: pl.DataFrame(_COLUMNS).to_struct("row"),
        "polars.Series",
        "to_frame()",
    ),
    "polars_lazy_frame": (
        lambda: pl.DataFrame(_COLUMNS).lazy(),
        "polars.LazyFrame",
        "collect()",
    ),
    "pandas_series": (
        lambda: pd.Series([1.5, 2.5], name="x"),
        "pandas.Series",
        "to_frame()",
    ),
    "numpy_2d": (
        lambda: np.array([[1, 2], [3, 4]]),
        "numpy.ndarray",
        "ArrowTableSource",
    ),
    "numpy_1d": (lambda: np.array([1, 2]), "numpy.ndarray", "pl.DataFrame("),
    "numpy_structured": (
        lambda: np.array([(1, 1.5), (2, 2.5)], dtype=[("k", "i8"), ("x", "f8")]),
        "numpy.ndarray",
        "pl.DataFrame(",
    ),
}

# Every way the other arguments may accompany the refused input.
ARGUMENTS: dict[str, dict[str, Any]] = {
    "bare": {},
    "tags": {"tag_columns": ["g", "k"]},
    "tags_reversed_tag_only": {"tag_columns": ["k", "g"], "tag_only_columns": True},
    "one_tag_only": {"tag_columns": ["g", "k"], "tag_only_columns": ["k"]},
    "keys": {"tag_columns": ["g", "k"], "record_id_columns": ["k", "g"]},
    "schema": {"schema": _SCHEMA},
    "all": {
        "tag_columns": ["g", "k"],
        "tag_only_columns": True,
        "record_id_columns": ["g", "k"],
        "schema": _SCHEMA,
        "source_id": "named",
    },
    # Arguments that are themselves invalid: the input is refused first.
    "unknown_tag": {"tag_columns": ["missing"]},
    "unknown_key": {"record_id_columns": ["missing"]},
}


@pytest.mark.parametrize(
    ("data", "type_name"),
    [
        (np.array([[1, 2], [3, 4], [5, 6]]), "numpy.ndarray"),
        ([np.array([1, 2]), np.array([3, 4]), np.array([5, 6])], "list"),
        ((np.array([1, 2]), np.array([3, 4])), "tuple"),
        ([np.array([1, 2]), [3, 4]], "list"),
        ([[1, 2], np.array([3, 4])], "list"),
        ((np.array([1, 2]), [3, 4]), "tuple"),
        (([1, 2], np.array([3, 4])), "tuple"),
        ({"x": np.array([1, 2]), "y": np.array([3, 4])}, "dict"),
        (UserDict({"x": np.array([1, 2]), "y": [3, 4]}), "collections.UserDict"),
    ],
    ids=[
        "matrix",
        "list_of_arrays",
        "tuple_of_arrays",
        "list_array_first",
        "list_array_last",
        "tuple_array_first",
        "tuple_array_last",
        "dict_of_arrays",
        "mapping",
    ],
)
def test_numpy_inputs_are_refused_with_a_named_source(
    data: Any, type_name: str
) -> None:
    with pytest.raises(TypeError) as info:
        DataFrameSource(data)
    message = str(info.value)
    assert f"got {type_name}." in message
    assert "named columns" in message
    assert "ArrowTableSource" in message
    assert "pl.DataFrame(" in message
    if isinstance(data, (tuple, list)):
        assert "Sequence item types:" in message
        assert "numpy.ndarray" in message
        assert "DictSource" in message
        if any(isinstance(item, list) for item in data):
            assert "Sequence item types: list, numpy.ndarray." in message
            names = ["x", "y"]
            expected = [{"x": 1, "y": 3}, {"x": 2, "y": 4}]
            arrow_source = ArrowTableSource(
                pa.table(dict(zip(names, data, strict=True)))
            )
            assert arrow_source.as_table().select(names).to_pylist() == expected

            columns = [
                item.tolist() if isinstance(item, np.ndarray) else item for item in data
            ]
            rows = [
                dict(zip(names, row, strict=True)) for row in zip(*columns, strict=True)
            ]
            dict_source = DictSource(rows)
            assert dict_source.as_table().select(names).to_pylist() == expected

            frame_source = DataFrameSource(pl.DataFrame(data, schema=names))
            assert frame_source.as_table().select(names).to_pylist() == expected
    if isinstance(data, (dict, UserDict)):
        assert "row dictionaries" in message
        assert "DictSource" in message


@pytest.mark.parametrize("arguments", list(ARGUMENTS), ids=list(ARGUMENTS))
@pytest.mark.parametrize("kind", list(REFUSED), ids=list(REFUSED))
def test_an_input_that_is_not_a_data_frame_is_refused(
    kind: str, arguments: str
) -> None:
    """The error is a ``TypeError`` naming the type given and its remedy, whatever the
    other arguments are (also invalid ones: the input is refused first)."""
    make, type_name, remedy = REFUSED[kind]
    data = make()

    with pytest.raises(TypeError) as info:
        DataFrameSource(data, **ARGUMENTS[arguments])

    message = str(info.value)
    assert "DataFrameSource accepts a data frame only" in message
    assert f"got {type_name}" in message
    assert remedy in message
    if kind == "dict_of_lists":
        assert "convert the mapping of columns to Python row dictionaries" in message


def test_a_generator_is_refused_without_being_read() -> None:
    """Refusing reads nothing: a generator given by mistake is still whole."""
    rows: Any = (row for row in _ROWS)
    with pytest.raises(TypeError, match="got generator") as info:
        DataFrameSource(rows, tag_columns=["g", "k"])
    assert "DictSource(list(data))" in str(info.value)
    migrated = DictSource(list(rows))
    assert migrated.as_table().select(list(_COLUMNS)).to_pylist() == _ROWS


def test_a_value_iterator_can_migrate_to_list_source() -> None:
    """The value recipe stores the remaining iterator values in order."""
    data: Any = iter([1, 2])
    with pytest.raises(TypeError, match="got list_iterator") as info:
        DataFrameSource(data)
    assert 'ListSource("value", list(data))' in str(info.value)
    migrated = ListSource("value", list(data))
    assert migrated.as_table().select(["value"]).to_pylist() == [
        {"value": 1},
        {"value": 2},
    ]


@pytest.mark.parametrize("container", ["generator", "iterator"])
@pytest.mark.parametrize(
    "array_first", [True, False], ids=["array_first", "array_last"]
)
def test_mixed_row_iterators_can_migrate_to_arrow_table_source(
    container: str, array_first: bool
) -> None:
    """The named migration reads the original iterator and preserves its row layout."""
    rows = [np.array([1, 2]), [3, 4]] if array_first else [[1, 2], np.array([3, 4])]
    data: Any = (row for row in rows) if container == "generator" else iter(rows)
    type_name = "generator" if container == "generator" else "list_iterator"
    with pytest.raises(TypeError, match=rf"got {type_name}\.") as info:
        DataFrameSource(data)

    assert "ArrowTableSource(pl.DataFrame(data).to_arrow())" in str(info.value)
    migrated = ArrowTableSource(pl.DataFrame(data).to_arrow())
    assert migrated.as_table().select(["column_0", "column_1"]).to_pylist() == [
        {"column_0": 1, "column_1": 2},
        {"column_0": 3, "column_1": 4},
    ]


@pytest.mark.parametrize("container", ["list", "tuple", "generator"])
def test_named_polars_series_can_migrate_to_arrow_table_source(container: str) -> None:
    """The named migration keeps the names and values of the original columns."""
    series = [pl.Series("x", [1, 2]), pl.Series("y", [3, 4])]
    containers = {
        "list": series,
        "tuple": tuple(series),
        "generator": (s for s in series),
    }
    data: Any = containers[container]
    with pytest.raises(TypeError, match=rf"got {container}\.") as info:
        DataFrameSource(data)

    assert (
        "ArrowTableSource(pa.table({series.name: series for series in data}))"
        in str(info.value)
    )
    expected = [{"x": 1, "y": 3}, {"x": 2, "y": 4}]
    migrated = ArrowTableSource(pa.table({column.name: column for column in data}))
    assert migrated.as_table().select(["x", "y"]).to_pylist() == expected
    if container != "generator":
        assert "DataFrameSource(pl.DataFrame(data))" in str(info.value)
        frame_source = DataFrameSource(pl.DataFrame(data))
        assert frame_source.as_table().select(["x", "y"]).to_pylist() == expected


@pytest.mark.parametrize(
    ("data", "type_name", "column_type", "expected"),
    [
        (pa.array([1, 2]), "pyarrow.Int64Array", None, [1, 2]),
        (pa.chunked_array([[1], [2]]), "pyarrow.ChunkedArray", None, [1, 2]),
        (
            pa.array(["a", "b"]).dictionary_encode(),
            "pyarrow.DictionaryArray",
            pa.string(),
            ["a", "b"],
        ),
        (pa.nulls(2), "pyarrow.NullArray", pa.int64(), [None, None]),
    ],
    ids=["array", "chunked_array", "dictionary_array", "null_array"],
)
def test_non_struct_arrow_exporters_are_refused_with_a_remedy(
    data: pa.Array[Any] | pa.ChunkedArray[Any],
    type_name: str,
    column_type: pa.DataType | None,
    expected: list[object],
) -> None:
    """Both Arrow export routes give guidance that covers unsupported types."""
    with pytest.raises(
        TypeError, match=rf"got {type_name!s}.*ArrowTableSource"
    ) as info:
        _ = DataFrameSource(data)
    message = str(info.value)
    assert "named columns" in message
    assert "supported column types" in message
    assert "pa.table(" not in message
    column = data if column_type is None else data.cast(column_type)
    migrated = ArrowTableSource(pa.Table.from_arrays([column], names=["x"]))
    assert migrated.as_table().column("x").to_pylist() == expected


@pytest.mark.parametrize(
    ("value", "error"),
    [
        (datetime(2026, 1, 2, 3, 4, 5), NaiveDatetimeError),
        (
            pd.Timestamp("2026-01-02T03:04:05.123456789Z"),
            SubMicrosecondDatetimeError,
        ),
    ],
    ids=["naive", "sub_microsecond"],
)
@pytest.mark.parametrize("shape", ["dict_of_lists", "list_of_dicts"])
def test_the_reported_defect_is_refused_and_its_remedy_follows_the_rule(
    shape: str, value: Any, error: type[Exception]
) -> None:
    """The values of the report: no source is built from them by ``DataFrameSource``, and
    the source the error points to applies the datetime rule to them."""
    rows = [{"id": 1, "v": value, "w": value}, {"id": 2, "v": value, "w": value}]
    data: Any = (
        rows if shape == "list_of_dicts" else {k: [r[k] for r in rows] for k in rows[0]}
    )
    with pytest.raises(TypeError, match="DictSource"):
        DataFrameSource(data, tag_columns=["id"], tag_only_columns=True)
    with pytest.raises(error):
        DictSource(
            rows,
            tag_columns=["id"],
            tag_only_columns=True,
            data_schema={"id": int, "v": datetime, "w": datetime},
        )


# ---------------------------------------------------------------------------
# Supported inputs build as before
# ---------------------------------------------------------------------------


class _ArrowStreamExporter:
    """An object of another library that exports an Arrow C stream."""

    def __init__(self, table: pa.Table) -> None:
        self.table = table

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        return self.table.__arrow_c_stream__(requested_schema)


class _ArrowArrayExporter:
    """An object of another library that exports an Arrow C array of a struct."""

    def __init__(self, batch: pa.RecordBatch) -> None:
        self.batch = batch

    def __arrow_c_array__(self, requested_schema: Any = None) -> Any:
        return self.batch.__arrow_c_array__(requested_schema)


# Two tag columns and two data columns, in two table layouts.
LAYOUTS: dict[str, tuple[str, ...]] = {
    "tags_first": ("g", "k", "x", "y"),
    "mixed": ("y", "k", "x", "g"),
}
# Two declared tag orders, each in the tag-only and the data-tag role (and one of each).
ROLES: dict[str, dict[str, Any]] = {
    "gk_tag_only": {"tag_columns": ["g", "k"], "tag_only_columns": True},
    "kg_tag_only": {"tag_columns": ["k", "g"], "tag_only_columns": True},
    "gk_data_tags": {"tag_columns": ["g", "k"]},
    "kg_data_tags": {"tag_columns": ["k", "g"]},
    "gk_one_of_each": {"tag_columns": ["g", "k"], "tag_only_columns": ["k"]},
}


def _arrow(layout: str) -> pa.Table:
    names = LAYOUTS[layout]
    return pa.table(
        {name: _COLUMNS[name] for name in names},
        schema=pa.schema([_SCHEMA.field(name) for name in names]),
    )


def _batch(layout: str) -> pa.RecordBatch:
    return _arrow(layout).to_batches()[0]


SUPPORTED: dict[str, Callable[[str], Any]] = {
    "polars": lambda layout: pl.DataFrame(
        {name: _COLUMNS[name] for name in LAYOUTS[layout]}
    ),
    "pandas": lambda layout: pd.DataFrame(
        {name: _COLUMNS[name] for name in LAYOUTS[layout]}
    ).astype({"g": "string", "y": "string"}),
    "pandas_arrow": lambda layout: pd.DataFrame(
        {name: _COLUMNS[name] for name in LAYOUTS[layout]}
    ).convert_dtypes(dtype_backend="pyarrow"),
    "arrow_table": _arrow,
    "arrow_record_batch": _batch,
    "arrow_reader": lambda layout: _arrow(layout).to_reader(),
    "arrow_struct_array": lambda layout: _batch(layout).to_struct_array(),
    "c_stream_exporter": lambda layout: _ArrowStreamExporter(_arrow(layout)),
    "c_array_exporter": lambda layout: _ArrowArrayExporter(_batch(layout)),
}

# The default source id, measured before ITL-1330: one value for all supported
# inputs, both layouts and every role (the id hashes the source's table, in no column
# order, and no role enters it), so it pins what each input builds.
DEFAULT_SOURCE_ID = (
    "data_frame_v1:arrow_v1:"
    "000002cbaa91da0d861f3fdd888ca2e07246810db637d95c3768f8eaf58be891669542"
)


@pytest.mark.parametrize("role", list(ROLES), ids=list(ROLES))
@pytest.mark.parametrize("layout", list(LAYOUTS), ids=list(LAYOUTS))
@pytest.mark.parametrize("kind", list(SUPPORTED), ids=list(SUPPORTED))
def test_a_supported_input_builds_as_before(kind: str, layout: str, role: str) -> None:
    """Rows, roles, types and the default source id of every supported input."""
    arguments = ROLES[role]
    source = DataFrameSource(SUPPORTED[kind](layout), **arguments)

    tags = tuple(arguments["tag_columns"])
    tag_only = arguments.get("tag_only_columns", ())
    plain = set(tags) if tag_only is True else set(tag_only)
    data_tags = tuple(name for name in tags if name not in plain)
    others = tuple(name for name in LAYOUTS[layout] if name not in tags)

    tag_keys, data_keys = source.keys()
    assert set(tag_keys) == set(tags)
    assert data_keys == data_tags + others

    table = source.as_table()
    assert table.num_rows == 2
    for name in LAYOUTS[layout]:
        assert table.schema.field(name) == _SCHEMA.field(name)
        assert table.column(name).to_pylist() == _COLUMNS[name]

    assert source.source_id == DEFAULT_SOURCE_ID


@pytest.mark.parametrize("role", list(ROLES), ids=list(ROLES))
@pytest.mark.parametrize("kind", list(SUPPORTED), ids=list(SUPPORTED))
def test_a_supported_input_with_keys_and_a_schema_builds(kind: str, role: str) -> None:
    """With ``record_id_columns`` (two, in two orders) and a ``schema=``, the record ids
    are the keys in key order, whatever the input kind."""
    for keys in (["g", "k"], ["k", "g"]):
        source = DataFrameSource(
            SUPPORTED[kind]("tags_first"),
            schema=_SCHEMA,
            record_id_columns=keys,
            source_id="named",
            **ROLES[role],
        )
        table = source.as_table(columns={"system_tags": True})
        record_ids = next(
            table.column(name).to_pylist()
            for name in table.column_names
            if name.startswith("_tag_record_id")
        )
        rows = [{"g": "a", "k": 1}, {"g": "b", "k": 2}]
        assert record_ids == [
            "{" + ",".join(_json_entry(key, row[key]) for key in keys) + "}"
            for row in rows
        ]
        assert source.source_id == "data_frame_v1:named"


def _json_entry(name: str, value: object) -> str:
    return f'"{name}":"{value}"' if isinstance(value, str) else f'"{name}":{value}'


def _frame_with_object_column(name: str, layout: str) -> tuple[pd.DataFrame, pa.Schema]:
    columns = (*LAYOUTS[layout], "origin", "key")
    fields = [
        *_SCHEMA,
        pa.field("origin", pa.large_string(), nullable=False),
        pa.field("key", pa.int64(), nullable=False),
    ]
    schema = pa.schema(fields)
    frame = pd.DataFrame(
        {**_COLUMNS, "origin": ["left", "right"], "key": [91, 92]}
    ).astype({"g": "string", "y": "string", "origin": "string"})
    return frame.loc[:, list(columns)].astype({name: object}), pa.schema(
        [schema.field(column) for column in columns]
    )


@pytest.mark.parametrize("layout", list(LAYOUTS))
@pytest.mark.parametrize("name", ["g", "k", "x", "y", "origin", "key"])
def test_pandas_object_column_requires_a_schema(layout: str, name: str) -> None:
    """Object columns without a schema are refused in every column role."""
    frame, schema = _frame_with_object_column(name, layout)
    options: dict[str, Any] = {
        "tag_columns": ["g", "k"],
        "tag_only_columns": ["g"],
        "system_tag_columns": ["origin"],
        "record_id_columns": ["key"],
    }
    with pytest.raises(InputValidationError, match=rf"'{name}'.*dtype object") as info:
        DataFrameSource(frame, **options)
    for remedy in ("schema=", "astype('string')", "pd.to_datetime", "DictSource"):
        assert remedy in str(info.value)

    actual = DataFrameSource(frame, schema=schema, **options)
    typed = frame.astype({"g": "string", "y": "string", "origin": "string"})
    for numeric in ("k", "x", "key"):
        typed[numeric] = typed[numeric].astype("float64" if numeric == "x" else "int64")
    expected = DataFrameSource(typed, schema=schema, **options)
    assert actual.as_table(all_info=True).equals(
        expected.as_table(all_info=True), check_metadata=True
    )
    assert actual.source_id == expected.source_id


@pytest.mark.asyncio
@pytest.mark.parametrize("layout", list(LAYOUTS))
@pytest.mark.parametrize("role", [*ROLES, "kg_other_plain"])
@pytest.mark.parametrize("reverse_keys", [False, True])
async def test_several_declared_pandas_object_columns(
    layout: str, role: str, reverse_keys: bool
) -> None:
    """Several object declarations preserve each column role and both row paths."""
    columns = {
        **_COLUMNS,
        "origin": ["left", "right"],
        "revision": ["v1", "v2"],
        "key": [91, 92],
    }
    names = (
        ["origin", *LAYOUTS[layout], "key", "revision"]
        if layout == "tags_first"
        else ["key", "revision", *LAYOUTS[layout], "origin"]
    )
    fields = {
        **{field.name: field for field in _SCHEMA},
        "origin": pa.field("origin", pa.large_string(), nullable=False),
        "revision": pa.field("revision", pa.large_string(), nullable=False),
        "key": pa.field("key", pa.int64(), nullable=False),
    }
    schema = pa.schema([fields[name] for name in names])
    typed = pd.DataFrame({name: columns[name] for name in names}).astype(
        {name: "string" for name in ("g", "y", "origin", "revision")}
    )
    keys = ["g", "key"]
    system_tags = ["origin", "revision"]
    if reverse_keys:
        keys.reverse()
        system_tags.reverse()
    options = ROLES.get(role, {"tag_columns": ["k", "g"], "tag_only_columns": ["g"]})
    kwargs: dict[str, Any] = {
        **options,
        "schema": schema,
        "system_tag_columns": system_tags,
        "record_id_columns": keys,
    }
    actual = DataFrameSource(typed.astype(object), **kwargs)
    expected = DataFrameSource(typed, **kwargs)
    assert actual.keys() == expected.keys()
    table = actual.as_table(all_info=True)
    assert table.equals(expected.as_table(all_info=True), check_metadata=True)
    assert actual.source_id == expected.source_id
    assert actual.content_hash() == expected.content_hash()
    assert actual.pipeline_hash() == expected.pipeline_hash()

    def row_signature(tag: Any, row: Any) -> tuple[dict[str, Any], str]:
        return dict(tag.system_tags()), row.content_hash()

    sync_rows = [row_signature(tag, row) for tag, row in actual.iter_data()]
    async_rows = [
        row_signature(tag, row) async for tag, row in actual.async_iter_data()
    ]
    assert (
        sync_rows
        == async_rows
        == [row_signature(tag, row) for tag, row in expected.iter_data()]
    )
    assert [(tags["_tag_origin"], tags["_tag_revision"]) for tags, _ in sync_rows] == [
        ("left", "v1"),
        ("right", "v2"),
    ]
    record_ids = next(
        table.column(name).to_pylist()
        for name in table.column_names
        if name.startswith("_tag_record_id")
    )
    assert record_ids == [
        "{" + ",".join(_json_entry(key, columns[key][index]) for key in keys) + "}"
        for index in range(2)
    ]


@pytest.mark.parametrize(
    "frame",
    [
        pd.DataFrame({"x": [1, 2], "_note": pd.Series(["a", "b"], dtype=object)}),
        pl.DataFrame({"x": [1, 2], "_note": pl.Series(["a", "b"], dtype=pl.Object)}),
    ],
    ids=["pandas", "polars"],
)
def test_schema_ignores_auxiliary_object_column(
    frame: pd.DataFrame | pl.DataFrame,
) -> None:
    schema = pa.schema([("x", pa.int64())])
    actual = DataFrameSource(frame, schema=schema)
    expected = DataFrameSource(pl.DataFrame({"x": [1, 2]}), schema=schema)
    assert actual.as_table().schema == schema
    assert actual.as_table().to_pylist() == [{"x": 1}, {"x": 2}]
    assert actual.source_id == expected.source_id
    assert actual.content_hash() == expected.content_hash()
    assert actual.pipeline_hash() == expected.pipeline_hash()


def test_polars_object_column_without_schema_keeps_native_conversion() -> None:
    frame = pl.DataFrame({"x": pl.Series([1, 2], dtype=pl.Object)})
    actual = DataFrameSource(frame)
    expected = DataFrameSource(pl.DataFrame({"x": [1, 2]}))
    assert actual.as_table().schema == pa.schema(
        [pa.field("x", pa.int64(), nullable=False)]
    )
    assert actual.as_table().to_pylist() == [{"x": 1}, {"x": 2}]
    assert actual.source_id == expected.source_id
    assert actual.content_hash() == expected.content_hash()
    assert actual.pipeline_hash() == expected.pipeline_hash()


def test_pandas_all_none_object_column_requires_a_nullable_type() -> None:
    frame = pd.DataFrame({"missing": pd.Series([None, None], dtype=object)})
    with pytest.raises(InputValidationError, match=r"'missing'.*dtype object"):
        DataFrameSource(frame)
    with pytest.raises(ValueError, match=r"'missing'.*null values.*non-nullable"):
        DataFrameSource(
            frame, schema=pa.schema([pa.field("missing", pa.int64(), nullable=False)])
        )
    source = DataFrameSource(frame, schema=pa.schema([("missing", pa.int64())]))
    assert (
        source.as_table()
        .column("missing")
        .equals(pa.chunked_array([[None, None]], type=pa.int64()))
    )


@pytest.mark.parametrize("missing", [None, float("nan"), pd.NA, pd.NaT])
@pytest.mark.parametrize(
    ("kind", "value"),
    [
        (pa.int64(), 1),
        (pa.float32(), 1.5),
        (pa.float64(), 1.5),
        (pa.string(), "abc"),
        (pa.bool_(), True),
        (pa.binary(), b"abc"),
        (pa.decimal128(10, 2), Decimal("1.25")),
        (pa.date32(), date(2026, 1, 2)),
        (pa.time64("ns"), time(3, 4, 5)),
        (pa.timestamp("ns", tz="UTC"), pd.Timestamp("2026-01-02T03:04:05Z")),
        (pa.duration("ns"), timedelta(seconds=1)),
    ],
)
@pytest.mark.parametrize("shape", ["scalar", "list", "fixed_list", "struct"])
def test_declared_pandas_object_columns_convert_missing_values_to_nulls(
    shape: str, kind: pa.DataType, value: Any, missing: Any
) -> None:
    """The declared field determines storage for pandas missing values at each depth."""
    if shape == "list":
        kind = pa.list_(kind)
        values = [[value, missing], []]
        expected = [[value, None], []]
    elif shape == "fixed_list":
        kind = pa.list_(kind, 2)
        values = [[value, missing], [value, value]]
        expected = [[value, None], [value, value]]
    elif shape == "struct":
        kind = pa.struct([("a", kind), ("b", kind)])
        values = [{"a": value, "b": missing}, {"a": value, "b": value}]
        expected = [{"a": value, "b": None}, {"a": value, "b": value}]
    else:
        values = [value, missing]
        expected = [value, None]
    schema = pa.schema([("x", kind)])
    frame = pd.DataFrame({"x": pd.Series(values, dtype=object)})
    actual = DataFrameSource(frame, schema=schema)
    expected_frame = pd.DataFrame({"x": pd.Series(expected, dtype=object)})
    clean = DataFrameSource(expected_frame, schema=schema)
    assert actual.as_table(all_info=True).equals(clean.as_table(all_info=True))
    assert actual.as_table().column("x").to_pylist() == expected
    assert actual.source_id == clean.source_id
    assert actual.content_hash() == clean.content_hash()
    assert actual.pipeline_hash() == clean.pipeline_hash()


@pytest.mark.parametrize(
    ("field", "values"),
    [
        (pa.field("x", pa.float64(), nullable=False), [1.5, float("nan")]),
        (
            pa.field("x", pa.list_(pa.field("item", pa.int64(), nullable=False))),
            [[1], [pd.NA]],
        ),
    ],
)
def test_declared_pandas_missing_values_require_nullable_fields(
    field: pa.Field[Any], values: list[Any]
) -> None:
    """A missing value must fail even when it can convert to a null."""
    frame = pd.DataFrame({"x": pd.Series(values, dtype=object)})
    with pytest.raises(ValueError, match=r"'x['/].*(?:non-nullable|Non-nullable)"):
        DataFrameSource(frame, schema=pa.schema([field]))


@pytest.mark.parametrize("zone", [None, "UTC"])
def test_pandas_typed_timestamps_keep_nanoseconds(zone: Any) -> None:
    first = pd.Timestamp("2026-01-02T03:04:05.123456000", tz=zone)
    second = pd.Timestamp("2026-01-02T03:04:05.123456789", tz=zone)
    frame = pd.DataFrame({"when": pd.Series([first, second])})
    schema = pa.schema([("when", pa.timestamp("ns", tz=zone))])
    column = DataFrameSource(frame, schema=schema).as_table()["when"]
    assert column.type == schema.field("when").type
    assert column.cast(pa.int64()).to_pylist() == [first.value, second.value]

    with pytest.raises(pa.ArrowInvalid, match="would lose data"):
        DataFrameSource(
            frame, schema=pa.schema([("when", pa.timestamp("us", tz=zone))])
        )


@pytest.mark.parametrize("unit", ["ns", "us"])
def test_pandas_declared_object_timestamp_uses_native_precision(
    unit: Literal["ns", "us"],
) -> None:
    stamp = pd.Timestamp("2026-01-02T03:04:05.123456789Z")
    frame = pd.DataFrame({"when": pd.Series([stamp], dtype=object)})
    schema = pa.schema([("when", pa.timestamp(unit, tz="UTC"))])
    column = DataFrameSource(frame, schema=schema).as_table()["when"]
    assert column.type == schema.field("when").type
    microseconds = stamp.value // 1000
    assert column.cast(pa.int64()).to_pylist() == [
        microseconds * 1000 if unit == "ns" else microseconds
    ]


def test_pandas_declared_object_duration_uses_native_precision() -> None:
    duration = pd.Timedelta(123456789, unit="ns")
    frame = pd.DataFrame({"x": pd.Series([duration], dtype=object)})
    schema = pa.schema([("x", pa.duration("ns"))])
    column = DataFrameSource(frame, schema=schema).as_table()["x"]
    assert column.cast(pa.int64()).to_pylist() == [123456000]


@pytest.mark.parametrize(
    ("kind", "values", "error"),
    [
        (pa.int64(), [1.5], pa.ArrowInvalid),
        (pa.int64(), ["word"], pa.ArrowInvalid),
        (pa.string(), [b"\xff"], pa.ArrowInvalid),
        (pa.float64(), [2**53 + 1], pa.ArrowInvalid),
        (pa.decimal128(12, 2), [1], pa.ArrowInvalid),
        (pa.time64("ns"), [None], pa.ArrowNotImplementedError),
        (pa.duration("ns"), [None], pa.ArrowNotImplementedError),
        (pa.float16(), [True], pa.ArrowNotImplementedError),
    ],
)
def test_declared_pandas_object_columns_keep_native_cast_errors(
    kind: pa.DataType, values: list[Any], error: type[Exception]
) -> None:
    frame = pd.DataFrame({"x": pd.Series(values, dtype=object)})
    with pytest.raises(error):
        DataFrameSource(frame, schema=pa.schema([("x", kind)]))


@pytest.mark.parametrize(
    ("kind", "values", "expected"),
    [
        (pa.float16(), [np.float32(1.5), np.float32(2.25)], [1.5, 2.25]),
        (pa.list_(pa.float16()), [[np.float32(1.5)]], [[1.5]]),
        (
            pa.struct([("item", pa.float16())]),
            [{"item": np.float32(1.5)}],
            [{"item": 1.5}],
        ),
        (pa.int64(), [True, False], [1, 0]),
        (pa.int64(), ["13"], [13]),
        (pa.string(), [b"ab"], ["ab"]),
        (pa.binary(), ["ab"], [b"ab"]),
        (
            pa.timestamp("ns", "UTC"),
            [pd.Timestamp("2026-01-02T03:04:05")],
            [pd.Timestamp("2026-01-02T03:04:05Z")],
        ),
        (pa.struct([("item", pa.int64())]), [{"item": 1, "extra": 2}], [{"item": 1}]),
        (
            pa.struct([("item", pa.bool_())]),
            [{"item": np.float32("nan")}],
            [{"item": True}],
        ),
    ],
)
def test_declared_pandas_object_columns_use_native_frame_conversion(
    kind: pa.DataType, values: list[Any], expected: list[Any]
) -> None:
    """Keep the schema casts that the native frame path already supported."""
    frame = pd.DataFrame({"x": pd.Series(values, dtype=object)})
    column = DataFrameSource(frame, schema=pa.schema([("x", kind)])).as_table()["x"]
    assert column.to_pylist() == expected


@pytest.mark.parametrize(
    ("kind", "values"),
    [
        (pa.float16(), [np.float32("nan")]),
        (pa.list_(pa.float16()), [[np.float32("nan")]]),
        (pa.list_(pa.float16(), 1), [[np.float32("nan")]]),
        (pa.struct([("item", pa.float16())]), [{"item": np.float32("nan")}]),
    ],
)
def test_declared_float16_keeps_numpy_float32_nan(
    kind: pa.DataType, values: list[Any]
) -> None:
    """The native conversion carries these NumPy NaNs through the schema cast."""
    frame = pd.DataFrame({"x": pd.Series(values, dtype=object)})
    column = DataFrameSource(frame, schema=pa.schema([("x", kind)])).as_table()["x"]
    value = column[0].as_py()
    if isinstance(value, list):
        value = value[0]
    elif isinstance(value, dict):
        value = value["item"]
    assert np.isnan(value)


@pytest.mark.parametrize("with_schema", [False, True])
def test_pandas_categorical_keeps_native_conversion(with_schema: bool) -> None:
    frame = pd.DataFrame(
        {"x": pd.Categorical([1, 2], categories=pd.Index([1, 2], dtype=object))}
    )
    schema = pa.schema([("x", pa.int64())]) if with_schema else None
    column = DataFrameSource(frame, schema=schema).as_table()["x"]
    assert column.type == pa.int64()
    assert column.to_pylist() == [1, 2]


def test_declared_polars_object_column_keeps_native_conversion() -> None:
    frame = pl.DataFrame({"x": pl.Series([1, 2], dtype=pl.Object)})
    source = DataFrameSource(frame, schema=pa.schema([("x", pa.string())]))
    assert source.as_table()["x"].to_pylist() == ["1", "2"]


def test_declared_pandas_string_categorical_cast_decodes_dictionary() -> None:
    frame = pd.DataFrame({"x": pd.Categorical(["a", "b"])})
    with pytest.raises(InputValidationError, match="dictionary-encoded columns"):
        DataFrameSource(frame)
    source = DataFrameSource(frame, schema=pa.schema([("x", pa.string())]))
    assert source.as_table()["x"].to_pylist() == ["a", "b"]


def test_declared_polars_object_custom_system_tag_is_refused() -> None:
    frame = pl.DataFrame({"origin": pl.Series(["left", "right"], dtype=pl.Object)})
    schema = pa.schema([pa.field("origin", pa.large_string(), nullable=False)])
    with pytest.raises(
        InputValidationError, match=r"Custom system-tag column 'origin'"
    ):
        DataFrameSource(frame, schema=schema, system_tag_columns=["origin"])
