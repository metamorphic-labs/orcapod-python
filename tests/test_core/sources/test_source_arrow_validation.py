"""Source boundaries validate Arrow fields and reserve the system-tag namespace."""

from __future__ import annotations

import asyncio
import contextlib
import sqlite3
from collections.abc import Collection, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypedDict
from uuid import UUID

import deltalake
import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.csv as pa_csv
import pytest
from arro3.core import Table as ArroTable

import orcapod.sources as public_sources
from orcapod import PipelineJob, function_pod
from orcapod.contexts import get_default_context
from orcapod.contexts.stored import with_data_context
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.sources import (
    ArrowTableSource,
    CachedSource,
    CSVSource,
    DataFrameSource,
    DBTableSource,
    DeltaTableSource,
    DerivedSource,
    DictSource,
    ListSource,
    PollingSource,
    PostgreSQLTableSource,
    SpiralDBTableSource,
    SQLiteTableSource,
    stream_builder,
)
from orcapod.core.sources.source_proxy import SourceProxy
from orcapod.core.streams import ArrowTableStream
from orcapod.databases import (
    DeltaTableDatabase,
    ExtensionAwareDatabase,
    InMemoryArrowDatabase,
)
from orcapod.errors import InputValidationError
from orcapod.operators import DropNulls
from orcapod.protocols.core_protocols import DataProtocol, StreamProtocol, TagProtocol
from orcapod.semantic_types.universal_converter import UniversalTypeConverter
from orcapod.sources import RootSource
from orcapod.system_constants import constants
from orcapod.types import CacheMode, ColumnInfo, Cursor, DataValue, Schema
from orcapod.utils.arrow_utils import (
    normalize_extension_columns,
    normalize_to_large_types,
)
from tests.test_core.sources.test_db_table_source import MockDBConnector
from tests.test_databases import fake_spiral_sdk

if TYPE_CHECKING:
    from polars._typing import FrameInitTypes

TAGS = ("g", "k")
SOURCE_KINDS = {
    "arrow": ArrowTableSource,
    "dict": DictSource,
    "dataframe": DataFrameSource,
    "csv": CSVSource,
    "delta": DeltaTableSource,
    "db": DBTableSource,
    "postgres": PostgreSQLTableSource,
    "spiral": SpiralDBTableSource,
    "sqlite": SQLiteTableSource,
}


class _SourceOptions(TypedDict):
    """Keyword arguments supported by the sources in the validation matrix."""

    tag_columns: Collection[str]
    tag_only_columns: bool | Collection[str]
    source_id: str


class _Connector(MockDBConnector):
    """Mock connector exposing the declared flags of an Arrow table."""

    def __init__(self, table: pa.Table) -> None:
        super().__init__({"rows": table}, {"rows": ["k"]})
        self.table = table

    def get_column_info(self, table_name: str) -> list[ColumnInfo]:
        """Return the database's field declarations."""
        return [
            ColumnInfo(info.name, info.arrow_type, field.nullable)
            for info, field in zip(
                super().get_column_info(table_name),
                self.table.schema,
                strict=True,
            )
        ]


class _PostgreSQLConnector(_Connector):
    """Mock the PostgreSQL connector's location and saved connection settings."""

    def __init__(self, table: pa.Table, dsn: str) -> None:
        super().__init__(table)
        self.dsn = dsn

    def current_location(self) -> tuple[str, int, str, str]:
        """Return the connected server's canonical location."""
        return "localhost", 5432, "test", "public"

    def given_server(self) -> tuple[str, str]:
        """Return the server specified in the connection string."""
        return "localhost", ""

    def to_config(self) -> dict[str, Any]:
        """Return the connection settings read by PostgreSQLTableSource."""
        return {"dsn": self.dsn}


def _source(
    kind: str,
    table: pa.Table,
    path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    tags: Collection[str] = TAGS,
    tag_only_columns: bool | Collection[str] = True,
    **kwargs: Any,
) -> (
    ArrowTableSource
    | DictSource
    | DataFrameSource
    | CSVSource
    | DeltaTableSource
    | DBTableSource
    | SpiralDBTableSource
):
    """Build the named source over the same columns using its regular reader."""
    options: _SourceOptions = {
        "tag_columns": tags,
        "tag_only_columns": tag_only_columns,
        "source_id": "rows",
    }
    if kind == "arrow":
        return ArrowTableSource(table, **options, **kwargs)
    if kind == "dict":
        return DictSource(
            table.to_pylist(), data_schema=table.schema, **options, **kwargs
        )
    if kind == "dataframe":
        return DataFrameSource(
            pl.from_arrow(table), schema=table.schema, **options, **kwargs
        )
    if kind == "csv":
        file = path / "rows.csv"
        pa_csv.write_csv(table, file)
        return CSVSource(str(file), schema=table.schema, **options, **kwargs)
    if kind == "delta":
        deltalake.write_deltalake(path / "delta", table)
        return DeltaTableSource(path / "delta", **options, **kwargs)
    if kind == "sqlite":
        if any(field.metadata for field in table.schema):
            # SQLite cannot store Arrow field metadata. Supply it at the reader boundary.
            monkeypatch.setattr(
                "orcapod.core.sources.sqlite_table_source.SQLiteConnector",
                lambda *_: _Connector(table),
            )
            return SQLiteTableSource(path / "rows.db", "rows", **options, **kwargs)
        file = path / "rows.db"
        types = {pa.string(): "TEXT", pa.int64(): "INTEGER"}
        cols = ", ".join(
            f'"{f.name}" {types[f.type]}' + ("" if f.nullable else " NOT NULL")
            for f in table.schema
        )
        with sqlite3.connect(file) as conn:
            conn.execute(f"CREATE TABLE rows ({cols}, PRIMARY KEY (k))")
            placeholders = ", ".join("?" for _ in table.schema)
            conn.executemany(
                f"INSERT INTO rows VALUES ({placeholders})",
                [tuple(row.values()) for row in table.to_pylist()],
            )
        return SQLiteTableSource(file, "rows", **options, **kwargs)
    if kind == "spiral":
        with fake_spiral_sdk.install(path / "spiral"):
            project = fake_spiral_sdk.ExternalProject("project")
            project.create_table(
                "default.rows", key_schema=pa.schema([table.schema.field("k")])
            ).write(table)
            project.table("default.rows").record(table.schema)
            return SpiralDBTableSource("project", "rows", **options, **kwargs)
    if kind == "postgres":
        monkeypatch.setattr(
            "orcapod.core.sources.postgresql_table_source.PostgreSQLConnector",
            lambda dsn: _PostgreSQLConnector(table, dsn),
        )
        return PostgreSQLTableSource(
            "postgresql://localhost/test", "rows", **options, **kwargs
        )
    assert kind == "db"
    return DBTableSource(_Connector(table), "rows", **options, **kwargs)


def _table(field: pa.Field[Any], values: list[Any]) -> pa.Table:
    """Two tags, two ordinary data columns and two additional columns."""
    schema = pa.schema(
        [
            pa.field("k", pa.int64(), nullable=False),
            pa.field("g", pa.string(), nullable=False),
            pa.field("x", pa.int64(), nullable=False),
            pa.field("y", pa.int64(), nullable=False),
            pa.field("rev", pa.string(), nullable=False),
            field,
        ]
    )
    return pa.Table.from_pylist(
        [
            dict(k=i, g="G", x=2, y=3, rev="r", **{field.name: value})
            for i, value in enumerate(values)
        ],
        schema=schema,
    )


def test_exported_sources_reach_stored_form_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Exercise the validation walker through each public external source."""
    checked: set[str] = set()
    walk = stream_builder._stored_logical_fields  # pyright: ignore[reportPrivateUsage]

    def record(field: pa.Field[Any]) -> Iterator[tuple[str, str]]:
        checked.add(field.name)
        yield from walk(field)

    monkeypatch.setattr(stream_builder, "_stored_logical_fields", record)
    # These have no external Arrow intake. They delegate to a bound source or
    # decode Orcapod's own records (covered by the stored-record round-trip test).
    internal_sources = {RootSource, CachedSource, DerivedSource, SourceProxy}
    kinds = {source: kind for kind, source in SOURCE_KINDS.items()}
    for name in public_sources.__all__:
        source_type: object = getattr(public_sources, name)
        if not isinstance(source_type, type) or not issubclass(source_type, RootSource):
            continue
        if source_type in internal_sources:
            continue
        checked.clear()
        table = pa.table({"k": [1, 2], "g": ["a", "b"], "payload": ["c", "d"]})
        if source_type is ListSource:
            source = ListSource("payload", ["c", "d"])
        elif source_type is PollingSource:
            source = PollingSource(
                _Poll(None, pl.DataFrame(table)),
                ["k"],
                source_id="poll",
                record_id_columns="k",
            )
            assert source.check_for_new_data()
        else:
            assert source_type in kinds, f"Add an intake case for {name}"
            path = tmp_path / name
            path.mkdir()
            with monkeypatch.context() as patches:
                built = _source(kinds[source_type], table, path, patches)
                # Sources may defer validation until they start reading rows.
                _ = built.as_table()
            source = built
        assert type(source) is source_type
        assert "payload" in checked, f"{name} skipped stored-form validation"


def _live_paths() -> pa.Table:
    converter = get_default_context().type_converter
    return converter.python_dicts_to_arrow_table(
        [
            {"path": Path("a"), "other": Path("b")},
            {"path": Path("c"), "other": Path("d")},
        ]
    )


def _stored_paths() -> pa.Table:
    return normalize_extension_columns(_live_paths())


@pytest.mark.parametrize("kind", SOURCE_KINDS)
@pytest.mark.parametrize("name", ["_tag_application", "_tag::application"])
def test_source_refuses_reserved_system_tag_columns(
    kind: str, name: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    table = _table(pa.field(name, pa.string(), nullable=False), ["a", "b"])
    with pytest.raises(InputValidationError, match=rf"{name!r}.*reserved"):
        _source(kind, table, tmp_path, monkeypatch)


@pytest.mark.parametrize("kind", SOURCE_KINDS)
def test_source_constructor_has_no_system_tag_columns_argument(
    kind: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    table = _table(pa.field("extra", pa.string(), nullable=False), ["a", "b"])
    with pytest.raises(TypeError, match="system_tag_columns"):
        _source(kind, table, tmp_path, monkeypatch, system_tag_columns=["extra"])


@pytest.mark.parametrize("kind", SOURCE_KINDS)
@pytest.mark.asyncio
async def test_source_builds_its_provenance_pair(
    kind: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    table = _table(pa.field("extra", pa.string(), nullable=False), ["a", "b"])
    source = _source(kind, table, tmp_path, monkeypatch)
    sync = source.as_table(columns={"system_tags": True})
    batches = pa.Table.from_batches(await source.open_channel().collect())
    names = [
        name
        for name in sync.column_names
        if name.startswith(constants.SYSTEM_TAG_PREFIX)
    ]
    assert len(names) == 2
    source_id = next(
        name for name in names if name.startswith(constants.SYSTEM_TAG_SOURCE_ID_PREFIX)
    )
    record_id = next(
        name for name in names if name.startswith(constants.SYSTEM_TAG_RECORD_ID_PREFIX)
    )
    assert source_id.split("::", 1)[1] == record_id.split("::", 1)[1]
    assert sync[source_id].to_pylist() == [source.source_id] * 2
    assert len(set(sync[record_id].to_pylist())) == 2
    assert batches.select(names).equals(sync.select(names))
    assert "system_tag_columns" not in source.to_config()


@pytest.mark.parametrize("kind", SOURCE_KINDS)
def test_saved_nonempty_system_tag_columns_are_refused(kind: str) -> None:
    with pytest.raises(ValueError, match="system_tag_columns.*extra"):
        SOURCE_KINDS[kind].from_config({"system_tag_columns": ["extra"]})


@pytest.mark.parametrize("kind", ["csv", "delta", "sqlite", "postgres", "spiral"])
@pytest.mark.parametrize("legacy", [False, True])
def test_saved_config_loads_without_system_tags(
    kind: str, legacy: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    table = _table(pa.field("extra", pa.string(), nullable=False), ["a", "b"])
    source = _source(kind, table, tmp_path, monkeypatch)
    config = source.to_config()
    if legacy:
        config["system_tag_columns"] = []
    sdk = (
        fake_spiral_sdk.install(tmp_path / "spiral")
        if kind == "spiral"
        else contextlib.nullcontext()
    )
    with sdk:
        restored = SOURCE_KINDS[kind].from_config(config)
        assert restored.to_config() == source.to_config()
        assert restored.as_table(all_info=True).equals(source.as_table(all_info=True))


@pytest.mark.parametrize("kind", SOURCE_KINDS)
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("role", ["tag", "data", "data-tag"])
def test_sources_refuse_stored_logical_columns(
    kind: str, reverse: bool, role: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = _stored_paths()
    extension_name = "orcapod.path"
    if kind == "delta":
        # Delta's Arrow reader already restores registered extensions.
        extension_name = "test.unregistered.path"
        for index, field in enumerate(paths.schema):
            paths = paths.set_column(
                index,
                field.with_metadata(
                    {
                        b"ARROW:extension:name": extension_name.encode(),
                        b"ARROW:extension:metadata": b'{"version":1}',
                    }
                ),
                paths.column(index),
            )
    table = _table(pa.field("extra", pa.string(), False), ["a", "b"])
    for field in paths.schema:
        table = table.append_column(field, paths[field.name])
    tags = TAGS if role == "data" else (*TAGS, "path", "other")
    if reverse:
        table = table.select(table.column_names[::-1])
        tags = tags[::-1]
    with pytest.raises(InputValidationError) as error:
        _ = _source(
            kind,
            table,
            tmp_path,
            monkeypatch,
            tags=tags,
            tag_only_columns=TAGS if role == "data-tag" else True,
        )
    message = str(error.value)
    assert "'path'" in message and "'other'" in message
    assert extension_name in message
    assert "extension type" in message and "drop the annotation" in message


@dataclass
class StoredPoint:
    x: int


@pytest.mark.parametrize(
    "value",
    [UUID(int=1), StoredPoint(1), {1, 2}, np.array([1, 2])],
    ids=["uuid", "user-class", "native-set", "numpy-array"],
)
def test_arrow_source_refuses_other_stored_logical_types(value: Any) -> None:
    converter = get_default_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_python_class(StoredPoint)
    live = converter.python_dicts_to_arrow_table([{"value": value}])
    stored = normalize_extension_columns(live)
    extension = live.schema.field("value").type
    assert isinstance(extension, pa.ExtensionType)
    with pytest.raises(InputValidationError) as error:
        ArrowTableSource(stored)
    assert "'value'" in str(error.value)
    assert extension.extension_name in str(error.value)


@pytest.mark.parametrize("container", ["list", "struct", "map"])
def test_arrow_source_refuses_nested_stored_logical_types(container: str) -> None:
    path = _stored_paths().schema.field("path")
    if container == "list":
        nested = pa.list_(path)
        value = ["a"]
    elif container == "struct":
        nested = pa.struct([pa.field("items", pa.list_(path))])
        value = {"items": ["a"]}
    else:
        key = path.with_name("key").with_nullable(False)
        item = path.with_name("value")
        nested = pa.map_(key, item)  # pyright: ignore[reportArgumentType]  # PyArrow accepts fields.
        value = [("a", "b")]
    table = pa.Table.from_arrays(
        [pa.array([value], nested)], schema=pa.schema([pa.field("nested", nested)])
    )
    with pytest.raises(InputValidationError) as error:
        ArrowTableSource(table)
    message = str(error.value)
    assert "'nested'" in message and "orcapod.path" in message
    if container == "map":
        assert ".'key'" in message and ".'value'" in message


@pytest.mark.parametrize("declare_schema", [False, True])
def test_dataframe_refuses_stored_form_before_conversion(declare_schema: bool) -> None:
    stored = _stored_paths()
    plain_schema = pa.schema([field.remove_metadata() for field in stored.schema])
    with pytest.raises(InputValidationError, match="orcapod.path"):
        DataFrameSource(stored, schema=plain_schema if declare_schema else None)


@pytest.mark.parametrize("role", ["tag", "data", "data-tag"])
@pytest.mark.parametrize("reverse", [False, True])
def test_live_logical_types_with_annotations_keep_table_hashes_and_rows(
    role: str, reverse: bool
) -> None:
    live = _live_paths()
    stored = normalize_extension_columns(live)
    plain = _table(pa.field("extra", pa.large_string(), False), ["a", "b"])
    plain = plain.cast(
        pa.schema(
            [
                field.with_type(normalize_to_large_types(field.type))
                for field in plain.schema
            ]
        )
    )
    annotated = plain
    for field in live.schema:
        annotated = annotated.append_column(
            stored.schema.field(field.name).with_type(field.type), live[field.name]
        )
        plain = plain.append_column(field, live[field.name])
    tags = TAGS if role == "data" else (*TAGS, "path", "other")
    if reverse:
        annotated = annotated.select(annotated.column_names[::-1])
        plain = plain.select(plain.column_names[::-1])
        tags = tags[::-1]
    tag_only = TAGS if role == "data-tag" else tags
    actual = ArrowTableSource(annotated, tag_columns=tags, tag_only_columns=tag_only)
    expected = ArrowTableSource(plain, tag_columns=tags, tag_only_columns=tag_only)
    assert actual.as_table().equals(annotated, check_metadata=True)
    assert actual.content_hash() == expected.content_hash()
    assert actual.pipeline_hash() == expected.pipeline_hash()

    def paths(tag: TagProtocol, data: DataProtocol) -> tuple[DataValue, DataValue]:
        row = tag if role == "tag" else data
        return row["path"], row["other"]

    async def read() -> list[tuple[DataValue, DataValue]]:
        return [paths(t, d) async for t, d in actual.async_iter_data()]

    assert [paths(t, d) for t, d in actual.iter_data()] == [
        (Path("a"), Path("b")),
        (Path("c"), Path("d")),
    ]
    assert asyncio.run(read()) == [(Path("a"), Path("b")), (Path("c"), Path("d"))]


def test_raw_stream_still_reads_stored_logical_columns_as_storage() -> None:
    stored = _stored_paths()
    stream = ArrowTableStream(stored)
    assert stream.as_table().equals(stored, check_metadata=True)
    assert [(data["path"], data["other"]) for _, data in stream.iter_data()] == [
        ("a", "b"),
        ("c", "d"),
    ]


@function_pod(output_keys=("path", "other"))
def _copy_paths(path: Path, other: Path) -> tuple[Path, Path]:
    """Return both logical columns unchanged."""
    return path, other


@pytest.mark.parametrize("origin", ["cache", "operator", "function"])
def test_library_stored_logical_columns_are_still_decoded(
    origin: str, tmp_path: Path
) -> None:
    live = _live_paths().append_column("g", pa.array(["a", "b"]))
    live = live.append_column("k", pa.array([1, 2]))
    source = ArrowTableSource(live, tag_columns=TAGS, tag_only_columns=True)
    converter = get_default_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    database = ExtensionAwareDatabase(DeltaTableDatabase(tmp_path), converter)
    if origin == "cache":
        cache = source.cached(database)
        cache.as_table()
        reader = CachedSource.from_config(cache.to_config())
    else:
        job = PipelineJob(name="paths", database=database)
        with job:
            if origin == "operator":
                DropNulls(["other", "path"])(source, label="copy")
            else:
                _copy_paths.pod(source, label="copy")
        node = job.nodes["copy"]
        if origin == "operator":
            assert isinstance(node, OperatorJobNode)
            node.attach_databases(pipeline_database=database, cache_mode=CacheMode.LOG)
        else:
            assert isinstance(node, FunctionJobNode)
        job.run()
        records = node.get_all_records()
        assert records is not None
        assert (
            records.select(["path", "other"]).to_pylist()
            == live.select(["path", "other"]).to_pylist()
        )
        reader = node.as_source(
            tags_as_data={"g": "group", "k": "key"}, source_id="copy"
        )
    assert (
        reader.as_table().select(["path", "other"]).to_pylist()
        == live.select(["path", "other"]).to_pylist()
    )

    async def read() -> list[tuple[DataValue, DataValue]]:
        return [
            (data["path"], data["other"]) async for _, data in reader.async_iter_data()
        ]

    expected = [(Path("a"), Path("b")), (Path("c"), Path("d"))]
    assert [(data["path"], data["other"]) for _, data in reader.iter_data()] == expected
    assert asyncio.run(read()) == expected


@pytest.mark.parametrize("kind", [kind for kind in SOURCE_KINDS if kind != "sqlite"])
def test_refuses_arrow_null_from_readers(
    kind: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    column = "unused" if kind == "spiral" else "__unused"
    table = _table(pa.field(column, pa.null()), [None, None])
    with pytest.raises(
        InputValidationError, match=rf"{column!r}.*declare a supported nullable type"
    ):
        _source(kind, table, tmp_path, monkeypatch)


def test_dataframe_schema_can_type_null_values() -> None:
    table = _table(pa.field("extra", pa.null()), [None, None])
    schema = pa.schema(
        [f.with_type(pa.string()) if f.name == "extra" else f for f in table.schema]
    )
    source = DataFrameSource(
        pl.from_arrow(table), schema=schema, tag_columns=TAGS, tag_only_columns=True
    )
    assert source.as_table().schema.field("extra") == pa.field(
        "extra", pa.large_string()
    )


def test_sqlite_sql_null_is_a_value_in_a_typed_column(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    table = _table(pa.field("extra", pa.string()), [None, None])
    source = _source("sqlite", table, tmp_path, monkeypatch)
    assert source.as_table().schema.field("extra") == pa.field(
        "extra", pa.large_string()
    )
    assert source.as_table().column("extra").to_pylist() == [None, None]


def test_list_source_declared_any_does_not_turn_into_a_string() -> None:
    with pytest.raises(
        InputValidationError, match=r"'x'.*declare a supported nullable type"
    ):
        ListSource(
            "x", [None, None], data_schema={"element_index": int, "x": Any | None}
        )


def test_no_declared_type_for_python_none_still_infers_a_string() -> None:
    sources = [
        ListSource("x", [None, None]),
        DictSource([{"x": None, "y": 1}, {"x": None, "y": 2}]),
    ]
    for source in sources:
        assert source.as_table().schema.field("x") == pa.field("x", pa.large_string())


class _Poll:
    """Minimal impl for testing schema validation before the first fetch."""

    def __init__(
        self, schema: Schema | pa.Schema | None, batch: FrameInitTypes
    ) -> None:
        self._schema = schema
        self._batch = batch

    def schema(self) -> Schema | pa.Schema | None:
        """Return the optional schema declaration."""
        return self._schema

    def identity(self) -> str:
        """Return a stable identity for this poll."""
        return "test poll"

    def to_config(self) -> None:
        """This implementation holds a test batch in memory."""

    @classmethod
    def from_config(cls, config: dict[str, Any]) -> _Poll:
        """Reject loading this in-memory implementation."""
        raise NotImplementedError

    async def fetch(
        self, cursor: Cursor[int] | None = None
    ) -> tuple[Cursor[int], FrameInitTypes]:
        """Return the prepared batch on the initial fetch."""
        return Cursor(value=0), self._batch

    async def poll(self, cursor: Cursor[int] | None = None) -> bool:
        """There are no rows after the initial fetch."""
        return cursor is None

    async def close(self) -> None:
        """There is no connection to close."""


@pytest.mark.parametrize("name", ["_tag_application", "_tag::application"])
@pytest.mark.parametrize("arrow", [False, True], ids=["python", "arrow"])
def test_polling_refuses_system_tags_in_the_declared_schema(
    name: str, arrow: bool
) -> None:
    table = pa.table({"k": [1], name: ["a"]})
    schema = table.schema if arrow else Schema({"k": int, name: str})
    with pytest.raises(InputValidationError, match=rf"{name!r}.*reserved"):
        PollingSource(_Poll(schema, table), ["k"], record_id_columns="k")


@pytest.mark.parametrize("values", [[], [[None], []]])
def test_polling_refuses_null_in_declaration_and_batch(values: list[Any]) -> None:
    table = _table(pa.field("__unused", pa.large_list(pa.null())), values)
    batch = pl.from_arrow(table)
    assert isinstance(batch, pl.DataFrame)
    with pytest.raises(
        InputValidationError, match=r"'__unused'.*declare a supported nullable type"
    ):
        PollingSource(
            _Poll(table.schema, batch), TAGS, source_id="poll", record_id_columns="k"
        )
    poll = PollingSource(
        _Poll(None, batch), TAGS, source_id="poll", record_id_columns="k"
    )
    with pytest.raises(
        InputValidationError, match=r"'__unused'.*declare a supported nullable type"
    ):
        poll.check_for_new_data()


@pytest.mark.parametrize("declare_schema", [False, True])
@pytest.mark.parametrize("reverse", [False, True])
def test_polling_refuses_stored_logical_types(
    declare_schema: bool, reverse: bool
) -> None:
    table = _stored_paths().append_column("k", pa.array([1, 2]))
    if reverse:
        table = table.select(table.column_names[::-1])

    def build() -> None:
        poll = PollingSource(
            _Poll(table.schema if declare_schema else None, table),
            ["k"],
            source_id="poll",
            record_id_columns="k",
        )
        poll.check_for_new_data()

    with pytest.raises(InputValidationError) as error:
        build()
    assert "'path'" in str(error.value) and "'other'" in str(error.value)
    assert "orcapod.path" in str(error.value)


@pytest.mark.parametrize("route", ["dataframe", "polling-sync", "polling-async"])
@pytest.mark.parametrize("reverse", [False, True])
def test_plain_schema_cannot_hide_stored_polars_fields(
    route: str, reverse: bool
) -> None:
    """Validate the data's annotations even when the declaration has none."""
    extension_name = "test.polars.stored"
    frame = pl.DataFrame(
        {"k": [1, 2], "path": ["a", "b"], "other": ["c", "d"]}
    ).with_columns(
        pl.col("path", "other").ext.to(pl.Extension(extension_name, pl.String, "{}"))
    )
    if reverse:
        frame = frame.select(frame.columns[::-1])
    incoming = frame.to_arrow().schema
    for name in ("path", "other"):
        field = incoming.field(name)
        assert field.type == pa.large_string()
        assert field.metadata == {
            b"ARROW:extension:name": extension_name.encode(),
            b"ARROW:extension:metadata": b"{}",
        }
    plain_schema = pa.schema([field.remove_metadata() for field in incoming])

    async def read_async(poll: PollingSource[int]) -> None:
        async with contextlib.aclosing(poll.async_iter_data()) as rows:
            _ = await anext(rows)

    with pytest.raises(InputValidationError) as error:
        if route == "dataframe":
            _ = DataFrameSource(frame, schema=plain_schema, tag_columns=["k"])
        else:
            poll = PollingSource(
                _Poll(plain_schema, frame),
                ["k"],
                source_id="poll",
                record_id_columns="k",
            )
            if route == "polling-sync":
                _ = poll.check_for_new_data()
            else:
                asyncio.run(read_async(poll))
    message = str(error.value)
    assert "'other'" in message and "'path'" in message
    assert message.count(extension_name) == 2
    assert "stored form" in message and "drop the annotation" in message


class _UnregisteredExtension(pa.ExtensionType):
    """A live PyArrow extension that has never been registered."""

    def __init__(self) -> None:
        super().__init__(pa.large_string(), "test.source.live")

    def __arrow_ext_serialize__(self) -> bytes:
        return b"{}"

    @classmethod
    def __arrow_ext_deserialize__(
        cls, storage_type: pa.DataType, serialized: bytes
    ) -> _UnregisteredExtension:
        return cls()


def _frame_source(kind: str, data: FrameInitTypes) -> StreamProtocol:
    """Read a frame through the source constructor or a public poll."""
    if kind == "dataframe":
        return DataFrameSource(data, tag_columns=["k"], tag_only_columns=True)
    poll = PollingSource(
        _Poll(None, data), ["k"], source_id="poll", record_id_columns="k"
    )
    poll.check_for_new_data()
    return poll


@pytest.mark.parametrize("kind", ["dataframe", "polling"])
@pytest.mark.parametrize("container", ["table", "batch", "reader"])
def test_frame_sources_accept_live_unregistered_extensions(
    kind: str, container: str
) -> None:
    storage = pa.array(["a", "b"], type=pa.large_string())
    plain = pa.table({"k": [1, 2], "value": storage})
    live = plain.set_column(
        1, "value", pa.ExtensionArray.from_storage(_UnregisteredExtension(), storage)
    )
    assert isinstance(live.schema.field("value").type, pa.BaseExtensionType)
    if container == "table":
        data = live
    elif container == "batch":
        data = live.to_batches()[0]
    else:
        data = live.to_reader()
    actual = _frame_source(kind, data)
    expected = _frame_source(kind, plain)
    actual_table = actual.as_table()
    assert actual_table.equals(expected.as_table())
    assert actual_table.schema.field("value").metadata == (
        {
            b"ARROW:extension:name": b"test.source.live",
            b"ARROW:extension:metadata": b"{}",
        }
        if kind == "dataframe"
        else None
    )
    assert [row["value"] for _, row in actual.iter_data()] == ["a", "b"]


@pytest.mark.parametrize(
    "route", ["arrow", "dataframe", "polling-sync", "polling-async"]
)
@pytest.mark.parametrize("layout", ["top-level", "struct", "list", "map"])
@pytest.mark.parametrize("registered", [False, True], ids=["unregistered", "path"])
@pytest.mark.parametrize("stored", [False, True], ids=["live", "stored"])
def test_native_arrow_logical_fields(
    route: str, layout: str, registered: bool, stored: bool
) -> None:
    """Validate the original field types before any Arrow C import."""
    if registered:
        leaves = _live_paths()
    else:
        ext = _UnregisteredExtension()
        leaves = pa.table(
            {
                name: pa.ExtensionArray.from_storage(
                    ext, pa.array(values, type=pa.large_string())
                )
                for name, values in (("path", ["a", "c"]), ("other", ["b", "d"]))
            }
        )
    if stored:
        leaves = normalize_extension_columns(leaves)
    path, other = leaves.schema
    paths, others = (column.combine_chunks() for column in leaves.columns)
    offsets = pa.array([0, 1, 2], type=pa.int32())
    # All routes validate system columns before discarding them. Use one to
    # exercise the nested guard independently of existing hash and cast limits.
    nested_name = f"{constants.META_PREFIX}logical"
    if layout == "struct":
        array = pa.StructArray.from_arrays([paths, others], fields=[path, other])
        table = pa.table({nested_name: array})
    elif layout == "list":
        array = pa.ListArray.from_arrays(offsets, paths, type=pa.list_(path))
        table = pa.table({nested_name: array})
    elif layout == "map":
        key = path.with_name("key").with_nullable(False)
        item = other.with_name("value")
        map_type = pa.map_(key, item)  # pyright: ignore[reportArgumentType]  # PyArrow accepts fields.
        # PyArrow accepts int32 offsets and an explicit map type.
        array = pa.MapArray.from_arrays(
            offsets,  # pyright: ignore[reportArgumentType]
            paths,
            others,
            type=map_type,  # pyright: ignore[reportArgumentType]
        )
        table = pa.table({nested_name: array})
    else:
        table = leaves
    table = table.append_column("k", pa.array([1, 2]))
    if layout != "top-level":
        table = table.append_column("payload", pa.array([1, 2]))
    name = "path" if layout == "top-level" else "payload"

    async def read_async(poll: PollingSource[int]) -> object:
        async with contextlib.aclosing(poll.async_iter_data()) as rows:
            _, data = await anext(rows)
            return data[name]

    def read(data: FrameInitTypes) -> object:
        if route == "arrow":
            return next(ArrowTableSource(table).iter_data())[1][name]
        if route == "dataframe":
            return next(DataFrameSource(data).iter_data())[1][name]
        poll = PollingSource(
            _Poll(None, data), ["k"], source_id="poll", record_id_columns="k"
        )
        if route == "polling-async":
            return asyncio.run(read_async(poll))
        assert poll.check_for_new_data()
        return next(poll.iter_data())[1][name]

    # A struct exported as an array or a stream can change the field types when
    # imported through the Arrow C interface. Cover both native representations.
    native_inputs: list[FrameInitTypes] = [table]
    if route != "arrow":
        struct = table.to_struct_array()
        native_inputs.extend([struct, struct.chunk(0)])
    for data in native_inputs:
        if stored:
            with pytest.raises(InputValidationError, match="stored form") as error:
                _ = read(data)
            message = str(error.value)
            assert ("orcapod.path" if registered else "test.source.live") in message
            if layout in ("top-level", "struct"):
                assert "'path'" in message and "'other'" in message
            elif layout == "list":
                assert f"{nested_name!r}.'path'" in message
            else:
                assert ".'key'" in message and ".'value'" in message
        else:
            expected = Path("a") if registered else "a"
            assert read(data) == (expected if layout == "top-level" else 1)


@pytest.mark.parametrize(
    "list_kind",
    ["list", "large-list", "fixed-size-list", "list-view", "large-list-view"],
)
def test_stored_field_in_dictionary_value_list(list_kind: str) -> None:
    child = _stored_paths().schema.field("path")
    list_type = {
        "list": pa.list_(child),
        "large-list": pa.large_list(child),
        "fixed-size-list": pa.list_(child, 1),
        "list-view": pa.list_view(child),
        "large-list-view": pa.large_list_view(child),
    }[list_kind]
    # PyArrow permits a nested dictionary value type.
    encoded = pa.dictionary(pa.int8(), list_type)  # pyright: ignore[reportArgumentType]
    schema = pa.schema([pa.field("encoded", encoded)])
    with pytest.raises(InputValidationError, match=r"'encoded'\.'path'.*orcapod.path"):
        stream_builder.require_live_logical_types(schema)


@pytest.mark.parametrize("kind", ["dataframe", "polling"])
def test_frame_sources_refuse_nested_stored_pandas_arrow_fields(kind: str) -> None:
    child = pa.field(
        "item",
        pa.large_string(),
        metadata={b"ARROW:extension:name": b"test.source.stored"},
    )
    nested = pa.array([{"item": "a"}, {"item": "b"}], type=pa.struct([child]))
    table = pa.table({"k": [1, 2], "value": nested})
    frame = table.to_pandas(types_mapper=pd.ArrowDtype)
    with pytest.raises(
        InputValidationError, match=r"'value'\.'item'.*test\.source\.stored"
    ):
        _frame_source(kind, frame)


@pytest.mark.parametrize("kind", ["dataframe", "polling"])
def test_frame_sources_validate_the_arrow_import_of_an_arro3_export(kind: str) -> None:
    stored = _stored_paths().append_column("k", pa.array([1, 2]))
    assert not isinstance(stored.schema.field("path").type, pa.BaseExtensionType)
    exported = ArroTable.from_arrow(stored)
    assert isinstance(
        pa.table(exported).schema.field("path").type, pa.BaseExtensionType
    )
    assert [row["path"] for _, row in _frame_source(kind, exported).iter_data()] == [
        Path("a"),
        Path("c"),
    ]

    field = stored.schema.field("path").with_metadata(
        {b"ARROW:extension:name": b"test.source.stored"}
    )
    exported = ArroTable.from_arrow(stored.set_column(0, field, stored.column("path")))
    imported_field = pa.table(exported).schema.field("path")
    assert imported_field.equals(field, check_metadata=True)
    with pytest.raises(InputValidationError, match=r"'path'.*test\.source\.stored"):
        _frame_source(kind, exported)


def test_a_raw_arrow_table_stream_preserves_nested_null() -> None:
    field = pa.field("extra", pa.large_list(pa.null()))
    table = _table(field, [[None], []])
    assert (
        ArrowTableStream(table, tag_columns=TAGS).as_table().schema.field("extra")
        == field
    )


def test_cached_source_refuses_an_existing_stored_null_column() -> None:
    table = _table(pa.field("extra", pa.string(), nullable=False), ["a", "b"])
    source = ArrowTableSource(
        table, tag_columns=TAGS, tag_only_columns=True, source_id="rows"
    )
    tag_schema, data_schema = source.output_schema()
    proxy = SourceProxy(
        source_id=source.source_id,
        content_hash_str=source.content_hash().to_string(),
        pipeline_hash_str=source.pipeline_hash().to_string(),
        tag_schema=tag_schema,
        data_schema=data_schema,
    )
    database = InMemoryArrowDatabase()
    cached = CachedSource(proxy, cache_database=database)
    raw = source.as_table(columns={"source": True, "system_tags": True})
    raw = raw.append_column("__unused", pa.nulls(2))
    raw = raw.append_column(CachedSource.HASH_COLUMN_NAME, pa.array([b"a", b"b"]))
    database.add_records(
        cached.cache_path,
        with_data_context(raw, source.data_context_key),
        record_id_column=CachedSource.HASH_COLUMN_NAME,
        flush=True,
    )
    with pytest.raises(
        InputValidationError, match=r"'__unused'.*declare a supported nullable type"
    ):
        cached.as_table()


@pytest.mark.parametrize("route", ["table", "rows", "async_rows", "stored"])
def test_reopened_cache_refuses_legacy_system_tag_metadata(
    route: str,
    tmp_path: Path,
) -> None:
    source = ArrowTableSource(
        _table(pa.field("extra", pa.string(), False), ["a", "b"]),
        tag_columns=TAGS,
        tag_only_columns=True,
        source_id="rows",
    )
    cache = source.cached(DeltaTableDatabase(tmp_path))
    columns = {"source": True, "system_tags": True}
    records = source.as_table(columns=columns)
    name = next(
        name
        for name in records.column_names
        if name.startswith(constants.SYSTEM_TAG_SOURCE_ID_PREFIX)
    )
    pos = records.schema.get_field_index(name)
    field = records.schema.field(pos).with_metadata(
        {b"ARROW:extension:name": b"user.opaque"}
    )
    records = records.set_column(pos, field, records.column(pos))
    records = records.append_column(
        CachedSource.HASH_COLUMN_NAME, pa.array([b"a", b"b"])
    )
    DeltaTableDatabase(tmp_path).add_records(
        cache.cache_path,
        with_data_context(records, source.data_context_key),
        record_id_column=CachedSource.HASH_COLUMN_NAME,
        flush=True,
    )
    reopened = CachedSource.from_config(cache.to_config())

    async def consume() -> None:
        _ = [row async for row in reopened.async_iter_data()]

    with pytest.raises(
        InputValidationError,
        match=r"_tag_source_id.*cache.*written.*field metadata.*[Rr]ebuild",
    ):
        if route == "table":
            reopened.as_table(columns=columns)
        elif route == "rows":
            list(reopened.iter_data())
        elif route == "async_rows":
            asyncio.run(consume())
        else:
            reopened.get_all_records()


class _ArrowStreamExporter:
    def __init__(self, table: pa.Table) -> None:
        self.table = table
        self.exports = 0

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        self.exports += 1
        return self.table.__arrow_c_stream__(requested_schema)


class _ArrowArrayExporter:
    def __init__(self, batch: pa.RecordBatch) -> None:
        self.batch = batch
        self.exports = 0

    def __arrow_c_array__(self, requested_schema: Any = None) -> Any:
        self.exports += 1
        return self.batch.__arrow_c_array__(requested_schema)


class _DualArrowExporter(_ArrowArrayExporter):
    def __init__(self, batch: pa.RecordBatch, stream: pa.Table) -> None:
        super().__init__(batch)
        self.stream = stream
        self.stream_exports = 0

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        self.stream_exports += 1
        return self.stream.__arrow_c_stream__(requested_schema)


@pytest.mark.parametrize(
    "route",
    [
        "bind",
        "table",
        "table_with_tags",
        "rows",
        "async_rows",
        "head",
        "head_with_tags",
    ],
)
def test_bound_proxy_refuses_delegated_system_tag_metadata(
    route: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = ArrowTableSource(
        _table(pa.field("extra", pa.string(), False), ["a", "b"]),
        tag_columns=TAGS,
        tag_only_columns=True,
        source_id="rows",
    )
    tags, data = source.output_schema()
    proxy = SourceProxy(
        source.source_id,
        source.content_hash().to_string(),
        source.pipeline_hash().to_string(),
        tags,
        data,
    )
    if route != "bind":
        proxy.bind(source)
    columns = {"system_tags": True}
    table = source.as_table(columns=columns)
    name = next(
        name
        for name in table.column_names
        if name.startswith(constants.SYSTEM_TAG_SOURCE_ID_PREFIX)
    )
    pos = table.schema.get_field_index(name)
    field = table.schema.field(pos).with_metadata({b"owner": b"research"})
    raw = ArrowTableStream._from_derived_table(
        table.set_column(pos, field, table.column(pos)),
        tag_columns=TAGS,
    )
    monkeypatch.setattr(source, "as_table", raw.as_table)
    monkeypatch.setattr(source, "iter_data", raw.iter_data)
    monkeypatch.setattr(source, "head", raw.head)

    async def consume() -> None:
        _ = [row async for row in proxy.async_iter_data()]

    with pytest.raises(
        InputValidationError, match=r"_tag_source_id.*[Rr]emove.*field metadata"
    ):
        if route == "bind":
            proxy.bind(source)
        elif route in ("table", "table_with_tags"):
            proxy.as_table(columns=columns if route == "table_with_tags" else None)
        elif route == "rows":
            list(proxy.iter_data())
        elif route == "async_rows":
            asyncio.run(consume())
        else:
            proxy.head(columns=columns if route == "head_with_tags" else None)


@pytest.mark.parametrize("stored_flag", [False, True])
def test_cached_source_presents_stored_token_fields_as_nullable(
    stored_flag: bool,
) -> None:
    """A cache read presents nullable token fields when its source is unavailable."""
    source = ArrowTableSource(
        _table(pa.field("extra", pa.string(), False), ["a", "b"]),
        tag_columns=TAGS,
        tag_only_columns=True,
        source_id="rows",
    )
    tags, data = source.output_schema()
    proxy = SourceProxy(
        source_id=source.source_id,
        content_hash_str=source.content_hash().to_string(),
        pipeline_hash_str=source.pipeline_hash().to_string(),
        tag_schema=tags,
        data_schema=data,
    )
    database = InMemoryArrowDatabase()
    cache = CachedSource(proxy, cache_database=database)
    columns = {"source": True, "system_tags": True}
    table = source.as_table(columns=columns)
    token = "_source_extra"
    position = table.schema.get_field_index(token)
    table = table.set_column(
        position,
        table.schema.field(position).with_nullable(stored_flag),
        table.column(position),
    )
    table = table.append_column(CachedSource.HASH_COLUMN_NAME, pa.array([b"a", b"b"]))
    database.add_records(
        cache.cache_path,
        with_data_context(table, source.data_context_key),
        record_id_column=CachedSource.HASH_COLUMN_NAME,
        flush=True,
    )
    assert cache.as_table(columns=columns).schema.field(token).nullable
    assert all(
        data.source_info_table().schema.field(token).nullable
        for _, data in cache.iter_data()
    )


@pytest.mark.parametrize("row_count", [0, 2])
def test_derived_source_refuses_stored_null_in_its_direct_table_view(
    row_count: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    table = _table(pa.field("extra", pa.string(), nullable=False), ["a", "b"])
    source = ArrowTableSource(
        table, tag_columns=TAGS, tag_only_columns=True, source_id="rows"
    )
    job = PipelineJob(name="derived", database=InMemoryArrowDatabase())
    with job:
        DropNulls(["x", "y"])(source, label="origin")
    node = job.nodes["origin"]
    stored = (
        source.as_table()
        .slice(0, row_count)
        .append_column("__unused", pa.nulls(row_count))
    )
    monkeypatch.setattr(node, "get_all_records", lambda *args, **kwargs: stored)
    derived = node.as_source()
    with pytest.raises(
        InputValidationError, match=r"'__unused'.*declare a supported nullable type"
    ):
        derived.as_table()


@pytest.mark.parametrize("copy_tags", [False, True])
def test_derived_source_checks_reserved_columns_before_filtering_storage(
    copy_tags: bool,
) -> None:
    class NullMetadataStore(InMemoryArrowDatabase):
        """Inject a reserved Arrow Null column at the database read boundary."""

        def get_all_records(
            self, record_path: tuple[str, ...], *args: Any, **kwargs: Any
        ) -> pa.Table | None:
            """Add a reserved column to the stored operator table."""
            table = super().get_all_records(record_path, *args, **kwargs)
            if table is not None and record_path[-1] == "odb_v3":
                return table.append_column("__raw_missing", pa.nulls(table.num_rows))
            return table

    source = ArrowTableSource(
        _table(pa.field("extra", pa.string(), nullable=False), ["a", "b"]),
        tag_columns=TAGS,
        tag_only_columns=True,
        source_id="rows",
    )
    store = NullMetadataStore()
    job = PipelineJob(name="derived", database=store)
    with job:
        DropNulls(["x", "y"])(source, label="origin")
    node = job.nodes["origin"]
    assert isinstance(node, OperatorJobNode)
    node.attach_databases(pipeline_database=store, cache_mode=CacheMode.LOG)
    job.run()
    derived = (
        node.as_source(tags_as_data={"k": "copied"}, source_id="new")
        if copy_tags
        else node.as_source()
    )
    with pytest.raises(
        InputValidationError,
        match=r"'__raw_missing'.*declare a supported nullable type",
    ):
        derived.as_table()


def test_spiral_validates_reserved_null_in_an_empty_scan_batch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    schema = pa.schema(
        [pa.field("k", pa.string(), False), pa.field("x", pa.int8(), False)]
    )
    table = pa.Table.from_pylist([{"k": "a", "x": 1}], schema)
    with fake_spiral_sdk.install(tmp_path):
        external = fake_spiral_sdk.ExternalProject("project").create_table(
            "default.rows", key_schema=pa.schema([schema.field("k")])
        )
        external.write(table)
        external.record(schema)
        source = SpiralDBTableSource("project", "rows", tag_only_columns=True)
        handle = source._lookup_table()  # pyright: ignore[reportPrivateUsage]  # intercept the scan boundary
        invalid = schema.append(pa.field("__unused", pa.null()))
        batch = pa.RecordBatch.from_arrays(
            [pa.array([], f.type) for f in invalid], schema=invalid
        )
        monkeypatch.setattr(source, "_lookup_table", lambda: handle)
        monkeypatch.setattr(handle, "scan_batches", lambda **kwargs: iter([batch]))
        with pytest.raises(
            InputValidationError, match=r"'__unused'.*declare a supported nullable type"
        ):
            source.as_table()


def test_bound_proxy_keeps_projections_row_order() -> None:
    """Hidden tags used for validation do not become sort keys for the table."""
    source = ArrowTableSource(
        pa.table({"x": [9, 1, 4]}), tag_columns=[], record_id_columns=["x"]
    )
    proxy = SourceProxy(
        source.source_id,
        source.content_hash().to_string(),
        source.pipeline_hash().to_string(),
        *source.output_schema(),
    )
    proxy.bind(source)
    config = {"sort_by_tags": True}
    table = proxy.as_table(columns=config)
    assert table.equals(source.as_table(columns=config), check_metadata=True)
    assert proxy.head(2, columns=config).table.equals(
        table.slice(0, 2), check_metadata=True
    )


def test_dataframe_source_preserves_declared_arrow_data_field() -> None:
    field = pa.field("x", pa.int64(), nullable=True, metadata={b"unit": b"kg"})
    table = pa.Table.from_arrays(
        [pa.array([1], type=pa.int64())], schema=pa.schema([field])
    )
    source = DataFrameSource(table, source_id="declared")
    assert source.as_table().schema.field("x").equals(field, check_metadata=True)


@pytest.mark.parametrize("source_type", [ListSource, SourceProxy])
def test_non_reconstructible_source_refuses_saved_system_tags(
    source_type: type[ListSource] | type[SourceProxy],
) -> None:
    with pytest.raises(ValueError, match=r"system_tag_columns.*rev"):
        source_type.from_config({"system_tag_columns": ["rev"]})


def test_polling_source_refuses_saved_system_tags_before_loading_impl() -> None:
    with pytest.raises(ValueError, match=r"system_tag_columns.*rev"):
        PollingSource.from_config(
            {"system_tag_columns": ["rev"], "impl_module": "nonexistent_poll_impl"}
        )


def test_derived_source_refuses_saved_system_tags_before_loading_origin() -> None:
    with pytest.raises(ValueError, match=r"system_tag_columns.*rev"):
        DerivedSource.from_config({"system_tag_columns": ["rev"], "origin": {}})
