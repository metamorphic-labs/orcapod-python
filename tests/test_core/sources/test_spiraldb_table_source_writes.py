"""Writable table sources through the public API and the keyed SpiralDB fake."""

from __future__ import annotations

import asyncio
import logging
import math
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pytest
from typing_extensions import override

from orcapod.errors import (
    InputValidationError,
    NullInNonNullableColumnError,
    RowIdentifierError,
    TableSchemaError,
)
from orcapod.databases.spiraldb_keyed import connector as keyed
from orcapod.logical_types.builtin_logical_types import LogicalPath
from orcapod.sources import SpiralDBTableSource
from tests.test_databases import fake_spiral_sdk as fake

_PROJECT = "example-project"
_NAME = "parameter_grid"
_KEY = ("family", "setting")
_SCHEMA = pa.schema(
    [
        pa.field("weight", pa.float64(), nullable=False, metadata={b"unit": b"ratio"}),
        pa.field("family", pa.large_string(), nullable=False),
        pa.field("setting", pa.uint16(), nullable=False),
        pa.field("payload", pa.large_binary()),
        pa.field(
            "samples", pa.large_list(pa.field("item", pa.int32(), nullable=False))
        ),
    ],
    metadata={b"purpose": b"parameter grid"},
)


@pytest.fixture
def spiral(tmp_path: Path):
    """Install an isolated fake service."""
    with fake.install(tmp_path):
        yield


def _rows(*values: tuple[str, int, float, bytes | None, list[int] | None]) -> pa.Table:
    return pa.Table.from_pylist(
        [
            dict(zip(("family", "setting", "weight", "payload", "samples"), row))
            for row in values
        ],
        schema=_SCHEMA,
    )


_FIRST = ("base", 2, 1.0, b"base", [1, 2])
_SECOND = ("base", 1, 3.0, None, [3])
_THIRD = ("new", 1, 2.0, b"new", None)


class _InterruptWithBrokenAddNote(KeyboardInterrupt):
    def add_note(self, note: str) -> None:
        raise RuntimeError("cannot add note")


class _StoreErrorWithBrokenAddNote(fake.SpiralError):
    def add_note(self, note: str) -> None:
        raise RuntimeError("cannot add note")


def _create(
    rows: pa.Table | None = None,
    *,
    key: tuple[str, ...] = _KEY,
    schema: pa.Schema | None = _SCHEMA,
    name: str = _NAME,
) -> SpiralDBTableSource:
    if rows is None:
        rows = _rows(_FIRST)
    if schema is None:
        return SpiralDBTableSource.create(_PROJECT, name, primary_key=key, rows=rows)
    return SpiralDBTableSource.create(
        _PROJECT, name, schema=schema, primary_key=key, rows=rows
    )


def _read(**kwargs: Any) -> SpiralDBTableSource:
    return SpiralDBTableSource(_PROJECT, _NAME, **kwargs)


def test_create_rejects_duplicate_declared_key_fields(spiral: None):
    field = _SCHEMA.field("family")
    schema = _SCHEMA.append(field)
    rows = _rows(_FIRST).append_column(field, pa.array(["base"], field.type))

    with pytest.raises(
        InputValidationError, match=r"duplicate column names: \['family'\]"
    ):
        _create(rows, schema=schema)

    with pytest.raises(KeyError):
        fake.ExternalProject(_PROJECT).table(f"default.{_NAME}")


@pytest.mark.parametrize("key", [_KEY, _KEY[::-1]])
@pytest.mark.parametrize(
    "explicit_schema", [True, False], ids=["explicit", "from-rows"]
)
def test_create_persists_ordered_keys_and_schema(
    spiral: None, key: tuple[str, ...], explicit_schema: bool
):
    schema = _SCHEMA if explicit_schema else None
    with (
        _create(_rows(_FIRST, _SECOND), key=key, schema=schema) as source,
        _read() as reopened,
    ):
        assert (
            source.source_id
            == reopened.source_id
            == (f"spiraldb_table_v1:{_PROJECT}.default.{_NAME}@{source.table_id}")
        )
        assert tuple(source.keys()[0]) == key
        assert tuple(reopened.keys()[0]) == key
        found = source.as_table(all_info=True)
        for field in _SCHEMA:
            assert found.schema.field(field.name).equals(field, check_metadata=True)
        record_ids = found.column(
            next(n for n in found.column_names if n.startswith("_tag_record_id::"))
        )
        expected = (
            ['{"family":"base","setting":1}', '{"family":"base","setting":2}']
            if key == _KEY
            else ['{"setting":1,"family":"base"}', '{"setting":2,"family":"base"}']
        )
        assert record_ids.to_pylist() == expected
        assert source.content_hash() == reopened.content_hash()
        assert reopened.as_table(all_info=True).equals(found)
        assert source.insert(_rows(_FIRST).select(_SCHEMA.names[::-1])) == 0
        assert (
            source.insert(_rows(_THIRD).select(["payload", "samples", *key, "weight"]))
            == 1
        )
        assert source.check_for_new_data()
        assert reopened.check_for_new_data()
        updated = source.as_table(all_info=True)
        assert updated.num_rows == 3
        assert reopened.as_table(all_info=True).equals(updated)
        assert updated.filter(
            pc.equal(updated["family"], pa.scalar("base", pa.large_string()))
        ).equals(found, check_metadata=True)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_source_keeps_old_rows_until_each_reader_refreshes(
    spiral: None, asynchronous: bool
):
    async def read_async(source: SpiralDBTableSource) -> list[dict[str, object]]:
        return [
            {**tag.as_dict(all_info=True), **data.as_dict(all_info=True)}
            async for tag, data in source.async_iter_data()
        ]

    def read(source: SpiralDBTableSource) -> list[dict[str, object]]:
        if asynchronous:
            return asyncio.run(read_async(source))
        return [
            {**tag.as_dict(all_info=True), **data.as_dict(all_info=True)}
            for tag, data in source.iter_data()
        ]

    with _create() as writer, _read() as reader:
        identity = writer.source_id, writer.content_hash()
        version = writer.pinned_version
        modified = writer.last_modified, reader.last_modified
        assert writer.insert(_rows(_FIRST, _SECOND, _SECOND)) == 1
        assert writer.pinned_version == reader.pinned_version == version
        assert (writer.last_modified, reader.last_modified) == modified
        assert read(writer) == read(reader)
        assert len(read(writer)) == 1
        for source, before in zip((writer, reader), modified, strict=True):
            assert source.check_for_new_data()
            assert source.pinned_version != version
            assert source.last_modified is not None and before is not None
            assert source.last_modified > before
            assert len(read(source)) == 2
            assert (source.source_id, source.content_hash()) == identity
        assert read(writer) == read(reader)
        modified = writer.last_modified, reader.last_modified
        assert writer.insert(_rows(_FIRST, _SECOND)) == 0
        assert writer.insert(_SCHEMA.empty_table()) == 0
        assert not writer.check_for_new_data()
        assert not reader.check_for_new_data()
        assert (writer.last_modified, reader.last_modified) == modified


def test_conflict_in_store_or_batch_refuses_every_row(spiral: None):
    with _create() as source:
        conflict = ("base", 2, 1.0, b"different", [1, 2])
        with pytest.raises(
            InputValidationError, match="already holds different content"
        ):
            source.insert(_rows(_THIRD, conflict))
        with pytest.raises(
            InputValidationError, match="conflicting rows in the insert"
        ):
            source.insert(_rows(_THIRD, _FIRST, conflict))
        assert not source.check_for_new_data()
        assert source.as_table().num_rows == 1


def test_retries_compare_float_bits_and_nan_payload(spiral: None):
    schema = pa.schema(
        [pa.field("id", pa.int64(), nullable=False), pa.field("val", pa.float64())]
    )

    def table(zero: int, nan: int) -> pa.Table:
        return pa.Table.from_arrays(
            [pa.array([1, 2]), pa.array([zero, nan], pa.uint64()).view(pa.float64())],
            schema=schema,
        )

    rows = table(0, 0x7FF8000000000001)
    with _create(rows, key=("id",), schema=schema) as source:
        assert math.isnan(source.as_table().column("val")[1].as_py())
        assert source.insert(rows) == 0
        for changed in (
            table(1 << 63, 0x7FF8000000000001),
            table(0, 0x7FF8000000000002),
        ):
            with pytest.raises(
                InputValidationError, match="already holds different content"
            ):
                source.insert(changed)
        assert not source.check_for_new_data()


@pytest.mark.parametrize(
    "problem", ["missing", "extra", "duplicate", "type", "flag", "null", "nested null"]
)
def test_bad_schema_never_changes_table(spiral: None, problem: str):
    with _create() as source:
        rows = _rows(_SECOND, _THIRD)
        index = rows.schema.get_field_index("weight")
        field = rows.schema.field(index)
        expected: type[Exception] = InputValidationError
        name = "weight"
        if problem == "missing":
            rows = rows.drop_columns(["weight"])
        elif problem == "extra":
            rows = rows.append_column("unexpected", pa.array([1, 2]))
            name = "unexpected"
        elif problem == "duplicate":
            rows = rows.append_column(field, rows.column(index))
        elif problem == "type":
            rows = rows.set_column(
                index, field.with_type(pa.float32()), pa.array([1, 2], pa.float32())
            )
        elif problem == "flag":
            rows = rows.set_column(index, field.with_nullable(True), rows.column(index))
        elif problem == "null":
            rows = rows.set_column(index, field, pa.array([1.0, None]))
            expected = NullInNonNullableColumnError
        else:
            index = rows.schema.get_field_index("samples")
            field = rows.schema.field(index)
            rows = rows.set_column(index, field, pa.array([[7], [None]], field.type))
            expected = NullInNonNullableColumnError
            name = "samples"
        with pytest.raises(expected, match=name):
            source.insert(rows)
        assert not source.check_for_new_data()
        assert source.as_table().num_rows == 1


def test_create_checks_initial_rows_before_any_store_write(
    spiral: None, monkeypatch: pytest.MonkeyPatch
):
    def refuse(*args: Any, **kwargs: Any) -> Any:
        pytest.fail("SDK create called for an invalid initialization")

    monkeypatch.setattr(fake.FakeProject, "create_keyed_table", refuse)
    with pytest.raises(InputValidationError, match="at least one initial row"):
        _create(_SCHEMA.empty_table())
    with pytest.raises(
        InputValidationError,
        match="primary key column 'payload'.*non-nullable|primary key column 'payload'.*unsupported",
    ):
        _create(key=("payload",))


def test_create_refuses_rows_with_an_arrow_type_different_from_explicit_schema(
    spiral: None,
):
    rows = _rows(_FIRST).set_column(
        _SCHEMA.get_field_index("weight"),
        pa.field("weight", pa.int32(), nullable=False),
        pa.array([1], pa.int32()),
    )
    with pytest.raises(
        InputValidationError,
        match="column 'weight' has Arrow type int32, expected double",
    ):
        _create(rows, schema=_SCHEMA)
    with pytest.raises(KeyError):
        fake.ExternalProject(_PROJECT).table(f"default.{_NAME}")


def test_create_requires_schema_for_python_rows(spiral: None):
    rows: Any = [{"family": "base", "setting": 2, "weight": 1.0}]
    with pytest.raises(TypeError, match="schema is required"):
        SpiralDBTableSource.create(_PROJECT, _NAME, primary_key=_KEY, rows=rows)
    with pytest.raises(KeyError):
        fake.ExternalProject(_PROJECT).table(f"default.{_NAME}")


def test_create_rejects_unhashable_schema_before_create(spiral: None):
    schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("value", pa.map_(pa.string(), pa.int32())),
        ]
    )
    rows = pa.Table.from_pylist([{"id": 1, "value": [("a", 2)]}], schema=schema)
    with pytest.raises((ValueError, InputValidationError), match="(?i)map"):
        _create(rows, schema=schema, key=("id",))
    with pytest.raises(KeyError):
        fake.ExternalProject(_PROJECT).table(f"default.{_NAME}")


def test_create_annotates_failed_final_open(
    spiral: None, monkeypatch: pytest.MonkeyPatch
):
    denied = fake.SpiralError("final open refused by store")

    def refuse(*args: Any, **kwargs: Any) -> Any:
        raise denied

    monkeypatch.setattr(keyed.SpiralDBKeyedConnector, "lookup_table", refuse)
    with pytest.raises(fake.SpiralError, match="final open refused") as caught:
        _create()
    assert caught.value is denied
    table = fake.ExternalProject(_PROJECT).table(f"default.{_NAME}")
    note = " ".join(denied.__notes__)
    assert f"{_PROJECT}/default/{_NAME}" in note
    assert table.table_id in note
    assert "complete schema registry" in note


@pytest.mark.parametrize(
    ("name", "arrow_type", "value", "error", "message"),
    [
        ("bad.name", pa.int32(), 2, fake.SpiralError, "bad.name"),
        (
            "value",
            pa.binary(2),
            b"ok",
            fake.SpiralError,
            "FixedSizeBinary|fixed_size_binary",
        ),
        ("value", pa.decimal32(4, 0), 2, TableSchemaError, "decimal128"),
        ("value\0suffix", pa.int32(), 2, TableSchemaError, "written columns differ"),
    ],
    ids=["dotted-name", "fixed-size-binary", "decimal-widening", "nul-name"],
)
def test_create_rolls_back_refused_seed_or_schema(
    spiral: None,
    name: str,
    arrow_type: pa.DataType,
    value: Any,
    error: type[Exception],
    message: str,
):
    schema = pa.schema(
        [pa.field("id", pa.int32(), nullable=False), pa.field(name, arrow_type)]
    )
    rows = pa.Table.from_pylist([{"id": 1, name: value}], schema=schema)
    with pytest.raises(error, match=message) as caught:
        _create(rows, schema=schema, key=("id",))
    assert "Rolled back creation" in " ".join(caught.value.__notes__)
    with pytest.raises(KeyError):
        fake.ExternalProject(_PROJECT).table(f"default.{_NAME}")
    with _create() as replacement:
        assert replacement.as_table().num_rows == 1


def test_create_rolls_back_with_trailing_slash_service_address(spiral: None):
    schema = pa.schema(
        [pa.field("id", pa.int32(), nullable=False), pa.field("bad.name", pa.int32())]
    )
    rows = pa.Table.from_pylist([{"id": 1, "bad.name": 2}], schema=schema)
    with pytest.raises(fake.SpiralError, match="bad.name") as caught:
        SpiralDBTableSource.create(
            _PROJECT,
            _NAME,
            schema=schema,
            primary_key=("id",),
            rows=rows,
            overrides={"server.url": "https://api.fake.invalid/"},
        )
    assert "Rolled back creation" in " ".join(caught.value.__notes__)
    with pytest.raises(KeyError):
        fake.ExternalProject(_PROJECT).table(f"default.{_NAME}")


@pytest.mark.parametrize(
    "failure_type",
    [
        fake.SpiralError,
        KeyboardInterrupt,
        OSError,
        _StoreErrorWithBrokenAddNote,
    ],
    ids=["sdk-error", "interrupt", "os-error", "broken-add-note"],
)
def test_create_reports_unknown_table_id_after_lost_response(
    spiral: None, monkeypatch: pytest.MonkeyPatch, failure_type: type[BaseException]
):
    lost = failure_type("create response lost")

    def lose_response(
        project: fake.FakeProject,
        dataset: str,
        name: str,
        key_schema: pa.Schema,
        *,
        exist_ok: bool = False,
    ) -> fake.FakeKeyedTable:
        project._create(dataset, name, key_schema, exist_ok=exist_ok)
        raise lost

    monkeypatch.setattr(fake.FakeProject, "create_keyed_table", lose_response)
    with pytest.raises(failure_type) as caught:
        _create()
    assert caught.value is lost
    table = fake.ExternalProject(_PROJECT).table(f"default.{_NAME}")
    note = " ".join(getattr(lost, "__notes__", ()))
    assert f"{_PROJECT}/default/{_NAME}" in note
    assert "table ID is unknown" in note
    assert table.table_id not in note
    assert "verify" in note and "drop" in note


@pytest.mark.parametrize("format_error_type", [KeyboardInterrupt, ValueError])
@pytest.mark.usefixtures("spiral")
def test_create_preserves_errors_when_status_formatting_fails(
    monkeypatch: pytest.MonkeyPatch, format_error_type: type[BaseException]
):
    format_error = format_error_type("cannot format create error")

    class StoreError(fake.SpiralError):
        @override
        def __str__(self) -> str:
            raise format_error

    service_error = StoreError("create response lost")

    def lose_response(
        project: fake.FakeProject,
        dataset: str,
        name: str,
        key_schema: pa.Schema,
        *,
        exist_ok: bool = False,
    ) -> fake.FakeKeyedTable:
        project._create(dataset, name, key_schema, exist_ok=exist_ok)
        raise service_error

    monkeypatch.setattr(fake.FakeProject, "create_keyed_table", lose_response)
    expected = service_error if isinstance(format_error, Exception) else format_error
    with pytest.raises((StoreError, KeyboardInterrupt)) as caught:
        _ = _create()
    assert caught.value is expected
    assert any(
        f"may have created {_PROJECT}/default/{_NAME}, but the table ID is unknown"
        in note
        for note in caught.value.__notes__
    )


@pytest.mark.usefixtures("spiral")
def test_create_propagates_type_error_without_a_note(monkeypatch: pytest.MonkeyPatch):
    error = TypeError("invalid create argument")

    def refuse(*_args: object, **_kwargs: object) -> None:
        raise error

    monkeypatch.setattr(fake.FakeProject, "create_keyed_table", refuse)
    with pytest.raises(TypeError) as caught:
        _ = _create()
    assert caught.value is error
    assert not getattr(error, "__notes__", ())


@pytest.mark.parametrize("interrupt", [KeyboardInterrupt, _InterruptWithBrokenAddNote])
def test_create_rolls_back_after_interrupted_seed_append(
    spiral: None, monkeypatch: pytest.MonkeyPatch, interrupt: type[KeyboardInterrupt]
):
    append = fake.FakeKeyedTable.append
    interrupted = interrupt("seed append interrupted")
    created_ids: list[str] = []

    def commit_then_interrupt(
        table: fake.FakeKeyedTable, rows: pa.Table
    ) -> fake.FakeKeyedTable:
        created_ids.append(append(table, rows).resource_id)
        raise interrupted

    monkeypatch.setattr(fake.FakeKeyedTable, "append", commit_then_interrupt)
    with pytest.raises(KeyboardInterrupt, match="seed append interrupted") as caught:
        _create()

    assert caught.value is interrupted
    (created_id,) = created_ids
    note = " ".join(interrupted.__notes__)
    assert "Rolled back creation" in note
    assert f"{_PROJECT}/default/{_NAME}" in note
    assert created_id in note
    with pytest.raises(KeyError):
        fake.ExternalProject(_PROJECT).table(f"default.{_NAME}")


@pytest.mark.parametrize("seed_error", [fake.SpiralError, KeyboardInterrupt])
@pytest.mark.parametrize(
    "replaced", [False, True], ids=["drop-refused", "table-replaced"]
)
def test_create_reports_failed_rollback_without_dropping_a_replacement(
    spiral: None,
    monkeypatch: pytest.MonkeyPatch,
    replaced: bool,
    seed_error: type[BaseException],
):
    project = fake.ExternalProject(_PROJECT)
    identifier = f"default.{_NAME}"
    denied = seed_error("seed failed")
    created_ids: list[str] = []

    def refuse(table: fake.FakeKeyedTable, rows: pa.Table) -> fake.FakeKeyedTable:
        created_ids.append(table.resource_id)
        if replaced:
            project.drop_table(identifier)
            project.create_table(
                identifier, key_schema=pa.schema([_SCHEMA.field(c) for c in _KEY])
            )
        raise denied

    def refuse_drop(url: str, token: str) -> None:
        if replaced:
            pytest.fail("rollback attempted to drop a replaced table")
        raise fake.SpiralError("drop refused by store")

    monkeypatch.setattr(fake.FakeKeyedTable, "append", refuse)
    monkeypatch.setattr(keyed, "_http_drop_keyed_table", refuse_drop)
    with pytest.raises(seed_error, match="seed failed") as caught:
        _create()
    assert caught.value is denied
    (created_id,) = created_ids
    assert (project.table(identifier).table_id != created_id) == replaced
    note = " ".join(denied.__notes__)
    assert f"{_PROJECT}/default/{_NAME}" in note
    assert created_id in note
    assert "complete schema registry" in note
    assert ("no longer identifies" if replaced else "drop refused by store") in note


@pytest.mark.parametrize("seed_type", [fake.SpiralError, KeyboardInterrupt])
def test_create_preserves_the_first_interrupt_when_rollback_is_interrupted(
    spiral: None, monkeypatch: pytest.MonkeyPatch, seed_type: type[BaseException]
):
    seed_error = seed_type("seed append failed")
    rollback_error = KeyboardInterrupt("rollback interrupted")
    drops: list[str] = []

    def refuse_seed(table: fake.FakeKeyedTable, rows: pa.Table) -> fake.FakeKeyedTable:
        raise seed_error

    def interrupt_drop(url: str, token: str) -> None:
        drops.append(url)
        raise rollback_error

    monkeypatch.setattr(fake.FakeKeyedTable, "append", refuse_seed)
    monkeypatch.setattr(keyed, "_http_drop_keyed_table", interrupt_drop)
    with pytest.raises(KeyboardInterrupt) as caught:
        _create()

    if isinstance(seed_error, Exception):
        assert caught.value is rollback_error
        assert caught.value.__context__ is seed_error
    else:
        assert caught.value is seed_error
        assert "rollback interrupted" in " ".join(caught.value.__notes__)
    (drop_url,) = drops
    held = fake.ExternalProject(_PROJECT).table(f"default.{_NAME}")
    assert drop_url.endswith(f"/{held.table_id}")
    note = " ".join(caught.value.__notes__)
    assert f"{_PROJECT}/default/{_NAME}" in note
    assert held.table_id in note


def test_create_preserves_seed_interrupt_when_rollback_error_cannot_be_printed(
    spiral: None, monkeypatch: pytest.MonkeyPatch
):
    class UnprintableRollbackError(fake.SpiralError):
        def __str__(self) -> str:
            raise ValueError("cannot format rollback error")

    interrupted = _InterruptWithBrokenAddNote("seed append interrupted")

    def interrupt_seed(
        table: fake.FakeKeyedTable, rows: pa.Table
    ) -> fake.FakeKeyedTable:
        raise interrupted

    def refuse_drop(url: str, token: str) -> None:
        raise UnprintableRollbackError()

    monkeypatch.setattr(fake.FakeKeyedTable, "append", interrupt_seed)
    monkeypatch.setattr(keyed, "_http_drop_keyed_table", refuse_drop)
    with pytest.raises(KeyboardInterrupt) as caught:
        _create()

    assert caught.value is interrupted
    held = fake.ExternalProject(_PROJECT).table(f"default.{_NAME}")
    note = " ".join(interrupted.__notes__)
    assert f"{_PROJECT}/default/{_NAME}" in note
    assert held.table_id in note
    assert "Rollback failed: <exception text unavailable>" in note


@pytest.mark.parametrize("seed_type", [fake.SpiralError, KeyboardInterrupt])
@pytest.mark.usefixtures("spiral")
def test_create_preserves_first_interrupt_during_rollback_error_formatting(
    monkeypatch: pytest.MonkeyPatch, seed_type: type[BaseException]
):
    seed_error = seed_type("seed append failed")
    interrupted = KeyboardInterrupt("rollback error formatting interrupted")
    drops: list[str] = []

    class RollbackError(fake.SpiralError):
        @override
        def __str__(self) -> str:
            raise interrupted

    def refuse_seed(
        _table: fake.FakeKeyedTable, _rows: pa.Table
    ) -> fake.FakeKeyedTable:
        raise seed_error

    def refuse_drop(url: str, _token: str) -> None:
        drops.append(url)
        raise RollbackError()

    monkeypatch.setattr(fake.FakeKeyedTable, "append", refuse_seed)
    monkeypatch.setattr(keyed, "_http_drop_keyed_table", refuse_drop)
    with pytest.raises(KeyboardInterrupt) as caught:
        _ = _create()

    assert caught.value is (
        interrupted if isinstance(seed_error, Exception) else seed_error
    )
    held = fake.ExternalProject(_PROJECT).table(f"default.{_NAME}")
    (drop_url,) = drops
    assert drop_url.endswith(f"/{held.table_id}")
    assert held.table_id in " ".join(caught.value.__notes__)


def test_create_is_exclusive_and_keeps_other_schema_records(spiral: None):
    with _create() as source, _create(name="another_grid") as other:
        assert source.as_table().schema.field("weight").metadata == {b"unit": b"ratio"}
        assert other.as_table().schema.field("weight").metadata == {b"unit": b"ratio"}
        with pytest.raises(fake.SpiralError, match="409") as caught:
            _create()
        assert "table ID is unknown" not in " ".join(caught.value.__notes__)
        assert not source.check_for_new_data()
        with _read() as reopened:
            assert reopened.as_table().schema.field("weight").nullable is False


@pytest.mark.parametrize(
    "store_error", [fake.SpiralError, _StoreErrorWithBrokenAddNote]
)
def test_failed_registry_bootstrap_names_the_table_and_blocks_adoption(
    spiral: None, monkeypatch: pytest.MonkeyPatch, store_error: type[fake.SpiralError]
):
    append = fake.FakeKeyedTable.append
    denied = store_error("registry append refused by store")

    def write(table: fake.FakeKeyedTable, rows: pa.Table) -> fake.FakeKeyedTable:
        if "rows_digest" in rows.column_names:
            raise denied
        return append(table, rows)

    monkeypatch.setattr(fake.FakeKeyedTable, "append", write)
    with pytest.raises(fake.SpiralError, match="registry append refused") as caught:
        _create()
    assert caught.value is denied
    project = fake.ExternalProject(_PROJECT)
    seeded = project.table(f"default.{_NAME}")
    note = " ".join(denied.__notes__)
    assert f"{_PROJECT}/default/{_NAME}" in note
    assert seeded.table_id in note
    assert "administrator" in note and "complete schema registry" in note
    with pytest.raises(TableSchemaError, match="no completion marker"):
        _create(name="later_grid")
    with pytest.raises(KeyError):
        project.table("default.later_grid")


@pytest.mark.parametrize(
    ("interrupt", "invalid_notes"),
    [
        pytest.param(KeyboardInterrupt, False, id="standard"),
        pytest.param(_InterruptWithBrokenAddNote, False, id="overridden-add-note"),
        pytest.param(KeyboardInterrupt, True, id="unwritable-notes"),
    ],
)
def test_create_preserves_table_after_interrupted_registry_publication(
    spiral: None,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    interrupt: type[KeyboardInterrupt],
    invalid_notes: bool,
):
    append = fake.FakeKeyedTable.append
    interrupted = interrupt("schema publication interrupted")
    if invalid_notes:
        monkeypatch.setattr(interrupted, "__notes__", None, raising=False)

    def commit_then_interrupt(
        table: fake.FakeKeyedTable, rows: pa.Table
    ) -> fake.FakeKeyedTable:
        written = append(table, rows)
        if "rows_digest" in rows.column_names:
            raise interrupted
        return written

    monkeypatch.setattr(fake.FakeKeyedTable, "append", commit_then_interrupt)
    with pytest.raises(KeyboardInterrupt) as caught:
        _create()

    assert caught.value is interrupted
    with _read() as seeded:
        note = caplog.text if invalid_notes else " ".join(interrupted.__notes__)
        assert f"{_PROJECT}/default/{_NAME}" in note
        assert seeded.table_id in note
        assert "verify which writes committed" in note
        assert seeded.as_table().num_rows == 1


@pytest.mark.parametrize(
    "interrupt_on",
    ["SpiralDB: could not record", "SpiralDB created"],
    ids=["service-note", "recovery-note"],
)
@pytest.mark.usefixtures("spiral")
def test_create_propagates_interrupt_during_registry_failure_logging(
    monkeypatch: pytest.MonkeyPatch, interrupt_on: str
):
    append = fake.FakeKeyedTable.append
    denied = fake.SpiralError("registry append refused")
    monkeypatch.setattr(denied, "__notes__", None, raising=False)
    interrupted = KeyboardInterrupt("registry failure logging interrupted")
    drops: list[str] = []

    class InterruptingHandler(logging.Handler):
        @override
        def emit(self, record: logging.LogRecord) -> None:
            if record.getMessage().startswith(interrupt_on):
                raise interrupted

    def write(table: fake.FakeKeyedTable, rows: pa.Table) -> fake.FakeKeyedTable:
        if "rows_digest" in rows.column_names:
            raise denied
        return append(table, rows)

    def record_drop(url: str, _token: str) -> None:
        drops.append(url)

    monkeypatch.setattr(fake.FakeKeyedTable, "append", write)
    monkeypatch.setattr(keyed, "_http_drop_keyed_table", record_drop)
    logger = logging.getLogger(keyed.__name__)
    handler = InterruptingHandler()
    logger.addHandler(handler)
    try:
        with pytest.raises(KeyboardInterrupt) as caught:
            _ = _create()
    finally:
        logger.removeHandler(handler)
        handler.close()

    assert caught.value is interrupted
    assert not drops
    held = fake.ExternalProject(_PROJECT).table(f"default.{_NAME}")
    assert held.table_id in " ".join(interrupted.__notes__)


def test_asof_before_the_seed_retains_the_existing_schema_check(spiral: None):
    with _create() as source:
        assert source.pinned_version is not None
        with pytest.raises(TableSchemaError, match="columns of version"):
            _read(asof=source.pinned_version - 1)


def test_restricted_and_historical_views_refuse_insert(spiral: None):
    with _create() as source:
        for view in (
            source.where(family="base"),
            _read(limit=1),
            _read(asof=source.pinned_version),
            source.pinned_snapshot(),
        ):
            with view, pytest.raises(InputValidationError, match="unrestricted source"):
                view.insert(_rows(_SECOND))
        assert not source.check_for_new_data()


def test_insert_refuses_custom_record_ids_that_differ_from_the_key(spiral: None):
    with _create() as source, _read(record_id_columns=("family",)) as custom:
        with pytest.raises(
            InputValidationError, match="record IDs based on the primary key"
        ):
            custom.insert(_rows(_SECOND))
        assert not source.check_for_new_data()
        assert custom.as_table().num_rows == 1
        assert source.insert(_rows(_SECOND)) == 1


def test_replaced_table_is_never_written(spiral: None):
    with _create() as source:
        fake.ExternalProject(_PROJECT).drop_table(f"default.{_NAME}")
        with _create(_rows(_SECOND)) as replacement:
            assert source.table_id != replacement.table_id
            with pytest.raises(ValueError, match="now another table"):
                source.insert(_rows(_THIRD))
            assert not replacement.check_for_new_data()


def test_store_permission_error_is_preserved(
    spiral: None, monkeypatch: pytest.MonkeyPatch
):
    with _create() as source:
        denied = fake.SpiralError("permission denied by store")

        def refuse(*args: Any, **kwargs: Any) -> Any:
            raise denied

        monkeypatch.setattr(fake.FakeKeyedTable, "append", refuse)
        with pytest.raises(
            fake.SpiralError, match="permission denied by store"
        ) as caught:
            source.insert(_rows(_SECOND))
        assert caught.value is denied
        assert not source.check_for_new_data()


def test_timestamp_key_and_value_keep_nanosecond_precision(spiral: None):
    timestamp = pa.timestamp("ns")
    schema = pa.schema(
        [pa.field("at", timestamp, nullable=False), pa.field("value", timestamp)]
    )

    def table(key: int, value: int) -> pa.Table:
        return pa.Table.from_arrays(
            [pa.array([key], timestamp), pa.array([value], timestamp)], schema=schema
        )

    # The keyed SDK reads historical timestamp keys but does not create them.
    existing = fake.ExternalProject(_PROJECT).create_table(
        f"default.{_NAME}", key_schema=pa.schema([schema.field("at")])
    )
    existing.write(table(1, 10))
    existing.record(schema)
    with _read() as source:
        assert source.insert(table(2, 10)) == 1
        assert source.insert(table(1, 10)) == 0
        with pytest.raises(
            InputValidationError, match="already holds different content"
        ):
            source.insert(table(1, 11))
        assert source.check_for_new_data()
        assert source.as_table().column("at").cast(pa.int64()).to_pylist() == [1, 2]


def test_insert_rejects_off_midnight_date64_key_by_column_name(spiral: None):
    schema = pa.schema(
        [pa.field("day", pa.date64(), nullable=False), pa.field("value", pa.int32())]
    )

    def table(*counts: int) -> pa.Table:
        return pa.Table.from_arrays(
            [
                pa.array(counts, pa.int64()).view(pa.date64()),
                pa.array(counts, pa.int32()),
            ],
            schema=schema,
        )

    existing = fake.ExternalProject(_PROJECT).create_table(
        f"default.{_NAME}", key_schema=pa.schema([schema.field("day")])
    )
    existing.write(table(0))
    existing.record(schema)
    with _read() as source:
        with pytest.raises(
            RowIdentifierError, match="key column 'day'.*sub-day component"
        ):
            source.insert(table(86_400_000, 86_400_001))
        assert not source.check_for_new_data()


@pytest.mark.parametrize("millis", [1, -1], ids=["epoch-day", "day-before-epoch"])
def test_insert_checks_historical_date64_keys_for_the_entire_day(
    spiral: None, millis: int
):
    schema = pa.schema(
        [pa.field("id", pa.date64(), nullable=False), pa.field("value", pa.int32())]
    )

    def table(key: int, value: int) -> pa.Table:
        return pa.Table.from_arrays(
            [
                pa.array([key], pa.int64()).view(pa.date64()),
                pa.array([value], pa.int32()),
            ],
            schema=schema,
        )

    existing = fake.ExternalProject(_PROJECT).create_table(
        f"default.{_NAME}", key_schema=pa.schema([schema.field("id")])
    )
    existing.write(table(millis, 7))
    existing.record(schema)
    midnight, day = (0, "1970-01-01") if millis > 0 else (-86_400_000, "1969-12-31")
    with _read() as source:
        held = source.as_table(all_info=True)
        record_id = next(
            n for n in held.column_names if n.startswith("_tag_record_id::")
        )
        assert held[record_id].to_pylist() == [f'{{"id":"{day}"}}']
        with pytest.raises(
            InputValidationError, match="already holds different content"
        ):
            source.insert(table(midnight, 8))
        assert source.insert(table(midnight, 7)) == 0
        assert not source.check_for_new_data()
        assert source.as_table(all_info=True).equals(held)


@pytest.mark.parametrize(
    "date_type", [pa.date32(), pa.date64()], ids=["date32", "date64"]
)
def test_insert_date_keys_with_composite_prefix_and_suffix(
    spiral: None, date_type: pa.DataType
):
    schema = pa.schema(
        [
            pa.field("prefix", pa.int32(), nullable=False),
            pa.field("day", date_type, nullable=False),
            pa.field("suffix", pa.int32(), nullable=False),
            pa.field("value", pa.int32()),
        ]
    )
    primary_key = pa.schema([schema.field(c) for c in ("prefix", "day", "suffix")])
    day = 1 if pa.types.is_date32(date_type) else 86_400_000

    def table(*values: tuple[int, int, int, int]) -> pa.Table:
        return pa.Table.from_pylist(
            [dict(zip(schema.names, row, strict=True)) for row in values], schema=schema
        )

    existing = fake.ExternalProject(_PROJECT).create_table(
        f"default.{_NAME}", key_schema=primary_key
    )
    existing.write(table((1, 0, 1, 10), (1, 0, 2, 20), (2, 0, 1, 30)))
    existing.record(schema)
    with _read() as source:
        rows = table((1, 0, 1, 10), (1, 0, 3, 40), (1, day, 1, 50))
        assert source.insert(rows) == 2
        assert source.insert(rows) == 0
        assert source.check_for_new_data()
        assert source.as_table().num_rows == 5


@pytest.mark.parametrize("retry_rows", [1, 1025])
def test_insert_date64_reads_payload_only_for_colliding_keys(
    spiral: None, retry_rows: int
):
    schema = pa.schema(
        [
            pa.field("prefix", pa.int32(), nullable=False),
            pa.field("day", pa.date64(), nullable=False),
            pa.field("suffix", pa.int32(), nullable=False),
            pa.field("payload", pa.large_binary()),
        ]
    )
    key = schema.names[:3]
    size = 4096
    stored = pa.Table.from_arrays(
        [
            pa.array([1] * size, pa.int32()),
            pa.array([1] * size, pa.int64()).view(pa.date64()),
            pa.array(range(size), pa.int32()),
            pa.array([b"payload"] * size, pa.large_binary()),
        ],
        schema=schema,
    )
    existing = fake.ExternalProject(_PROJECT).create_table(
        f"default.{_NAME}", key_schema=pa.schema([schema.field(c) for c in key])
    )
    existing.write(stored)
    existing.record(schema)
    retry = stored.slice(0, retry_rows).set_column(
        1, schema.field("day"), pa.array([0] * retry_rows, pa.date64())
    )
    with _read() as source:
        start = len(fake.count_log)
        assert source.insert(retry) == 0
    scans = [
        record
        for record in fake.count_log[start:]
        if record.identifier == f"default.{_NAME}"
    ]
    assert (
        sum(record.rows_read for record in scans if record.columns == schema.names)
        == retry_rows
    )
    assert [record.rows_read for record in scans if record.columns == key] == [size]


def test_insert_refuses_date64_when_the_store_cannot_scan_days(
    spiral: None, monkeypatch: pytest.MonkeyPatch
):
    schema = pa.schema(
        [pa.field("id", pa.date64(), nullable=False), pa.field("value", pa.int32())]
    )
    rows = pa.Table.from_pylist([{"id": 0, "value": 1}], schema=schema)
    existing = fake.ExternalProject(_PROJECT).create_table(
        f"default.{_NAME}", key_schema=pa.schema([schema.field("id")])
    )
    existing.write(rows)
    existing.record(schema)

    def refuse(*args: Any, **kwargs: Any) -> Any:
        raise fake.SpiralError("unsupported scan")

    with _read() as source:
        monkeypatch.setattr(fake.FakeKeyedTable, "scan", refuse)
        with pytest.raises(
            InputValidationError, match="date64 primary key.*whole calendar day"
        ):
            source.insert(rows)
        assert not source.check_for_new_data()


def test_insert_aligns_nested_struct_fields_with_the_stored_layout(spiral: None):
    struct = pa.struct([("z", pa.int32()), ("a", pa.int32())])
    schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("value", struct),
            pa.field(
                "nested", pa.large_list(pa.struct([("z", struct), ("a", pa.int32())]))
            ),
        ]
    )

    def table(key: int, value: int) -> pa.Table:
        item = {"z": value, "a": 2}
        return pa.Table.from_pylist(
            [{"id": key, "value": item, "nested": [{"z": item, "a": 3}, None]}],
            schema=schema,
        )

    seed = table(1, 5)
    with _create(seed, schema=schema, key=("id",)) as source:
        stored = source.as_table()
        assert stored.schema.field("value").type == pa.struct(
            [("a", pa.int32()), ("z", pa.int32())]
        )
        assert source.insert(seed) == 0
        assert not source.check_for_new_data()
        assert source.insert(table(2, 6)) == 1
        with pytest.raises(
            InputValidationError, match="already holds different content"
        ):
            source.insert(table(1, 7))
        assert source.check_for_new_data()
        assert source.as_table().num_rows == 2


def test_retry_rechecks_the_store_after_a_lost_commit_response(
    spiral: None, monkeypatch: pytest.MonkeyPatch
):
    with _create() as source:
        append = fake.FakeKeyedTable.append

        def commit_then_raise(
            table: fake.FakeKeyedTable, rows: pa.Table
        ) -> fake.FakeKeyedTable:
            append(table, rows)
            raise fake.SpiralError("response lost after commit")

        monkeypatch.setattr(fake.FakeKeyedTable, "append", commit_then_raise)
        with pytest.raises(fake.SpiralError, match="response lost"):
            source.insert(_rows(_SECOND))
        assert source.insert(_rows(_SECOND)) == 0
        assert source.check_for_new_data()
        assert source.as_table().num_rows == 2


@pytest.mark.parametrize(
    "explicit_schema", [True, False], ids=["explicit", "from-rows"]
)
def test_create_normalizes_the_initial_arrow_layout(
    spiral: None, explicit_schema: bool
):
    schema = pa.schema(
        [
            pa.field("id", pa.string(), nullable=False),
            pa.field("payload", pa.binary()),
            pa.field("samples", pa.list_(pa.int32())),
        ]
    )
    rows = pa.Table.from_pylist(
        [{"id": "one", "payload": b"a", "samples": [1]}], schema=schema
    )
    with _create(
        rows, schema=schema if explicit_schema else None, key=("id",)
    ) as source:
        read = source.as_table()
        assert read.schema.types == [
            pa.large_string(),
            pa.large_binary(),
            pa.large_list(pa.int32()),
        ]
        assert source.insert(read) == 0


def test_create_refuses_an_extension_column_before_opening_the_store(
    spiral: None, monkeypatch: pytest.MonkeyPatch
):
    extension = LogicalPath().get_arrow_extension_type()
    schema = pa.schema(
        [pa.field("id", pa.int64(), nullable=False), pa.field("path", extension)]
    )

    values = pa.array(["input"], type=extension.storage_type)
    rows = pa.Table.from_arrays(
        [pa.array([1]), pa.ExtensionArray.from_storage(extension, values)],
        schema=schema,
    )

    def refuse(*args: Any, **kwargs: Any) -> Any:
        pytest.fail("SDK create called for an extension column")

    monkeypatch.setattr(fake.FakeProject, "create_keyed_table", refuse)
    with pytest.raises(InputValidationError, match="column 'path'.*Arrow extension"):
        _create(rows, schema=schema, key=("id",))
