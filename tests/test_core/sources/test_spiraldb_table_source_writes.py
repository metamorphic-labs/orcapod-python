"""Writable table sources through the public API and the keyed SpiralDB fake."""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod.errors import (
    InputValidationError,
    NullInNonNullableColumnError,
    RowIdentifierError,
    TableSchemaError,
)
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


def _create(
    rows: pa.Table | None = None,
    *,
    key: tuple[str, ...] = _KEY,
    schema: pa.Schema = _SCHEMA,
    name: str = _NAME,
) -> SpiralDBTableSource:
    return SpiralDBTableSource.create(
        _PROJECT,
        name,
        schema=schema,
        primary_key=key,
        rows=_rows(_FIRST) if rows is None else rows,
    )


def _read(**kwargs: Any) -> SpiralDBTableSource:
    return SpiralDBTableSource(_PROJECT, _NAME, **kwargs)


@pytest.mark.parametrize("key", [_KEY, _KEY[::-1]])
def test_create_persists_ordered_keys_and_schema(spiral: None, key: tuple[str, ...]):
    with _create(_rows(_FIRST, _SECOND), key=key) as source, _read() as reopened:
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
        assert source.insert(_rows(_FIRST)) == 0
        assert source.insert(_rows(_THIRD)) == 1
        assert source.check_for_new_data()
        assert source.as_table().num_rows == 3


def test_source_keeps_old_rows_until_each_reader_refreshes(spiral: None):
    with _create() as writer, _read() as reader:
        identity = writer.source_id, writer.content_hash()
        version = writer.pinned_version
        modified = writer.last_modified, reader.last_modified
        assert writer.insert(_rows(_FIRST, _SECOND, _SECOND)) == 1
        assert writer.pinned_version == reader.pinned_version == version
        assert (writer.last_modified, reader.last_modified) == modified
        assert writer.as_table().num_rows == reader.as_table().num_rows == 1
        for source, before in zip((writer, reader), modified, strict=True):
            assert source.check_for_new_data()
            assert source.pinned_version != version
            assert source.last_modified is not None and before is not None
            assert source.last_modified > before
            assert source.as_table().num_rows == 2
            assert (source.source_id, source.content_hash()) == identity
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
    with pytest.raises(InputValidationError, match="column 'weight'"):
        _create(
            _rows(_FIRST)
            .drop_columns(["weight"])
            .append_column("weight", pa.array([1], pa.int32()))
        )
    with pytest.raises(
        InputValidationError,
        match="primary key column 'payload'.*non-nullable|primary key column 'payload'.*unsupported",
    ):
        _create(key=("payload",))


def test_create_is_exclusive_and_keeps_other_schema_records(spiral: None):
    with _create() as source, _create(name="another_grid") as other:
        assert source.as_table().schema.field("weight").metadata == {b"unit": b"ratio"}
        assert other.as_table().schema.field("weight").metadata == {b"unit": b"ratio"}
        with pytest.raises(fake.SpiralError, match="409"):
            _create()
        assert not source.check_for_new_data()
        with _read() as reopened:
            assert reopened.as_table().schema.field("weight").nullable is False


def test_failed_registry_bootstrap_names_the_table_and_blocks_adoption(
    spiral: None, monkeypatch: pytest.MonkeyPatch
):
    append = fake.FakeKeyedTable.append
    denied = fake.SpiralError("registry append refused by store")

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


def test_create_normalizes_the_initial_arrow_layout(spiral: None):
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
    with _create(rows, schema=schema, key=("id",)) as source:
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
