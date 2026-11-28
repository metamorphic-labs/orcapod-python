"""Write conflicts are checked when rows are added (ITL-1386, ITL-1487)."""

from enum import Enum
from pathlib import Path
from sqlite3 import IntegrityError
from typing import Any, cast

import pyarrow as pa
import pytest
from typing_extensions import override

from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    InMemoryArrowDatabase,
    SQLiteConnector,
)
from tests.test_databases.test_connector_arrow_database import MockDBConnector

PATH = ("records",)


class _RecordKey(Enum):
    FIRST = 1
    SECOND = 2


class _RecordKeyScalar(pa.ExtensionScalar):
    @override
    def as_py(self, **kwargs: object) -> _RecordKey | None:
        """Decode the stored integer to a distinct Python value."""
        value = cast("pa.Int64Scalar | None", self.value)
        return None if value is None else _RecordKey(value.as_py())


class _RecordKeyType(pa.ExtensionType):
    def __init__(self) -> None:
        super().__init__(pa.int64(), "orcapod.tests.write_conflicts.record_key")

    @override
    def __arrow_ext_serialize__(self) -> bytes:
        return b""

    @classmethod
    @override
    def __arrow_ext_deserialize__(
        cls, storage_type: pa.DataType, serialized: bytes
    ) -> "_RecordKeyType":
        return cls()

    @override
    def __arrow_ext_scalar_class__(self) -> type[_RecordKeyScalar]:
        return _RecordKeyScalar


@pytest.mark.parametrize("encoding", ["extension", "dictionary", "plain"])
@pytest.mark.parametrize("handle", ["pending", "writer", "reopened"])
def test_delta_strict_add_compares_id_storage(
    tmp_path: Path, encoding: str, handle: str
) -> None:
    """Strict writes check IDs even if a reader sees different Arrow encodings."""
    writer = DeltaTableDatabase(tmp_path)
    extension = _RecordKeyType()

    def rows(
        key: _RecordKey, label: str, *, reverse_dictionary: bool = False
    ) -> pa.Table:
        storage = pa.array([key.value], type=pa.int64())
        if encoding == "extension":
            ids = pa.ExtensionArray.from_storage(extension, storage)
        elif encoding == "dictionary":
            dictionary = [1, 2] if reverse_dictionary else [2, 1]
            ids = pa.DictionaryArray.from_arrays(
                pa.array([dictionary.index(key.value)], type=pa.int8()),
                pa.array(dictionary, type=pa.int64()),
            )
        else:
            ids = storage
        return pa.table({"id": ids, "v": [label]})

    pa.register_extension_type(cast(Any, extension))
    try:
        writer.add_records(
            PATH, rows(_RecordKey.FIRST, "first"), flush=handle != "pending"
        )
        db = DeltaTableDatabase(tmp_path) if handle == "reopened" else writer
        if handle == "reopened":
            visible = db.get_all_records(PATH, record_id_column="id")
            assert visible is not None
            assert visible["id"].to_pylist() == [
                _RecordKey.FIRST if encoding == "extension" else _RecordKey.FIRST.value
            ]
        location = "pending" if handle == "pending" else "stored"
        with pytest.raises(ValueError, match=f"already exist.*{location}"):
            db.add_records(
                PATH, rows(_RecordKey.FIRST, "duplicate", reverse_dictionary=True)
            )
        db.add_records(PATH, rows(_RecordKey.SECOND, "second"))
        db.flush()
        stored = db.get_all_records(PATH)
        assert stored is not None
        assert stored.num_rows == 2
        assert set(stored["v"].to_pylist()) == {"first", "second"}
    finally:
        pa.unregister_extension_type(extension.extension_name)


class _CompositeKeyScalar(pa.ExtensionScalar):
    @override
    def as_py(self, **kwargs: object) -> tuple[int, ...] | None:
        """Expose a hashable point over either list or struct storage."""
        value = self.value
        if value is None:
            return None
        point = cast("list[int] | dict[str, int]", value.as_py())
        return tuple(point.values() if isinstance(point, dict) else point)


class _CompositeKeyType(pa.ExtensionType):
    def __init__(self, storage_type: pa.DataType) -> None:
        super().__init__(storage_type, "orcapod.tests.write_conflicts.composite_key")

    @override
    def __arrow_ext_serialize__(self) -> bytes:
        return b""

    @classmethod
    @override
    def __arrow_ext_deserialize__(
        cls, storage_type: pa.DataType, serialized: bytes
    ) -> "_CompositeKeyType":
        # Delta may expose different list offsets or item names on disk.
        return cls(
            pa.list_(pa.int64())
            if pa.types.is_list(storage_type) or pa.types.is_large_list(storage_type)
            else storage_type
        )

    @override
    def __arrow_ext_scalar_class__(self) -> type[_CompositeKeyScalar]:
        return _CompositeKeyScalar


@pytest.mark.parametrize(
    "encoding", ["string", "integer", "dictionary", "enum", "list", "struct"]
)
@pytest.mark.parametrize("skip_duplicates", [False, True])
@pytest.mark.parametrize("handle", ["pending", "writer", "reopened"])
def test_delta_duplicate_policy_for_id_storage(
    tmp_path: Path, encoding: str, skip_duplicates: bool, handle: str
) -> None:
    """First writes and repeats work with primitive and composite ID storage."""
    extension: pa.ExtensionType | None = None
    if encoding == "string":
        ids = pa.array(["first"])
    elif encoding == "dictionary":
        ids = pa.array([1]).dictionary_encode()
    elif encoding == "integer":
        ids = pa.array([1])
    else:
        if encoding == "enum":
            extension = _RecordKeyType()
            storage = pa.array([1])
        elif encoding == "list":
            extension = _CompositeKeyType(pa.list_(pa.int64()))
            storage = pa.array([[1, 2]], type=pa.list_(pa.int64()))
        else:
            extension = _CompositeKeyType(
                pa.struct([("x", pa.int64()), ("y", pa.int64())])
            )
            storage = pa.array([{"x": 1, "y": 2}], type=extension.storage_type)
        ids = pa.ExtensionArray.from_storage(extension, storage)

    first = pa.table({"id": ids, "v": ["first"]})
    duplicate = pa.table({"id": ids, "v": ["duplicate"]})
    if extension is not None:
        pa.register_extension_type(cast(Any, extension))
    try:
        writer = DeltaTableDatabase(tmp_path)
        writer.add_records(
            PATH, first, flush=handle != "pending", skip_duplicates=skip_duplicates
        )
        db = DeltaTableDatabase(tmp_path) if handle == "reopened" else writer
        if skip_duplicates:
            db.add_records(PATH, duplicate, skip_duplicates=True)
        else:
            location = "pending" if handle == "pending" else "stored"
            with pytest.raises(ValueError, match=f"already exist.*{location}"):
                db.add_records(PATH, duplicate)
        db.flush()
        stored = db.get_all_records(PATH, record_id_column="id")
        assert stored is not None
        assert stored.to_pylist() == first.to_pylist()
    finally:
        if extension is not None:
            pa.unregister_extension_type(extension.extension_name)


@pytest.mark.parametrize("backend", ["delta", "memory", "sqlite", "connector"])
def test_add_refuses_stored_id_without_buffering_other_rows(
    tmp_path: Path, backend: str
) -> None:
    """Both add methods reject a stored key, leaving the entire add unapplied."""
    with SQLiteConnector(":memory:") as sqlite:
        db = {
            "delta": DeltaTableDatabase(tmp_path),
            "memory": InMemoryArrowDatabase(),
            "sqlite": ConnectorArrowDatabase(sqlite),
            "connector": ConnectorArrowDatabase(MockDBConnector()),
        }[backend]
        db.add_record(PATH, b"x", pa.table({"v": [1]}), flush=True)

        with pytest.raises(ValueError, match="already exist.*stored"):
            db.add_record(PATH, b"x", pa.table({"v": [2]}))
        rows = pa.table({"id": [b"x", b"y"], "v": [2, 3]})
        with pytest.raises(ValueError, match="already exist.*stored"):
            db.add_records(PATH, rows, record_id_column="id")
        db.flush()

        stored = db.get_all_records(PATH, record_id_column="id")
        assert stored is not None
        assert stored.to_pylist() == [{"id": b"x", "v": 1}]


@pytest.mark.parametrize("backend", ["delta", "sqlite", "connector"])
@pytest.mark.parametrize("skip_duplicates", [False, True])
def test_conflict_at_flush_keeps_first_commit(
    tmp_path: Path, backend: str, skip_duplicates: bool
) -> None:
    """A write accepted before another handle commits the key loses at flush."""
    path = tmp_path / "store.db"
    with SQLiteConnector(str(path)) as first, SQLiteConnector(str(path)) as second:
        mock = MockDBConnector()
        a, b = {
            "delta": (DeltaTableDatabase(tmp_path), DeltaTableDatabase(tmp_path)),
            "sqlite": (ConnectorArrowDatabase(first), ConnectorArrowDatabase(second)),
            "connector": (ConnectorArrowDatabase(mock), ConnectorArrowDatabase(mock)),
        }[backend]
        a.add_record(PATH, b"x", pa.table({"v": [1]}), skip_duplicates=skip_duplicates)
        b.add_record(PATH, b"x", pa.table({"v": [2]}), flush=True)
        a.flush()
        stored = b.get_all_records(PATH)
        assert stored is not None
        assert stored.to_pylist() == [{"v": 2}]


@pytest.mark.parametrize("initial", ["absent", "existing", "replaced"])
def test_delta_add_sees_id_committed_since_its_last_read(
    tmp_path: Path, initial: str
) -> None:
    """The strict add checks the current store, including for a warm handle."""
    a, b = DeltaTableDatabase(tmp_path), DeltaTableDatabase(tmp_path)
    if initial != "absent":
        a.add_record(PATH, b"initial", pa.table({"v": [0]}), flush=True)
    assert a.get_record_by_id(PATH, b"x") is None
    if initial == "replaced":
        _ = (tmp_path / PATH[0]).rename(tmp_path / "old")
    b.add_record(PATH, b"x", pa.table({"v": [1]}), flush=True)
    with pytest.raises(ValueError, match="already exist.*stored"):
        a.add_record(PATH, b"x", pa.table({"v": [2]}))


def test_strict_sqlite_insert_reports_a_constraint_error() -> None:
    """Strict writes skip a lost ID race and still report other SQL errors."""
    with SQLiteConnector(":memory:") as sqlite:
        db = ConnectorArrowDatabase(sqlite)
        schema = pa.schema([pa.field("v", pa.int64(), nullable=False)])
        db.add_record(PATH, b"x", pa.table({"v": [1]}, schema=schema), flush=True)
        with pytest.raises(IntegrityError, match="NOT NULL"):
            db.add_record(
                PATH, b"y", pa.table({"v": [None]}, schema=schema), flush=True
            )
        db.add_record(
            PATH,
            b"y",
            pa.table({"v": [None]}, schema=schema),
            skip_duplicates=True,
            flush=True,
        )
        stored = db.get_all_records(PATH)
        assert stored is not None and stored.to_pylist() == [{"v": 1}]
