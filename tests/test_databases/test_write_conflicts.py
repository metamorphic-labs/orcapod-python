"""Write conflicts are checked when rows are added (ITL-1386, ITL-1487)."""

import re
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import Enum
from pathlib import Path
from sqlite3 import SQLITE_DENY, SQLITE_OK, SQLITE_READ, DatabaseError, IntegrityError
from typing import Any, Literal, cast

import pyarrow as pa
import pytest
from typing_extensions import override

from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    InMemoryArrowDatabase,
    SQLiteConnector,
)
from orcapod.errors import InputValidationError, OrcapodDatabaseReadError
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
    """Use fixed integer storage for the enum record IDs."""

    def __init__(self) -> None:
        super().__init__(pa.int64(), "orcapod.tests.write_conflicts.record_key")

    @override
    def __arrow_ext_serialize__(self) -> bytes:
        """Serialize without a payload because the storage type is fixed."""
        return b""

    @classmethod
    @override
    def __arrow_ext_deserialize__(
        cls, storage_type: pa.DataType, serialized: bytes
    ) -> "_RecordKeyType":
        """Restore the fixed int64 extension type."""
        return cls()

    @override
    def __arrow_ext_scalar_class__(self) -> type[_RecordKeyScalar]:
        """Decode storage integers as enum members."""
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
    """Expose a hashable ID backed by a list or struct."""

    def __init__(self, storage_type: pa.DataType) -> None:
        super().__init__(storage_type, "orcapod.tests.write_conflicts.composite_key")

    @override
    def __arrow_ext_serialize__(self) -> bytes:
        """Use the supplied Arrow storage type instead of a serialized payload."""
        return b""

    @classmethod
    @override
    def __arrow_ext_deserialize__(
        cls, storage_type: pa.DataType, serialized: bytes
    ) -> "_CompositeKeyType":
        """Preserve struct storage and normalize Delta list offsets and item names."""
        return cls(
            pa.list_(pa.int64())
            if pa.types.is_list(storage_type) or pa.types.is_large_list(storage_type)
            else storage_type
        )

    @override
    def __arrow_ext_scalar_class__(self) -> type[_CompositeKeyScalar]:
        """Decode nested storage to a hashable tuple."""
        return _CompositeKeyScalar


class _OrdinalDateScalar(pa.ExtensionScalar):
    @override
    def as_py(self, **kwargs: object) -> int | None:
        """Expose Arrow's entire date32 domain as integer day counts."""
        value = cast("pa.Date32Scalar | None", self.value)
        return None if value is None else value.cast(pa.int32()).as_py()


class _OrdinalDateType(pa.ExtensionType):
    """Use fixed date32 storage for day counts outside Python's date range."""

    def __init__(self) -> None:
        super().__init__(pa.date32(), "orcapod.tests.write_conflicts.ordinal_date")

    @override
    def __arrow_ext_serialize__(self) -> bytes:
        """Serialize without a payload because the storage type is fixed."""
        return b""

    @classmethod
    @override
    def __arrow_ext_deserialize__(
        cls, storage_type: pa.DataType, serialized: bytes
    ) -> "_OrdinalDateType":
        """Restore the fixed date32 extension type."""
        return cls()

    @override
    def __arrow_ext_scalar_class__(self) -> type[_OrdinalDateScalar]:
        """Decode dates as integer day counts."""
        return _OrdinalDateScalar


class _NativeIdType(pa.ExtensionType):
    """Wrap the supplied Arrow storage type for primitive ID comparisons."""

    def __init__(self, storage_type: pa.DataType) -> None:
        super().__init__(storage_type, "orcapod.tests.write_conflicts.native_id")

    @override
    def __arrow_ext_serialize__(self) -> bytes:
        """Use the supplied Arrow storage type instead of a serialized payload."""
        return b""

    @classmethod
    @override
    def __arrow_ext_deserialize__(
        cls, storage_type: pa.DataType, serialized: bytes
    ) -> "_NativeIdType":
        """Rebuild the extension over the storage type supplied by Arrow."""
        return cls(storage_type)


_PRIMITIVE_IDS = [
    pytest.param(pa.bool_(), True, id="bool"),
    *[
        pytest.param(storage_type, 1, id=str(storage_type))
        for storage_type in (
            pa.int8(),
            pa.int16(),
            pa.int32(),
            pa.int64(),
            pa.uint8(),
            pa.uint16(),
            pa.uint32(),
            pa.uint64(),
        )
    ],
    pytest.param(pa.float16(), 1.5, id="float16"),
    pytest.param(pa.float32(), 1.5, id="float32"),
    pytest.param(pa.float64(), 1.5, id="float64"),
    pytest.param(pa.string(), "key", id="string"),
    pytest.param(pa.large_string(), "key", id="large-string"),
    pytest.param(pa.binary(), b"key", id="binary"),
    pytest.param(pa.large_binary(), b"key", id="large-binary"),
    pytest.param(pa.binary(3), b"key", id="fixed-binary"),
    pytest.param(pa.date32(), date(2026, 1, 2), id="date32"),
    pytest.param(pa.date64(), date(2026, 1, 2), id="date64"),
    pytest.param(pa.time32("ms"), time(1, 2, 3), id="time32"),
    pytest.param(pa.time64("ns"), time(1, 2, 3), id="time64"),
    pytest.param(pa.duration("ns"), timedelta(seconds=1), id="duration"),
    *[
        pytest.param(pa.timestamp(unit), datetime(2026, 1, 2), id=f"timestamp-{unit}")
        for unit in ("s", "ms", "us", "ns")
    ],
    pytest.param(
        pa.timestamp("us", tz="UTC"),
        datetime(2026, 1, 2, tzinfo=timezone.utc),
        id="timestamp-utc",
    ),
    pytest.param(pa.decimal128(20, 4), Decimal("1.2500"), id="decimal"),
    pytest.param(pa.dictionary(pa.int8(), pa.string()), "key", id="dictionary"),
]


@pytest.mark.parametrize(("storage_type", "value"), _PRIMITIVE_IDS)
@pytest.mark.parametrize("skip_duplicates", [False, True])
@pytest.mark.parametrize("reopen", [False, True])
def test_delta_duplicate_policy_for_primitive_id_storage(
    tmp_path: Path,
    storage_type: pa.DataType,
    value: object,
    skip_duplicates: bool,
    reopen: bool,
) -> None:
    """Exercise the primitive ID types that support a first write on main."""
    ids = pa.array([value], type=storage_type)
    first = pa.table(
        {"id": ids, "tag_a": ["a"], "tag_b": ["b"], "v": ["first"], "w": [1]}
    )
    repeat = first.set_column(3, "v", pa.array(["repeat"]))
    writer = DeltaTableDatabase(tmp_path)
    writer.add_records(PATH, first, skip_duplicates=skip_duplicates, flush=True)
    db = DeltaTableDatabase(tmp_path) if reopen else writer
    if skip_duplicates:
        db.add_records(PATH, repeat, skip_duplicates=True, flush=True)
    else:
        with pytest.raises(ValueError, match="already exist.*stored"):
            db.add_records(PATH, repeat)
    stored = db.get_all_records(PATH, record_id_column="id")
    assert stored is not None
    assert stored.to_pylist() == first.to_pylist()


@pytest.mark.parametrize("id_type", [pa.date64(), pa.time64("ns")])
@pytest.mark.parametrize("ticks", [(1, 2), (2, 1)])
@pytest.mark.parametrize("skip_duplicates", [False, True])
def test_delta_pending_temporal_ids_keep_distinct_ticks(
    tmp_path: Path, id_type: pa.DataType, ticks: tuple[int, int], skip_duplicates: bool
) -> None:
    """Pending dates and times compare at their full Arrow precision."""
    db = DeltaTableDatabase(tmp_path)
    for tick in ticks:
        db.add_records(
            PATH,
            pa.table({"id": pa.array([tick], type=id_type), "value": [tick]}),
            skip_duplicates=skip_duplicates,
        )
    repeat = pa.table({"id": pa.array([ticks[0]], type=id_type), "value": [99]})
    if skip_duplicates:
        db.add_records(PATH, repeat, skip_duplicates=True)
    else:
        with pytest.raises(ValueError, match="already exist.*pending"):
            db.add_records(PATH, repeat)

    for _ in range(2):
        rows = db.get_all_records(PATH, record_id_column="id")
        assert rows is not None
        assert rows["id"].type == id_type
        ids = cast(list[int], rows["id"].cast(pa.int64()).to_pylist())
        values = cast(list[int], rows["value"].to_pylist())
        assert sorted(zip(ids, values, strict=True)) == [(1, 1), (2, 2)]
        db.flush()


@pytest.mark.parametrize(
    ("first_id", "second_id"),
    [
        (pa.array([86_400_000], type=pa.date64()), pa.array([1], type=pa.date32())),
        (pa.array([1_000], type=pa.time64("ns")), pa.array([1], type=pa.time64("us"))),
        (
            pa.array([86_400_000], type=pa.date64()),
            pa.array([86_400_000], type=pa.date64()).dictionary_encode(),
        ),
    ],
    ids=["date-width", "time-unit", "dictionary-date"],
)
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("skip_duplicates", [False, True])
@pytest.mark.parametrize("schema_handling", ["error", "merge", "coerce"])
def test_delta_refuses_a_changed_pending_id_type(
    tmp_path: Path,
    first_id: "pa.Array[Any]",
    second_id: "pa.Array[Any]",
    reverse: bool,
    skip_duplicates: bool,
    schema_handling: Literal["error", "merge", "coerce"],
) -> None:
    """A pending ID keeps the type of the batch that holds it."""
    if reverse:
        first_id, second_id = second_id, first_id
    db = DeltaTableDatabase(tmp_path)
    first = pa.table({"id": first_id, "value": ["first"]})
    second = pa.table({"id": second_id, "value": ["repeat"]})
    db.add_records(PATH, first)
    with pytest.raises(
        InputValidationError,
        match=rf"__record_id.*{re.escape(str(second_id.type))}.*pending.*{re.escape(str(first_id.type))}",
    ):
        db.add_records(
            PATH,
            second,
            skip_duplicates=skip_duplicates,
            schema_handling=schema_handling,
        )
    pending = db.get_all_records(PATH)
    assert pending is not None and pending["value"].to_pylist() == ["first"]
    db.flush()
    reopened = DeltaTableDatabase(tmp_path)
    # Project the payload so this also works for a table created with a
    # dictionary-encoded date64 ID, which Delta reads as native date32.
    committed = reopened.get_records_with_column_value(
        PATH, {"value": "first"}, columns=["value"], committed_only=True
    )
    assert committed is not None and committed["value"].to_pylist() == ["first"]
    assert (
        reopened.get_records_with_column_value(
            PATH, {"value": "repeat"}, columns=["value"], committed_only=True
        )
        is None
    )


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("skip_duplicates", [False, True])
@pytest.mark.parametrize("id_kind", ["legacy-signed", "boolean"])
def test_delta_refuses_a_changed_id_type_with_committed_and_pending_rows(
    tmp_path: Path, reverse: bool, skip_duplicates: bool, id_kind: str
) -> None:
    """ID type errors leave the committed and queued rows intact, in either order."""
    db = DeltaTableDatabase(tmp_path)
    if id_kind == "legacy-signed":
        stored_type, incoming_type = pa.int64(), pa.uint64()
        committed, queued, incoming = -1, 2, [2**64 - 1, 3]
    else:
        stored_type, incoming_type = pa.bool_(), pa.int64()
        committed, queued, incoming = True, False, [1, 2]
    db.add_records(
        PATH,
        pa.table({"id": pa.array([committed], type=stored_type), "value": ["first"]}),
        flush=True,
    )
    if id_kind == "legacy-signed":
        with pytest.raises(InputValidationError, match="__record_id.*uint64.*int64"):
            db.add_records(
                PATH,
                pa.table(
                    {"id": pa.array([queued], type=incoming_type), "value": ["wrong"]}
                ),
                schema_handling="coerce",
                skip_duplicates=skip_duplicates,
            )
    db.add_records(
        PATH,
        pa.table({"id": pa.array([queued], type=stored_type), "value": ["queued"]}),
    )
    if reverse:
        incoming.reverse()
    with pytest.raises(
        InputValidationError,
        match=rf"__record_id.*{re.escape(str(incoming_type))}.*{re.escape(str(stored_type))}",
    ):
        db.add_records(
            PATH,
            pa.table(
                {
                    "id": pa.array(incoming, type=incoming_type),
                    "value": ["wrong", "wrong"],
                }
            ),
            schema_handling="coerce",
            skip_duplicates=skip_duplicates,
            flush=True,
        )
    db.flush()
    reopened = DeltaTableDatabase(tmp_path).get_all_records(PATH)
    assert reopened is not None
    assert sorted(cast(list[str], reopened["value"].to_pylist())) == ["first", "queued"]


@pytest.mark.parametrize("reverse", [False, True])
def test_delta_still_coerces_payload_with_equivalent_id_layouts(
    tmp_path: Path, reverse: bool
) -> None:
    """Binary offset layouts are equivalent, and payload coercion still works."""
    db = DeltaTableDatabase(tmp_path)
    first_type, second_type = pa.binary(), pa.large_binary()
    if reverse:
        first_type, second_type = second_type, first_type
    db.add_records(
        PATH, pa.table({"id": pa.array([b"a"], type=first_type), "value": [1]})
    )
    db.add_records(
        PATH,
        pa.table(
            {
                "id": pa.array([b"b"], type=second_type),
                "value": pa.array([2], pa.int32()),
            }
        ),
        schema_handling="coerce",
        flush=True,
    )
    reopened = DeltaTableDatabase(tmp_path).get_all_records(PATH)
    assert reopened is not None
    assert reopened["value"].type == pa.int64()
    assert sorted(cast(list[int], reopened["value"].to_pylist())) == [1, 2]


@pytest.mark.parametrize("reverse", [False, True])
def test_delta_checks_nested_id_metadata_before_aligning_offsets(
    tmp_path: Path, reverse: bool
) -> None:
    """An ID's item metadata is checked in both directions of offset alignment."""

    def layout(field: "pa.Field[Any]", *, large: bool) -> pa.DataType:
        return pa.large_list(field) if large else pa.list_(field)

    held = pa.field("item", pa.int64(), metadata={"unit": "a"})
    changed = held.with_metadata({"unit": "b"})
    db = DeltaTableDatabase(tmp_path)
    db.add_records(
        PATH,
        pa.table(
            {"id": pa.array([[1]], type=layout(held, large=reverse)), "value": [10]}
        ),
    )
    with pytest.raises(InputValidationError, match=r"__record_id\[\].*metadata"):
        db.add_records(
            PATH,
            pa.table(
                {
                    "id": pa.array([[2]], type=layout(changed, large=not reverse)),
                    "value": [99],
                }
            ),
            skip_duplicates=True,
        )
    db.add_records(
        PATH,
        pa.table(
            {"id": pa.array([[2]], type=layout(held, large=not reverse)), "value": [20]}
        ),
        flush=True,
    )
    stored = DeltaTableDatabase(tmp_path).get_all_records(PATH, record_id_column="id")
    assert stored is not None
    assert stored.sort_by("value").to_pylist() == [
        {"id": [1], "value": 10},
        {"id": [2], "value": 20},
    ]
    id_type = stored.schema.field("id").type
    assert isinstance(id_type, pa.LargeListType)
    assert id_type.value_field.metadata == {b"unit": b"a"}


@pytest.mark.parametrize(
    ("committed", "incoming", "message"),
    [
        (1, pa.array([1], type=pa.timestamp("ns")), "__record_id.*timestamp.*int64"),
        (-1, pa.array([2**64 - 1], type=pa.uint64()), "__record_id.*uint64.*int64"),
    ],
    ids=["timestamp", "legacy-unsigned-overflow"],
)
def test_delta_rejects_incompatible_id_despite_matching_storage_ticks(
    tmp_path: Path, committed: int, incoming: "pa.Array[Any]", message: str
) -> None:
    """A physical match cannot bypass ID compatibility checks."""
    writer = DeltaTableDatabase(tmp_path)
    first = pa.table({"id": [committed], "value": [10]})
    writer.add_records(PATH, first, flush=True)
    db = DeltaTableDatabase(tmp_path)
    assert db.get_table_schema(PATH) is not None
    with pytest.raises(InputValidationError, match=message):
        db.add_records(
            PATH,
            pa.table({"id": incoming, "value": [99]}),
            skip_duplicates=True,
            flush=True,
        )
    assert db.get_all_records(PATH, record_id_column="id") == first


@pytest.mark.parametrize(
    ("storage_type", "value"),
    [
        case
        for case in _PRIMITIVE_IDS
        # These storage types either require Orcapod's plain-type encoding or
        # do not read back with an extension registered over the native type.
        if case.id
        not in {
            "float16",
            "string",
            "binary",
            "fixed-binary",
            "time32",
            "time64",
            "duration",
            "dictionary",
        }
    ],
)
@pytest.mark.parametrize("skip_duplicates", [False, True])
@pytest.mark.parametrize("reopen", [False, True])
def test_delta_duplicate_policy_for_primitive_extension_id_storage(
    tmp_path: Path,
    storage_type: pa.DataType,
    value: object,
    skip_duplicates: bool,
    reopen: bool,
) -> None:
    """Compare typed storage on the writing handle and a fresh handle."""
    extension = _NativeIdType(storage_type)
    ids = pa.ExtensionArray.from_storage(
        extension, pa.array([value], type=storage_type)
    )
    first = pa.table(
        {"id": ids, "tag_a": ["a"], "tag_b": ["b"], "v": ["first"], "w": [1]}
    )
    repeat = first.set_column(3, "v", pa.array(["repeat"]))
    pa.register_extension_type(cast(Any, extension))
    try:
        writer = DeltaTableDatabase(tmp_path)
        writer.add_records(PATH, first, skip_duplicates=skip_duplicates, flush=True)
        db = DeltaTableDatabase(tmp_path) if reopen else writer
        if skip_duplicates:
            db.add_records(PATH, repeat, skip_duplicates=True, flush=True)
        else:
            with pytest.raises(ValueError, match="already exist.*stored"):
                db.add_records(PATH, repeat)
        stored = db.get_all_records(PATH, record_id_column="id")
        assert stored is not None
        assert stored.to_pylist() == first.to_pylist()
    finally:
        pa.unregister_extension_type(extension.extension_name)


def test_delta_skip_pending_timestamp_extension_id_preserves_nanoseconds(
    tmp_path: Path,
) -> None:
    """A pending extension ID is matched at its Arrow timestamp resolution."""
    storage_type = pa.timestamp("ns")
    extension = _NativeIdType(storage_type)
    ids = pa.ExtensionArray.from_storage(extension, pa.array([1001], type=storage_type))
    first = pa.table(
        {"id": ids, "tag_a": ["a"], "tag_b": ["b"], "v": ["first"], "w": [1]}
    )
    repeat = first.set_column(3, "v", pa.array(["repeat"]))
    pa.register_extension_type(cast(Any, extension))
    try:
        db = DeltaTableDatabase(tmp_path)
        db.add_records(PATH, first, skip_duplicates=True)
        db.add_records(PATH, repeat, skip_duplicates=True)
        pending = db.get_all_records(PATH, record_id_column="id")
        assert pending is not None
        assert pending.equals(first)
        db.flush()
        stored = db.get_all_records(PATH)
        assert stored is not None
        assert stored["v"].to_pylist() == ["first"]
    finally:
        pa.unregister_extension_type(extension.extension_name)


@pytest.mark.parametrize(
    ("tick", "stored_tick", "tz"),
    [(1001, 1, None), (-1001, -1, "America/New_York")],
)
def test_delta_writer_skips_persisted_lossy_root_timestamp_extension_id(
    tmp_path: Path,
    tick: int,
    stored_tick: int,
    tz: str | None,
) -> None:
    """The writer keeps the original row when the persisted root ID is repeated."""
    timestamp = pa.timestamp("ns") if tz is None else pa.timestamp("ns", tz)
    extension = _NativeIdType(timestamp)
    pa.register_extension_type(cast(Any, extension))
    try:
        first = pa.ExtensionArray.from_storage(
            extension, pa.array([tick], type=timestamp)
        )
        writer = DeltaTableDatabase(tmp_path)
        writer.add_records(PATH, pa.table({"id": first, "v": ["first"]}), flush=True)
        persisted = DeltaTableDatabase(tmp_path).get_all_records(
            PATH, record_id_column="id"
        )
        assert persisted is not None
        held_timestamp = pa.timestamp("us") if tz is None else pa.timestamp("us", "UTC")
        held_type = _NativeIdType(held_timestamp)
        assert persisted["id"].type == held_type
        held_id = pa.ExtensionArray.from_storage(
            held_type, pa.array([stored_tick], type=held_timestamp)
        )
        assert persisted["id"].equals(pa.chunked_array([held_id]))

        distinct = pa.ExtensionArray.from_storage(
            held_type, pa.array([tick], type=held_timestamp)
        )
        writer.add_records(
            PATH,
            pa.table({"id": distinct, "v": ["distinct"]}),
            skip_duplicates=True,
            flush=True,
        )
        writer.add_records(
            PATH,
            persisted.set_column(1, "v", pa.array(["repeat"])),
            skip_duplicates=True,
            flush=True,
        )
        stored = DeltaTableDatabase(tmp_path).get_all_records(PATH)
        assert stored is not None
        assert stored.num_rows == 2
        assert set(stored["v"].to_pylist()) == {"distinct", "first"}
    finally:
        pa.unregister_extension_type(extension.extension_name)


@pytest.mark.parametrize(("unit", "microseconds"), [("s", 1_000_000), ("ms", 1_000)])
@pytest.mark.parametrize("reopen", [False, True])
@pytest.mark.parametrize("skip_duplicates", [False, True])
def test_delta_compares_nested_timestamps_across_storage_units(
    tmp_path: Path,
    unit: Literal["s", "ms"],
    microseconds: int,
    reopen: bool,
    skip_duplicates: bool,
) -> None:
    """A distinct ID may have the same raw ticks as a stored ID in another unit."""
    id_type = pa.struct([("ts", pa.timestamp(unit, "UTC"))])

    def row(tick: int, label: str) -> pa.Table:
        """Build one row with the timestamp expressed in the input unit."""
        return pa.table({"id": pa.array([{"ts": tick}], type=id_type), "v": [label]})

    writer = DeltaTableDatabase(tmp_path)
    writer.add_records(PATH, row(1, "first"), flush=True)
    db = DeltaTableDatabase(tmp_path) if reopen else writer
    if skip_duplicates:
        db.add_records(PATH, row(1, "repeat"), skip_duplicates=True, flush=True)
    else:
        with pytest.raises(ValueError, match="already exist.*stored"):
            db.add_records(PATH, row(1, "repeat"))
    db.add_records(
        PATH, row(microseconds, "distinct"), skip_duplicates=skip_duplicates, flush=True
    )
    stored = DeltaTableDatabase(tmp_path).get_all_records(PATH)
    assert stored is not None
    assert stored.num_rows == 2
    assert set(stored["v"].to_pylist()) == {"distinct", "first"}


@pytest.mark.parametrize("skip_duplicates", [False, True])
@pytest.mark.parametrize("handle", ["pending", "writer", "reopened"])
def test_delta_date_extension_id_outside_python_date_range(
    tmp_path: Path, skip_duplicates: bool, handle: str
) -> None:
    """Write and compare an ordinal ID that Python's date cannot represent."""
    extension = _OrdinalDateType()
    ids = pa.ExtensionArray.from_storage(
        extension, pa.array([4_000_000], type=extension.storage_type)
    )
    # Main's statistics selection also excludes this field name in a payload
    # struct, so its create is readable for a date outside Python's range.
    first = pa.table(
        {
            "id": ids,
            "tag_a": ["a"],
            "tag_b": ["b"],
            "v": ["first"],
            "w": [{"__record_id": 1}],
        }
    )
    repeat = first.set_column(3, "v", pa.array(["repeat"]))
    pa.register_extension_type(cast(Any, extension))
    try:
        writer = DeltaTableDatabase(tmp_path)
        writer.add_records(
            PATH, first, skip_duplicates=skip_duplicates, flush=handle != "pending"
        )
        db = DeltaTableDatabase(tmp_path) if handle == "reopened" else writer
        if skip_duplicates:
            db.add_records(PATH, repeat, skip_duplicates=True)
        else:
            location = "pending" if handle == "pending" else "stored"
            with pytest.raises(ValueError, match=f"already exist.*{location}"):
                db.add_records(PATH, repeat)
        db.flush()
        stored = db.get_all_records(PATH, record_id_column="id")
        assert stored is not None
        assert stored.to_pylist() == first.to_pylist()
    finally:
        pa.unregister_extension_type(extension.extension_name)


@pytest.mark.parametrize("skip_duplicates", [False, True])
@pytest.mark.parametrize("nested_type", ["list", "struct"])
@pytest.mark.parametrize("mixed", [False, True])
def test_delta_nested_extension_id_loses_at_flush(
    tmp_path: Path,
    skip_duplicates: bool,
    nested_type: str,
    mixed: bool,
) -> None:
    """A duplicate queued before the winner commits is skipped at flush."""
    if nested_type == "list":
        storage = pa.array([[1, 2]], type=pa.large_list(pa.int64()))
        new_storage = pa.array([[3, 4]], type=storage.type)
    else:
        storage = pa.array(
            [{"x": 1, "y": 2}], type=pa.struct([("x", pa.int64()), ("y", pa.int64())])
        )
        new_storage = pa.array([{"x": 3, "y": 4}], type=storage.type)
    extension = _CompositeKeyType(storage.type)
    ids = pa.ExtensionArray.from_storage(extension, storage)
    first = pa.table(
        {"id": ids, "tag_a": ["a"], "tag_b": ["b"], "v": ["winner"], "w": [1]}
    )
    repeat = first.set_column(3, "v", pa.array(["loser"]))
    new = first.set_column(3, "v", pa.array(["new"])).set_column(
        0, "id", pa.ExtensionArray.from_storage(extension, new_storage)
    )
    pa.register_extension_type(cast(Any, extension))
    try:
        loser = DeltaTableDatabase(tmp_path)
        winner = DeltaTableDatabase(tmp_path)
        loser.add_records(PATH, repeat, skip_duplicates=skip_duplicates)
        if mixed:
            loser.add_records(PATH, new, skip_duplicates=skip_duplicates)
        winner.add_records(PATH, first, skip_duplicates=skip_duplicates, flush=True)
        loser.flush()
        stored = loser.get_all_records(PATH, record_id_column="id")
        assert stored is not None
        expected = pa.concat_tables([first, new]) if mixed else first
        assert sorted(stored.to_pylist(), key=lambda row: row["v"]) == sorted(
            expected.to_pylist(), key=lambda row: row["v"]
        )
        loser.flush()
    finally:
        pa.unregister_extension_type(extension.extension_name)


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
        if backend == "delta":
            a.add_record(
                PATH, b"y", pa.table({"v": [3]}), skip_duplicates=skip_duplicates
            )
        a.flush()
        reader = DeltaTableDatabase(tmp_path) if backend == "delta" else b
        stored = reader.get_all_records(PATH)
        assert stored is not None
        assert stored.sort_by("v").to_pylist() == (
            [{"v": 2}, {"v": 3}] if backend == "delta" else [{"v": 2}]
        )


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


@pytest.mark.parametrize("container", ["struct", "list", "map"])
@pytest.mark.parametrize("skip_duplicates", [False, True])
def test_delta_refuses_changed_nested_id_type_against_stored(
    tmp_path: Path, container: str, skip_duplicates: bool
) -> None:
    """Main refuses the repeat. A rejected add must leave the original row intact."""
    stored_type = pa.struct([("key", pa.int64()), ("extra", pa.int64())])
    incoming_type = pa.struct([("key", pa.int64())])
    key: dict[str, int] | list[dict[str, int]] | list[tuple[str, dict[str, int]]]
    distinct_key: (
        dict[str, int] | list[dict[str, int]] | list[tuple[str, dict[str, int]]]
    )
    key = {"key": 1}
    distinct_key = {"key": 2}
    if container == "list":
        stored_type, incoming_type = pa.list_(stored_type), pa.list_(incoming_type)
        key, distinct_key = [key], [distinct_key]
    elif container == "map":
        stored_type = pa.map_(pa.string(), stored_type)
        incoming_type = pa.map_(pa.string(), incoming_type)
        key, distinct_key = [("a", key)], [("a", distinct_key)]
    first = pa.table({"id": pa.array([key], type=stored_type), "v": [1]})
    repeat = pa.table({"id": pa.array([key], type=incoming_type), "v": [2]})
    writer = DeltaTableDatabase(tmp_path)
    writer.add_records(PATH, first, flush=True, record_id_column="id")
    reopened = DeltaTableDatabase(tmp_path)
    initial = reopened.get_all_records(PATH, record_id_column="id")
    assert initial is not None
    with pytest.raises(
        InputValidationError,
        match=rf"{re.escape(str(incoming_type))}.*stored table.*{re.escape(str(stored_type))}",
    ):
        reopened.add_records(
            PATH, repeat, record_id_column="id", skip_duplicates=skip_duplicates
        )
    # MERGE would also keep just the first row if the mismatched add had queued.
    # An add using the original type must still be able to queue and flush.
    distinct = pa.table({"id": pa.array([distinct_key], type=stored_type), "v": [3]})
    reopened.add_records(PATH, distinct, record_id_column="id", flush=True)
    stored = reopened.get_all_records(PATH, record_id_column="id")
    assert stored is not None
    assert stored.sort_by("v")["v"].to_pylist() == [1, 3]


@pytest.mark.parametrize("reopen", [False, True])
def test_delta_does_not_skip_a_different_nested_extension_id(
    tmp_path: Path, reopen: bool
) -> None:
    """Timestamp ticks and integer IDs with the same encoding denote different keys."""
    timestamp = _CompositeKeyType(pa.struct([("x", pa.timestamp("us", "UTC"))]))
    milliseconds = _CompositeKeyType(pa.struct([("x", pa.timestamp("ms", "UTC"))]))
    integer = _CompositeKeyType(pa.struct([("x", pa.int64())]))

    def row(extension: _CompositeKeyType, tick: int, label: str) -> pa.Table:
        storage = pa.array([{"x": tick}], type=extension.storage_type)
        return pa.table(
            {"id": pa.ExtensionArray.from_storage(extension, storage), "v": [label]}
        )

    pa.register_extension_type(cast(Any, timestamp))
    try:
        writer = DeltaTableDatabase(tmp_path)
        writer.add_records(PATH, row(timestamp, 1000, "first"), flush=True)
        db = DeltaTableDatabase(tmp_path) if reopen else writer
        with pytest.raises(
            InputValidationError, match="Record ID column.*stored table.*int64"
        ):
            db.add_records(
                PATH, row(integer, 1_000_000, "different"), skip_duplicates=True
            )
        db.add_records(PATH, row(milliseconds, 1, "repeat"), skip_duplicates=True)
        db.flush()
        stored = DeltaTableDatabase(tmp_path).get_all_records(PATH)
        assert stored is not None
        assert stored["v"].to_pylist() == ["first"]
    finally:
        pa.unregister_extension_type(timestamp.extension_name)


def test_sqlite_strict_add_reports_a_stored_id_read_error() -> None:
    """A failed lookup reports the backend read error before queueing the row."""
    with SQLiteConnector(":memory:") as sqlite:
        db = ConnectorArrowDatabase(sqlite)
        db.add_record(PATH, b"x", pa.table({"v": [1]}), flush=True)
        conn = sqlite._require_open()  # pyright: ignore[reportPrivateUsage]

        def authorize(
            action: int,
            _table: str | None,
            column: str | None,
            _database: str | None,
            _trigger: str | None,
        ) -> int:
            if action == SQLITE_READ and column == "__record_id":
                return SQLITE_DENY
            return SQLITE_OK

        conn.set_authorizer(authorize)
        try:
            with pytest.raises(OrcapodDatabaseReadError) as info:
                db.add_record(PATH, b"y", pa.table({"v": [2]}))
        finally:
            conn.set_authorizer(None)
        assert info.value.record_path == PATH
        assert isinstance(info.value.__cause__, DatabaseError)
        db.flush()
        stored = db.get_all_records(PATH)
        assert stored is not None and stored["v"].to_pylist() == [1]


@pytest.mark.parametrize("committed", [False, True])
@pytest.mark.parametrize("skip_duplicates", [False, True])
def test_delta_refuses_pending_struct_id_coercion(
    tmp_path: Path, committed: bool, skip_duplicates: bool
) -> None:
    """Main refuses the repeat, and the original pending rows still flush."""
    pending_type = pa.struct([("key", pa.int64()), ("extra", pa.int64())])
    incoming_type = pa.struct([("key", pa.int64())])
    db = DeltaTableDatabase(tmp_path)
    if committed:
        seed = pa.table({"id": pa.array([{"key": 0}], type=pending_type), "v": [0]})
        db.add_records(PATH, seed, record_id_column="id", flush=True)
    first = pa.table({"id": pa.array([{"key": 1}], type=pending_type), "v": [1]})
    repeat = pa.table({"id": pa.array([{"key": 1}], type=incoming_type), "v": [2]})
    db.add_records(PATH, first, record_id_column="id")
    with pytest.raises(
        InputValidationError,
        match=rf"{re.escape(str(incoming_type))}.*pending batch.*{re.escape(str(pending_type))}",
    ):
        db.add_records(
            PATH,
            repeat,
            record_id_column="id",
            schema_handling="coerce",
            skip_duplicates=skip_duplicates,
        )
    db.flush()
    stored = db.get_all_records(PATH, record_id_column="id")
    assert stored is not None
    assert stored.sort_by("v")["v"].to_pylist() == ([0, 1] if committed else [1])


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


@pytest.mark.parametrize("skip_duplicates", [False, True])
@pytest.mark.parametrize("id_committed_before_add", [False, True])
@pytest.mark.parametrize(
    ("key", "payload"),
    [(b"new", "taken"), (b"existing", "fresh"), (b"existing", "taken")],
    ids=["payload-only", "id-only", "both"],
)
def test_sqlite_store_with_a_unique_payload_index(
    tmp_path: Path,
    skip_duplicates: bool,
    id_committed_before_add: bool,
    key: bytes,
    payload: str,
) -> None:
    """Apply the ID policy while preserving SQLite's other unique conflicts."""
    location = str(tmp_path / "store.sqlite")
    with SQLiteConnector(location) as first, SQLiteConnector(location) as second:
        writer, other = ConnectorArrowDatabase(first), ConnectorArrowDatabase(second)
        other.add_record(PATH, b"owner", pa.table({"payload": ["taken"]}), flush=True)
        name = next(n for n in second.get_table_names() if n.startswith("o1_"))
        conn = second._require_open()
        _ = conn.execute(f'CREATE UNIQUE INDEX payload_unique ON "{name}" (payload)')
        conn.commit()

        original = pa.table({"payload": ["original"]})
        if id_committed_before_add:
            other.add_record(PATH, b"existing", original, flush=True)
        incoming = pa.table({"payload": [payload]})
        if id_committed_before_add and key == b"existing" and not skip_duplicates:
            with pytest.raises(ValueError, match="already exist.*stored"):
                writer.add_record(PATH, key, incoming)
        else:
            writer.add_record(PATH, key, incoming, skip_duplicates=skip_duplicates)
        if not id_committed_before_add:
            other.add_record(PATH, b"existing", original, flush=True)
        writer.flush()

        stored = other.get_all_records(PATH, record_id_column="id")
        assert stored is not None
        expected = {b"existing": "original", b"owner": "taken"}
        if key == b"new" and not skip_duplicates:
            expected = {b"existing": "original", b"new": "taken"}
        assert stored.num_rows == len(expected)
        assert {row["id"]: row["payload"] for row in stored.to_pylist()} == expected
