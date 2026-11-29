"""
Tests for InMemoryArrowDatabase against the ArrowDatabaseProtocol protocol.

Mirrors test_delta_table_database.py — same behavioural assertions, no filesystem.
"""

from __future__ import annotations

import pyarrow as pa
import pytest

from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import InputValidationError
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def db():
    return InMemoryArrowDatabase()


def make_table(**columns: list) -> pa.Table:
    """Build a small PyArrow table from keyword column lists."""
    return pa.table({k: pa.array(v) for k, v in columns.items()})


def test_append_preview_matches_the_in_memory_store_with_reordered_fields() -> None:
    """Preview preserves the rows and schema of a valid reordered append."""
    database = InMemoryArrowDatabase()
    path = ("rows",)
    stored = make_table(key=[b"first"], value=[1])
    incoming = make_table(value=[2], key=[b"next"])
    database.add_records(path, stored, record_id_column="key", flush=True)

    preview = database.preview_appended_rows(stored, incoming)
    database.add_records(path, incoming, record_id_column="key", flush=True)
    actual = database.get_all_records(path, record_id_column="key")
    assert actual is not None
    assert preview.equals(actual)


@pytest.mark.parametrize(
    ("change", "error"),
    [
        ("metadata", InputValidationError),
        ("logical identity", InputValidationError),
        ("nullability", pa.ArrowInvalid),
        ("extra", pa.ArrowInvalid),
        ("missing", pa.ArrowInvalid),
        ("type", pa.ArrowInvalid),
    ],
)
def test_append_preview_refuses_the_same_schema_changes_as_the_in_memory_store(
    change: str, error: type[Exception]
) -> None:
    database = InMemoryArrowDatabase()
    path = ("rows",)
    value = pa.field("value", pa.int64(), metadata={b"unit": b"a"})
    stored = pa.Table.from_arrays(
        [pa.array([b"first"]), pa.array([1])],
        schema=pa.schema([pa.field("key", pa.binary()), value]),
    )
    incoming = stored.set_column(0, "key", pa.array([b"next"]))
    if change == "metadata":
        incoming = incoming.set_column(
            1, value.with_metadata({b"unit": b"b"}), pa.array([2])
        )
    elif change == "logical identity":
        incoming = incoming.set_column(
            1,
            value.with_metadata(
                {b"ARROW:extension:name": b"example.value", b"unit": b"a"}
            ),
            pa.array([2]),
        )
    elif change == "nullability":
        incoming = incoming.set_column(1, value.with_nullable(False), pa.array([2]))
    elif change == "extra":
        incoming = incoming.append_column("extra", pa.array([3]))
    elif change == "missing":
        incoming = incoming.drop(["value"])
    else:
        incoming = incoming.set_column(
            1,
            pa.field("value", pa.int32(), metadata=value.metadata),
            pa.array([2], pa.int32()),
        )

    database.add_records(path, stored, record_id_column="key", flush=True)
    with pytest.raises(error):
        database.add_records(path, incoming, record_id_column="key", flush=True)
    with pytest.raises(error):
        _ = database.preview_appended_rows(stored, incoming)
    actual = database.get_all_records(path, record_id_column="key")
    assert actual is not None and actual.equals(stored, check_metadata=True)


# ---------------------------------------------------------------------------
# 1. Protocol conformance
# ---------------------------------------------------------------------------


class TestProtocolConformance:
    def test_satisfies_arrow_database_protocol(self, db):
        assert isinstance(db, ArrowDatabaseProtocol)

    def test_has_add_record(self, db):
        assert callable(db.add_record)

    def test_has_add_records(self, db):
        assert callable(db.add_records)

    def test_has_get_record_by_id(self, db):
        assert callable(db.get_record_by_id)

    def test_has_get_all_records(self, db):
        assert callable(db.get_all_records)

    def test_has_get_records_by_ids(self, db):
        assert callable(db.get_records_by_ids)

    def test_has_get_records_with_column_value(self, db):
        assert callable(db.get_records_with_column_value)

    def test_has_flush(self, db):
        assert callable(db.flush)


# ---------------------------------------------------------------------------
# 2. Empty-table cases
# ---------------------------------------------------------------------------


class TestEmptyTable:
    PATH = ("source", "v1")

    def test_get_record_by_id_returns_none_when_empty(self, db):
        assert db.get_record_by_id(self.PATH, b"id-1", flush=True) is None

    def test_get_all_records_returns_none_when_empty(self, db):
        assert db.get_all_records(self.PATH) is None

    def test_get_records_by_ids_returns_none_when_empty(self, db):
        assert db.get_records_by_ids(self.PATH, [b"id-1"], flush=True) is None

    def test_get_records_with_column_value_returns_none_when_empty(self, db):
        assert (
            db.get_records_with_column_value(self.PATH, {"value": 1}, flush=True)
            is None
        )


# ---------------------------------------------------------------------------
# 3. add_record / get_record_by_id round-trip
# ---------------------------------------------------------------------------


class TestAddRecordRoundTrip:
    PATH = ("source", "v1")

    def test_added_record_retrievable_from_pending(self, db):
        record = make_table(value=[42])
        db.add_record(self.PATH, b"id-1", record)
        result = db.get_record_by_id(self.PATH, b"id-1")
        assert result is not None
        assert result.column("value").to_pylist() == [42]

    def test_added_record_retrievable_after_flush(self, db):
        record = make_table(value=[99])
        db.add_record(self.PATH, b"id-2", record)
        db.flush()
        result = db.get_record_by_id(self.PATH, b"id-2", flush=True)
        assert result is not None
        assert result.column("value").to_pylist() == [99]

    def test_record_id_column_not_in_result_by_default(self, db):
        record = make_table(value=[1])
        db.add_record(self.PATH, b"id-3", record)
        result = db.get_record_by_id(self.PATH, b"id-3")
        assert result is not None
        assert InMemoryArrowDatabase.RECORD_ID_COLUMN not in result.column_names

    def test_record_id_column_exposed_when_requested(self, db):
        record = make_table(value=[1])
        db.add_record(self.PATH, b"id-4", record)
        db.flush()
        result = db.get_record_by_id(
            self.PATH, b"id-4", record_id_column="my_id", flush=True
        )
        assert result is not None
        assert "my_id" in result.column_names
        assert result.column("my_id").to_pylist() == [b"id-4"]

    def test_unknown_record_returns_none(self, db):
        record = make_table(value=[1])
        db.add_record(self.PATH, b"id-5", record)
        db.flush()
        assert db.get_record_by_id(self.PATH, b"nonexistent", flush=True) is None


# ---------------------------------------------------------------------------
# 4. add_records / get_all_records
# ---------------------------------------------------------------------------


class TestAddRecordsRoundTrip:
    PATH = ("multi", "v1")

    def test_add_records_bulk_and_retrieve_all(self, db):
        records = make_table(__record_id=[b"a", b"b", b"c"], value=[10, 20, 30])
        db.add_records(self.PATH, records, record_id_column="__record_id")
        db.flush()
        result = db.get_all_records(self.PATH)
        assert result is not None
        assert result.num_rows == 3

    def test_get_all_records_includes_pending(self, db):
        records = make_table(__record_id=[b"x", b"y"], value=[1, 2])
        db.add_records(self.PATH, records, record_id_column="__record_id")
        # do NOT flush — should still be visible
        result = db.get_all_records(self.PATH)
        assert result is not None
        assert result.num_rows == 2

    def test_first_column_used_as_record_id_by_default(self, db):
        records = make_table(id=[b"r1", b"r2"], score=[5, 6])
        db.add_records(self.PATH, records)
        db.flush()
        result = db.get_all_records(self.PATH)
        assert result is not None
        assert result.num_rows == 2


# ---------------------------------------------------------------------------
# 5. Duplicate handling
# ---------------------------------------------------------------------------


class TestDuplicateHandling:
    PATH = ("dup", "v1")

    def test_skip_duplicates_true_does_not_raise(self, db):
        record = make_table(value=[1])
        db.add_record(self.PATH, b"dup-id", record)
        db.flush()
        # same id again — should silently skip
        db.add_record(self.PATH, b"dup-id", make_table(value=[2]), skip_duplicates=True)

    def test_skip_duplicates_false_raises_on_pending_duplicate(self, db):
        record = make_table(value=[1])
        db.add_record(self.PATH, b"dup-id2", record)
        with pytest.raises(ValueError):
            db.add_records(
                self.PATH,
                make_table(__record_id=[b"dup-id2"], value=[99]),
                record_id_column="__record_id",
                skip_duplicates=False,
            )

    def test_within_batch_deduplication_keeps_last(self, db):
        records = make_table(__record_id=[b"same", b"same"], value=[1, 2])
        db.add_records(self.PATH, records, record_id_column="__record_id")
        db.flush()
        result = db.get_all_records(self.PATH)
        assert result is not None
        assert result.num_rows == 1
        assert result.column("value").to_pylist() == [2]


# ---------------------------------------------------------------------------
# 6. get_records_by_ids
# ---------------------------------------------------------------------------


class TestGetRecordsByIds:
    PATH = ("byids", "v1")

    def _populate(self, db):
        records = make_table(__record_id=[b"a", b"b", b"c"], value=[10, 20, 30])
        db.add_records(self.PATH, records, record_id_column="__record_id")
        db.flush()

    def test_retrieves_subset(self, db):
        self._populate(db)
        result = db.get_records_by_ids(self.PATH, [b"a", b"c"], flush=True)
        assert result is not None
        assert result.num_rows == 2

    def test_returns_none_for_missing_ids(self, db):
        self._populate(db)
        result = db.get_records_by_ids(self.PATH, [b"z"], flush=True)
        assert result is None

    def test_empty_id_list_returns_none(self, db):
        self._populate(db)
        assert db.get_records_by_ids(self.PATH, [], flush=True) is None


# ---------------------------------------------------------------------------
# 7. get_records_with_column_value
# ---------------------------------------------------------------------------


class TestGetRecordsWithColumnValue:
    PATH = ("colval", "v1")

    def _populate(self, db):
        records = make_table(__record_id=[b"p", b"q", b"r"], category=["A", "B", "A"])
        db.add_records(self.PATH, records, record_id_column="__record_id")
        db.flush()

    def test_filters_by_column_value(self, db):
        self._populate(db)
        result = db.get_records_with_column_value(
            self.PATH, {"category": "A"}, flush=True
        )
        assert result is not None
        assert result.num_rows == 2

    def test_no_match_returns_none(self, db):
        self._populate(db)
        result = db.get_records_with_column_value(
            self.PATH, {"category": "Z"}, flush=True
        )
        assert result is None

    def test_accepts_mapping_and_collection_of_tuples(self, db):
        self._populate(db)
        result_mapping = db.get_records_with_column_value(
            self.PATH, {"category": "B"}, flush=True
        )
        result_tuples = db.get_records_with_column_value(
            self.PATH, [("category", "B")], flush=True
        )
        assert result_mapping is not None
        assert result_tuples is not None
        assert result_mapping.num_rows == result_tuples.num_rows


# ---------------------------------------------------------------------------
# 8. Hierarchical record_path
# ---------------------------------------------------------------------------


class TestHierarchicalPath:
    def test_deep_path_stores_and_retrieves(self, db):
        path = ("org", "project", "dataset", "v1")
        record = make_table(x=[7])
        db.add_record(path, b"deep-id", record)
        db.flush()
        result = db.get_record_by_id(path, b"deep-id", flush=True)
        assert result is not None
        assert result.column("x").to_pylist() == [7]

    def test_different_paths_are_independent(self, db):
        path_a = ("ns", "a")
        path_b = ("ns", "b")
        db.add_record(path_a, b"id-1", make_table(v=[1]))
        db.add_record(path_b, b"id-1", make_table(v=[2]))
        db.flush()
        result_a = db.get_record_by_id(path_a, b"id-1", flush=True)
        result_b = db.get_record_by_id(path_b, b"id-1", flush=True)
        assert result_a.column("v").to_pylist() == [1]
        assert result_b.column("v").to_pylist() == [2]

    def test_invalid_empty_path_raises(self, db):
        with pytest.raises(ValueError):
            db.add_record((), b"id-1", make_table(v=[1]))

    def test_path_with_unsafe_characters_raises(self, db):
        with pytest.raises(ValueError):
            db.add_record(("bad/path",), b"id-1", make_table(v=[1]))


# ---------------------------------------------------------------------------
# 9. Flush behaviour
# ---------------------------------------------------------------------------


class TestFlushBehaviour:
    PATH = ("flush", "v1")

    def test_flush_writes_pending_to_store(self, db):
        db.add_record(self.PATH, b"f1", make_table(v=[1]))
        db.add_record(self.PATH, b"f2", make_table(v=[2]))
        assert "flush/v1" in db._pending_batches  # records are buffered
        db.flush()
        assert "flush/v1" not in db._pending_batches  # pending cleared after flush
        result = db.get_all_records(self.PATH)
        assert result is not None
        assert result.num_rows == 2

    def test_multiple_flushes_accumulate_records(self, db):
        db.add_record(self.PATH, b"m1", make_table(v=[10]))
        db.flush()
        db.add_record(self.PATH, b"m2", make_table(v=[20]))
        db.flush()
        result = db.get_all_records(self.PATH)
        assert result is not None
        assert result.num_rows == 2


@pytest.mark.parametrize(
    "separate", [False, True], ids=["whole-flush", "scoped-result"]
)
def test_refused_result_batch_is_dropped_with_its_dependent_record(
    separate: bool,
) -> None:
    """A failed promotion clears the bad batch so a corrected write can proceed."""
    results = InMemoryArrowDatabase()
    pipeline = InMemoryArrowDatabase() if separate else results.at("pipeline")
    result_path = ("results",)
    pipeline_path = ("records",)
    prior = pa.table({"value": pa.array([1], type=pa.int64())})
    refused = pa.table({"value": pa.array([2], type=pa.int32())})
    corrected = pa.table({"value": pa.array([2], type=pa.int64())})

    results.add_record(result_path, b"prior", prior, flush=True)
    results.add_record(result_path, b"new", refused)
    attempt = results.pending_result(result_path, b"new")
    assert attempt is not None
    with pipeline.guard_record(pipeline_path, b"new", attempt):
        pipeline.add_record(pipeline_path, b"new", corrected)

    with pytest.raises(pa.ArrowInvalid):
        if separate:
            results.flush_result_batch(result_path, publish_records=True)
        else:
            results.flush()

    results.flush()
    pipeline.flush()
    assert results.get_all_records(result_path) == prior
    assert results.get_record_by_id(result_path, b"new") is None
    assert pipeline.get_all_records(pipeline_path) is None

    results.add_record(result_path, b"new", corrected)
    retry = results.pending_result(result_path, b"new")
    assert retry is not None and retry is not attempt
    with pipeline.guard_record(pipeline_path, b"new", retry):
        pipeline.add_record(pipeline_path, b"new", corrected)
    results.flush()
    pipeline.flush()
    assert results.get_record_by_id(result_path, b"new") == corrected
    assert pipeline.get_record_by_id(pipeline_path, b"new") == corrected


# ---------------------------------------------------------------------------
# 10. at() and base_path
# ---------------------------------------------------------------------------


class TestAtMethod:
    def test_base_path_is_empty_on_root_instance(self, db):
        assert db.base_path == ()
        assert isinstance(db.base_path, tuple)

    def test_at_sets_base_path(self, db):
        scoped = db.at("a", "b")
        assert scoped.base_path == ("a", "b")
        assert isinstance(scoped.base_path, tuple)

    def test_at_chaining_equivalent_to_multi_component(self, db):
        assert db.at("a").at("b").base_path == db.at("a", "b").base_path

    def test_at_does_not_modify_original(self, db):
        db.at("a", "b")
        assert db.base_path == ()

    def test_writes_through_scoped_view_readable_from_same_view(self, db):
        scoped = db.at("pipeline", "node1")
        record = make_table(value=[42])
        scoped.add_record(("outputs",), b"id1", record)
        result = scoped.get_record_by_id(("outputs",), b"id1")
        assert result is not None
        assert result.column("value").to_pylist() == [42]

    def test_scoped_write_not_visible_via_parent_at_same_path(self, db):
        scoped = db.at("pipeline", "node1")
        scoped.add_record(("outputs",), b"id1", make_table(value=[42]))
        # Parent sees ("outputs",) as a different key from ("pipeline","node1","outputs")
        assert db.get_record_by_id(("outputs",), b"id1") is None

    def test_two_scoped_views_share_storage(self, db):
        view_a = db.at("pipeline", "node1")
        view_b = db.at("pipeline", "node1")
        view_a.add_record(("outputs",), b"id1", make_table(value=[99]))
        view_a.flush()
        result = view_b.get_record_by_id(("outputs",), b"id1")
        assert result is not None
        assert result.column("value").to_pylist() == [99]

    def test_validate_record_path_checks_combined_depth(self, db):
        # max_hierarchy_depth=10 (default). Fill prefix with 9 components.
        deep_db = InMemoryArrowDatabase(max_hierarchy_depth=10)
        scoped = deep_db.at("a", "b", "c", "d", "e", "f", "g", "h", "i")
        # 9 prefix + 1 record_path = 10: OK
        scoped.add_record(("z",), b"id1", make_table(value=[1]))
        # 9 prefix + 2 record_path = 11: should raise
        with pytest.raises(ValueError):
            scoped.add_record(("z", "extra"), b"id2", make_table(value=[2]))

    def test_at_rejects_slash_in_component(self, db):
        with pytest.raises(ValueError, match="invalid character"):
            db.at("pipe/line")

    def test_at_rejects_null_in_component(self, db):
        with pytest.raises(ValueError, match="invalid character"):
            db.at("pipe\x00line")

    def test_at_rejects_empty_component(self, db):
        with pytest.raises(ValueError):
            db.at("")


# ---------------------------------------------------------------------------
# N. table_exists
# ---------------------------------------------------------------------------


class TestTableExists:
    def test_returns_false_when_path_absent(self, db):
        assert db.table_exists(("a", "b")) is False

    def test_returns_true_after_adding_record(self, db):
        record = make_table(val=[1])
        db.add_record(("mypath",), b"id1", record)
        assert db.table_exists(("mypath",)) is True

    def test_returns_true_before_flush(self, db):
        """Pending (pre-flush) writes count as existing."""
        record = make_table(val=[1])
        db.add_record(("pending_path",), b"id1", record)
        assert db.table_exists(("pending_path",)) is True

    def test_scoped_db_sees_correct_path(self, db):
        scoped = db.at("scope")
        record = make_table(val=[1])
        scoped.add_record(("sub",), b"id1", record)
        assert scoped.table_exists(("sub",)) is True
        assert db.table_exists(("scope", "sub")) is True
        assert db.table_exists(("sub",)) is False
