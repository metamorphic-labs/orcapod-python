"""A SpiralDB connector in store mode, under ``ConnectorArrowDatabase`` (ITL-1840).

On the fake (``fake_spiral_sdk``); no live SpiralDB. Store mode is private: a
``SpiralDBConnector`` built with ``_store=True``. The tests cover each table kind's
layout written and read back, the write rules of ITL-1386, refusals of tables that are
not the store's, the data-context checks and the listing the stale-layout check uses.
"""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.contexts.stored import tables_of_another_layout
from orcapod.core.operators import SelectDataColumns
from orcapod.core.sources.cached_source import CachedSource
from orcapod.databases import ConnectorArrowDatabase, SpiralDBConnector
from orcapod.databases import spiral_store as codec
from orcapod.databases import spiral_store_identity as identity
from orcapod.databases.spiral_store_identity import SpiralStoreTableCollisionError
from orcapod.databases.spiraldb_store_tables import StoreTables
from orcapod.errors import InputValidationError, SpiralDBWriteNotSupportedError
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.side_effects import SideEffectPod, sink_pod
from orcapod.sources import ArrowTableSource, DictSource
from orcapod.types import CacheMode
from tests.test_databases import fake_spiral_sdk as fake

CONTEXT = "std:v1:default"
H = "0123456789abcdef" * 4
RESULT = ("my_fn", H, "v0", "python.function.v1", "rev1", "rdb_v1")
utc = dt.timezone.utc


@pytest.fixture
def root(tmp_path: Path) -> Iterator[Path]:
    with fake.install(tmp_path):
        yield tmp_path


def store(project: str = "p", dataset: str = "d") -> SpiralDBConnector:
    return SpiralDBConnector(project, dataset, _store=True)


def tables_of(connector: SpiralDBConnector) -> StoreTables:
    tables = connector._store_tables()  # pyright: ignore[reportPrivateUsage]
    assert tables is not None
    return tables


def rows(ids: list[str], *, context: str = CONTEXT, offset: int = 0) -> pa.Table:
    """Rows of a stored table: names the codec escapes, an instant, a struct."""
    n = len(ids)
    return pa.table(
        {
            "__record_id": pa.array([i.encode() for i in ids], pa.large_binary()),
            "__data_context": pa.array([context] * n, pa.large_string()),
            "a.b": pa.array([offset + i for i in range(n)], pa.int64()),
            "__pod_ts": pa.array(
                [dt.datetime(2026, 1, 1, tzinfo=utc)] * n, pa.timestamp("us", tz="UTC")
            ),
            "s": pa.array([{"x": i} for i in range(n)], pa.struct([("x", pa.int8())])),
        }
    )


def by_id(table: pa.Table) -> pa.Table:
    return table.sort_by("__record_id")


def _client() -> Any:
    return fake.FakeClient()


def _table(name: str) -> Any:
    return _client().keyed_table("p", "d", name)


def _tables() -> list[dict[str, Any]]:
    return fake.FakeClient()._store.tables()  # pyright: ignore[reportPrivateUsage]


# ------------------------------------------------------------------ write and read


@pytest.mark.usefixtures("root")
def test_rows_round_trip() -> None:
    db = ConnectorArrowDatabase(store())
    written = rows(["r1", "r0", "r2"])
    db.add_records(RESULT, written, record_id_column="__record_id")
    assert db.table_exists(RESULT)  # pending
    db.flush()
    assert db.table_exists(RESULT)
    got = db.get_all_records(RESULT, record_id_column="__record_id")
    assert got is not None
    assert by_id(got).equals(by_id(written))
    one = db.get_record_by_id(RESULT, b"r2", record_id_column="__record_id")
    assert one is not None and one.column("a.b").to_pylist() == [2]
    some = db.get_records_by_ids(RESULT, [b"r2", b"r0"], record_id_column="__record_id")
    assert some is not None and set(some["a.b"].to_pylist()) == {1, 2}
    schema = db.get_table_schema(RESULT)
    assert schema is not None and schema.names == written.schema.names


@pytest.mark.usefixtures("root")
def test_the_table_is_named_from_its_full_path_and_records_it() -> None:
    db = ConnectorArrowDatabase(store()).at("team", "store")
    db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id")
    db.flush()
    full = ("team", "store", *RESULT)
    table = _table(identity.spiral_store_table_name(full))
    metadata = table.get_metadata()
    record = identity.read_store_table_metadata(metadata)
    assert record == identity.StoreTableRecord(full, "rdb_v1", CONTEXT)
    manifest = codec.read_manifest(metadata, full)
    assert manifest is not None and "a.b" in manifest.schema.names
    # the stored column names are the codec's, not Orcapod's
    assert "a.b" not in table.schema().names


@pytest.mark.usefixtures("root")
def test_a_path_too_long_for_a_joined_name_is_stored() -> None:
    long_path = ("f" * 300, H, "v0", "python.function.v1", f"schema:{H}", "pdb_v2")
    db = ConnectorArrowDatabase(store())
    db.add_records(long_path, rows(["r0"]), record_id_column="__record_id")
    db.flush()
    assert len(identity.spiral_store_table_name(long_path)) <= 164
    assert db.list_table_paths(("f" * 300,)) == [long_path]


@pytest.mark.usefixtures("root")
def test_a_new_connector_reads_what_another_wrote() -> None:
    ConnectorArrowDatabase(store()).add_records(
        RESULT, rows(["r0"]), record_id_column="__record_id", flush=True
    )
    fresh = ConnectorArrowDatabase(store())
    assert fresh.table_exists(RESULT)
    got = fresh.get_all_records(RESULT, record_id_column="__record_id")
    assert got is not None and got.num_rows == 1


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("order", ["as_written", "reversed"])
def test_rows_with_the_columns_in_another_order_append(order: str) -> None:
    """Columns match by name: an append with the columns in any order is one table."""
    db = ConnectorArrowDatabase(store())
    db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id", flush=True)
    second = rows(["r1"], offset=10)
    if order == "reversed":
        second = second.select(list(reversed(second.column_names)))
    db.add_records(RESULT, second, record_id_column="__record_id", flush=True)
    got = ConnectorArrowDatabase(store()).get_all_records(
        RESULT, record_id_column="__record_id"
    )
    assert got is not None
    assert dict(zip(got["__record_id"].to_pylist(), got["a.b"].to_pylist())) == {
        b"r0": 0,
        b"r1": 10,
    }
    assert got.schema.names == rows(["x"]).schema.names


# ------------------------------------------------- the write rules of ITL-1386


@pytest.mark.usefixtures("root")
def test_a_stored_id_is_refused_without_buffering_other_rows() -> None:
    """A write to a stored id raises unless ``skip_duplicates``; nothing of the add is
    buffered."""
    db = ConnectorArrowDatabase(store())
    db.add_records(RESULT, rows(["r0", "r1"]), record_id_column="__record_id")
    db.flush()
    with pytest.raises(ValueError, match="already exist.*stored"):
        db.add_records(
            RESULT, rows(["r9", "r1"], offset=100), record_id_column="__record_id"
        )
    with pytest.raises(ValueError, match="already exist.*stored"):
        db.add_record(RESULT, b"r0", rows(["r0"]).drop_columns(["__record_id"]))
    db.flush()
    got = db.get_all_records(RESULT, record_id_column="__record_id")
    assert got is not None
    assert dict(zip(got["__record_id"].to_pylist(), got["a.b"].to_pylist())) == {
        b"r0": 0,
        b"r1": 1,
    }


@pytest.mark.usefixtures("root")
def test_a_pending_id_is_refused_unless_skipped() -> None:
    db = ConnectorArrowDatabase(store())
    db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id")
    with pytest.raises(ValueError, match="already exist in the pending batch"):
        db.add_records(RESULT, rows(["r0"], offset=5), record_id_column="__record_id")
    db.add_records(
        RESULT,
        rows(["r0", "r1"], offset=5),
        record_id_column="__record_id",
        skip_duplicates=True,
    )
    db.flush()
    got = db.get_all_records(RESULT, record_id_column="__record_id")
    assert got is not None
    assert dict(zip(got["__record_id"].to_pylist(), got["a.b"].to_pylist())) == {
        b"r0": 0,
        b"r1": 6,
    }


@pytest.mark.usefixtures("root")
def test_skip_duplicates_keeps_stored_rows_and_writes_the_rest() -> None:
    db = ConnectorArrowDatabase(store())
    db.add_records(RESULT, rows(["r0", "r1"]), record_id_column="__record_id")
    db.flush()
    db.add_records(RESULT, rows(["r2"]), record_id_column="__record_id")
    db.flush()
    again = rows(["r1", "r3"], offset=100)
    db.add_records(RESULT, again, record_id_column="__record_id", skip_duplicates=True)
    db.flush()
    got = db.get_all_records(RESULT, record_id_column="__record_id")
    assert got is not None
    values = dict(zip(got["__record_id"].to_pylist(), got["a.b"].to_pylist()))
    assert values == {b"r0": 0, b"r1": 1, b"r2": 0, b"r3": 101}


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("skip_duplicates", [False, True])
def test_an_id_another_writer_stored_since_the_add_keeps_its_first_commit(
    skip_duplicates: bool,
) -> None:
    """Accepted when added, stored by another writer before this flush: the stored row
    is kept (a SpiralDB append would replace it), the other keys are written."""
    a = ConnectorArrowDatabase(store())
    b = ConnectorArrowDatabase(store())
    b.add_records(RESULT, rows(["seed"]), record_id_column="__record_id", flush=True)
    a.add_records(
        RESULT,
        rows(["x", "y"], offset=100),
        record_id_column="__record_id",
        skip_duplicates=skip_duplicates,
    )
    b.add_records(RESULT, rows(["x"]), record_id_column="__record_id", flush=True)
    a.flush()
    got = ConnectorArrowDatabase(store()).get_all_records(
        RESULT, record_id_column="__record_id"
    )
    assert got is not None
    assert dict(zip(got["__record_id"].to_pylist(), got["a.b"].to_pylist())) == {
        b"seed": 0,
        b"x": 0,
        b"y": 101,
    }


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize(
    "asked",
    [[b"r1", b"r3"], [b"r3", b"r1"], [b"a", b"r2", b"zz"], [b"q"], []],
    ids=["two", "two reversed", "around the stored", "none stored", "empty"],
)
def test_stored_ids_are_answered_by_one_key_range_read(asked: list[bytes]) -> None:
    """``existing_record_ids``: one scan of the key column over the asked range, never
    the whole table."""
    connector = store()
    db = ConnectorArrowDatabase(connector)
    db.add_records(
        RESULT, rows(["r0", "r1", "r2", "r3"]), record_id_column="__record_id"
    )
    db.flush()
    tables = tables_of(connector)
    name = tables.table_name(RESULT)
    fake.scan_log.clear()
    fake.count_log.clear()
    held = tables.existing_record_ids(name, set(asked))
    scans = [*fake.scan_log, *fake.count_log]
    assert held == set(asked) & {b"r0", b"r1", b"r2", b"r3"}
    keyed = [s for s in scans if s.columns == ["__record_id"] and s.filter is not None]
    if asked:
        assert len(keyed) == 1
        (bounds,) = [s.filter.terms for s in keyed]
        assert [(n, op) for n, _, op in bounds] == [
            ("__record_id", ">="),
            ("__record_id", "<="),
        ]
        assert [v.value for _, v, _ in bounds] == [min(asked), max(asked)]
    assert all(s.columns == ["__record_id"] for s in scans), scans


@pytest.mark.usefixtures("root")
def test_another_schema_is_refused() -> None:
    db = ConnectorArrowDatabase(store())
    db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id", flush=True)
    other = rows(["r1"]).append_column("more", pa.array([1]))
    fresh = ConnectorArrowDatabase(store())
    with pytest.raises((ValueError, InputValidationError), match="(?i)schema|column"):
        fresh.add_records(RESULT, other, record_id_column="__record_id", flush=True)


@pytest.mark.usefixtures("root")
def test_a_column_of_other_field_metadata_is_refused_on_append() -> None:
    """Storage metadata must match on append (ITL-1334, ITL-1386)."""
    db = ConnectorArrowDatabase(store())
    first = rows(["r0"])
    field = first.schema.field("a.b").with_metadata({"unit": "m"})
    first = first.set_column(2, field, first.column("a.b"))
    db.add_records(RESULT, first, record_id_column="__record_id", flush=True)
    second = rows(["r1"])
    other = second.schema.field("a.b").with_metadata({"unit": "s"})
    second = second.set_column(2, other, second.column("a.b"))
    with pytest.raises(InputValidationError, match="a.b"):
        ConnectorArrowDatabase(store()).add_records(
            RESULT, second, record_id_column="__record_id"
        )


# ---------------------------------------------------------------- refusals


@pytest.mark.parametrize(
    "bad",
    [
        rows(["r0"]).drop_columns(["__data_context"]),
        pa.concat_tables([rows(["r0"]), rows(["r1"], context="std:v2:other")]),
        rows(["r0"]).set_column(
            4, "s", pa.array([None], pa.struct([("x", pa.int8())]))
        ),
    ],
    ids=["no data context", "two data contexts", "a null struct"],
)
@pytest.mark.usefixtures("root")
def test_rows_the_store_cannot_keep_are_refused_before_anything_is_written(
    bad: pa.Table,
) -> None:
    db = ConnectorArrowDatabase(store())
    with pytest.raises((ValueError, codec.UnstorableInSpiralError)):
        db.add_records(RESULT, bad, record_id_column="__record_id")
    assert _tables() == []


@pytest.mark.usefixtures("root")
def test_a_column_the_codec_cannot_keep_is_named_by_require_storable() -> None:
    """A job attaching the database is refused before it runs, naming the column."""
    from orcapod.errors import UnstorableColumnError

    db = ConnectorArrowDatabase(store())
    with pytest.raises(UnstorableColumnError, match="d"):
        db.require_storable(pa.schema([pa.field("d", pa.duration("s"))]))
    db.require_storable(rows(["r0"]).schema)


def _make_table(name: str, metadata: dict[str, bytes], *, with_rows: bool) -> None:
    key = pa.schema([pa.field("__record_id", pa.large_binary(), nullable=False)])
    table = _client().project("p").create_keyed_table("d", name, key)
    if metadata:
        table.set_metadata(metadata)
    if with_rows:
        _ = table.append(
            pa.table(
                {
                    "__record_id": pa.array([b"x"], pa.large_binary()),
                    "v": pa.array([1]),
                }
            )
        )


@pytest.mark.usefixtures("root")
def test_a_table_of_another_path_under_the_name_is_refused() -> None:
    other = ("another", "rdb_v1")
    _make_table(
        identity.spiral_store_table_name(RESULT),
        identity.store_table_metadata(other, CONTEXT),
        with_rows=False,
    )
    db = ConnectorArrowDatabase(store())
    with pytest.raises(SpiralStoreTableCollisionError, match="another"):
        _ = db.table_exists(RESULT)
    with pytest.raises(SpiralStoreTableCollisionError):
        db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id", flush=True)


@pytest.mark.usefixtures("root")
def test_a_foreign_table_with_rows_and_no_record_is_refused() -> None:
    _make_table(identity.spiral_store_table_name(RESULT), {}, with_rows=True)
    db = ConnectorArrowDatabase(store())
    with pytest.raises(SpiralStoreTableCollisionError, match="no store manifest"):
        _ = db.table_exists(RESULT)
    with pytest.raises(SpiralStoreTableCollisionError):
        _ = db.get_all_records(RESULT)
    with pytest.raises(SpiralStoreTableCollisionError):
        db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id")


@pytest.mark.usefixtures("root")
def test_an_empty_table_without_a_record_is_adopted() -> None:
    """A creation that stopped before the first write."""
    _make_table(identity.spiral_store_table_name(RESULT), {}, with_rows=False)
    db = ConnectorArrowDatabase(store())
    assert not db.table_exists(RESULT)
    db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id", flush=True)
    got = db.get_all_records(RESULT, record_id_column="__record_id")
    assert got is not None and got.num_rows == 1


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize(
    "key",
    [
        pa.field("k", pa.large_string(), nullable=False),
        pa.field("__record_id", pa.large_string(), nullable=False),
    ],
    ids=["another name", "another type"],
)
def test_an_empty_table_with_another_key_is_refused_untouched(
    key: "pa.Field[Any]",
) -> None:
    name = identity.spiral_store_table_name(RESULT)
    _ = _client().project("p").create_keyed_table("d", name, pa.schema([key]))
    db = ConnectorArrowDatabase(store())
    with pytest.raises(SpiralStoreTableCollisionError, match="key"):
        db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id", flush=True)
    assert _table(name).get_metadata() == {}


@pytest.mark.usefixtures("root")
def test_a_path_too_long_to_record_is_refused_before_any_table_is_made() -> None:
    path = ("x" * 9000, "rdb_v1")
    db = ConnectorArrowDatabase(store())
    with pytest.raises(ValueError, match="path|entry"):
        db.add_records(path, rows(["r0"]), record_id_column="__record_id", flush=True)
    assert _tables() == []


@pytest.mark.usefixtures("root")
def test_a_recorded_table_with_no_rows_is_new_to_any_first_writer() -> None:
    """A first write that failed after its metadata leaves a table any first writer may
    record again, with another schema too."""
    other = rows(["r0"]).drop_columns(["s"])
    manifest = codec.new_manifest(RESULT, "rdb_v1", other.schema)
    _make_table(
        identity.spiral_store_table_name(RESULT),
        {
            **identity.store_table_metadata(RESULT, CONTEXT),
            **codec.manifest_entries(manifest),
        },
        with_rows=False,
    )
    db = ConnectorArrowDatabase(store())
    assert not db.table_exists(RESULT)
    written = rows(["r0", "r1"])
    db.add_records(RESULT, written, record_id_column="__record_id", flush=True)
    got = ConnectorArrowDatabase(store()).get_all_records(
        RESULT, record_id_column="__record_id"
    )
    assert got is not None and by_id(got).equals(by_id(written))


@pytest.mark.usefixtures("root")
def test_a_recorded_empty_table_with_a_corrupt_manifest_is_refused() -> None:
    """Metadata that cannot be decoded never equals anything, so a table whose manifest
    chunk is corrupt is never recorded over."""
    manifest = codec.new_manifest(RESULT, "rdb_v1", rows(["x"]).schema)
    entries = codec.manifest_entries(manifest)
    corrupt = {
        **entries,
        f"{codec.MANIFEST_KEY}/0": entries[f"{codec.MANIFEST_KEY}/0"] + b" ",
    }
    name = identity.spiral_store_table_name(RESULT)
    _make_table(
        name,
        {**identity.store_table_metadata(RESULT, CONTEXT), **corrupt},
        with_rows=False,
    )
    db = ConnectorArrowDatabase(store())
    with pytest.raises(SpiralStoreTableCollisionError):
        db.add_records(RESULT, rows(["a0"]), record_id_column="__record_id", flush=True)
    assert (
        _table(name).get_metadata()[f"{codec.MANIFEST_KEY}/0"]
        == corrupt[f"{codec.MANIFEST_KEY}/0"]
    )


# ------------------------------------------------------------- data contexts


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("context", ["std:v999:default", "v1", "not a key", ""])
def test_a_data_context_this_orcapod_cannot_resolve_is_refused_before_anything(
    context: str,
) -> None:
    """A table recording a data context key no reader can resolve would be unreadable:
    such rows (an unknown key, or a short one) are refused when they are added, before
    they are buffered, and by a write that reaches the store directly, before any table
    is created."""
    db = ConnectorArrowDatabase(store())
    with pytest.raises(InputValidationError, match="data context"):
        db.add_records(
            RESULT, rows(["r0"], context=context), record_id_column="__record_id"
        )
    assert not db.table_exists(RESULT)
    assert db.get_record_by_id(RESULT, b"r0", record_id_column="__record_id") is None
    db.flush()
    tables = tables_of(store())
    name = tables.table_name(RESULT)
    with pytest.raises(InputValidationError, match="data context"):
        tables.write(name, rows(["r0"], context=context))
    assert _tables() == []


@pytest.mark.usefixtures("root")
def test_two_data_contexts_buffered_for_one_table_are_refused_before_it_is_made() -> (
    None
):
    db = ConnectorArrowDatabase(store())
    db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id")
    with pytest.raises(InputValidationError, match="data context"):
        db.add_records(
            RESULT, rows(["r1"], context="std:v2:other"), record_id_column="__record_id"
        )
    assert _tables() == []


@pytest.mark.usefixtures("root")
def test_rows_of_another_data_context_are_refused_before_they_are_buffered() -> None:
    """Rows of another data context than the table records are refused when they are
    added (naming both keys), before they are buffered: a flush asked for with them
    writes nothing, not even another table's pending batch."""
    ConnectorArrowDatabase(store()).add_records(
        RESULT, rows(["old"]), record_id_column="__record_id", flush=True
    )
    recorded = "std:v0:legacy"
    _table(identity.spiral_store_table_name(RESULT)).set_metadata(
        identity.store_table_metadata(RESULT, recorded)
    )
    other = (*RESULT[:-1], "rdb_v9")
    db = ConnectorArrowDatabase(store())
    db.add_records(other, rows(["valid"]), record_id_column="__record_id")
    with pytest.raises(InputValidationError) as raised:
        db.add_records(
            RESULT, rows(["bad"]), record_id_column="__record_id", flush=True
        )
    assert recorded in str(raised.value) and CONTEXT in str(raised.value)
    assert not ConnectorArrowDatabase(store()).table_exists(other)
    assert db.table_exists(other)
    db.flush()
    assert ConnectorArrowDatabase(store()).table_exists(other)
    stored = _client().keyed_table("p", "d", identity.spiral_store_table_name(RESULT))
    keys = stored.scan(["__record_id"]).to_table()["__record_id"].to_pylist()
    assert keys == [b"old"]


@pytest.mark.usefixtures("root")
def test_a_table_of_another_data_context_made_after_buffering_is_refused_at_flush() -> (
    None
):
    db = ConnectorArrowDatabase(store())
    db.add_records(RESULT, rows(["mine"]), record_id_column="__record_id")
    ConnectorArrowDatabase(store()).add_records(
        RESULT, rows(["old"]), record_id_column="__record_id", flush=True
    )
    recorded = "std:v0:legacy"
    _table(identity.spiral_store_table_name(RESULT)).set_metadata(
        identity.store_table_metadata(RESULT, recorded)
    )
    with pytest.raises(InputValidationError) as raised:
        db.flush()
    assert recorded in str(raised.value) and CONTEXT in str(raised.value)
    stored = _client().keyed_table("p", "d", identity.spiral_store_table_name(RESULT))
    keys = stored.scan(["__record_id"]).to_table()["__record_id"].to_pylist()
    assert keys == [b"old"]


@pytest.mark.usefixtures("root")
def test_logical_types_are_read_with_the_data_context_the_table_records(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import orcapod.contexts as contexts

    db = ConnectorArrowDatabase(store())
    db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id", flush=True)
    asked: list[object] = []
    real = contexts.resolve_context

    def resolve(context_info: Any = None) -> Any:
        asked.append(context_info)
        return real(context_info)

    monkeypatch.setattr(contexts, "resolve_context", resolve)
    fresh = ConnectorArrowDatabase(store())
    assert fresh.get_all_records(RESULT, record_id_column="__record_id") is not None
    assert CONTEXT in asked


# ------------------------------------------------------------- logical types


def _with_path_column(table: pa.Table, *, live: bool) -> pa.Table:
    from pathlib import Path as PathValue

    from orcapod.contexts import get_default_context
    from orcapod.logical_types.canonical_form import storage_form_schema

    converter = get_default_context().type_converter
    paths = converter.python_dicts_to_arrow_table(
        [{"p": PathValue(f"a/{i}")} for i in range(table.num_rows)],
        python_schema={"p": PathValue},
    )
    if not live:
        schema = storage_form_schema(paths.schema)
        column: Any = paths.column("p").combine_chunks()  # an extension array
        paths = pa.Table.from_arrays([column.storage], schema=schema)
    return table.append_column(paths.schema.field("p"), paths.column("p"))


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("first_live", [True, False])
def test_a_logical_type_live_or_in_storage_form_is_one_column(first_live: bool) -> None:
    db = ConnectorArrowDatabase(store())
    first = _with_path_column(rows(["r0"]), live=first_live)
    second = _with_path_column(rows(["r1"]), live=not first_live)
    db.add_records(RESULT, first, record_id_column="__record_id", flush=True)
    db.add_records(RESULT, second, record_id_column="__record_id", flush=True)
    got = ConnectorArrowDatabase(store()).get_all_records(
        RESULT, record_id_column="__record_id"
    )
    assert got is not None and got.num_rows == 2
    assert isinstance(got.schema.field("p").type, pa.BaseExtensionType)


@pytest.mark.usefixtures("root")
def test_a_storage_form_identifier_no_type_is_registered_for_is_kept_as_given() -> None:
    field = pa.field(
        "u",
        pa.large_string(),
        metadata={
            b"ARROW:extension:name": b"test.unregistered.kind",
            b"ARROW:extension:metadata": b'{"version":1}',
        },
    )
    table = rows(["r0"]).append_column(field, pa.array(["x"], pa.large_string()))
    db = ConnectorArrowDatabase(store())
    db.add_records(RESULT, table, record_id_column="__record_id", flush=True)
    got = ConnectorArrowDatabase(store()).get_all_records(
        RESULT, record_id_column="__record_id"
    )
    assert got is not None
    assert got.schema.field("u").type == pa.large_string()
    assert got.schema.field("u").metadata == field.metadata
    assert got["u"].to_pylist() == ["x"]


# ---------------------------------------------------------------- listing


PATHS = [
    RESULT,
    ("my_fn", H, "v0", "python.function.v1", "rev1", "rdb_v0"),
    ("my_fn", H, "v0", "python.function.v1", f"schema:{H}", "pdb_v2"),
    ("my_fnx", H, "rdb_v1"),
    ("side_effects", "Notify Pod", f"schema:{H}", "tdb_v2"),
    ("my_op", H, "odb_v3"),
    ("my", "cache", "sdb_v2"),
]


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("order", ["forward", "reversed"])
def test_tables_are_listed_by_their_recorded_paths(order: str) -> None:
    db = ConnectorArrowDatabase(store())
    for path in PATHS if order == "forward" else list(reversed(PATHS)):
        db.add_records(path, rows(["r0"]), record_id_column="__record_id")
    db.flush()
    db.add_records(
        ("my_fn", "pending", "rdb_v1"), rows(["r0"]), record_id_column="__record_id"
    )
    _make_table("someone_elses", {}, with_rows=True)
    _make_table("o1_unmarked_" + "0" * 64, {}, with_rows=False)
    assert db.list_table_paths() == sorted([*PATHS, ("my_fn", "pending", "rdb_v1")])
    assert db.list_table_paths(("my_fn",)) == sorted(
        [p for p in PATHS if p[0] == "my_fn"] + [("my_fn", "pending", "rdb_v1")]
    )
    assert db.list_table_paths(("side_effects", "Notify Pod")) == [PATHS[4]]
    assert db.at("my_fn").list_table_paths((H,)) == sorted(
        p[1:] for p in PATHS if p[:2] == ("my_fn", H)
    )


@pytest.mark.usefixtures("root")
def test_stale_layouts_are_found_by_their_recorded_paths() -> None:
    """ITL-954: by the recorded path, never by a computed hash."""
    db = ConnectorArrowDatabase(store())
    for path in PATHS:
        db.add_records(path, rows(["r0"]), record_id_column="__record_id")
    db.flush()
    # Under ("my_fn",): the current result and pipeline tables, and one of layout
    # rdb_v0; ("my_fnx", ...) shares the name's beginning, not the path.
    assert tables_of_another_layout(db, ("my_fn",), result_revision="rev1") == [
        PATHS[1]
    ]


@pytest.mark.usefixtures("root")
def test_a_listed_table_recording_a_path_of_another_name_is_refused() -> None:
    _make_table(
        "o1_my_fn_" + "0" * 64,
        identity.store_table_metadata(RESULT, CONTEXT),
        with_rows=True,
    )
    with pytest.raises(SpiralStoreTableCollisionError, match="another name"):
        _ = ConnectorArrowDatabase(store()).list_table_paths(("my_fn",))


@pytest.mark.usefixtures("root")
def test_a_table_listed_before_its_record_is_listed_after_it() -> None:
    _make_table(identity.spiral_store_table_name(RESULT), {}, with_rows=False)
    db = ConnectorArrowDatabase(store())
    assert db.list_table_paths(("my_fn",)) == []
    db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id", flush=True)
    assert db.list_table_paths(("my_fn",)) == [RESULT]


def _rename(table_name: str, new_name: str) -> None:
    """Rename a table in the fake, keeping its id (as the service does)."""
    found = fake._store().find("p", "d", table_name)  # pyright: ignore[reportPrivateUsage]
    assert found is not None
    found["name"] = new_name
    root = fake._store().root  # pyright: ignore[reportPrivateUsage]
    (root / found["id"] / "table.json").write_text(json.dumps(found))


@pytest.mark.usefixtures("root")
def test_a_listed_table_renamed_since_its_record_was_read_is_refused() -> None:
    db = ConnectorArrowDatabase(store())
    db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id", flush=True)
    assert db.list_table_paths(("my_fn",)) == [RESULT]
    other = (*RESULT[:-1], "rdb_v9")
    _rename(
        identity.spiral_store_table_name(RESULT),
        identity.spiral_store_table_name(other),
    )
    with pytest.raises(SpiralStoreTableCollisionError, match="another name"):
        _ = db.list_table_paths(("my_fn",))
    with pytest.raises(SpiralStoreTableCollisionError, match="another name"):
        _ = ConnectorArrowDatabase(store()).list_table_paths(("my_fn",))


# ------------------------------------------------------ concurrent first writers


def _made_meanwhile(connector: SpiralDBConnector, make: Any) -> None:
    """Run ``make`` (another party's act) just before ``connector`` creates or opens a
    table for its first write."""
    tables = tables_of(connector)
    create_or_open = tables._create_or_open  # pyright: ignore[reportPrivateUsage]

    def other_first(table_name: str) -> Any:
        make(table_name)
        return create_or_open(table_name)

    tables._create_or_open = other_first  # pyright: ignore[reportPrivateUsage]


def _interleaved(first_rows: pa.Table, second_rows: pa.Table) -> Any:
    """Writer 1 judges the table absent; writer 2 then creates and fills it; then
    writer 1 goes on. Returns writer 1's database."""
    first = store()
    db1 = ConnectorArrowDatabase(first)
    db1.add_records(RESULT, first_rows, record_id_column="__record_id")

    def the_other_writer(_: str) -> None:
        ConnectorArrowDatabase(store()).add_records(
            RESULT, second_rows, record_id_column="__record_id", flush=True
        )

    _made_meanwhile(first, the_other_writer)
    return db1


def _reordered(table: pa.Table) -> pa.Table:
    return table.select(list(reversed(table.column_names)))


@pytest.mark.usefixtures("root")
def test_a_writer_never_overwrites_another_writers_manifest() -> None:
    other_schema = rows(["b0"]).drop_columns(["s"])
    db1 = _interleaved(rows(["a0"]), other_schema)
    with pytest.raises(SpiralStoreTableCollisionError):
        db1.flush()
    got = ConnectorArrowDatabase(store()).get_all_records(
        RESULT, record_id_column="__record_id"
    )
    assert got is not None and by_id(got).equals(by_id(other_schema))


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("second", ["same", "metadata order", "column order"])
def test_a_writer_of_an_equivalent_manifest_appends_beside_another(
    second: str,
) -> None:
    first = rows(["a0"]).replace_schema_metadata({"x": "1", "y": "2"})
    other = rows(["b0"]).replace_schema_metadata({"x": "1", "y": "2"})
    if second == "metadata order":
        other = rows(["b0"]).replace_schema_metadata({"y": "2", "x": "1"})
    elif second == "column order":
        other = _reordered(other)
    db1 = _interleaved(first, other)
    db1.flush()
    got = ConnectorArrowDatabase(store()).get_all_records(
        RESULT, record_id_column="__record_id"
    )
    assert got is not None
    assert set(got["__record_id"].to_pylist()) == {b"a0", b"b0"}
    # The writer's own connector reads the columns as the table records them.
    mine = db1.get_table_schema(RESULT)
    fresh = ConnectorArrowDatabase(store()).get_table_schema(RESULT)
    assert mine is not None and fresh is not None and mine.names == fresh.names


@pytest.mark.usefixtures("root")
def test_an_identity_of_another_path_made_meanwhile_is_never_recorded_over() -> None:
    other = identity.store_table_metadata(("another", "rdb_v1"), CONTEXT)
    connector = store()
    db = ConnectorArrowDatabase(connector)
    db.add_records(RESULT, rows(["a0"]), record_id_column="__record_id")
    _made_meanwhile(connector, lambda name: _make_table(name, other, with_rows=False))
    with pytest.raises(SpiralStoreTableCollisionError, match="another"):
        db.flush()
    metadata = _table(identity.spiral_store_table_name(RESULT)).get_metadata()
    assert identity.read_store_table_metadata(
        metadata
    ) == identity.read_store_table_metadata(other)
    assert codec.MANIFEST_KEY not in metadata


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("skip_duplicates", [False, True])
def test_a_first_writer_keeps_the_rows_another_writer_stored_meanwhile(
    skip_duplicates: bool,
) -> None:
    connector = store()
    db = ConnectorArrowDatabase(connector)
    db.add_records(
        RESULT,
        rows(["r1", "r9"], offset=100),
        record_id_column="__record_id",
        skip_duplicates=skip_duplicates,
    )

    def the_other_writer(_: str) -> None:
        ConnectorArrowDatabase(store()).add_records(
            RESULT, rows(["r1"]), record_id_column="__record_id", flush=True
        )

    _made_meanwhile(connector, the_other_writer)
    db.flush()
    got = ConnectorArrowDatabase(store()).get_all_records(
        RESULT, record_id_column="__record_id"
    )
    assert got is not None
    values = dict(zip(got["__record_id"].to_pylist(), got["a.b"].to_pylist()))
    assert values == {b"r1": 0, b"r9": 101}


# ------------------------------------------------------ private, plain, closed


@pytest.mark.usefixtures("root")
def test_a_store_mode_connector_is_not_saved() -> None:
    with pytest.raises(ValueError, match="not saved"):
        _ = store().to_config()
    with pytest.raises(ValueError, match="not saved"):
        _ = ConnectorArrowDatabase(store()).to_config()


@pytest.mark.usefixtures("root")
def test_raw_access_is_refused_in_store_mode() -> None:
    connector = store()
    for call in (
        lambda: connector.lookup_table("x"),
        lambda: list(connector.scan_batches("x")),
        lambda: list(connector.iter_batches('SELECT * FROM "x"')),
        lambda: connector.get_table_names(),
        lambda: connector.get_column_info("x"),
        lambda: connector.get_arrow_schema("x"),
    ):
        with pytest.raises(ValueError, match="store-mode"):
            _ = call()
    for write in (
        lambda: connector.create_table_if_not_exists("x", [], "__record_id"),
        lambda: connector.upsert_records("x", rows(["r0"]), "__record_id"),
        lambda: connector.existing_record_ids("x", "__record_id", {b"r0"}),
        lambda: connector.validate_records(rows(["r0"])),
    ):
        with pytest.raises(SpiralDBWriteNotSupportedError):
            write()


@pytest.mark.usefixtures("root")
def test_a_plain_connector_still_writes_nothing() -> None:
    """Main's behaviour: a database on a plain connector refuses every write."""
    db = ConnectorArrowDatabase(SpiralDBConnector("p", "d"))
    with pytest.raises(SpiralDBWriteNotSupportedError):
        db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id")
    with pytest.raises(SpiralDBWriteNotSupportedError):
        db.require_storable(rows(["r0"]).schema)
    assert _tables() == []


@pytest.mark.usefixtures("root")
def test_a_closed_store_connector_refuses_every_call_and_releases_its_tables() -> None:
    connector = store()
    db = ConnectorArrowDatabase(connector)
    shared = connector.share_client()
    connector.close()
    assert connector._store is None  # pyright: ignore[reportPrivateUsage]
    for call in (
        lambda: db.table_exists(RESULT),
        lambda: db.list_table_paths(),
        lambda: db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id"),
        lambda: db.require_storable(rows(["r0"]).schema),
    ):
        with pytest.raises(RuntimeError, match="closed"):
            _ = call()
    # the connector sharing its client keeps its own reference
    other = ConnectorArrowDatabase(shared)
    other.add_records(RESULT, rows(["r0"]), record_id_column="__record_id", flush=True)
    assert other.table_exists(RESULT)


@pytest.mark.usefixtures("root")
def test_an_existing_empty_table_is_read_as_no_rows() -> None:
    connector = store()
    tables = tables_of(connector)
    name = tables.table_name(RESULT)
    with pytest.raises(KeyError):
        _ = list(tables.scan(name))
    _make_table(name, identity.store_table_metadata(RESULT, CONTEXT), with_rows=False)
    fresh = tables_of(store())
    assert fresh.table_name(RESULT) == name
    assert not fresh.has_table(name)
    assert list(fresh.scan(name)) == []
    assert ConnectorArrowDatabase(store()).get_all_records(RESULT) is None


# ------------------------------------------------- every table kind, end to end

JOB = "itl1840"
SOURCE_ROWS = [{"k": "a", "x": 1}, {"k": "b", "x": 2}, {"k": "c", "x": 3}]
LAYOUTS = ("pdb_v2", "rdb_v1", "odb_v3", "sdb_v2", "tdb_v2")

calls: list[int] = []
delivered: list[int] = []


@function_pod(output_keys="double")
def double(x: int) -> int:
    calls.append(x)
    return 2 * x


def _deliver(double: int, ctx: Any) -> None:
    delivered.append(double)


def _job(database: ConnectorArrowDatabase, rows_given: list[dict[str, Any]]) -> Any:
    """A function node, a logged operator node and a sink: four table kinds."""
    job = PipelineJob(name=JOB, database=database)
    with job:
        source = DictSource(
            data=rows_given, tag_columns=["k"], tag_only_columns=True, source_id="src"
        )
        out = double.pod(source, label="dbl")
        SelectDataColumns(["double"])(out, label="sel")
        sink = sink_pod(_deliver)
        assert isinstance(sink, SideEffectPod)
        sink.process(out, label="sink")
    job.nodes["sel"].attach_databases(
        pipeline_database=database.at(JOB), cache_mode=CacheMode.LOG
    )
    return job


def _cached(database: ConnectorArrowDatabase) -> CachedSource:
    table = pa.table({"k": ["a", "b"], "x": [1, 2]})
    return CachedSource(
        ArrowTableSource(
            table, tag_columns=["k"], tag_only_columns=True, source_id="fixed"
        ),
        cache_database=database,
    )


@pytest.fixture
def _cleared() -> Iterator[None]:
    calls.clear()
    delivered.clear()
    yield
    calls.clear()
    delivered.clear()


@pytest.mark.usefixtures("root", "_cleared")
@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_every_table_kind_is_written_and_read_back(orchestrator: str) -> None:
    run = {"sync": SyncPipelineOrchestrator, "async": AsyncPipelineOrchestrator}
    database = ConnectorArrowDatabase(store())
    _ = _job(database, SOURCE_ROWS).run(orchestrator=run[orchestrator]())
    cached = _cached(database).as_table()
    assert sorted(calls) == [1, 2, 3] and sorted(delivered) == [2, 4, 6]

    fresh = ConnectorArrowDatabase(store())
    paths = fresh.list_table_paths()
    assert sorted(p[-1] for p in paths) == sorted(LAYOUTS)
    for path in paths:
        stored = fresh.get_all_records(path)
        assert stored is not None and stored.num_rows > 0, path
        assert set(stored.column("__data_context").to_pylist()) == {CONTEXT}, path

    # A second run in a fresh process reads what the first stored: no call, no delivery.
    calls.clear()
    delivered.clear()
    again = _job(fresh, SOURCE_ROWS)
    _ = again.run(orchestrator=run[orchestrator]())
    assert calls == [] and delivered == []
    assert sorted(again.nodes["dbl"].as_table()["double"].to_pylist()) == [2, 4, 6]
    assert sorted(again.nodes["sel"].as_table()["double"].to_pylist()) == [2, 4, 6]
    assert _cached(fresh).as_table().equals(cached)


@pytest.mark.usefixtures("root", "_cleared")
def test_a_new_input_adds_rows_to_every_table_and_keeps_the_others() -> None:
    database = ConnectorArrowDatabase(store())
    _ = _job(database, SOURCE_ROWS[:2]).run()
    before = {
        p: database.get_all_records(p, record_id_column="__rid")
        for p in database.list_table_paths()
    }
    calls.clear()
    delivered.clear()
    fresh = ConnectorArrowDatabase(store())
    _ = _job(fresh, SOURCE_ROWS).run()
    assert calls == [3] and delivered == [6]
    for path, earlier in before.items():
        assert earlier is not None
        now = fresh.get_all_records(path, record_id_column="__rid")
        assert now is not None
        kept = {r["__rid"]: r for r in now.to_pylist()}
        for row in earlier.to_pylist():
            assert kept[row["__rid"]] == row, path
        assert now.num_rows > earlier.num_rows, path


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize(
    "component",
    ["", "a/b", "a\0b", "\ud800"],
    ids=["empty", "slash", "nul", "not utf-8"],
)
@pytest.mark.parametrize("where", ["record path", "base path"])
def test_a_path_outside_the_store_path_domain_is_refused_before_anything(
    component: str, where: str
) -> None:
    """The store applies the one path domain its identity record and manifest apply
    (``require_store_path_domain``), in the record path and in the base path alike."""
    db = ConnectorArrowDatabase(store())
    with pytest.raises(ValueError, match="component"):
        if where == "record path":
            db.add_records(
                ("ok", component, "rdb_v1"),
                rows(["r0"]),
                record_id_column="__record_id",
            )
        else:
            db.at("base", component).add_records(
                RESULT, rows(["r0"]), record_id_column="__record_id"
            )
    db.flush()
    assert _tables() == []
    assert db.list_table_paths() == []
