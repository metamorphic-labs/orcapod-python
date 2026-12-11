"""A SpiralDB connector in writable mode, under ``ConnectorArrowDatabase`` (ITL-1840).

On the fake (``fake_spiral_sdk``); no live SpiralDB. A ``SpiralDBKeyedConnector`` built
with ``writable=True``. The tests cover each
table kind's layout written and read back, the write rules of ITL-1386, refusals of
tables that are not the database's, the data-context checks and the listing the
stale-layout check uses.
"""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Iterator
from contextlib import nullcontext
from decimal import Decimal
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch

import pyarrow as pa
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.contexts.stored import (
    account_for_stale_tables,
    find_stale_tables,
    tables_of_another_layout,
)
from orcapod.core.operators import SelectDataColumns
from orcapod.core.sources.cached_source import CachedSource
from orcapod.databases import ConnectorArrowDatabase, SpiralDBKeyedConnector
from orcapod.databases import spiral_database_codec as codec
from orcapod.databases.spiraldb_keyed import identity as identity
from orcapod.databases.spiraldb_keyed.identity import SpiralTableCollisionError
from orcapod.databases.spiraldb_keyed.tables import SpiralDBTables
from orcapod.databases.spiraldb_keyed.write_scope import database_writes
from orcapod.errors import (
    InputValidationError,
    OrcapodDatabaseReadError,
    SideEffectLogDataContextError,
    SpiralDBWritePermissionError,
    SpiralDBWriteNotSupportedError,
)
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.pipeline.observer import NoOpObserver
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


def writable_connector(
    project: str = "p", dataset: str = "d"
) -> SpiralDBKeyedConnector:
    """A writable connector on the fake service."""
    return SpiralDBKeyedConnector(project, dataset, writable=True)


def tables_of(connector: SpiralDBKeyedConnector) -> SpiralDBTables:
    tables = connector._writable_tables()  # pyright: ignore[reportPrivateUsage]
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
    """The dataset tables."""
    return fake.FakeClient()._store.tables()  # pyright: ignore[reportPrivateUsage]


# ------------------------------------------------------------------ write and read


@pytest.mark.usefixtures("root")
def test_rows_round_trip() -> None:
    db = ConnectorArrowDatabase(writable_connector())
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
def test_generic_keyed_write_refusal_uses_database_wording() -> None:
    refusal = fake.SpiralError("remote service returned an unknown error (status 404)")
    with writable_connector() as connector:
        database = ConnectorArrowDatabase(connector)
        database.add_records(RESULT, rows(["one"]), "__record_id")
        with (
            patch.object(fake.FakeProject, "create_keyed_table", side_effect=refusal),
            pytest.raises(
                SpiralDBWritePermissionError, match="no write access to the database"
            ) as raised,
        ):
            database.flush()
    assert raised.value.__cause__ is refusal


@pytest.mark.usefixtures("root")
def test_unprintable_sdk_append_failure_preserves_original() -> None:
    class Unprintable(fake.SpiralError):
        def __str__(self) -> str:
            raise RuntimeError("cannot format SDK error")

    refusal = Unprintable()
    with writable_connector() as connector:
        database = ConnectorArrowDatabase(connector)
        database.add_records(RESULT, rows(["one"]), "__record_id")
        with (
            patch.object(fake.FakeKeyedTable, "append", side_effect=refusal),
            pytest.raises(fake.SpiralError) as raised,
        ):
            database.flush()
    assert raised.value is refusal


@pytest.mark.usefixtures("root")
def test_the_table_is_named_from_its_full_path_and_records_it() -> None:
    db = ConnectorArrowDatabase(writable_connector()).at("team", "results")
    db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id")
    db.flush()
    full = ("team", "results", *RESULT)
    table = _table(identity.spiral_table_name(full))
    metadata = table.get_metadata()
    record = identity.read_table_identity_metadata(metadata)
    assert record == identity.TableRecord(full, "rdb_v1", CONTEXT)
    manifest = codec.read_manifest(metadata, full)
    assert manifest is not None and "a.b" in manifest.schema.names
    # the stored column names are the codec's, not Orcapod's
    assert "a.b" not in table.schema().names


@pytest.mark.usefixtures("root")
def test_a_path_too_long_for_a_joined_name_is_stored() -> None:
    long_path = ("f" * 300, H, "v0", "python.function.v1", f"schema:{H}", "pdb_v3")
    db = ConnectorArrowDatabase(writable_connector())
    db.add_records(long_path, rows(["r0"]), record_id_column="__record_id")
    db.flush()
    assert len(identity.spiral_table_name(long_path)) <= 164
    assert db.list_table_paths(("f" * 300,)) == [long_path]


@pytest.mark.usefixtures("root")
def test_a_new_connector_reads_what_another_wrote() -> None:
    ConnectorArrowDatabase(writable_connector()).add_records(
        RESULT, rows(["r0"]), record_id_column="__record_id", flush=True
    )
    fresh = ConnectorArrowDatabase(writable_connector())
    assert fresh.table_exists(RESULT)
    got = fresh.get_all_records(RESULT, record_id_column="__record_id")
    assert got is not None and got.num_rows == 1


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("order", ["as_written", "reversed"])
def test_rows_with_the_columns_in_another_order_append(order: str) -> None:
    """Columns match by name: an append with the columns in any order is one table."""
    db = ConnectorArrowDatabase(writable_connector())
    db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id", flush=True)
    second = rows(["r1"], offset=10)
    if order == "reversed":
        second = second.select(list(reversed(second.column_names)))
    db.add_records(RESULT, second, record_id_column="__record_id", flush=True)
    got = ConnectorArrowDatabase(writable_connector()).get_all_records(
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
    db = ConnectorArrowDatabase(writable_connector())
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
    db = ConnectorArrowDatabase(writable_connector())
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
    db = ConnectorArrowDatabase(writable_connector())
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
    a = ConnectorArrowDatabase(writable_connector())
    b = ConnectorArrowDatabase(writable_connector())
    b.add_records(RESULT, rows(["seed"]), record_id_column="__record_id", flush=True)
    a.add_records(
        RESULT,
        rows(["x", "y"], offset=100),
        record_id_column="__record_id",
        skip_duplicates=skip_duplicates,
    )
    b.add_records(RESULT, rows(["x"]), record_id_column="__record_id", flush=True)
    a.flush()
    got = ConnectorArrowDatabase(writable_connector()).get_all_records(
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
def test_stored_ids_are_answered_by_one_key_column_read(asked: list[bytes]) -> None:
    """``existing_record_ids``: one scan of the key column alone, with no filter (no
    range: how the service orders binary values is not relied on), and a set
    intersection."""
    connector = writable_connector()
    db = ConnectorArrowDatabase(connector)
    db.add_records(
        RESULT, rows(["r0", "r1", "r2", "r3"]), record_id_column="__record_id"
    )
    db.flush()
    tables = tables_of(writable_connector())
    name = tables.table_name(RESULT)
    fake.scan_log.clear()
    fake.count_log.clear()
    held = tables.existing_record_ids(name, asked)
    scans = [*fake.scan_log, *fake.count_log]
    assert held == set(asked) & {b"r0", b"r1", b"r2", b"r3"}
    keyed = [s for s in scans if s.limit is None]
    assert len(keyed) == (1 if asked else 0)
    assert all(s.filter is None for s in keyed), keyed
    assert all(s.columns == ["__record_id"] for s in scans), scans


@pytest.mark.usefixtures("root")
def test_another_schema_is_refused() -> None:
    db = ConnectorArrowDatabase(writable_connector())
    db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id", flush=True)
    other = rows(["r1"]).append_column("more", pa.array([1]))
    fresh = ConnectorArrowDatabase(writable_connector())
    with pytest.raises((ValueError, InputValidationError), match="(?i)schema|column"):
        fresh.add_records(RESULT, other, record_id_column="__record_id", flush=True)


@pytest.mark.usefixtures("root")
def test_a_column_of_other_field_metadata_is_refused_on_append() -> None:
    """Storage metadata must match on append (ITL-1334, ITL-1386)."""
    db = ConnectorArrowDatabase(writable_connector())
    first = rows(["r0"])
    field = first.schema.field("a.b").with_metadata({"unit": "m"})
    first = first.set_column(2, field, first.column("a.b"))
    db.add_records(RESULT, first, record_id_column="__record_id", flush=True)
    second = rows(["r1"])
    other = second.schema.field("a.b").with_metadata({"unit": "s"})
    second = second.set_column(2, other, second.column("a.b"))
    with pytest.raises(InputValidationError, match="a.b"):
        ConnectorArrowDatabase(writable_connector()).add_records(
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
def test_rows_the_database_cannot_keep_are_refused_before_anything_is_written(
    bad: pa.Table,
) -> None:
    db = ConnectorArrowDatabase(writable_connector())
    with pytest.raises((ValueError, codec.UnstorableInSpiralError)):
        db.add_records(RESULT, bad, record_id_column="__record_id")
    assert _tables() == []


@pytest.mark.usefixtures("root")
def test_a_column_the_codec_cannot_keep_is_named_by_require_storable() -> None:
    """A job attaching the database is refused before it runs, naming the column."""
    from orcapod.errors import UnstorableColumnError

    db = ConnectorArrowDatabase(writable_connector())
    with pytest.raises(UnstorableColumnError, match="d"):
        db.require_storable(pa.schema([pa.field("d", pa.duration("s"))]))
    db.require_storable(rows(["r0"]).schema)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize(
    "logical",
    [
        pa.decimal32(9, 2),
        pa.decimal64(18, 2),
        pa.decimal128(38, 2),
        pa.decimal256(76, 2),
    ],
)
@pytest.mark.parametrize("sign", [-1, 1])
@pytest.mark.parametrize("nested", [False, True], ids=["column", "list-item"])
def test_stored_decimal_precision_edges(logical: Any, sign: int, nested: bool) -> None:
    db = ConnectorArrowDatabase(writable_connector())
    boundary = 10**logical.precision
    value = Decimal(f"{sign * (boundary - 1)}e-2")
    expected = [[value]] if nested else [value]
    logical_column = pa.array(
        expected,
        type=pa.large_list(logical) if nested else logical,
    )
    db.add_records(
        RESULT,
        rows(["edge"]).append_column("amount", logical_column),
        record_id_column="__record_id",
        flush=True,
    )
    read = db.get_all_records(RESULT, record_id_column="__record_id")
    assert read is not None and read["amount"].to_pylist() == expected

    table = _table(identity.spiral_table_name(RESULT))
    physical = table.schema().field("amount").type
    stored = physical.value_type if nested else physical
    raw = (sign * boundary).to_bytes(stored.byte_width, "little", signed=True)
    from_buffers: Any = pa.Array.from_buffers
    bad = from_buffers(stored, 1, [None, pa.py_buffer(raw)])
    if nested:
        bad = pa.ListArray.from_arrays(pa.array([0, 1], pa.int32()), bad, type=physical)
    table.append(
        pa.table(
            {
                "__record_id": pa.array([b"edge"], pa.large_binary()),
                "amount": bad,
            }
        )
    )
    with pytest.raises(OrcapodDatabaseReadError, match="column 'amount'") as raised:
        _ = db.get_all_records(RESULT, record_id_column="__record_id")
    assert isinstance(raised.value.__cause__, codec.StoredRowsError)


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
        identity.spiral_table_name(RESULT),
        identity.table_identity_metadata(other, CONTEXT),
        with_rows=False,
    )
    db = ConnectorArrowDatabase(writable_connector())
    with pytest.raises(SpiralTableCollisionError, match="another"):
        _ = db.table_exists(RESULT)
    with pytest.raises(SpiralTableCollisionError):
        db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id", flush=True)


@pytest.mark.usefixtures("root")
def test_a_foreign_table_with_rows_and_no_record_is_refused() -> None:
    _make_table(identity.spiral_table_name(RESULT), {}, with_rows=True)
    db = ConnectorArrowDatabase(writable_connector())
    with pytest.raises(SpiralTableCollisionError, match="no table manifest"):
        _ = db.table_exists(RESULT)
    with pytest.raises(SpiralTableCollisionError):
        _ = db.get_all_records(RESULT)
    with pytest.raises(SpiralTableCollisionError):
        db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id")


@pytest.mark.usefixtures("root")
def test_an_empty_table_without_a_record_is_adopted() -> None:
    """A creation that stopped before the first write."""
    _make_table(identity.spiral_table_name(RESULT), {}, with_rows=False)
    db = ConnectorArrowDatabase(writable_connector())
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
    name = identity.spiral_table_name(RESULT)
    _ = _client().project("p").create_keyed_table("d", name, pa.schema([key]))
    db = ConnectorArrowDatabase(writable_connector())
    with pytest.raises(SpiralTableCollisionError, match="key"):
        db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id", flush=True)
    assert _table(name).get_metadata() == {}


@pytest.mark.usefixtures("root")
def test_a_path_too_long_to_record_is_refused_before_any_table_is_made() -> None:
    path = ("x" * 9000, "rdb_v1")
    db = ConnectorArrowDatabase(writable_connector())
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
        identity.spiral_table_name(RESULT),
        {
            **identity.table_identity_metadata(RESULT, CONTEXT),
            **codec.manifest_entries(manifest),
        },
        with_rows=False,
    )
    db = ConnectorArrowDatabase(writable_connector())
    assert not db.table_exists(RESULT)
    written = rows(["r0", "r1"])
    db.add_records(RESULT, written, record_id_column="__record_id", flush=True)
    got = ConnectorArrowDatabase(writable_connector()).get_all_records(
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
    name = identity.spiral_table_name(RESULT)
    _make_table(
        name,
        {**identity.table_identity_metadata(RESULT, CONTEXT), **corrupt},
        with_rows=False,
    )
    db = ConnectorArrowDatabase(writable_connector())
    with pytest.raises(SpiralTableCollisionError):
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
    they are buffered, and by a write that reaches the database directly, before any table
    is created."""
    db = ConnectorArrowDatabase(writable_connector())
    with pytest.raises(InputValidationError, match="data context"):
        db.add_records(
            RESULT, rows(["r0"], context=context), record_id_column="__record_id"
        )
    assert not db.table_exists(RESULT)
    assert db.get_record_by_id(RESULT, b"r0", record_id_column="__record_id") is None
    db.flush()
    tables = tables_of(writable_connector())
    name = tables.table_name(RESULT)
    with pytest.raises(InputValidationError, match="data context"):
        tables.write(name, rows(["r0"], context=context))
    assert _tables() == []


@pytest.mark.usefixtures("root")
def test_two_data_contexts_buffered_for_one_table_are_refused_before_it_is_made() -> (
    None
):
    db = ConnectorArrowDatabase(writable_connector())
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
    ConnectorArrowDatabase(writable_connector()).add_records(
        RESULT, rows(["old"]), record_id_column="__record_id", flush=True
    )
    recorded = "std:v0:legacy"
    _table(identity.spiral_table_name(RESULT)).set_metadata(
        identity.table_identity_metadata(RESULT, recorded)
    )
    other = (*RESULT[:-1], "rdb_v9")
    db = ConnectorArrowDatabase(writable_connector())
    db.add_records(other, rows(["valid"]), record_id_column="__record_id")
    with pytest.raises(InputValidationError) as raised:
        db.add_records(
            RESULT, rows(["bad"]), record_id_column="__record_id", flush=True
        )
    assert recorded in str(raised.value) and CONTEXT in str(raised.value)
    assert not ConnectorArrowDatabase(writable_connector()).table_exists(other)
    assert db.table_exists(other)
    db.flush()
    assert ConnectorArrowDatabase(writable_connector()).table_exists(other)
    stored = _client().keyed_table("p", "d", identity.spiral_table_name(RESULT))
    keys = stored.scan(["__record_id"]).to_table()["__record_id"].to_pylist()
    assert keys == [b"old"]


@pytest.mark.usefixtures("root")
def test_a_table_of_another_data_context_made_after_buffering_is_refused_at_flush() -> (
    None
):
    db = ConnectorArrowDatabase(writable_connector())
    db.add_records(RESULT, rows(["mine"]), record_id_column="__record_id")
    ConnectorArrowDatabase(writable_connector()).add_records(
        RESULT, rows(["old"]), record_id_column="__record_id", flush=True
    )
    recorded = "std:v0:legacy"
    _table(identity.spiral_table_name(RESULT)).set_metadata(
        identity.table_identity_metadata(RESULT, recorded)
    )
    with pytest.raises(InputValidationError) as raised:
        db.flush()
    assert recorded in str(raised.value) and CONTEXT in str(raised.value)
    stored = _client().keyed_table("p", "d", identity.spiral_table_name(RESULT))
    keys = stored.scan(["__record_id"]).to_table()["__record_id"].to_pylist()
    assert keys == [b"old"]


@pytest.mark.usefixtures("root")
def test_logical_types_are_read_with_the_data_context_the_table_records(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import orcapod.contexts as contexts

    db = ConnectorArrowDatabase(writable_connector())
    db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id", flush=True)
    asked: list[object] = []
    real = contexts.resolve_context

    def resolve(context_info: Any = None) -> Any:
        asked.append(context_info)
        return real(context_info)

    monkeypatch.setattr(contexts, "resolve_context", resolve)
    fresh = ConnectorArrowDatabase(writable_connector())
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
    db = ConnectorArrowDatabase(writable_connector())
    first = _with_path_column(rows(["r0"]), live=first_live)
    second = _with_path_column(rows(["r1"]), live=not first_live)
    db.add_records(RESULT, first, record_id_column="__record_id", flush=True)
    db.add_records(RESULT, second, record_id_column="__record_id", flush=True)
    got = ConnectorArrowDatabase(writable_connector()).get_all_records(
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
    db = ConnectorArrowDatabase(writable_connector())
    db.add_records(RESULT, table, record_id_column="__record_id", flush=True)
    got = ConnectorArrowDatabase(writable_connector()).get_all_records(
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
    ("my_fn", H, "v0", "python.function.v1", f"schema:{H}", "pdb_v3"),
    ("my_fnx", H, "rdb_v1"),
    ("side_effects", "Notify Pod", f"schema:{H}", "tdb_v2"),
    ("my_op", H, "odb_v4"),
    ("my", "cache", "sdb_v2"),
]


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("order", ["forward", "reversed"])
def test_tables_are_listed_by_their_recorded_paths(order: str) -> None:
    db = ConnectorArrowDatabase(writable_connector())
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
    db = ConnectorArrowDatabase(writable_connector())
    for path in PATHS:
        db.add_records(path, rows(["r0"]), record_id_column="__record_id")
    db.flush()
    # Under ("my_fn",): the current result and pipeline tables, and one of layout
    # rdb_v0; ("my_fnx", ...) shares the name's beginning, not the path.
    assert tables_of_another_layout(db, ("my_fn",), result_revision="rev1") == [
        PATHS[1]
    ]


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("kind", ["absent", "empty", "pending", "stored"])
def test_stale_context_counts_match_the_rows(kind: str) -> None:
    """Count pending and stored rows for a stale context and omit empty tables."""
    db = ConnectorArrowDatabase(writable_connector())
    if kind == "empty":
        _make_table(
            identity.spiral_table_name(RESULT),
            identity.table_identity_metadata(RESULT, CONTEXT),
            with_rows=False,
        )
    if kind in {"pending", "stored"}:
        _add(db, rows(["r0", "r1"]), flush=kind == "stored")
    fake.scan_log.clear()

    assert find_stale_tables(db, current=(RESULT, CONTEXT)).tables == []
    assert not [scan for scan in fake.scan_log if scan.limit is None]

    found = find_stale_tables(db, current=(RESULT, "other"))
    if kind in {"pending", "stored"}:
        assert len(found.tables) == 1
        stale = found.tables[0]
        assert (stale.record_path, stale.data_context, stale.rows) == (
            RESULT,
            CONTEXT,
            2,
        )
    else:
        assert found.tables == []


@pytest.mark.usefixtures("root")
def test_a_listed_table_recording_a_path_of_another_name_is_refused() -> None:
    _make_table(
        "o1_my_fn_" + "0" * 64,
        identity.table_identity_metadata(RESULT, CONTEXT),
        with_rows=True,
    )
    with pytest.raises(SpiralTableCollisionError, match="another name"):
        _ = ConnectorArrowDatabase(writable_connector()).list_table_paths(("my_fn",))


OTHER_FORMAT = "orcapod.spiral_database.v1"
OTHER = ("my_fn", H, "v0", "python.function.v1", "rev1", "rdb_v1")
OTHER_LISTED = (*OTHER[:-1], f"rdb_v1/{OTHER_FORMAT}")


def _make_other_format_table(path: tuple[str, ...]) -> None:
    """A table of another table format, its record complete and readable."""
    metadata = {
        **identity.table_identity_metadata(path, CONTEXT),
        identity.FORMAT_KEY: OTHER_FORMAT.encode(),
    }
    _make_table(identity.spiral_table_name(path), metadata, with_rows=True)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("order", ["current_first", "other_first"])
def test_a_table_of_another_table_format_is_listed_with_a_marked_last_component(
    order: str,
) -> None:
    """Only that table is marked; the listing of the others goes on."""
    current = ("my_fn", H, "v0", "python.function.v1", f"schema:{H}", "pdb_v3")
    outside = ("my_fnx", H, "rdb_v1")
    db = ConnectorArrowDatabase(writable_connector())
    if order == "other_first":
        _make_other_format_table(OTHER)
        _make_other_format_table(outside)
    db.add_records(current, rows(["r0"]), record_id_column="__record_id", flush=True)
    if order == "current_first":
        _make_other_format_table(OTHER)
        _make_other_format_table(outside)
    assert db.list_table_paths(("my_fn",)) == sorted([current, OTHER_LISTED])
    assert db.at("my_fn").list_table_paths((H,)) == sorted(
        [current[1:], OTHER_LISTED[1:]]
    )


@pytest.mark.usefixtures("root")
def test_the_whole_database_lists_a_table_of_another_table_format() -> None:
    _make_other_format_table(OTHER)
    db = ConnectorArrowDatabase(writable_connector())
    db.add_records(PATHS[3], rows(["r0"]), record_id_column="__record_id", flush=True)
    assert db.list_table_paths() == sorted([OTHER_LISTED, PATHS[3]])


@pytest.mark.usefixtures("root")
def test_a_table_of_another_table_format_is_a_stale_table() -> None:
    """A side-effect node refuses before acting; any other node reports and runs."""
    _make_other_format_table(OTHER)
    db = ConnectorArrowDatabase(writable_connector())
    assert tables_of_another_layout(db, ("my_fn",), result_revision="rev1") == [
        OTHER_LISTED
    ]
    found = find_stale_tables(db, name_path=("my_fn",), result_revision="rev1")
    assert [t.record_path for t in found.tables] == [OTHER_LISTED]
    with pytest.raises(SideEffectLogDataContextError):
        account_for_stale_tables(
            found, delivers_side_effects=True, current_context=CONTEXT
        )
    account_for_stale_tables(
        found, delivers_side_effects=False, current_context=CONTEXT
    )


@pytest.mark.usefixtures("root")
def test_a_table_of_another_table_format_opened_by_its_path_is_refused() -> None:
    _make_other_format_table(OTHER)
    db = ConnectorArrowDatabase(writable_connector())
    with pytest.raises(SpiralTableCollisionError, match="format"):
        _ = db.table_exists(OTHER)
    with pytest.raises(SpiralTableCollisionError, match="format"):
        db.add_records(OTHER, rows(["r0"]), record_id_column="__record_id", flush=True)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize(
    "open_",
    [
        lambda db, path: db.table_exists(path),
        lambda db, path: db.get_all_records(path),
        lambda db, path: db.get_table_schema(path),
        lambda db, path: db.add_records(
            path, rows(["r0"]), record_id_column="__record_id"
        ),
    ],
    ids=["table_exists", "get_all_records", "get_table_schema", "add_records"],
)
def test_a_listed_path_of_another_table_format_cannot_be_opened(open_: Any) -> None:
    _make_other_format_table(OTHER)
    db = ConnectorArrowDatabase(writable_connector())
    for listed in (db.list_table_paths(("my_fn",)), db.list_table_paths()):
        assert listed == [OTHER_LISTED]
    with pytest.raises(ValueError, match="another table format") as raised:
        _ = open_(db, OTHER_LISTED)
    assert OTHER_FORMAT in str(raised.value)
    assert not isinstance(raised.value, SpiralTableCollisionError)


EARLIER_DRAFT_FORMAT = "orcapod.spiral_store.draft"


def _make_earlier_draft_table(path: tuple[str, ...], *, old_key: bool) -> None:
    """A table written by an earlier draft of the format: its format value, under the
    earlier draft's key (``old_key``) or the current one."""
    metadata = dict(identity.table_identity_metadata(path, CONTEXT))
    if old_key:
        del metadata[identity.FORMAT_KEY]
    key = identity.EARLIER_DRAFT_FORMAT_KEY if old_key else identity.FORMAT_KEY
    metadata[key] = EARLIER_DRAFT_FORMAT.encode()
    _make_table(identity.spiral_table_name(path), metadata, with_rows=True)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("old_key", [False, True], ids=["old value", "old key"])
def test_a_table_of_an_earlier_draft_is_another_format_never_read_or_written(
    old_key: bool,
) -> None:
    """A table recording ``orcapod.spiral_store.draft``, under ``orcapod.table_format``
    or under the earlier draft's key ``orcapod.store``: listed as another table format,
    refused when opened, its metadata and rows unchanged."""
    _make_earlier_draft_table(OTHER, old_key=old_key)
    name = identity.spiral_table_name(OTHER)
    metadata = _table(name).get_metadata()
    before = _table(name).scan(["__record_id", "v"]).to_table()
    db = ConnectorArrowDatabase(writable_connector())
    listed = (*OTHER[:-1], f"rdb_v1/{EARLIER_DRAFT_FORMAT}")
    assert db.list_table_paths(("my_fn",)) == [listed]
    assert tables_of_another_layout(db, ("my_fn",), result_revision="rev1") == [listed]
    refusal = f"its format is b'{EARLIER_DRAFT_FORMAT}'"
    with pytest.raises(SpiralTableCollisionError, match=refusal):
        _ = db.table_exists(OTHER)
    with pytest.raises(SpiralTableCollisionError, match=refusal):
        _ = db.get_all_records(OTHER)
    with pytest.raises(SpiralTableCollisionError, match=refusal):
        db.add_records(OTHER, rows(["r0"]), record_id_column="__record_id", flush=True)
    with pytest.raises(ValueError, match="another table format"):
        _ = db.get_all_records(listed)
    assert _table(name).get_metadata() == metadata
    assert _table(name).scan(["__record_id", "v"]).to_table().equals(before)


def _current_table_with_the_earlier_key(*, both_keys: bool) -> str:
    """A current table (manifest, one encoded row) given the earlier draft's key.

    Written by a writable database on another dataset, then copied to this one with its
    metadata changed: the earlier key holding the current value in place of the current
    key, or (``both_keys``) the earlier key holding the earlier value beside the current
    key holding the current value. Returns the table's name.
    """
    ConnectorArrowDatabase(writable_connector(dataset="src")).add_records(
        OTHER, rows(["r0"]), record_id_column="__record_id", flush=True
    )
    name = identity.spiral_table_name(OTHER)
    written = _client().keyed_table("p", "src", name)
    metadata = dict(written.get_metadata())
    data = written.scan().to_table()
    if both_keys:
        metadata[identity.EARLIER_DRAFT_FORMAT_KEY] = EARLIER_DRAFT_FORMAT.encode()
    else:
        metadata[identity.EARLIER_DRAFT_FORMAT_KEY] = metadata.pop(identity.FORMAT_KEY)
    key = pa.schema([data.schema.field(codec.KEY_COLUMN)])
    copy = _client().project("p").create_keyed_table("d", name, key)
    copy.set_metadata(metadata)
    _ = copy.append(data)
    return name


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize(
    "both_keys", [False, True], ids=["old key, new value", "both keys"]
)
def test_a_current_table_with_the_earlier_key_is_another_format_and_never_grows(
    both_keys: bool,
) -> None:
    """The earlier draft's key, with any value and beside the current key or not,
    makes a table of the earlier draft's format: listed as such, never listed as
    current, read or appended to (delta review of 047dbe290)."""
    name = _current_table_with_the_earlier_key(both_keys=both_keys)
    assert _table(name).scan().to_table().num_rows == 1
    db = ConnectorArrowDatabase(writable_connector())
    listed = (*OTHER[:-1], f"rdb_v1/{EARLIER_DRAFT_FORMAT}")
    assert db.list_table_paths(("my_fn",)) == [listed]
    assert db.list_table_paths() == [listed]
    refusal = f"its format is b'{EARLIER_DRAFT_FORMAT}'"
    with pytest.raises(SpiralTableCollisionError, match=refusal):
        _ = db.table_exists(OTHER)
    with pytest.raises(SpiralTableCollisionError, match=refusal):
        _ = db.get_all_records(OTHER)
    with pytest.raises(SpiralTableCollisionError, match=refusal):
        db.add_records(OTHER, rows(["r1"]), record_id_column="__record_id", flush=True)
    assert _table(name).scan().to_table().num_rows == 1


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize(
    "metadata",
    [
        {identity.FORMAT_KEY: OTHER_FORMAT.encode()},
        {
            **identity.table_identity_metadata(OTHER, CONTEXT),
            identity.FORMAT_KEY: OTHER_FORMAT.encode(),
            identity.PATH_KEY: b"[not json",
        },
        {
            **identity.table_identity_metadata(OTHER, CONTEXT),
            identity.FORMAT_KEY: b"\xff\xfe",
        },
    ],
    ids=["partial", "unreadable_path", "undecodable_format"],
)
def test_a_doubtful_record_of_another_table_format_still_refuses_the_listing(
    metadata: dict[str, bytes],
) -> None:
    _make_table(identity.spiral_table_name(OTHER), metadata, with_rows=True)
    with pytest.raises(SpiralTableCollisionError):
        _ = ConnectorArrowDatabase(writable_connector()).list_table_paths(("my_fn",))


@pytest.mark.usefixtures("root")
def test_a_table_listed_before_its_record_is_listed_after_it() -> None:
    _make_table(identity.spiral_table_name(RESULT), {}, with_rows=False)
    db = ConnectorArrowDatabase(writable_connector())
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
    # Listed outside a run: a run lists the dataset once, at first use.
    db = ConnectorArrowDatabase(writable_connector())
    with database_writes([db]):
        db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id", flush=True)
    assert db.list_table_paths(("my_fn",)) == [RESULT]
    other = (*RESULT[:-1], "rdb_v9")
    _rename(
        identity.spiral_table_name(RESULT),
        identity.spiral_table_name(other),
    )
    with pytest.raises(SpiralTableCollisionError, match="another name"):
        _ = db.list_table_paths(("my_fn",))
    with pytest.raises(SpiralTableCollisionError, match="another name"):
        _ = ConnectorArrowDatabase(writable_connector()).list_table_paths(("my_fn",))


# ------------------------------------------------------ concurrent first writers


def _made_meanwhile(connector: SpiralDBKeyedConnector, make: Any) -> None:
    """Run ``make`` (another party's act) just before ``connector`` creates or opens a
    table for its first write."""
    tables = tables_of(connector)
    create_or_open = tables._create_or_open  # pyright: ignore[reportPrivateUsage]

    def other_first(table_name: str) -> Any:
        make(table_name)
        return create_or_open(table_name)

    tables._create_or_open = other_first  # pyright: ignore[reportPrivateUsage]


def _interleaved(
    first_rows: pa.Table, second_rows: pa.Table
) -> tuple[ConnectorArrowDatabase, ConnectorArrowDatabase]:
    """Writer 1 judges the table absent; writer 2 then creates and fills it; then
    writer 1 goes on. Both use the same write scope."""
    first = writable_connector()
    db1 = ConnectorArrowDatabase(first)
    db1.add_records(RESULT, first_rows, record_id_column="__record_id")

    peer = ConnectorArrowDatabase(writable_connector())

    def the_other_writer(_: str) -> None:
        peer.add_records(
            RESULT, second_rows, record_id_column="__record_id", flush=True
        )

    _made_meanwhile(first, the_other_writer)
    return db1, peer


def _reordered(table: pa.Table) -> pa.Table:
    return table.select(list(reversed(table.column_names)))


@pytest.mark.usefixtures("root")
def test_a_writer_never_overwrites_another_writers_manifest() -> None:
    other_schema = rows(["b0"]).drop_columns(["s"])
    db1, peer = _interleaved(rows(["a0"]), other_schema)
    with database_writes([db1, peer]), pytest.raises(SpiralTableCollisionError):
        db1.flush()
    got = ConnectorArrowDatabase(writable_connector()).get_all_records(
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
    db1, peer = _interleaved(first, other)
    with database_writes([db1, peer]):
        db1.flush()
    got = ConnectorArrowDatabase(writable_connector()).get_all_records(
        RESULT, record_id_column="__record_id"
    )
    assert got is not None
    assert set(got["__record_id"].to_pylist()) == {b"a0", b"b0"}
    # The writer's own connector reads the columns as the table records them.
    mine = db1.get_table_schema(RESULT)
    fresh = ConnectorArrowDatabase(writable_connector()).get_table_schema(RESULT)
    assert mine is not None and fresh is not None and mine.names == fresh.names


@pytest.mark.usefixtures("root")
def test_an_identity_of_another_path_made_meanwhile_is_never_recorded_over() -> None:
    other = identity.table_identity_metadata(("another", "rdb_v1"), CONTEXT)
    connector = writable_connector()
    db = ConnectorArrowDatabase(connector)
    db.add_records(RESULT, rows(["a0"]), record_id_column="__record_id")
    _made_meanwhile(connector, lambda name: _make_table(name, other, with_rows=False))
    with pytest.raises(SpiralTableCollisionError, match="another"):
        db.flush()
    metadata = _table(identity.spiral_table_name(RESULT)).get_metadata()
    assert identity.read_table_identity_metadata(
        metadata
    ) == identity.read_table_identity_metadata(other)
    assert codec.MANIFEST_KEY not in metadata


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("skip_duplicates", [False, True])
def test_a_first_writer_keeps_the_rows_another_writer_stored_meanwhile(
    skip_duplicates: bool,
) -> None:
    connector = writable_connector()
    db = ConnectorArrowDatabase(connector)
    db.add_records(
        RESULT,
        rows(["r1", "r9"], offset=100),
        record_id_column="__record_id",
        skip_duplicates=skip_duplicates,
    )

    peer = ConnectorArrowDatabase(writable_connector())

    def the_other_writer(_: str) -> None:
        peer.add_records(
            RESULT, rows(["r1"]), record_id_column="__record_id", flush=True
        )

    _made_meanwhile(connector, the_other_writer)
    with database_writes([db, peer]):
        db.flush()
    got = ConnectorArrowDatabase(writable_connector()).get_all_records(
        RESULT, record_id_column="__record_id"
    )
    assert got is not None
    values = dict(zip(got["__record_id"].to_pylist(), got["a.b"].to_pylist()))
    assert values == {b"r1": 0, b"r9": 101}


# ------------------------------------------------------ plain, closed


@pytest.mark.usefixtures("root")
def test_raw_access_is_refused_in_database_mode() -> None:
    connector = writable_connector()
    for call in (
        lambda: connector.lookup_table("x"),
        lambda: list(connector.scan_batches("x")),
        lambda: list(connector.iter_batches('SELECT * FROM "x"')),
        lambda: connector.get_table_names(),
        lambda: connector.get_column_info("x"),
        lambda: connector.get_arrow_schema("x"),
    ):
        with pytest.raises(ValueError, match="writable"):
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
    db = ConnectorArrowDatabase(SpiralDBKeyedConnector("p", "d"))
    with pytest.raises(SpiralDBWriteNotSupportedError):
        db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id")
    with pytest.raises(SpiralDBWriteNotSupportedError):
        db.require_storable(rows(["r0"]).schema)
    assert _tables() == []


@pytest.mark.usefixtures("root")
def test_a_closed_writable_connector_refuses_every_call_and_releases_its_tables() -> (
    None
):
    connector = writable_connector()
    db = ConnectorArrowDatabase(connector)
    shared = connector.share_client()
    connector.close()
    assert connector._tables is None  # pyright: ignore[reportPrivateUsage]
    for call in (
        lambda: db.table_exists(RESULT),
        lambda: db.list_table_paths(),
        lambda: db.add_records(RESULT, rows(["r0"]), record_id_column="__record_id"),
        lambda: db.require_storable(rows(["r0"]).schema),
    ):
        with pytest.raises(RuntimeError, match="closed"):
            _ = call()
    # the connector sharing its client keeps its own reference; it has its own
    other = ConnectorArrowDatabase(shared)
    other.add_records(RESULT, rows(["r0"]), record_id_column="__record_id", flush=True)
    assert other.table_exists(RESULT)


@pytest.mark.usefixtures("root")
def test_an_existing_empty_table_is_read_as_no_rows() -> None:
    connector = writable_connector()
    tables = tables_of(connector)
    name = tables.table_name(RESULT)
    with pytest.raises(KeyError):
        _ = list(tables.scan(name))
    _make_table(
        name, identity.table_identity_metadata(RESULT, CONTEXT), with_rows=False
    )
    fresh = tables_of(writable_connector())
    assert fresh.table_name(RESULT) == name
    assert not fresh.has_table(name)
    assert list(fresh.scan(name)) == []
    assert ConnectorArrowDatabase(writable_connector()).get_all_records(RESULT) is None


# ------------------------------------------------- every table kind, end to end

JOB = "itl1840"
SOURCE_ROWS = [{"k": "a", "x": 1}, {"k": "b", "x": 2}, {"k": "c", "x": 3}]
LAYOUTS = ("pdb_v3", "rdb_v1", "odb_v4", "sdb_v2", "tdb_v2")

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
    database = ConnectorArrowDatabase(writable_connector())
    _ = _job(database, SOURCE_ROWS).run(orchestrator=run[orchestrator]())
    # A cached source read outside a job run writes under the scope opened here.
    with database_writes([database]):
        cached = _cached(database).as_table()
    assert sorted(calls) == [1, 2, 3] and sorted(delivered) == [2, 4, 6]

    fresh = ConnectorArrowDatabase(writable_connector())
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
    with database_writes([fresh]):
        assert _cached(fresh).as_table().equals(cached)


@pytest.mark.usefixtures("root", "_cleared")
@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_a_new_input_adds_rows_to_every_table_and_keeps_the_others(
    orchestrator: str,
) -> None:
    run = {"sync": SyncPipelineOrchestrator, "async": AsyncPipelineOrchestrator}
    database = ConnectorArrowDatabase(writable_connector())
    _ = _job(database, SOURCE_ROWS[:2]).run(orchestrator=run[orchestrator]())
    before = {
        p: database.get_all_records(p, record_id_column="__rid")
        for p in database.list_table_paths()
    }
    # Every table kind of the job is in the snapshot, the operator cache included: a
    # kind missing here would never be compared below.
    assert sorted(p[-1] for p in before) == sorted(k for k in LAYOUTS if k != "sdb_v2")
    calls.clear()
    delivered.clear()
    fresh = ConnectorArrowDatabase(writable_connector())
    _ = _job(fresh, SOURCE_ROWS).run(orchestrator=run[orchestrator]())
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
def test_a_path_outside_the_database_path_domain_is_refused_before_anything(
    component: str, where: str
) -> None:
    """The database applies the one path domain its identity record and manifest apply
    (``require_store_path_domain``), in the record path and in the base path alike."""
    db = ConnectorArrowDatabase(writable_connector())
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


# ------------------------------------------- review round 1 (PR 692): regressions


def _add(db: ConnectorArrowDatabase, data: pa.Table, **kwargs: Any) -> None:
    db.add_records(RESULT, data, record_id_column="__record_id", **kwargs)


def _get(db: ConnectorArrowDatabase) -> pa.Table | None:
    return db.get_all_records(RESULT, record_id_column="__record_id")


def _binary_ids(ids: list[bytes], *, offset: int = 0) -> pa.Table:
    data = rows(["unused"] * len(ids), offset=offset)
    return data.set_column(0, "__record_id", pa.array(ids, pa.large_binary()))


def _signed_byte_order(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the fake compare binary values as signed bytes, not unsigned: a service
    order the database must not rely on."""
    unsigned = fake._ordered  # pyright: ignore[reportPrivateUsage]

    def ordered(value: Any) -> Any:
        if isinstance(value, bytes):
            return tuple(b if b < 128 else b - 256 for b in value)
        return unsigned(value)

    monkeypatch.setattr(fake, "_ordered", ordered)


def _failing_append(monkeypatch: pytest.MonkeyPatch, *, after_commit: bool) -> None:
    """Make every append fail: before the service stores anything, or after it stored
    the rows (the error reaching the client only then)."""
    append = fake.FakeKeyedTable.append

    def fail(self: Any, data: pa.Table) -> Any:
        """Raise before storage, or after the service commits when requested."""
        if after_commit:
            _ = append(self, data)
        raise fake.SpiralError("injected append failure")

    monkeypatch.setattr(fake.FakeKeyedTable, "append", fail)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("ids", [[b"\x00", b"\xff"], [b"\xff", b"\x00"]])
@pytest.mark.parametrize("skip_duplicates", [False, True])
def test_stored_ids_are_found_whatever_order_the_service_gives_binary_values(
    monkeypatch: pytest.MonkeyPatch, ids: list[bytes], skip_duplicates: bool
) -> None:
    """Finding 1: the existence check reads no range of ids, so a service that orders
    binary values in another order than Python's never hides a stored id; no stored row
    is replaced, strict or skipping duplicates, in either input order."""
    _signed_byte_order(monkeypatch)
    db = ConnectorArrowDatabase(writable_connector())
    original = _binary_ids(ids)
    _add(db, original, flush=True)
    again = _binary_ids(ids, offset=100)
    if skip_duplicates:
        _add(db, again, skip_duplicates=True, flush=True)
    else:
        with pytest.raises(ValueError, match="already exist"):
            _add(db, again)
    for reader in (db, ConnectorArrowDatabase(writable_connector())):
        got = _get(reader)
        assert got is not None and by_id(got).equals(by_id(original))


@pytest.mark.usefixtures("root")
def test_a_failed_first_append_leaves_no_table_known(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Finding 2: a first write whose append fails keeps nothing: the writer judges the
    table again, as a fresh one does (recorded, no rows: new)."""
    db = ConnectorArrowDatabase(writable_connector())
    with monkeypatch.context() as patch:
        _failing_append(patch, after_commit=False)
        with pytest.raises(fake.SpiralError, match="injected append failure"):
            _add(db, rows(["r0"]), flush=True)
    fresh = ConnectorArrowDatabase(writable_connector())
    assert _get(db) is None and _get(fresh) is None
    assert not db.table_exists(RESULT) and not fresh.table_exists(RESULT)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("mark_succeeds", [True, False])
def test_first_append_marks_that_the_table_holds_rows(
    monkeypatch: pytest.MonkeyPatch, mark_succeeds: bool
) -> None:
    mark = "orcapod.holds_rows"
    set_metadata = fake.FakeKeyedTable.set_metadata
    sets: list[dict[str, bytes]] = []

    def recorded(table: fake.FakeKeyedTable, metadata: dict[str, bytes]) -> None:
        sets.append(metadata)
        if mark in metadata and not mark_succeeds:
            raise fake.SpiralError("metadata write failed")
        set_metadata(table, metadata)

    monkeypatch.setattr(fake.FakeKeyedTable, "set_metadata", recorded)
    db = ConnectorArrowDatabase(writable_connector())
    _add(db, rows(["r0", "r1"]), flush=True)
    _add(db, rows(["r3", "r2"]), flush=True)
    assert len(sets) == 2
    assert mark not in sets[0]
    assert sets[1] == {mark: b"1"}

    fake.count_log.clear()
    by_name = ConnectorArrowDatabase(writable_connector())
    by_listing = ConnectorArrowDatabase(writable_connector())
    assert by_name.get_table_schema(RESULT) is not None
    assert by_listing.list_table_paths(("my_fn",)) == [RESULT]
    assert len([scan for scan in fake.count_log if scan.limit == 1]) == (
        0 if mark_succeeds else 2
    )
    got = _get(by_name)
    assert got is not None and len(got) == 4


@pytest.mark.usefixtures("root")
def test_a_failed_first_append_lets_another_writer_record_the_table_anew(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Finding 2: after a failed first append, another writer records the empty table
    with other columns; the first writer reads the table as that writer recorded it."""
    first = ConnectorArrowDatabase(writable_connector())
    with monkeypatch.context() as patch:
        _failing_append(patch, after_commit=False)
        with pytest.raises(fake.SpiralError, match="injected append failure"):
            _add(first, rows(["r0"]), flush=True)
    second = ConnectorArrowDatabase(writable_connector())
    other = rows(["r1"]).rename_columns(
        ["__record_id", "__data_context", "other", "__pod_ts", "s"]
    )
    _add(second, other, flush=True)
    for reader in (second, first):
        got = _get(reader)
        assert got is not None
        assert by_id(got).equals(by_id(other), check_metadata=True)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("first_write", [True, False])
def test_an_append_stored_before_its_error_reached_the_client_is_judged_again(
    monkeypatch: pytest.MonkeyPatch, first_write: bool
) -> None:
    """Finding 2: the service stored the rows, then the append raised. Nothing kept
    from before the error is trusted: the rows are found, and are never stored
    twice or replaced."""
    db = ConnectorArrowDatabase(writable_connector())
    if not first_write:
        _add(db, rows(["r0"]), flush=True)
    given = rows(["r1"], offset=10)
    with monkeypatch.context() as patch:
        _failing_append(patch, after_commit=True)
        with pytest.raises(fake.SpiralError, match="injected append failure"):
            _add(db, given, flush=True)
    expected = given if first_write else pa.concat_tables([rows(["r0"]), given])
    for reader in (db, ConnectorArrowDatabase(writable_connector())):
        assert reader.table_exists(RESULT)
        got = _get(reader)
        assert got is not None and by_id(got).equals(by_id(expected))
    with pytest.raises(ValueError, match="already exist"):
        _add(ConnectorArrowDatabase(writable_connector()), rows(["r1"], offset=99))


@pytest.mark.usefixtures("root")
def test_a_failed_append_to_a_table_with_rows_keeps_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Finding 2, a later write: the stored rows stay, and the table is read again."""
    db = ConnectorArrowDatabase(writable_connector())
    _add(db, rows(["r0", "r1"]), flush=True)
    with monkeypatch.context() as patch:
        _failing_append(patch, after_commit=False)
        with pytest.raises(fake.SpiralError, match="injected append failure"):
            _add(db, rows(["r2"], offset=2), flush=True)
    for reader in (db, ConnectorArrowDatabase(writable_connector())):
        got = _get(reader)
        assert got is not None and by_id(got).equals(by_id(rows(["r0", "r1"])))


OLDER = b'{"value_hash":"stored","version":0}'
"""Extension metadata of ``orcapod.path`` the tests make the type read too."""


def _reads_an_older_identifier(
    monkeypatch: pytest.MonkeyPatch, current: pa.Table, older: bytes
) -> None:
    """Make ``orcapod.path`` read ``older`` beside the metadata ``current`` has."""
    from orcapod.contexts import get_default_context

    converter: Any = get_default_context().type_converter
    path_type = converter.get_logical_type_by_arrow_extension_name("orcapod.path")
    assert path_type is not None
    recorded = (current.schema.field("p").metadata or {})[b"ARROW:extension:metadata"]
    monkeypatch.setattr(
        type(path_type),
        "readable_extension_metadata",
        lambda self: (recorded, older),  # pyright: ignore[reportUnknownLambdaType]
    )


def _older_identifier(table: pa.Table, older: bytes) -> pa.Table:
    """The table with its storage-form ``p`` column naming ``older`` metadata."""
    field = table.schema.field("p")
    metadata: dict[bytes | str, bytes | str] = {
        key: value for key, value in (field.metadata or {}).items()
    }
    metadata[b"ARROW:extension:metadata"] = older
    position = table.schema.get_field_index("p")
    return table.set_column(position, field.with_metadata(metadata), table.column("p"))


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("committed", [False, True])
@pytest.mark.parametrize("first_live", [True, False])
def test_an_identifier_the_reader_also_reads_is_still_another_identifier(
    monkeypatch: pytest.MonkeyPatch, committed: bool, first_live: bool
) -> None:
    """Finding 3: a logical type's identifier bytes are compared as given, before a
    storage-form column is made live, against the pending batch and the manifest as
    recorded (ITL-1371): one the type also reads (an older identifier) is refused, and
    nothing of it is written."""
    first = _with_path_column(rows(["r0"]), live=first_live)
    current = _with_path_column(rows(["r1"]), live=False)
    _reads_an_older_identifier(monkeypatch, current, OLDER)
    older = OLDER
    db = ConnectorArrowDatabase(writable_connector())
    _add(db, first, flush=committed)
    with pytest.raises(InputValidationError, match="'p'"):
        _add(db, _older_identifier(current, older))
    db.flush()
    got = _get(ConnectorArrowDatabase(writable_connector()))
    assert got is not None and got.column("__record_id").to_pylist() == [b"r0"]


@pytest.mark.usefixtures("root")
def test_an_older_identifier_found_only_at_flush_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Finding 3, the flush side: rows buffered before another handle recorded the
    table with other identifier bytes are compared with the manifest as recorded."""
    current = _with_path_column(rows(["r0"]), live=False)
    _reads_an_older_identifier(monkeypatch, current, OLDER)
    older = _older_identifier(_with_path_column(rows(["r1"]), live=False), OLDER)
    buffered = ConnectorArrowDatabase(writable_connector())
    _add(buffered, older)
    _add(ConnectorArrowDatabase(writable_connector()), current, flush=True)
    with pytest.raises(InputValidationError, match="'p'"):
        buffered.flush()
    got = _get(ConnectorArrowDatabase(writable_connector()))
    assert got is not None and got.column("__record_id").to_pylist() == [b"r0"]


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("through", ["read", "write"])
def test_a_resolved_table_is_read_and_written_by_its_id(
    through: str,
) -> None:
    """A scope keeps its resolved ID. A fresh connection checks the current name."""
    db = ConnectorArrowDatabase(writable_connector())
    with database_writes([db]):
        _add(db, rows(["r0"]), flush=True)
        name = identity.spiral_table_name(RESULT)
        _rename(name, "renamed_away")
        fake.FakeClient().project("p").create_keyed_table(
            "d", name, pa.schema([pa.field("foreign", pa.int64(), nullable=False)])
        )
        with pytest.raises(SpiralTableCollisionError):
            _get(ConnectorArrowDatabase(writable_connector()))
        db.refresh_table(RESULT)
        if through == "write":
            _add(db, rows(["r1"]), flush=True)
        got = _get(db)
    assert got is not None
    assert sorted(_record_ids(got)) == (
        [b"r0", b"r1"] if through == "write" else [b"r0"]
    )


@pytest.mark.usefixtures("root")
def test_a_fresh_connection_resolves_a_replacement_by_name() -> None:
    """A fresh connection resolves the name while an unscoped read keeps its ID."""
    db = ConnectorArrowDatabase(writable_connector())
    _add(db, rows(["r0"]), flush=True)
    name = identity.spiral_table_name(RESULT)
    _rename(name, "renamed_away")
    _add(
        ConnectorArrowDatabase(writable_connector()), rows(["r5"], offset=5), flush=True
    )
    got = _get(db)
    assert got is not None and _record_ids(got) == [b"r0"]
    fresh = _get(ConnectorArrowDatabase(writable_connector()))
    assert fresh is not None and _record_ids(fresh) == [b"r5"]


@pytest.mark.usefixtures("root")
def test_a_storage_form_column_is_resolved_under_the_rows_data_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Should fix: a write resolves a storage-form logical type under the rows' own
    data context, as a read does, not the default one."""
    from dataclasses import replace
    from types import SimpleNamespace

    from orcapod import contexts

    alternate_key = "std:v2:review"
    default = contexts.get_default_context()
    alternate = replace(default, context_key=alternate_key)
    unaware = replace(
        default,
        type_converter=SimpleNamespace(
            get_logical_type_by_arrow_extension_name=lambda name: None,  # pyright: ignore[reportUnknownLambdaType]
            register_logical_type_from_arrow_metadata=_raise_value_error,
        ),
    )
    resolve = contexts.resolve_context
    first = _with_path_column(rows(["r0"], context=alternate_key), live=True)
    second = _with_path_column(rows(["r1"], context=alternate_key), live=False)
    monkeypatch.setattr(contexts, "get_default_context", lambda: unaware)
    monkeypatch.setattr(
        contexts,
        "resolve_context",
        lambda key=None: alternate if key == alternate_key else resolve(key),  # pyright: ignore[reportUnknownLambdaType]
    )
    db = ConnectorArrowDatabase(writable_connector())
    _add(db, first, flush=True)
    _add(db, second, flush=True)
    got = _get(db)
    assert got is not None and got.num_rows == 2
    assert isinstance(got.schema.field("p").type, pa.BaseExtensionType)


def _raise_value_error(*args: Any) -> Any:
    raise ValueError("no type registered")


@pytest.mark.usefixtures("root")
def test_the_table_schema_keeps_field_and_schema_metadata_across_a_flush() -> None:
    """Should fix: ``get_table_schema`` of a stored table is the manifest's, field
    metadata included, equal to the schema while the rows are queued."""
    db = ConnectorArrowDatabase(writable_connector())
    data = rows(["r0"])
    field = data.schema.field("a.b").with_metadata({b"unit": b"m"})
    data = data.set_column(
        data.schema.get_field_index("a.b"), field, data["a.b"]
    ).replace_schema_metadata({b"source": b"test", b"opaque": b"\xff"})
    _add(db, data)
    queued = db.get_table_schema(RESULT)
    db.flush()
    for reader in (db, ConnectorArrowDatabase(writable_connector())):
        stored = reader.get_table_schema(RESULT)
        assert stored is not None and queued is not None
        assert stored.equals(queued, check_metadata=True)
        assert stored.field("a.b").metadata == {b"unit": b"m"}
        assert stored.metadata == {b"source": b"test", b"opaque": b"\xff"}
        rows_read = reader.get_all_records(RESULT)
        assert rows_read is not None and rows_read.schema.metadata == stored.metadata


@pytest.mark.usefixtures("root", "_cleared")
@pytest.mark.parametrize("entry", ["run", "run_async"])
def test_a_database_backed_job_holds_its_rows_and_reports_observer_losses(
    entry: str,
) -> None:
    """Should fix: a job on the database through both public entry points; a rerun holds
    the rows it ran, and an observer's lost events are reported."""
    import asyncio
    import warnings

    from tests.test_pipeline.test_observer_event_losses import (
        StatusObserver,
        _database,  # pyright: ignore[reportPrivateUsage]
    )

    database = ConnectorArrowDatabase(writable_connector())
    job = _job(database, SOURCE_ROWS)

    def run(**kwargs: Any) -> Any:
        if entry == "run_async":
            return asyncio.run(job.run_async(**kwargs))
        return job.run(**kwargs)

    with warnings.catch_warnings(record=True):
        summary = run(observer=StatusObserver(_database()))
    assert summary.ok and summary.lost_observer_events["status"].count > 0
    assert sorted(job.nodes["dbl"].as_table()["double"].to_pylist()) == [2, 4, 6]
    calls.clear()
    delivered.clear()
    held = run()
    assert held.nodes["dbl"].held == 3
    assert held.lost_observer_events == {}
    assert calls == [] and delivered == []


# ------------------------------------------- review round 2 (PR 692): regressions


def _record_ids(table: pa.Table) -> list[bytes]:
    return cast("list[bytes]", table.column("__record_id").to_pylist())


def _older_rows(ids: list[str]) -> pa.Table:
    """Rows whose storage-form ``p`` column names the older identifier ``OLDER``."""
    return _older_identifier(_with_path_column(rows(ids), live=False), OLDER)


@pytest.fixture
def older_first(root: Path, monkeypatch: pytest.MonkeyPatch) -> ConnectorArrowDatabase:
    """A table first written with an identifier ``orcapod.path`` also reads (older)."""
    _reads_an_older_identifier(
        monkeypatch, _with_path_column(rows(["r0"]), live=False), OLDER
    )
    db = ConnectorArrowDatabase(writable_connector())
    _add(db, _older_rows(["r0"]), flush=True)
    return db


def _p_identifier(schema: pa.Schema) -> bytes:
    from orcapod.logical_types.canonical_form import storage_form_schema

    metadata = storage_form_schema(schema).field("p").metadata or {}
    return metadata[b"ARROW:extension:metadata"]


def test_a_first_write_with_an_older_identifier_reads_back_with_it(
    older_first: ConnectorArrowDatabase,
) -> None:
    """Round 2, P1: a table first written with an older identifier the type reads is
    read back, by the writer and a fresh handle, with the identifier bytes it was
    written with (one declaration rule for the read and the write)."""
    for reader in (older_first, ConnectorArrowDatabase(writable_connector())):
        got = _get(reader)
        assert got is not None and got.column("__record_id").to_pylist() == [b"r0"]
        assert _p_identifier(got.schema) == OLDER


def test_the_schema_of_a_table_written_with_an_older_identifier_keeps_it(
    older_first: ConnectorArrowDatabase,
) -> None:
    """Round 2, P1: ``get_table_schema`` reports the identifier bytes as recorded,
    never the current ones the type would state live."""
    for reader in (older_first, ConnectorArrowDatabase(writable_connector())):
        schema = reader.get_table_schema(RESULT)
        assert schema is not None and _p_identifier(schema) == OLDER


@pytest.mark.parametrize("fresh", [False, True])
def test_rows_with_the_same_older_identifier_append(
    older_first: ConnectorArrowDatabase, fresh: bool
) -> None:
    """Round 2, P1: a later batch with the same older bytes is accepted at add and at
    flush (the stored layout and the pending rows in one form), by the first writer
    and by a fresh handle; the current identifier is still refused beside it."""
    db = ConnectorArrowDatabase(writable_connector()) if fresh else older_first
    _add(db, _older_rows(["r1"]), flush=True)
    with pytest.raises(InputValidationError, match="'p'"):
        _add(db, _with_path_column(rows(["r2"]), live=False))
    for reader in (db, ConnectorArrowDatabase(writable_connector())):
        got = _get(reader)
        assert got is not None
        assert sorted(_record_ids(got)) == [b"r0", b"r1"]
        assert _p_identifier(got.schema) == OLDER


def _counted(monkeypatch: pytest.MonkeyPatch) -> dict[str, int]:
    """Count the fake's name opens, ID opens and full key reads of database tables."""
    counts = {"names": 0, "ids": 0, "key_reads": 0}
    keyed_table = fake.FakeClient.keyed_table
    keyed_table_by_id = fake.FakeClient.keyed_table_by_id
    scan = fake.FakeKeyedTable.scan

    def open_by_name(self: Any, *args: Any, **kwargs: Any) -> Any:
        counts["names"] += 1
        return keyed_table(self, *args, **kwargs)

    def open_by_id(self: Any, *args: Any, **kwargs: Any) -> Any:
        table = keyed_table_by_id(self, *args, **kwargs)
        counts["ids"] += 1
        return table

    def counted_scan(self: Any, *args: Any, **kwargs: Any) -> Any:
        if args and kwargs.get("limit") is None:
            counts["key_reads"] += 1
        return scan(self, *args, **kwargs)

    monkeypatch.setattr(fake.FakeClient, "keyed_table", open_by_name)
    monkeypatch.setattr(fake.FakeClient, "keyed_table_by_id", open_by_id)
    monkeypatch.setattr(fake.FakeKeyedTable, "scan", counted_scan)
    return counts


@pytest.mark.usefixtures("root")
def test_flush_reuses_keys_and_opens_by_id_after_resolving_the_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The first add indexes stored keys. Later flushes reuse and update the index, and
    open the table by id only to append to it (ITL-1899)."""
    db = ConnectorArrowDatabase(writable_connector())
    with database_writes([db]):
        _add(db, rows(["r0", "r1"]), flush=True)
    db = ConnectorArrowDatabase(writable_connector())
    with database_writes([db]):
        counts = _counted(monkeypatch)
        _add(db, rows(["r2", "r3"], offset=2))
        assert counts == {"names": 1, "ids": 0, "key_reads": 1}
        db.flush()
        assert counts == {"names": 1, "ids": 1, "key_reads": 1}
        _add(db, rows(["r3", "r4"], offset=3), skip_duplicates=True, flush=True)
        assert counts == {"names": 1, "ids": 2, "key_reads": 1}
    got = _get(db)
    assert got is not None
    assert sorted(_record_ids(got)) == [
        b"r0",
        b"r1",
        b"r2",
        b"r3",
        b"r4",
    ]


@pytest.mark.usefixtures("root")
def test_name_misses_are_retried_until_the_table_exists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reader = ConnectorArrowDatabase(writable_connector())
    with monkeypatch.context() as patch:
        counts = _counted(patch)
        assert _get(reader) is None
        assert _get(reader) is None
        assert counts["names"] == 2 and counts["ids"] == 0

    writer = ConnectorArrowDatabase(writable_connector())
    _add(writer, rows(["r1", "r0"]), flush=True)
    counts = _counted(monkeypatch)
    assert _get(reader) is not None
    assert _get(reader) is not None
    assert counts["names"] == 1 and counts["ids"] == 1


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("shared_scope", [False, True], ids=["direct", "shared"])
def test_ids_checked_by_two_handles_are_written_once(
    monkeypatch: pytest.MonkeyPatch, shared_scope: bool
) -> None:
    """Keep the first value for a duplicate ID and reuse keys in a shared scope."""
    connector = writable_connector()
    first, second = ConnectorArrowDatabase(connector), ConnectorArrowDatabase(connector)
    _add(first, rows(["r0"]), flush=True)
    counts = _counted(monkeypatch)
    with database_writes([first, second]) if shared_scope else nullcontext():
        _add(first, rows(["r1"], offset=1))
        _add(second, rows(["r1"], offset=50))
        first.flush()
        key_reads_before_second_flush = counts["key_reads"]
        second.flush()
        if shared_scope:
            assert counts["key_reads"] == key_reads_before_second_flush == 1
    got = _get(ConnectorArrowDatabase(writable_connector()))
    assert got is not None
    assert {r["__record_id"]: r["a.b"] for r in got.to_pylist()} == {
        b"r0": 0,
        b"r1": 1,
    }


@pytest.mark.usefixtures("root")
def test_a_retry_after_a_failed_append_reads_the_keys_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Round 2, P2: after an append that stored its rows and then raised, a retry on
    the same handle reads the keys again: the stored id is refused, or kept when
    skipped."""
    db = ConnectorArrowDatabase(writable_connector())
    _add(db, rows(["r0"]), flush=True)
    with monkeypatch.context() as patch:
        _failing_append(patch, after_commit=True)
        with pytest.raises(fake.SpiralError, match="injected append failure"):
            _add(db, rows(["retry"], offset=10), flush=True)
    with pytest.raises(ValueError, match="already exist"):
        _add(db, rows(["retry"], offset=99))
    _add(db, rows(["retry", "new"], offset=99), skip_duplicates=True, flush=True)
    got = _get(db)
    assert got is not None
    assert {r["__record_id"]: r["a.b"] for r in got.to_pylist()} == {
        b"r0": 0,
        b"retry": 10,
        b"new": 100,
    }


def _replace_with_a_foreign_table() -> None:
    """Rename the database table away and make a table of another key under its name."""
    name = identity.spiral_table_name(RESULT)
    _rename(name, "renamed_away")
    _ = (
        fake.FakeClient()
        .project("p")
        .create_keyed_table(
            "d", name, pa.schema([pa.field("foreign", pa.int64(), nullable=False)])
        )
    )


@pytest.mark.usefixtures("root")
def test_a_key_committed_during_the_schema_check_is_kept() -> None:
    """Round 3, finding 1: another writer stores a key while the caller's schema check
    runs; the flush reads the keys again after the check and keeps that writer's
    row, never replacing it."""
    db = ConnectorArrowDatabase(writable_connector())
    _add(db, rows(["r0"]), flush=True)
    peer = ConnectorArrowDatabase(writable_connector())
    _add(db, rows(["r1"], offset=90))

    def commit_first(_schema: pa.Schema) -> None:
        _add(peer, rows(["r1"], offset=10), flush=True)

    with database_writes([db, peer]), db.guard_table_schema(RESULT, commit_first):
        db.flush()
    got = _get(peer)
    assert got is not None
    assert {r["__record_id"]: r["a.b"] for r in got.to_pylist()} == {
        b"r0": 0,
        b"r1": 10,
    }


@pytest.mark.usefixtures("root")
def test_a_schema_check_does_not_change_the_resolved_table_id() -> None:
    """A replacement made in a schema check does not redirect a flush."""
    db = ConnectorArrowDatabase(writable_connector())
    _add(db, rows(["r0"]), flush=True)
    _add(db, rows(["r1"], offset=1))

    def replace_table(_schema: pa.Schema) -> None:
        _replace_with_a_foreign_table()

    with db.guard_table_schema(RESULT, replace_table):
        db.flush()
    old = fake.FakeClient().keyed_table("p", "d", "renamed_away")
    assert old.scan().to_table().num_rows == 2


@pytest.mark.usefixtures("root")
def test_a_read_inside_a_schema_check_uses_the_resolved_table_id() -> None:
    """Reads in schema checks also open the resolved ID."""
    db = ConnectorArrowDatabase(writable_connector())
    _add(db, rows(["r0"]), flush=True)
    _add(db, rows(["r1"], offset=1))

    def read_after_replacing(_schema: pa.Schema) -> None:
        _replace_with_a_foreign_table()
        got = _get(db)
        assert got is not None and _record_ids(got) == [b"r0"]
        raise RuntimeError("stop before the write")

    with db.guard_table_schema(RESULT, read_after_replacing):
        with pytest.raises(RuntimeError, match="stop before the write"):
            db.flush()
    got = _get(db)
    assert got is not None and _record_ids(got) == [b"r0"]


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("order", ["forward", "reversed"])
def test_append_copies_sliced_empty_string_and_binary_list_children(
    monkeypatch: pytest.MonkeyPatch, order: str
) -> None:
    base = rows(["unused", "r1", "r2", "after"])
    strings = pa.array(
        [["prefix"], [], [], ["suffix"]], pa.large_list(pa.large_string())
    )
    blobs = pa.array(
        [[b"prefix"], [], [], [b"suffix"]], pa.large_list(pa.large_binary())
    )
    nullable = pa.array([["prefix"], None, [], None], pa.large_list(pa.large_string()))
    nested = pa.StructArray.from_arrays([blobs, nullable], names=["blobs", "optional"])
    given = (
        base.append_column("texts", strings).append_column("nested", nested).slice(1, 2)
    )
    if order == "reversed":
        given = _reordered(given)

    append = fake.FakeKeyedTable.append
    written: list[pa.Table] = []

    def captured(table: fake.FakeKeyedTable, batch: pa.Table) -> fake.FakeKeyedTable:
        """Capture the Arrow buffers the SDK receives for database records."""
        if "__record_id" in batch.column_names:
            written.append(batch)
        return append(table, batch)

    monkeypatch.setattr(fake.FakeKeyedTable, "append", captured)
    connector = writable_connector()
    tables = tables_of(connector)
    # Exercise the store boundary with the slice intact. An Arrow database's
    # multirow deduplication can copy the batch before forwarding it here.
    tables.write(tables.table_name(RESULT), given)
    assert len(written) == 1
    before = {buf.address for buf in given["__record_id"].chunks[0].buffers() if buf}
    after = {
        buf.address for buf in written[0]["__record_id"].chunks[0].buffers() if buf
    }
    assert not before & after

    def child_buffers(table: pa.Table) -> tuple[set[int], ...]:
        """Return the buffer addresses of each sliced list's string or binary child."""
        nested = table["nested"].chunks[0]
        assert isinstance(nested, pa.StructArray)
        lists = (
            table["texts"].chunks[0],
            nested.field("blobs"),
            nested.field("optional"),
        )
        addresses: list[set[int]] = []
        for column in lists:
            assert isinstance(column, pa.LargeListArray)
            addresses.append({buf.address for buf in column.values.buffers() if buf})
        return tuple(addresses)

    for original, appended in zip(
        child_buffers(given), child_buffers(written[0]), strict=True
    ):
        assert original and appended
        assert not original & appended
    got = _get(ConnectorArrowDatabase(connector))
    assert got is not None
    assert by_id(got.select(given.column_names)).equals(by_id(given))


# ------------------------------------------------- review of 6fb1b6e16


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("first_alternate", [False, True])
def test_rows_of_another_data_context_than_the_pending_ones_are_refused_at_add(
    monkeypatch: pytest.MonkeyPatch, first_alternate: bool
) -> None:
    """Two data contexts this Orcapod resolves: rows of one buffered for a table, rows
    of the other are refused when they are added, never buffered, and the flush
    writes the first rows only (it used to fail at the flush, keeping both)."""
    from dataclasses import replace

    from orcapod import contexts

    alternate_key = "std:v9:alternate"
    alternate = replace(contexts.get_default_context(), context_key=alternate_key)
    resolve = contexts.resolve_context
    monkeypatch.setattr(
        contexts,
        "resolve_context",
        lambda key=None: alternate if key == alternate_key else resolve(key),  # pyright: ignore[reportUnknownLambdaType]
    )
    first, second = CONTEXT, alternate_key
    if first_alternate:
        first, second = second, first
    db = ConnectorArrowDatabase(writable_connector())
    _add(db, rows(["r0", "r1"], context=first))
    with pytest.raises(InputValidationError) as raised:
        _add(db, rows(["r2"], context=second, offset=2))
    assert first in str(raised.value) and second in str(raised.value)
    db.flush()
    got = _get(ConnectorArrowDatabase(writable_connector()))
    assert got is not None
    assert sorted(_record_ids(got)) == [b"r0", b"r1"]
    assert set(got.column("__data_context").to_pylist()) == {first}


@pytest.mark.usefixtures("root")
def test_an_append_to_a_table_recording_other_stored_names_is_refused() -> None:
    """A manifest records the stored names a table was written with, and the reader
    reads those; the codec writes the names its rule gives. An append to a table
    whose manifest records other names (another writer, or another rule) is refused
    before anything is written: it used to write columns the manifest does not
    record, and the next read failed."""
    written = rows(["r0"])
    ConnectorArrowDatabase(writable_connector()).add_records(
        RESULT, written, record_id_column="__record_id", flush=True
    )
    current = codec.new_manifest(RESULT, "rdb_v1", written.schema)
    renamed = pa.schema(
        [
            f.with_name(f"{f.name}_v0") if logical.name == "s" else f
            for logical, f in zip(current.schema, current.physical)
        ]
    )
    other = codec.TableManifest(RESULT, current.kind, current.schema, renamed)
    name = identity.spiral_table_name(RESULT)
    _table(name).set_metadata(
        {
            **identity.table_identity_metadata(RESULT, CONTEXT),
            **codec.manifest_entries(other),
        }
    )
    db = ConnectorArrowDatabase(writable_connector())
    with pytest.raises(ValueError, match="other names") as raised:
        _add(db, rows(["r1", "r2"], offset=1), flush=True)
    assert "'s'" in str(raised.value)
    stored = _table(name).scan().to_table()
    assert stored.column("__record_id").to_pylist() == [b"r0"]
    assert "s_v0" not in stored.column_names


@pytest.mark.usefixtures("root")
def test_an_empty_table_judged_in_an_operation_stays_empty_after_another_writes() -> (
    None
):
    """What a table was judged is kept by the operation that judged it: a table
    judged empty is read as no rows in that operation even after another thread's
    first write fills it (it used to raise ``KeyError``, as for no table)."""
    import threading

    connector = writable_connector()
    tables = tables_of(connector)
    name = tables.table_name(RESULT)
    _make_table(
        name, identity.table_identity_metadata(RESULT, CONTEXT), with_rows=False
    )
    failures: list[BaseException] = []

    def write_elsewhere() -> None:
        try:
            ConnectorArrowDatabase(connector).add_records(
                RESULT, rows(["r0"]), record_id_column="__record_id", flush=True
            )
        except BaseException as exc:  # noqa: BLE001  # reported by the test
            failures.append(exc)

    with tables.operation():
        assert not tables.has_table(name)
        writer = threading.Thread(target=write_elsewhere)
        writer.start()
        writer.join()
        assert failures == []
        assert list(tables.scan(name)) == []
    got = _get(ConnectorArrowDatabase(writable_connector()))
    assert got is not None and _record_ids(got) == [b"r0"]


@pytest.mark.usefixtures("root")
def test_a_first_writer_compares_the_table_with_its_own_observation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A first write compares the table with what its own judgment saw, never with
    what another call judged since: another writer records the empty table with
    another manifest and a second thread then judges it; the first write refuses it
    and keeps that manifest (it used to take the second thread's judgment as its own
    and record over it)."""
    from concurrent.futures import ThreadPoolExecutor

    first_seen = rows(["x"]).drop_columns(["s"])
    _make_table(
        identity.spiral_table_name(RESULT),
        {
            **identity.table_identity_metadata(RESULT, CONTEXT),
            **codec.manifest_entries(
                codec.new_manifest(RESULT, "rdb_v1", first_seen.schema)
            ),
        },
        with_rows=False,
    )
    peers = rows(["x"]).drop_columns(["a.b"])
    peers_manifest = codec.new_manifest(RESULT, "rdb_v1", peers.schema)
    connector = writable_connector()
    tables = tables_of(connector)
    name = tables.table_name(RESULT)
    new_manifest = codec.new_manifest
    interfered: list[bool] = []

    def recorded_meanwhile(*args: Any, **kwargs: Any) -> codec.TableManifest:
        if not interfered:
            interfered.append(True)
            _table(name).set_metadata(
                {
                    **identity.table_identity_metadata(RESULT, CONTEXT),
                    **codec.manifest_entries(peers_manifest),
                }
            )
            # The peer's judgment must succeed: ``result()`` raises what it raised.
            with ThreadPoolExecutor(max_workers=1) as peer:
                assert peer.submit(tables.has_table, name).result() is False
        return new_manifest(*args, **kwargs)

    monkeypatch.setattr(codec, "new_manifest", recorded_meanwhile)
    with tables.operation():
        with pytest.raises(SpiralTableCollisionError):
            tables.write(name, rows(["a0"]))
    assert interfered == [True]
    kept = codec.read_manifest(_table(name).get_metadata(), RESULT)
    assert kept is not None and kept.schema.equals(peers_manifest.schema)
    assert _table(name).scan().to_table().num_rows == 0


@pytest.mark.usefixtures("root")
def test_a_database_mode_add_flush_and_listing_raise_no_keyed_table_deprecation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """spiral-sdk 0.16.79 and later warn on every keyed-table open and creation,
    attributed to the module that calls the SDK (the fake warns the same way); Orcapod
    ignores that warning for its connector's own calls only. So the database's creation,
    opens by name and opens by id must all be the connector's: with every warning an
    error, an add, a flush and a listing raise none (the database used to create a table
    and open one by id itself, and raised). A direct call from elsewhere still warns."""
    import warnings

    from orcapod.databases.spiraldb_keyed import connector as spiraldb_connector

    called: dict[str, int] = {}

    def spy(name: str) -> None:
        original = getattr(spiraldb_connector, name)

        def call(*args: Any, **kwargs: Any) -> Any:
            called[name] = called.get(name, 0) + 1
            return original(*args, **kwargs)

        monkeypatch.setattr(spiraldb_connector, name, call)

    spy("_open_keyed_table_by_id")
    spy("_create_keyed_table")
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        db = ConnectorArrowDatabase(writable_connector())
        _add(db, rows(["r0", "r1"]), flush=True)
        _add(db, rows(["r2"], offset=2), flush=True)
        assert ConnectorArrowDatabase(writable_connector()).list_table_paths() == [
            RESULT
        ]
        got = _get(db)
        assert got is not None and sorted(_record_ids(got)) == [b"r0", b"r1", b"r2"]
        with pytest.raises(DeprecationWarning, match="Keyed tables are deprecated"):
            _ = _table(identity.spiral_table_name(RESULT))
    assert called.keys() == {"_open_keyed_table_by_id", "_create_keyed_table"}


class _CrashRecorder(NoOpObserver):
    """Records every row an orchestrator reports as crashed."""

    def __init__(self) -> None:
        self.crashed: list[Exception] = []

    def on_data_crash(
        self, node_label: str, tag: Any, data: Any, error: Exception
    ) -> None:
        self.crashed.append(error)


@pytest.mark.usefixtures("root", "_cleared")
@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_a_stored_table_a_lookup_cannot_read_fails_a_continue_run(
    orchestrator: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A read failure is the run's, never one row's, under ``error_policy="continue"``."""
    run = {"sync": SyncPipelineOrchestrator, "async": AsyncPipelineOrchestrator}

    def build() -> Any:
        job = PipelineJob(
            name=JOB, database=ConnectorArrowDatabase(writable_connector())
        )
        with job:
            source = DictSource(
                data=SOURCE_ROWS,
                tag_columns=["k"],
                tag_only_columns=True,
                source_id="src",
            )
            _ = double.pod(source, label="dbl")
        return job

    _ = build().run(orchestrator=run[orchestrator](error_policy="continue"))
    calls.clear()

    def unreadable(self: SpiralDBTables, table_name: str) -> Iterator[pa.RecordBatch]:
        raise RuntimeError("the service could not read the table")

    monkeypatch.setattr(SpiralDBTables, "scan", unreadable)
    observer = _CrashRecorder()
    with pytest.raises(OrcapodDatabaseReadError) as raised:
        _ = build().run(
            orchestrator=run[orchestrator](error_policy="continue"), observer=observer
        )
    assert isinstance(raised.value.__cause__, RuntimeError)
    assert observer.crashed == [] and calls == []


@pytest.mark.usefixtures("root")
def test_a_table_left_empty_by_a_failed_first_write_is_not_listed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recorded, then its first append failed: no rows, so nothing stored there."""
    db = ConnectorArrowDatabase(writable_connector())

    def failing(table: fake.FakeKeyedTable, batch: pa.Table) -> fake.FakeKeyedTable:
        """Reject the append without storing any rows."""
        raise RuntimeError("the append failed")

    with monkeypatch.context() as patched:
        patched.setattr(fake.FakeKeyedTable, "append", failing)
        with pytest.raises(Exception, match="the append failed"):
            db.add_records(
                RESULT, rows(["r0"]), record_id_column="__record_id", flush=True
            )
    assert identity.spiral_table_name(RESULT) in [t["name"] for t in _tables()]
    fresh = ConnectorArrowDatabase(writable_connector())
    assert fresh.list_table_paths(("my_fn",)) == []
    assert tables_of_another_layout(fresh, ("my_fn",), result_revision="rev1") == []
    # Pending rows are listed; once written, the table is listed by its rows.
    fresh.add_records(RESULT, rows(["r0"]), record_id_column="__record_id")
    assert fresh.list_table_paths(("my_fn",)) == [RESULT]
    fresh.flush()
    assert ConnectorArrowDatabase(writable_connector()).list_table_paths(
        ("my_fn",)
    ) == [RESULT]


@pytest.mark.usefixtures("root")
def test_an_empty_table_of_another_table_format_is_not_listed() -> None:
    metadata = {
        **identity.table_identity_metadata(OTHER, CONTEXT),
        identity.FORMAT_KEY: OTHER_FORMAT.encode(),
    }
    _make_table(identity.spiral_table_name(OTHER), metadata, with_rows=False)
    assert (
        ConnectorArrowDatabase(writable_connector()).list_table_paths(("my_fn",)) == []
    )


@pytest.mark.usefixtures("root")
def test_the_commit_guard_is_given_the_recorded_schema_with_its_metadata() -> None:
    """The schema check at the commit sees field metadata, as ``get_table_schema``."""

    def with_metadata(table: pa.Table) -> pa.Table:
        fields = [
            f.with_metadata({b"unit": b"mm"}) if f.name == "a.b" else f
            for f in table.schema
        ]
        return table.cast(pa.schema(fields))

    db = ConnectorArrowDatabase(writable_connector())
    _add(db, with_metadata(rows(["r0"])), flush=True)
    _add(db, with_metadata(rows(["r1"], offset=1)))
    seen: list[pa.Schema] = []
    with db.guard_table_schema(RESULT, seen.append):
        db.flush()
    assert len(seen) == 1
    assert seen[0].field("a.b").metadata == {b"unit": b"mm"}
    recorded = db.get_table_schema(RESULT)
    assert recorded is not None
    assert seen[0].equals(recorded, check_metadata=True)


@pytest.mark.usefixtures("root")
def test_a_partial_flush_releases_only_the_written_rows() -> None:
    """A blocked result and the whole table remain pending after a partial flush."""
    from orcapod.databases._pending_commits import PendingCommit

    db = ConnectorArrowDatabase(writable_connector())
    fresh = ConnectorArrowDatabase(writable_connector())
    prerequisite = PendingCommit()
    with db.guard_record(RESULT, b"blocked", prerequisite):
        _add(db, rows(["ready", "blocked"]))
    ready = db.pending_result(RESULT, b"ready")
    blocked = db.pending_result(RESULT, b"blocked")
    assert ready is not None and blocked is not None
    # The whole-table attempt has no public factory on this backend.
    key = db._get_record_key(RESULT)  # pyright: ignore[reportPrivateUsage]
    whole = db._pending_commits.attempt(key)  # pyright: ignore[reportPrivateUsage]

    db.flush_batch(RESULT)
    assert ready.committed
    assert not blocked.committed
    assert not whole.committed
    assert (stored := _get(fresh)) is not None
    assert stored["__record_id"].to_pylist() == [b"ready"]

    prerequisite.finish(committed=True)
    db.flush_batch(RESULT)
    assert blocked.committed
    assert whole.committed
    assert (stored := _get(fresh)) is not None
    assert by_id(stored)["__record_id"].to_pylist() == [b"blocked", b"ready"]


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("existing", [False, True])
def test_the_schema_guard_checks_each_ordered_retry(
    monkeypatch: pytest.MonkeyPatch, existing: bool
) -> None:
    """A schema guard can reject the next retry after the first row commits."""
    db = ConnectorArrowDatabase(writable_connector())
    if existing:
        _add(db, rows(["stored"]), flush=True)
    _add(db, rows(["first", "second", "third"]))
    first = db.pending_result(RESULT, b"first")
    second = db.pending_result(RESULT, b"second")
    assert first is not None and second is not None
    append = fake.FakeKeyedTable.append

    def refuse_batch(table: fake.FakeKeyedTable, batch: pa.Table) -> Any:
        """Reject a multirow append before storage so single-row retries run."""
        if batch.num_rows > 1:
            raise fake.SpiralError("retry each row")
        return append(table, batch)

    monkeypatch.setattr(fake.FakeKeyedTable, "append", refuse_batch)

    def check(schema: pa.Schema) -> None:
        if first.committed:
            raise ValueError("schema guard refused the second retry")

    with (
        db.guard_table_schema(RESULT, check),
        pytest.raises(ValueError, match="schema guard refused the second retry"),
    ):
        db.flush_result_batch_in_order(RESULT, publish_records=True)
    assert first.committed
    assert not second.committed
    fresh = ConnectorArrowDatabase(writable_connector())
    assert (stored := _get(fresh)) is not None
    expected = [b"first", b"stored"] if existing else [b"first"]
    assert sorted(_record_ids(stored)) == expected


@pytest.mark.usefixtures("root")
def test_an_unprintable_append_error_does_not_strand_the_ordered_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The failing row's error survives and its suffix's dependents are withdrawn."""

    class UnprintableError(fake.SpiralError):
        """An SDK append error whose message cannot be formatted."""

        def __str__(self) -> str:
            """Simulate a failing SDK error formatter."""
            raise RuntimeError("the append error cannot be formatted")

    db = ConnectorArrowDatabase(writable_connector())
    dependent_store = ConnectorArrowDatabase(writable_connector(dataset="dependents"))
    ids = ["first", "second", "third"]
    _add(db, rows(ids))
    for item in ids:
        dependency = db.pending_result(RESULT, item.encode())
        assert dependency is not None
        with dependent_store.guard_record(RESULT, item.encode(), dependency):
            _add(dependent_store, rows([item]))

    append = fake.FakeKeyedTable.append
    row_error = fake.SpiralError("the second row failed")

    def fail(table: fake.FakeKeyedTable, batch: pa.Table) -> fake.FakeKeyedTable:
        """Refuse the batch and second row after allowing the first row to commit."""
        if batch.num_rows > 1:
            raise UnprintableError()
        if batch["__record_id"][0].as_py() == b"second":
            raise row_error
        return append(table, batch)

    with monkeypatch.context() as patched:
        patched.setattr(fake.FakeKeyedTable, "append", fail)
        with pytest.raises(fake.SpiralError) as raised:
            db.flush_result_batch_in_order(RESULT, publish_records=True)
    assert raised.value is row_error

    dependent_store.flush()
    fresh = ConnectorArrowDatabase(writable_connector())
    assert (results := _get(fresh)) is not None
    assert _record_ids(results) == [b"first"]
    fresh_dependents = ConnectorArrowDatabase(writable_connector(dataset="dependents"))
    assert (dependents := _get(fresh_dependents)) is not None
    assert _record_ids(dependents) == [b"first"]
    assert (queued_view := _get(dependent_store)) is not None
    assert _record_ids(queued_view) == [b"first"]


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("ids", [["first", "second"], ["second", "first"]])
def test_an_ordered_flush_propagates_a_schema_guard_read_failure(
    ids: list[str],
) -> None:
    """A transient pre-write read error still aborts the flush without appending."""
    db = ConnectorArrowDatabase(writable_connector())
    _add(db, rows(ids))
    read_error = OrcapodDatabaseReadError("result", RESULT)
    attempted: list[pa.Schema] = []

    def check(schema: pa.Schema) -> None:
        attempted.append(schema)
        if len(attempted) == 1:
            raise read_error

    with (
        db.guard_table_schema(RESULT, check),
        pytest.raises(OrcapodDatabaseReadError) as raised,
    ):
        db.flush_result_batch_in_order(RESULT, publish_records=True)

    assert raised.value is read_error
    assert len(attempted) == 1
    assert _get(ConnectorArrowDatabase(writable_connector())) is None
    _add(db, rows(ids))
    db.flush_result_batch_in_order(RESULT, publish_records=True)
    assert (stored := _get(ConnectorArrowDatabase(writable_connector()))) is not None
    assert sorted(_record_ids(stored)) == sorted(item.encode() for item in ids)


@pytest.mark.usefixtures("root")
def test_an_ordered_flush_propagates_a_lazy_snapshot_open_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A one-shot open failure stops an ordered flush before it appends any rows."""
    db = ConnectorArrowDatabase(writable_connector())
    open_by_id = fake.FakeClient.keyed_table_by_id
    error = fake.SpiralError("could not open the snapshot")
    attempts: list[str] = []

    def fail_once(
        client: fake.FakeClient, table_id: str, *, asof: int | None = None
    ) -> fake.FakeKeyedTable:
        """Allow subsequent opens so an accidental ordered retry can succeed."""
        attempts.append(table_id)
        if len(attempts) == 1:
            raise error
        return open_by_id(client, table_id, asof=asof)

    with database_writes([db]):
        # Keep the manifest and key index in the same scope as the ordered flush.
        _add(db, rows(["stored"]), flush=True)
        _add(db, rows(["first", "second"]))
        with monkeypatch.context() as patched:
            patched.setattr(fake.FakeClient, "keyed_table_by_id", fail_once)
            with pytest.raises(fake.SpiralError) as raised:
                db.flush_result_batch_in_order(RESULT, publish_records=True)

    assert raised.value is error
    assert len(attempts) == 1
    assert (stored := _get(ConnectorArrowDatabase(writable_connector()))) is not None
    assert _record_ids(stored) == [b"stored"]


@pytest.mark.usefixtures("root")
def test_an_ordered_flush_propagates_a_failure_recording_a_new_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An SDK metadata error before the append must not start ordered retries."""
    db = ConnectorArrowDatabase(writable_connector())
    _add(db, rows(["first", "second"]))
    error = fake.SpiralError("could not record table metadata")
    set_metadata = fake.FakeKeyedTable.set_metadata
    attempts = 0

    def fail_once(table: fake.FakeKeyedTable, metadata: dict[str, bytes]) -> None:
        """Fail on the first metadata write so an accidental retry can succeed."""
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise error
        set_metadata(table, metadata)

    with monkeypatch.context() as patched:
        patched.setattr(fake.FakeKeyedTable, "set_metadata", fail_once)
        with pytest.raises(fake.SpiralError) as raised:
            db.flush_result_batch_in_order(RESULT, publish_records=True)

    assert raised.value is error
    assert attempts == 1
    assert _get(ConnectorArrowDatabase(writable_connector())) is None


# ------------------------------------- review round 7 (PR 692): CodeRabbit, final head


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("lookup", ["by_id", "all"])
def test_a_table_whose_metadata_cannot_be_read_fails_the_lookup_as_a_read_error(
    lookup: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Finding the table is a read too: a fresh reader whose metadata read fails
    raises ``OrcapodDatabaseReadError``, as a failing scan does, never the service's
    own error."""
    db = ConnectorArrowDatabase(writable_connector())
    _add(db, rows(["r0"]), flush=True)

    def unreadable(self: Any) -> dict[str, bytes]:
        raise RuntimeError("the service could not read the metadata")

    monkeypatch.setattr(fake.FakeKeyedTable, "get_metadata", unreadable)
    fresh = ConnectorArrowDatabase(writable_connector())
    with pytest.raises(OrcapodDatabaseReadError) as raised:
        if lookup == "by_id":
            _ = fresh.get_record_by_id(RESULT, b"r0", record_id_column="__record_id")
        else:
            _ = fresh.get_all_records(RESULT, record_id_column="__record_id")
    assert isinstance(raised.value.__cause__, RuntimeError)


@pytest.mark.usefixtures("root")
def test_a_lookup_of_a_table_that_is_not_this_paths_still_raises_a_collision() -> None:
    """A collision found while finding the table keeps its own type."""
    _make_table(identity.spiral_table_name(RESULT), {}, with_rows=True)
    with pytest.raises(SpiralTableCollisionError):
        _ = ConnectorArrowDatabase(writable_connector()).get_all_records(RESULT)


@pytest.mark.usefixtures("root")
def test_a_record_with_an_empty_table_format_refuses_the_listing() -> None:
    """An empty format is a malformed record, not another format to list."""
    metadata = {
        **identity.table_identity_metadata(OTHER, CONTEXT),
        identity.FORMAT_KEY: b"",
    }
    _make_table(identity.spiral_table_name(OTHER), metadata, with_rows=True)
    with pytest.raises(SpiralTableCollisionError, match="no table format"):
        _ = ConnectorArrowDatabase(writable_connector()).list_table_paths(("my_fn",))


@pytest.mark.usefixtures("root")
def test_a_first_write_refuses_an_empty_table_recorded_meanwhile_under_another_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An empty table judged with manifest M under context A, then recorded by another
    writer with M under context B before the write: the write refuses it and keeps B's
    record (it used to see the same manifest and record A over it)."""
    other_context = "std:v1:other"
    written = rows(["r0"])
    manifest_entries = codec.manifest_entries(
        codec.new_manifest(RESULT, "rdb_v1", written.schema)
    )
    _make_table(
        identity.spiral_table_name(RESULT),
        {**identity.table_identity_metadata(RESULT, CONTEXT), **manifest_entries},
        with_rows=False,
    )
    connector = writable_connector()
    tables = tables_of(connector)
    name = tables.table_name(RESULT)
    new_manifest = codec.new_manifest
    interfered: list[bool] = []

    def recorded_meanwhile(*args: Any, **kwargs: Any) -> codec.TableManifest:
        if not interfered:
            interfered.append(True)
            _table(name).set_metadata(
                {
                    **identity.table_identity_metadata(RESULT, other_context),
                    **manifest_entries,
                }
            )
        return new_manifest(*args, **kwargs)

    monkeypatch.setattr(codec, "new_manifest", recorded_meanwhile)
    with tables.operation():
        with pytest.raises(InputValidationError):
            tables.write(name, written)
    assert interfered == [True]
    kept = identity.read_table_identity_metadata(_table(name).get_metadata())
    assert kept is not None and kept.data_context_key == other_context
    assert _table(name).scan().to_table().num_rows == 0


# ----------------------------------------------- independent review of 48aa8c871


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("order", ["forward", "reversed"])
def test_an_ambiguous_append_never_lets_another_connector_overwrite_its_key(
    monkeypatch: pytest.MonkeyPatch, order: str
) -> None:
    """Review B1: connector B checks a key from a snapshot opened before connector A,
    in the same scope, appended it and lost the reply. B's check and flush read
    the keys again under the scope's lock, so A's stored row is kept, as on main.

    The pause is placed before B's key check through ``existing_record_ids``, the
    timing hook the reviewer's reproduction used; every act is a public call.
    """
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from contextvars import copy_context

    first = ConnectorArrowDatabase(writable_connector())
    second = ConnectorArrowDatabase(writable_connector())
    ready, appended = threading.Event(), threading.Event()
    append = fake.FakeKeyedTable.append
    check = SpiralDBTables.existing_record_ids

    def lost_reply(table: fake.FakeKeyedTable, batch: pa.Table) -> Any:
        """Commit the rows before simulating a lost reply for the selected key."""
        result = append(table, batch)
        if b"r1" in batch.column("__record_id").to_pylist():
            raise fake.SpiralError("the reply was lost")
        return result

    def paused(tables: SpiralDBTables, name: str, ids: Any) -> set[bytes]:
        if b"r1" in ids:
            ready.set()
            assert appended.wait(10)
        return check(tables, name, ids)

    def peer() -> str:
        given = rows(["r1"], offset=99)
        try:
            _add(second, _reordered(given) if order == "reversed" else given)
        except ValueError:
            return "refused"
        return "accepted"

    with database_writes([first, second]):
        _add(first, rows(["r0"]), flush=True)
        _add(first, rows(["r1"], offset=10), skip_duplicates=True)
        with monkeypatch.context() as patch, ThreadPoolExecutor(1) as threads:
            patch.setattr(SpiralDBTables, "existing_record_ids", paused)
            future = threads.submit(copy_context().run, peer)
            assert ready.wait(10)
            try:
                with monkeypatch.context() as lost:
                    lost.setattr(fake.FakeKeyedTable, "append", lost_reply)
                    with pytest.raises(Exception, match="reply was lost"):
                        first.flush()
            finally:
                appended.set()
            assert future.result() == "refused"
        second.flush()
    got = _get(ConnectorArrowDatabase(writable_connector()))
    assert got is not None
    assert sorted(zip(_record_ids(got), got["a.b"].to_pylist())) == [
        (b"r0", 0),
        (b"r1", 10),
    ]


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("revisions", [("rev0",), ("rev0", "rev2")])
def test_a_table_written_from_another_thread_is_reported_stale_at_once(
    revisions: tuple[str, ...],
) -> None:
    """A peer connector writing from a thread with the copied run context updates
    the run's dataset listing, so the next stale report includes the table."""
    from concurrent.futures import ThreadPoolExecutor
    from contextvars import copy_context

    first = ConnectorArrowDatabase(writable_connector())
    connector = writable_connector()
    second = ConnectorArrowDatabase(connector)
    paths = [(*RESULT[:-2], revision, "rdb_v1") for revision in revisions]

    def stale() -> list[tuple[str, ...]]:
        found = find_stale_tables(first, name_path=RESULT[:1], result_revision="rev1")
        return sorted(entry.record_path for entry in found.tables)

    with database_writes([first, second]):
        state = tables_of(connector)._run_state  # pyright: ignore[reportPrivateUsage]
        assert state is not None

        def write_in_run(path: tuple[str, ...]) -> None:
            """Verify the worker reuses the caller's run state before writing.

            Args:
                path: Record path to write from the worker.
            """
            assert tables_of(connector)._run_state is state  # pyright: ignore[reportPrivateUsage]
            second.add_records(
                path, rows(["key"]), record_id_column="__record_id", flush=True
            )

        assert stale() == []
        with ThreadPoolExecutor(1) as threads:
            for path in reversed(paths):
                threads.submit(copy_context().run, write_in_run, path).result()
        assert stale() == sorted(paths)
    assert stale() == sorted(paths)


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("order", ["forward", "reversed"])
def test_sliced_nested_lists_are_written_and_read_through_the_database(
    order: str,
) -> None:
    """The public form of ``test_append_copies_sliced_empty_string_and_binary_list_children``:
    the same logical values, a slice with empty and null lists of strings and binary
    nested in lists and structs, added and read back through the database."""
    base = rows(["unused", "r1", "r2", "after"])
    strings = pa.array(
        [["prefix"], [], [], ["suffix"]], pa.large_list(pa.large_string())
    )
    blobs = pa.array(
        [[b"prefix"], [], [], [b"suffix"]], pa.large_list(pa.large_binary())
    )
    nullable = pa.array([["prefix"], None, [], None], pa.large_list(pa.large_string()))
    nested = pa.StructArray.from_arrays([blobs, nullable], names=["blobs", "optional"])
    lists = pa.array(
        [[["prefix"]], [[]], [], [["suffix"]]],
        pa.large_list(pa.large_list(pa.large_string())),
    )
    given = (
        base.append_column("texts", strings)
        .append_column("nested", nested)
        .append_column("lists", lists)
        .slice(1, 2)
    )
    if order == "reversed":
        given = _reordered(given)
    db = ConnectorArrowDatabase(writable_connector())
    _add(db, given, flush=True)
    got = _get(ConnectorArrowDatabase(writable_connector()))
    assert got is not None
    assert by_id(got.select(given.column_names)).equals(by_id(given))


@pytest.mark.usefixtures("root")
@pytest.mark.parametrize("order", ["forward", "reversed"])
def test_an_ambiguous_first_append_is_reported_stale_at_once(
    monkeypatch: pytest.MonkeyPatch, order: str
) -> None:
    """Delta review of 1c7e53036: after the run's listing is taken, another connector
    of the run makes the first append to a new table from a thread; the service
    stores the rows and the reply is lost. The next stale report lists the table,
    as main does, and so does a report after another table is written."""
    import asyncio

    first, second, third = (
        ConnectorArrowDatabase(writable_connector()) for _ in range(3)
    )
    paths = [(*RESULT[:-2], revision, "rdb_v1") for revision in ("rev0", "rev2")]
    append = fake.FakeKeyedTable.append

    def lost_reply(table: fake.FakeKeyedTable, batch: pa.Table) -> Any:
        """Commit the keyed rows before simulating a lost reply."""
        result = append(table, batch)
        if "__record_id" in batch.column_names:
            raise fake.SpiralError("the reply was lost")
        return result

    def stale() -> list[tuple[str, ...]]:
        found = find_stale_tables(first, name_path=RESULT[:1], result_revision="rev1")
        return sorted(entry.record_path for entry in found.tables)

    def write(db: ConnectorArrowDatabase, path: tuple[str, ...]) -> None:
        given = rows(["key"])
        _ = db.add_records(
            path,
            _reordered(given) if order == "reversed" else given,
            record_id_column="__record_id",
            flush=True,
        )

    async def exercise() -> None:
        assert stale() == []
        with monkeypatch.context() as lost:
            lost.setattr(fake.FakeKeyedTable, "append", lost_reply)
            with pytest.raises(Exception, match="reply was lost"):
                await asyncio.to_thread(write, second, paths[0])
        assert stale() == [paths[0]]
        assert (got := first.get_all_records(paths[0])) is not None
        assert got.num_rows == 1
        await asyncio.create_task(asyncio.to_thread(write, third, paths[1]))
        assert stale() == sorted(paths)

    with database_writes([first, second, third]):
        asyncio.run(exercise())
    assert stale() == sorted(paths)


@pytest.mark.usefixtures("root")
def test_reused_connector_resolves_replaced_table_on_next_write_scope() -> None:
    """A replacement between write scopes receives the next scope's writes."""
    database = ConnectorArrowDatabase(writable_connector())
    with database_writes([database]):
        _add(database, rows(["old"]), flush=True)

    name = identity.spiral_table_name(RESULT)
    client = fake.FakeClient()
    retired_id = client.keyed_table("p", "d", name).resource_id
    _rename(name, "retired")
    replacement = ConnectorArrowDatabase(writable_connector())
    with database_writes([replacement]):
        _add(replacement, rows(["replacement"]), flush=True)
    with database_writes([database]):
        _add(database, rows(["new"]), flush=True)

    retired = client.keyed_table_by_id(retired_id).scan().to_table()
    current = client.keyed_table("p", "d", name).scan().to_table()
    assert _record_ids(retired) == [b"old"]
    assert sorted(_record_ids(current)) == [b"new", b"replacement"]
