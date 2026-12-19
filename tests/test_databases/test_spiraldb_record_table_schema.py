"""Recording a table's schema again after an intended column change (ITL-2325).

A keyed table that gained columns outside Orcapod (written with the SDK directly) is
refused when it is opened, until ``SpiralDBKeyedConnector.record_table_schema`` records
its current columns. These tests run on the fake SDK.
"""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod.databases import SpiralDBKeyedConnector
from orcapod.databases.spiraldb_keyed import schema_table as st
from orcapod.databases.spiraldb_keyed.connector import SpiralDBTableNotFoundError
from orcapod.errors import TableSchemaError
from orcapod.sources import SpiralDBTableSource
from tests.test_databases import fake_spiral_sdk as fake

# The tests open tables through the fake SDK client directly, as a program does.
pytestmark = pytest.mark.filterwarnings(
    r"ignore:Keyed tables are deprecated\.:DeprecationWarning"
)

_SEED = pa.table(
    {
        "k": pa.array(["a", "b"], pa.large_string()),
        "j": pa.array([1, 2], pa.int32()),
        "v": pa.array([10, 20], pa.int64()),
        "w": pa.array(["x", None], pa.large_string()),
    },
    schema=pa.schema(
        [
            pa.field("k", pa.large_string(), False),
            pa.field("j", pa.int32(), False),
            pa.field("v", pa.int64(), False),
            pa.field("w", pa.large_string()),
        ]
    ),
)


@pytest.fixture()
def project(tmp_path: Path):
    """Two tables made by ``SpiralDBTableSource.create``, recorded with their flags."""
    with fake.install(tmp_path / "spiral"):
        for name, key in (("units", ["k", "j"]), ("trials", ["j", "k"])):
            SpiralDBTableSource.create("p", name, rows=_SEED, primary_key=key).close()
        yield fake.ExternalProject("p")


def _stored_rows() -> dict[str, dict[str, Any]]:
    """Return the schema table's stored rows by key, as read now."""
    table = fake.FakeClient().keyed_table("p", "default", st.SCHEMA_TABLE)
    return {r["table_id"]: r for r in table.scan().to_table().to_pylist()}


def _schema_table_version() -> int:
    """Return the latest version of the schema table."""
    return int(
        fake.FakeClient().keyed_table("p", "default", st.SCHEMA_TABLE).version_id
    )


def _table_id(name: str) -> str:
    """Return SpiralDB's id of the table ``name``."""
    return fake.ExternalProject("p").table(f"default.{name}").table_id


def _add_columns(project: Any, name: str, **columns: pa.Array[Any]) -> None:
    """Upsert the seed's keys with new columns, as a program on the SDK does."""
    rows = _SEED.select(["k", "j"])
    for column, values in columns.items():
        rows = rows.append_column(column, values)
    project.table(f"default.{name}").write(rows)


def _rewrite_row(name: str, **change: Any) -> None:
    """Replace a table's row and write a marker that fits, as if it was recorded so."""
    rows, marker = st.read_rows(_stored_rows().values())
    assert marker is not None
    table_id = _table_id(name)
    schema = change.pop("schema", None)
    if schema is not None:
        change["schema_bytes"] = schema.serialize().to_pybytes()
    rows[table_id] = replace(rows[table_id], **change)
    scope = st.Scope("p", "default", str(marker["plan_digest"]))
    fake.FakeClient().keyed_table("p", "default", st.SCHEMA_TABLE).append(
        pa.Table.from_pylist(
            [rows[table_id].stored(), st.marker_values(scope, rows.values())],
            schema=st.ROW_SCHEMA,
        )
    )


def _recorded(name: str) -> st.SchemaRow:
    """Return the stored row of the table ``name``."""
    rows, _ = st.read_rows(_stored_rows().values())
    return rows[_table_id(name)]


_ADDED = {
    # Sorts before the recorded data columns, after them, and a struct (SpiralDB places
    # structs last): three positions among the recorded columns.
    "c": pa.array([1.5, None], pa.float64()),
    "z": pa.array(["p", "q"], pa.large_string()),
    "s": pa.array([{"y": 1}, {"y": 2}], pa.struct([pa.field("y", pa.int64())])),
}


@pytest.mark.parametrize("name", ["units", "trials"])
@pytest.mark.parametrize(
    "order", [("c", "z", "s"), ("s", "z", "c")], ids=["c-z-s", "s-z-c"]
)
def test_added_columns_are_recorded_in_the_tables_order(
    project: Any, name: str, order: tuple[str, ...]
) -> None:
    """Added columns in several positions and orders: recorded in the table's order,
    with the recorded flags kept and the added columns nullable."""
    _add_columns(project, name, **{c: _ADDED[c] for c in order})
    connector = SpiralDBKeyedConnector("p")
    with pytest.raises(TableSchemaError, match="in the table but not recorded"):
        connector.get_arrow_schema(name)

    added = connector.record_table_schema(name)

    reported = fake.FakeClient().keyed_table("p", "default", name).schema()
    assert sorted(added) == ["c", "s", "z"]
    assert added == [n for n in reported.names if n in _ADDED]
    schema = SpiralDBKeyedConnector("p").get_arrow_schema(name)
    assert schema.names == reported.names
    # Recorded flags are kept; added columns are as SpiralDB reports them.
    for column in ("k", "j", "v"):
        assert not schema.field(column).nullable
    assert schema.field("w").nullable
    for column in ("c", "z", "s"):
        assert schema.field(column).nullable
    assert schema.field("s").type.field("y").nullable
    row = _recorded(name)
    assert row.nullability == st.FROM_RECORD
    assert row.captured_version == int(
        fake.FakeClient().keyed_table("p", "default", name).version_id
    )
    source = SpiralDBTableSource("p", name, tag_only_columns=True)
    got = sorted(source.as_table().select(["k", "c", "z", "v"]).to_pylist(), key=str)
    assert got == [
        {"k": "a", "c": 1.5, "z": "p", "v": 10},
        {"k": "b", "c": None, "z": "q", "v": 20},
    ]


def test_columns_added_in_two_steps_are_recorded_after_each(project: Any) -> None:
    """A column added after an earlier record is recorded by a second call."""
    connector = SpiralDBKeyedConnector("p")
    _add_columns(project, "units", z=_ADDED["z"])
    assert connector.record_table_schema("units") == ["z"]
    _add_columns(project, "units", c=_ADDED["c"])
    assert connector.record_table_schema("units") == ["c"]
    assert {"c", "z"} <= set(
        SpiralDBKeyedConnector("p").get_arrow_schema("units").names
    )


def test_a_row_of_service_nullability_stays_so(tmp_path: Path) -> None:
    """A row recorded as SpiralDB reports it keeps ``FROM_SERVICE``."""
    with fake.install(tmp_path / "spiral"):
        made = fake.ExternalProject("p")
        made.create_table("default.units", key_schema=[("k", pa.large_string())]).write(
            pa.table({"k": ["a"], "v": [1]})
        )
        fake.migrate("p", {})  # recorded as SpiralDB reports it
        made.table("default.units").write(pa.table({"k": ["a"], "n": [2.0]}))
        assert SpiralDBKeyedConnector("p").record_table_schema("units") == ["n"]
        row = _recorded("units")
        assert row.nullability == st.FROM_SERVICE
        assert row.schema.names == ["k", "n", "v"]
        assert SpiralDBKeyedConnector("p").get_arrow_schema("units").names == [
            "k",
            "n",
            "v",
        ]


def test_nothing_is_written_when_the_columns_match(project: Any) -> None:
    """A table with exactly its recorded columns: the call writes nothing."""
    before, version = _stored_rows(), _schema_table_version()
    assert SpiralDBKeyedConnector("p").record_table_schema("units") == []
    assert _schema_table_version() == version
    assert _stored_rows() == before


def test_other_rows_are_untouched_and_the_marker_fits(project: Any) -> None:
    """Other tables' rows stay byte-identical, the marker fits, a fresh connector
    reads the dataset, and another changed table is refused until recorded too."""
    _add_columns(project, "units", c=_ADDED["c"], z=_ADDED["z"])
    _add_columns(project, "trials", z=_ADDED["z"])
    before = _stored_rows()
    trials = _table_id("trials")

    SpiralDBKeyedConnector("p").record_table_schema("units")

    after = _stored_rows()
    assert after.keys() == before.keys()
    assert after[trials] == before[trials]
    assert after[st.MARKER_KEY]["table_count"] == 2
    assert after[st.MARKER_KEY]["plan_digest"] == before[st.MARKER_KEY]["plan_digest"]
    rows, marker = st.read_rows(after.values())
    st.require_complete("p", "default", rows, marker)
    fresh = SpiralDBKeyedConnector("p")
    assert fresh.get_table_names() == ["trials", "units"]
    assert "c" in fresh.get_arrow_schema("units").names
    # The other table still refuses its own unrecorded column until it is recorded.
    with pytest.raises(TableSchemaError, match="not recorded"):
        fresh.get_arrow_schema("trials")
    assert fresh.record_table_schema("trials") == ["z"]
    assert "z" in SpiralDBKeyedConnector("p").get_arrow_schema("trials").names
    assert _stored_rows()[_table_id("units")] == after[_table_id("units")]


def test_a_version_written_before_the_change_is_refused_after_it(
    project: Any,
) -> None:
    """The one recorded schema reads every version (the documented rule, unchanged)."""
    connector = SpiralDBKeyedConnector("p")
    before = connector.lookup_table("units").version()
    _add_columns(project, "units", c=_ADDED["c"])
    connector.record_table_schema("units")
    table = SpiralDBKeyedConnector("p").lookup_table("units")
    assert "c" in table.arrow_schema().names
    with pytest.raises(TableSchemaError, match="recorded but not in the table"):
        table.arrow_schema(asof=before)


def test_opening_a_changed_table_records_nothing(project: Any) -> None:
    """No automatic re-record: opening refuses and leaves the schema table as is."""
    _add_columns(project, "units", c=_ADDED["c"])
    before = _stored_rows()
    for read in (
        lambda: SpiralDBKeyedConnector("p").get_arrow_schema("units"),
        lambda: SpiralDBTableSource("p", "units", tag_only_columns=True),
    ):
        with pytest.raises(TableSchemaError):
            read()
    assert _stored_rows() == before


def _recorded_schema_with(**fields: pa.Field[Any]) -> pa.Schema:
    """The units row's schema with fields replaced (by name) or added (new names)."""
    schema = _recorded("units").schema
    for name, field in fields.items():
        index = schema.get_field_index(name)
        schema = schema.set(index, field) if index >= 0 else schema.append(field)
    return schema


_REFUSALS: dict[str, tuple[Any, str]] = {
    "removed column": (
        lambda: _rewrite_row(
            "units",
            schema=_recorded_schema_with(gone=pa.field("gone", pa.int64())),
        ),
        r"recorded columns \['gone'\] are not in the table",
    ),
    "retyped column": (
        lambda: _rewrite_row(
            "units", schema=_recorded_schema_with(v=pa.field("v", pa.int32(), False))
        ),
        "column 'v' is int64 in the table and int32 in the row",
    ),
    "re-encoded column": (
        lambda: _rewrite_row(
            "units",
            schema=_recorded_schema_with(
                w=pa.field(
                    "w",
                    pa.large_string(),
                    metadata={"ARROW:extension:name": "vortex.dict"},
                )
            ),
        ),
        "Vortex encoding metadata of column 'w'",
    ),
    "reordered columns": (
        lambda: _rewrite_row(
            "units",
            schema=pa.schema(
                [_recorded("units").schema.field(n) for n in ("j", "k", "v", "w")]
            ),
        ),
        "in order",
    ),
    "key change": (
        lambda: _rewrite_row("units", key_columns=("k",)),
        "a key change is not recorded",
    ),
    "renamed table": (
        lambda: _rewrite_row("units", table_name="old_units"),
        "renamed",
    ),
    "incomplete schema table": (
        lambda: (
            fake.FakeClient()
            .keyed_table("p", "default", st.SCHEMA_TABLE)
            .append(
                pa.Table.from_pylist(
                    [{**_stored_rows()[st.MARKER_KEY], "table_count": 9}],
                    schema=st.ROW_SCHEMA,
                )
            )
        ),
        "completion marker",
    ),
}


@pytest.mark.parametrize("case", sorted(_REFUSALS))
def test_a_change_other_than_added_columns_is_refused(project: Any, case: str) -> None:
    """The table gains a column (a real change of the table); the setup then edits
    only its recorded row or the marker, so that the table differs from the row in
    one way other than added columns. Nothing is written."""
    damage, message = _REFUSALS[case]
    _add_columns(project, "units", c=_ADDED["c"])
    damage()
    before = _stored_rows()
    with pytest.raises(TableSchemaError, match=message) as raised:
        SpiralDBKeyedConnector("p").record_table_schema("units")
    assert raised.value.table == "p/default/units"
    assert _stored_rows() == before


def test_a_table_without_a_row_is_refused(project: Any) -> None:
    """A table another program made in a recorded dataset has no row: refused."""
    project.create_table("default.loose", key_schema=[("k", pa.large_string())]).write(
        pa.table({"k": ["a"], "v": [1]})
    )
    before = _stored_rows()
    with pytest.raises(TableSchemaError, match="no row in __orcapod_schemas__"):
        SpiralDBKeyedConnector("p").record_table_schema("loose")
    assert _stored_rows() == before


def test_a_dataset_without_a_schema_table_is_refused(tmp_path: Path) -> None:
    """A dataset with no schema table: refused, and none is created."""
    with fake.install(tmp_path / "spiral"):
        made = fake.ExternalProject("p")
        made.create_table("default.units", key_schema=[("k", pa.large_string())]).write(
            pa.table({"k": ["a"], "v": [1]})
        )
        with pytest.raises(TableSchemaError, match="SpiralDBTableSource.create"):
            SpiralDBKeyedConnector("p").record_table_schema("units")
        with pytest.raises(KeyError):  # no schema table was created
            made.table(f"default.{st.SCHEMA_TABLE}")


def test_connectors_and_names_that_cannot_record_are_refused(project: Any) -> None:
    """A writable or closed connector, the reserved name and a missing table."""
    _add_columns(project, "units", c=_ADDED["c"])
    before = _stored_rows()
    writable = SpiralDBKeyedConnector("p", writable=True)
    with pytest.raises(ValueError, match="never as raw tables"):
        writable.record_table_schema("units")
    writable.close()
    closed = SpiralDBKeyedConnector("p")
    closed.close()
    with pytest.raises(RuntimeError, match="closed"):
        closed.record_table_schema("units")
    connector = SpiralDBKeyedConnector("p")
    with pytest.raises(ValueError, match="reserved"):
        connector.record_table_schema(st.SCHEMA_TABLE)
    with pytest.raises(SpiralDBTableNotFoundError):
        connector.record_table_schema("missing")
    assert _stored_rows() == before


def test_a_concurrent_writer_is_reported_at_the_write(
    project: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Review finding (CodeRabbit, PR 784, major): another process records another
    table between this call's read and its write; the call raises at once instead of
    returning, naming ITL-2326."""
    _add_columns(project, "units", c=_ADDED["c"])
    _add_columns(project, "trials", z=_ADDED["z"])
    read = st.read_complete_snapshot
    calls: list[int] = []

    def read_then_another_writer(table: Any, *args: Any) -> Any:
        got = read(table, *args)
        if not calls:
            calls.append(1)
            # Another process read the same complete table and writes its own row
            # for "trials" and a marker over what it read, before this call writes.
            rows, marker = st.read_rows(_stored_rows().values())
            assert marker is not None
            trials = rows[_table_id("trials")]
            reported = fake.FakeClient().keyed_table("p", "default", "trials").schema()
            schema, _ = st.schema_with_added_columns(trials.schema, reported)
            rows[trials.table_id] = replace(
                trials, schema_bytes=schema.serialize().to_pybytes()
            )
            scope = st.Scope("p", "default", str(marker["plan_digest"]))
            fake.FakeClient().keyed_table("p", "default", st.SCHEMA_TABLE).append(
                pa.Table.from_pylist(
                    [
                        rows[trials.table_id].stored(),
                        st.marker_values(scope, rows.values()),
                    ],
                    schema=st.ROW_SCHEMA,
                )
            )
        return got

    monkeypatch.setattr(st, "read_complete_snapshot", read_then_another_writer)
    with pytest.raises(TableSchemaError, match="another writer.*ITL-2326"):
        SpiralDBKeyedConnector("p").record_table_schema("units")
