"""Reading arbor tables through ``SpiralDBArborConnector`` (ITL-1904), on the arbor fake.

The fake's rules (``fake_spiral_arbor.RULES``) are the measured behaviour of the service;
the live counterpart is ``test_spiraldb_arbor_live.py``.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterator
from typing import Any

import pyarrow as pa
import pytest

from orcapod.databases.spiraldb_arbor import codec
from orcapod.databases.spiraldb_arbor.connector import SpiralDBArborConnector
from orcapod.databases.spiraldb_arbor.table import SpiralDBArborTable
from orcapod.databases.spiraldb_keyed.connector import SpiralDBTable
from orcapod.errors import SpiralDBArborSchemaError, SpiralDBArborTableNotFoundError
from orcapod.protocols.spiraldb_tables import SpiralDBTableReaderProtocol
from orcapod.types import Condition
from orcapod.types.condition import col
from tests.test_databases import fake_spiral_arbor as fake

PROJECT = "proj-1"
UTC = dt.timezone.utc
T0 = dt.datetime(2026, 12, 9, tzinfo=UTC)


def _rows() -> pa.Table:
    """Two key-like columns and three value columns, in a layout that is not sorted."""
    return pa.table(
        {
            "unit": pa.array(["u2", "u1", "u2", "u1", "u3"], pa.large_string()),
            "trial": pa.array([2, 1, 1, 2, 1], pa.int64()),
            "score": pa.array([0.5, 1.5, 2.5, 3.5, 4.5], pa.float64()),
            "tags": pa.array(
                [["a"], [], ["b", "c"], None, ["d"]], pa.large_list(pa.large_string())
            ),
            "at": pa.array(
                [T0 + dt.timedelta(seconds=k) for k in range(5)],
                pa.timestamp("us", tz="UTC"),
            ),
        },
        schema=pa.schema(
            [
                pa.field("unit", pa.large_string(), nullable=False),
                pa.field("trial", pa.int64(), nullable=False),
                pa.field("score", pa.float64()),
                pa.field(
                    "tags",
                    pa.large_list(pa.field("item", pa.large_string(), nullable=False)),
                ),
                pa.field("at", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )


@pytest.fixture
def store() -> Iterator[fake.FakeArborStore]:
    with fake.install() as installed:
        yield installed


@pytest.fixture
def connector(store: fake.FakeArborStore) -> Iterator[SpiralDBArborConnector]:
    made = SpiralDBArborConnector(PROJECT)
    yield made
    made.close()


def _read(table: SpiralDBArborTable, **kwargs: Any) -> pa.Table:
    batches = list(table.scan_batches(**kwargs))
    if not batches:
        return table.arrow_schema().empty_table()
    return pa.Table.from_batches(batches)


# ----------------------------------------------------------------------------- codec


class TestCodec:
    def test_stored_schema_drops_field_ids_at_every_depth_and_keeps_flags(self) -> None:
        found = pa.schema(
            [
                pa.field(
                    "a",
                    pa.string(),
                    nullable=False,
                    metadata={b"spiral:field_id": b"1"},
                ),
                pa.field(
                    "s",
                    pa.struct(
                        [
                            pa.field(
                                "x",
                                pa.int64(),
                                nullable=False,
                                metadata={b"spiral:field_id": b"3"},
                            ),
                            pa.field(
                                "y",
                                pa.list_(
                                    pa.field(
                                        "item",
                                        pa.int8(),
                                        nullable=False,
                                        metadata={b"spiral:field_id": b"5"},
                                    )
                                ),
                            ),
                        ]
                    ),
                    metadata={b"spiral:field_id": b"2"},
                ),
                pa.field(
                    "f",
                    pa.list_(pa.field("item", pa.int64(), metadata={b"k": b"v"}), 2),
                ),
            ]
        )
        stored = codec.stored_schema(found)
        assert stored == pa.schema(
            [
                pa.field("a", pa.string(), nullable=False),
                pa.field(
                    "s",
                    pa.struct(
                        [
                            pa.field("x", pa.int64(), nullable=False),
                            pa.field(
                                "y",
                                pa.list_(pa.field("item", pa.int8(), nullable=False)),
                            ),
                        ]
                    ),
                ),
                pa.field("f", pa.list_(pa.field("item", pa.int64()), 2)),
            ]
        )
        assert stored.equals(stored.remove_metadata(), check_metadata=True)
        struct_type = stored.field("s").type
        assert isinstance(struct_type, pa.StructType)
        assert struct_type.field("x").metadata is None
        assert struct_type.field("y").type.value_field.nullable is False

    def test_presented_schema_is_the_large_variant_with_flags_kept(self) -> None:
        stored = pa.schema(
            [
                pa.field("s", pa.string(), nullable=False),
                pa.field("b", pa.binary()),
                pa.field("l", pa.list_(pa.field("item", pa.string(), nullable=False))),
                pa.field("i", pa.int8()),
            ]
        )
        assert codec.presented_schema(stored) == pa.schema(
            [
                pa.field("s", pa.large_string(), nullable=False),
                pa.field("b", pa.large_binary()),
                pa.field(
                    "l",
                    pa.large_list(pa.field("item", pa.large_string(), nullable=False)),
                ),
                pa.field("i", pa.int8()),
            ]
        )

    @pytest.mark.parametrize(
        ("arrow_type", "why"),
        [
            (pa.map_(pa.string(), pa.int64()), "a map"),
            (pa.dictionary(pa.int32(), pa.string()), "a dictionary"),
            (pa.dense_union([pa.field("a", pa.int64())]), "a union"),
            (pa.string_view(), "a view"),
            (pa.run_end_encoded(pa.int32(), pa.string()), "a run-end encoding"),
        ],
    )
    def test_a_type_with_no_rule_is_refused_naming_its_path(
        self, arrow_type: pa.DataType, why: str
    ) -> None:
        nested = pa.schema(
            [
                pa.field("ok", pa.int64()),
                pa.field("s", pa.struct([pa.field("deep", arrow_type)])),
            ]
        )
        with pytest.raises(SpiralDBArborSchemaError, match=rf"'s\.deep' holds .*{why}"):
            codec.stored_schema(nested)
        in_list = pa.schema([pa.field("l", pa.list_(arrow_type))])
        with pytest.raises(SpiralDBArborSchemaError, match=r"'l\[\]'"):
            codec.stored_schema(in_list)

    def test_present_batch_takes_columns_by_name_and_casts_to_large(self) -> None:
        stored = pa.schema([pa.field("a", pa.string()), pa.field("n", pa.int64())])
        presented = codec.presented_schema(stored)
        batch = pa.RecordBatch.from_arrays(
            [pa.array([1, 2], pa.int64()), pa.array(["x", "y"])], names=["n", "a"]
        )
        out = codec.present_batch(batch, stored, presented)
        assert out.schema == presented
        assert out.column("a").to_pylist() == ["x", "y"]

    @pytest.mark.parametrize(
        "batch_schema",
        [
            pa.schema([pa.field("a", pa.string()), pa.field("n", pa.int32())]),
            pa.schema(
                [pa.field("a", pa.string(), nullable=False), pa.field("n", pa.int64())]
            ),
            pa.schema([pa.field("a", pa.string()), pa.field("m", pa.int64())]),
        ],
    )
    def test_present_batch_refuses_other_columns(self, batch_schema: pa.Schema) -> None:
        stored = pa.schema([pa.field("a", pa.string()), pa.field("n", pa.int64())])
        batch = batch_schema.empty_table().to_batches(max_chunksize=1) or [
            pa.RecordBatch.from_pylist([], schema=batch_schema)
        ]
        with pytest.raises(SpiralDBArborSchemaError, match="not those of the version"):
            codec.present_batch(batch[0], stored, codec.presented_schema(stored))


# ------------------------------------------------------------------------- connector


class TestConnector:
    @pytest.mark.parametrize("prefix", ["", "a.b", "a/b", "x" * 65, "ünï", "a b"])
    def test_a_prefix_outside_the_rule_is_refused(
        self, store: fake.FakeArborStore, prefix: str
    ) -> None:
        with pytest.raises(ValueError, match="prefix must be 1 to 64"):
            SpiralDBArborConnector(PROJECT, prefix=prefix)

    @pytest.mark.parametrize("prefix", ["a", "Job_1-x", "x" * 64])
    def test_a_prefix_inside_the_rule_is_kept(
        self, store: fake.FakeArborStore, prefix: str
    ) -> None:
        with SpiralDBArborConnector(PROJECT, prefix=prefix) as made:
            assert made.prefix == prefix

    def test_an_empty_project_is_refused(self, store: fake.FakeArborStore) -> None:
        with pytest.raises(ValueError, match="project_id"):
            SpiralDBArborConnector("")

    def test_an_override_other_than_the_service_address_is_refused(
        self, store: fake.FakeArborStore
    ) -> None:
        with pytest.raises(ValueError, match="server.url"):
            SpiralDBArborConnector(
                PROJECT, overrides={"server.url": "https://x", "other": "y"}
            )

    def test_two_connectors_of_one_service_share_the_client(
        self, store: fake.FakeArborStore
    ) -> None:
        with (
            SpiralDBArborConnector(PROJECT) as one,
            SpiralDBArborConnector("other") as two,
        ):
            assert one._client is two._client  # pyright: ignore[reportPrivateUsage]  # the shared client

    def test_service_address_is_the_given_one(self, store: fake.FakeArborStore) -> None:
        with SpiralDBArborConnector(
            PROJECT, overrides={"server.url": "https://a.example"}
        ) as made:
            assert made.service_address() == "https://a.example"

    def test_config_round_trip(self, store: fake.FakeArborStore) -> None:
        with SpiralDBArborConnector(
            PROJECT, prefix="job-1", overrides={"server.url": "https://a.example"}
        ) as made:
            config = made.to_config()
        assert config == {
            "connector_type": "spiraldb_arbor",
            "project_id": PROJECT,
            "prefix": "job-1",
            "overrides": {"server.url": "https://a.example"},
        }
        with SpiralDBArborConnector.from_config(config) as rebuilt:
            assert rebuilt.to_config() == config
        with SpiralDBArborConnector(PROJECT) as plain:
            assert plain.to_config() == {
                "connector_type": "spiraldb_arbor",
                "project_id": PROJECT,
                "prefix": None,
            }

    @pytest.mark.parametrize(
        ("config", "match"),
        [
            (
                {"connector_type": "spiraldb_keyed", "project_id": PROJECT},
                "connector_type",
            ),
            (
                {
                    "connector_type": "spiraldb_arbor",
                    "project_id": PROJECT,
                    "dataset": "d",
                },
                "unknown keys",
            ),
            ({"connector_type": "spiraldb_arbor"}, "project_id"),
        ],
    )
    def test_a_saved_config_that_is_not_an_arbor_connector_is_refused(
        self, store: fake.FakeArborStore, config: dict[str, Any], match: str
    ) -> None:
        with pytest.raises(ValueError, match=match):
            SpiralDBArborConnector.from_config(config)

    def test_a_missing_table_is_named(self, connector: SpiralDBArborConnector) -> None:
        with pytest.raises(SpiralDBArborTableNotFoundError, match="'nope'.*'proj-1'"):
            connector.lookup_table("nope")

    def test_another_service_error_is_raised_with_what_was_being_done(
        self, connector: SpiralDBArborConnector, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def refuse(self: object, name: str) -> object:
            raise fake.SpiralError("permission denied")

        monkeypatch.setattr(fake._FakeBranch, "table", refuse)  # pyright: ignore[reportPrivateUsage]  # the fake's branch
        with pytest.raises(fake.SpiralError, match="permission denied") as caught:
            connector.lookup_table("t")
        assert any("open proj-1/t" in note for note in caught.value.__notes__)

    def test_a_closed_connector_reads_nothing(self, store: fake.FakeArborStore) -> None:
        store.create(PROJECT, "t", _rows())
        made = SpiralDBArborConnector(PROJECT)
        made.close()
        with pytest.raises(RuntimeError, match="closed"):
            made.lookup_table("t")
        made.close()  # closing again is a no-op

    # CodeRabbit on #741: a handle looked up before its connector closed (or before a
    # fork) must not call the SDK through it.
    def test_a_handle_of_a_closed_connector_reads_and_counts_nothing(
        self, store: fake.FakeArborStore
    ) -> None:
        store.create(PROJECT, "t", _rows())
        made = SpiralDBArborConnector(PROJECT)
        table = made.lookup_table("t")
        made.close()
        with pytest.raises(RuntimeError, match="closed"):
            list(table.scan_batches())
        with pytest.raises(RuntimeError, match="closed"):
            table.count_rows()
        with pytest.raises(RuntimeError, match="closed"):
            made.service_address()

    def test_a_handle_in_another_process_reads_and_counts_nothing(
        self, store: fake.FakeArborStore, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        store.create(PROJECT, "t", _rows())
        with SpiralDBArborConnector(PROJECT) as made:
            table = made.lookup_table("t")
            # As a forked child sees it: another pid than the connector was made in.
            monkeypatch.setattr(made, "_pid", made._pid + 1)  # pyright: ignore[reportPrivateUsage]  # the fork check
            with pytest.raises(RuntimeError, match="process"):
                list(table.scan_batches())
            with pytest.raises(RuntimeError, match="process"):
                table.count_rows()

    # CodeRabbit on #741: a shared connector keeps the original's client, and close()
    # releases the client reference.
    def test_share_client_keeps_the_client_without_signing_in_again(
        self, store: fake.FakeArborStore, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        store.create(PROJECT, "t", _rows())
        made = SpiralDBArborConnector(PROJECT, prefix="job-1")
        table = made.lookup_table("t")

        def refuse(overrides: object) -> object:
            raise AssertionError("share_client looked a client up again")

        monkeypatch.setattr(
            "orcapod.databases.spiraldb_arbor.connector.client_for", refuse
        )
        shared = made.share_client()
        assert shared._client is made._client  # pyright: ignore[reportPrivateUsage]  # the shared client
        assert shared.to_config() == made.to_config()
        copy = table.with_connector(shared)
        made.close()
        assert not hasattr(made, "_client")
        assert copy.count_rows() == 5  # the copy still reads through its own connector
        shared.close()
        with pytest.raises(RuntimeError, match="closed"):
            list(copy.scan_batches())


# ----------------------------------------------------------------------------- table


class TestTable:
    def test_identity_and_schemas(
        self, store: fake.FakeArborStore, connector: SpiralDBArborConnector
    ) -> None:
        created = store.create(PROJECT, "t", _rows())
        table = connector.lookup_table("t")
        assert table.table_id == created.resource_id
        assert table.version == created.version_id
        assert table.arrow_schema() == _rows().schema
        assert table.stored_schema().field("unit").type == pa.string()
        assert table.stored_schema().field("tags").type == pa.list_(
            pa.field("item", pa.string(), nullable=False)
        )

    def test_a_whole_read_gives_every_row_in_append_order_across_batches(
        self,
        store: fake.FakeArborStore,
        connector: SpiralDBArborConnector,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr("orcapod.databases.spiraldb_arbor.table.SCAN_BATCH_ROWS", 2)
        store.create(PROJECT, "t", _rows())
        store.append(PROJECT, "t", _rows().slice(0, 2))
        table = connector.lookup_table("t")
        batches = list(table.scan_batches())
        assert len(batches) >= 4
        assert all(0 < b.num_rows <= 2 for b in batches)
        read = pa.Table.from_batches(batches)
        assert read.schema == _rows().schema
        assert read.column("unit").to_pylist() == [
            "u2",
            "u1",
            "u2",
            "u1",
            "u3",
            "u2",
            "u1",
        ]
        assert read.slice(0, 5).equals(_rows())

    @pytest.mark.parametrize(
        "where",
        [
            Condition.of(unit="u2", trial=1),
            Condition.of(trial=1, unit="u2"),
            Condition.of(Condition.of(trial=1), Condition.of(unit="u2")),
        ],
    )
    def test_equalities_of_several_columns_in_any_order_are_pushed_down(
        self,
        store: fake.FakeArborStore,
        connector: SpiralDBArborConnector,
        where: Condition,
    ) -> None:
        store.create(PROJECT, "t", _rows())
        table = connector.lookup_table("t")
        read = _read(table, where=where)
        assert read.column("score").to_pylist() == [2.5]
        (scan,) = store.opened[-1].scans
        assert scan["filter"] is not None
        assert sorted(scan["filter"].equalities) == [("trial", 1), ("unit", "u2")]

    def test_ranges_of_an_integer_and_a_timestamp_are_pushed_down(
        self, store: fake.FakeArborStore, connector: SpiralDBArborConnector
    ) -> None:
        store.create(PROJECT, "t", _rows())
        table = connector.lookup_table("t")
        where = (col("trial") >= 2) & (col("at") < T0 + dt.timedelta(seconds=4))
        read = _read(table, where=where)
        assert read.column("unit").to_pylist() == ["u2", "u1"]
        (scan,) = store.opened[-1].scans
        assert {term[2] for term in scan["filter"].terms} == {">=", "<"}

    def test_a_membership_of_several_values_is_pushed_down(
        self, store: fake.FakeArborStore, connector: SpiralDBArborConnector
    ) -> None:
        store.create(PROJECT, "t", _rows())
        table = connector.lookup_table("t")
        for values in (["u3", "u1"], ["u1", "u3"]):
            read = _read(table, where=col("unit").is_in(values))
            assert read.column("unit").to_pylist() == ["u1", "u1", "u3"]

    def test_a_membership_beyond_the_budget_is_compared_locally(
        self,
        store: fake.FakeArborStore,
        connector: SpiralDBArborConnector,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(
            "orcapod.databases.spiraldb_arbor.table.MAX_SCAN_COMPARISONS", 0
        )
        store.create(PROJECT, "t", _rows())
        table = connector.lookup_table("t")
        read = _read(table, where=col("unit").is_in(["u3", "u1"]), limit=2)
        assert read.column("unit").to_pylist() == ["u1", "u1"]
        (scan,) = store.opened[-1].scans
        assert scan["filter"] is None
        assert scan["limit"] is None  # a limit counts rows after the local comparison

    def test_an_equality_with_no_scan_literal_is_compared_locally(
        self, store: fake.FakeArborStore, connector: SpiralDBArborConnector
    ) -> None:
        # spiral-sdk has no float16 literal: the equality is compared on the rows read.
        rows = pa.table(
            {
                "k": pa.array(["a", "b", "c"]),
                "h": pa.array([1.5, 2.0, 1.5], pa.float16()),
                "v": pa.array([1, 2, 3], pa.int64()),
            }
        )
        store.create(PROJECT, "half", rows)
        table = connector.lookup_table("half")
        for where in (Condition.of(h=1.5, v=3), Condition.of(v=3, h=1.5)):
            read = _read(table, where=where, columns=["v", "k"])
            assert read.to_pylist() == [{"k": "c", "v": 3}]
            scan = store.opened[-1].scans[-1]
            assert scan["filter"].equalities == [("v", 3)]
            assert scan["columns"] == ["k", "h", "v"]

    def test_columns_are_read_in_table_order_and_condition_columns_removed(
        self, store: fake.FakeArborStore, connector: SpiralDBArborConnector
    ) -> None:
        store.create(PROJECT, "t", _rows())
        table = connector.lookup_table("t")
        for columns in (["score", "unit"], ["unit", "score"]):
            read = _read(table, where=Condition.of(trial=2), columns=columns)
            assert read.column_names == ["unit", "score"]
            assert read.column("score").to_pylist() == [0.5, 3.5]
            scan = store.opened[-1].scans[-1]
            assert scan["columns"] == ["unit", "trial", "score"]

    def test_an_unknown_column_is_refused(
        self, store: fake.FakeArborStore, connector: SpiralDBArborConnector
    ) -> None:
        store.create(PROJECT, "t", _rows())
        with pytest.raises(ValueError, match=r"proj-1/t has no column\(s\) \['nope'\]"):
            list(connector.lookup_table("t").scan_batches(columns=["unit", "nope"]))

    def test_a_limit_without_local_comparison_is_pushed_down(
        self, store: fake.FakeArborStore, connector: SpiralDBArborConnector
    ) -> None:
        store.create(PROJECT, "t", _rows())
        table = connector.lookup_table("t")
        read = _read(table, where=Condition.of(trial=1), limit=2)
        assert read.column("unit").to_pylist() == ["u1", "u2"]
        assert store.opened[-1].scans[-1]["limit"] == 2

    def test_a_float_equality_to_negative_zero_or_nan_is_refused(
        self, store: fake.FakeArborStore, connector: SpiralDBArborConnector
    ) -> None:
        store.create(PROJECT, "t", _rows())
        table = connector.lookup_table("t")
        for value in (-0.0, float("nan")):
            with pytest.raises(TypeError, match="ITL-1480"):
                list(table.scan_batches(where=col("score").is_in([value, 1.5])))

    def test_a_literal_that_does_not_fit_the_stored_type_is_refused(
        self, store: fake.FakeArborStore, connector: SpiralDBArborConnector
    ) -> None:
        store.create(PROJECT, "t", _rows())
        with pytest.raises(TypeError, match="'trial'"):
            list(
                connector.lookup_table("t").scan_batches(where=Condition.of(trial="2"))
            )

    def test_counts_are_exact_bounded_and_remembered(
        self, store: fake.FakeArborStore, connector: SpiralDBArborConnector
    ) -> None:
        store.create(PROJECT, "t", _rows())
        table = connector.lookup_table("t")
        assert table.count_rows(at_most=3) == 3
        assert table.count_rows(at_most=3) == 3
        assert table.count_rows() == 5
        scans = len(store.opened[-1].scans)
        assert table.count_rows(at_most=10) == 5
        assert table.count_rows(at_most=2) == 2
        assert len(store.opened[-1].scans) == scans

    def test_a_handle_keeps_its_version_and_a_new_lookup_sees_the_next(
        self, store: fake.FakeArborStore, connector: SpiralDBArborConnector
    ) -> None:
        store.create(PROJECT, "t", _rows())
        old = connector.lookup_table("t")
        store.append(PROJECT, "t", _rows().slice(0, 1))
        new = connector.lookup_table("t")
        assert old.table_id == new.table_id
        assert old.version != new.version
        assert _read(old).num_rows == 5
        assert _read(new).num_rows == 6
        assert old.count_rows() == 5

    def test_a_table_created_again_under_its_name_has_another_id(
        self, store: fake.FakeArborStore, connector: SpiralDBArborConnector
    ) -> None:
        store.create(PROJECT, "t", _rows())
        first = connector.lookup_table("t").table_id
        store.drop(PROJECT, "t")
        store.create(PROJECT, "t", _rows())
        assert connector.lookup_table("t").table_id != first

    def test_a_batch_with_other_columns_is_refused_naming_the_table(
        self,
        store: fake.FakeArborStore,
        connector: SpiralDBArborConnector,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        created = store.create(PROJECT, "t", _rows())
        table = connector.lookup_table("t")
        stored = fake._plain(_rows())  # pyright: ignore[reportPrivateUsage]  # the fake's storage form
        other = stored.set_column(
            1,
            pa.field("trial", pa.int32(), nullable=False),
            pa.array([2, 1, 1, 2, 1], pa.int32()),
        )
        monkeypatch.setattr(created, "_rows", other)
        with pytest.raises(
            SpiralDBArborSchemaError, match="proj-1/t.*not those of the version"
        ):
            list(table.scan_batches())

    def test_a_stored_type_with_no_rule_is_refused_at_lookup(
        self,
        store: fake.FakeArborStore,
        connector: SpiralDBArborConnector,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        created = store.create(PROJECT, "t", _rows())
        monkeypatch.setattr(
            created,
            "schema",
            lambda: pa.schema([pa.field("m", pa.map_(pa.string(), pa.int64()))]),
        )
        with pytest.raises(SpiralDBArborSchemaError, match="proj-1/t.*'m' holds"):
            connector.lookup_table("t")


def test_both_backends_satisfy_the_reader_protocol(
    store: fake.FakeArborStore, connector: SpiralDBArborConnector
) -> None:
    store.create(PROJECT, "t", _rows())
    arbor: SpiralDBTableReaderProtocol = connector.lookup_table("t")
    assert arbor.count_rows() == 5
    assert arbor.arrow_schema() == _rows().schema

    def keyed(table: SpiralDBTable) -> SpiralDBTableReaderProtocol:
        return table  # checked by basedpyright: the keyed handle satisfies it too

    assert callable(keyed)
