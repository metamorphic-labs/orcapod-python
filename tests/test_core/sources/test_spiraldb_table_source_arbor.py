"""``SpiralDBTableSource(backend="arbor")``: a source over an arbor table (ITL-1904).

On the arbor fake (``fake_spiral_arbor``), whose rules are the measured behaviour of the
service. Decisions ARBOR-Q1 to Q8: ``backend="arbor"``, no dataset, ``record_id_columns``
required, no ``asof``, no ``limit``, the default source id
``spiraldb_table_v1:<project>/<table>@<table id>``, ``backend: "arbor"`` in the config.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.core.sources import SpiralDBTableSource
from orcapod.databases import DeltaTableDatabase
from orcapod.errors import (
    FunctionRestorationWarning,
    InputValidationError,
    RowIdentifierError,
)
from orcapod.types import Condition
from orcapod.types.condition import col
from tests.test_databases import fake_spiral_arbor as fake

PROJECT = "proj-1"
RECORD_ID = "_tag_record_id"


def _rows() -> pa.Table:
    """Two key columns and two data columns, stored in an order that is not sorted."""
    return pa.table(
        {
            "subject": pa.array(["s2", "s1", "s2", "s1"], pa.large_string()),
            "session": pa.array([1, 2, 0, 1], pa.int64()),
            "score": pa.array([0.5, 1.5, 2.5, 3.5], pa.float64()),
            "note": pa.array(["a", None, "c", "d"], pa.large_string()),
        },
        schema=pa.schema(
            [
                pa.field("subject", pa.large_string(), nullable=False),
                pa.field("session", pa.int64(), nullable=False),
                pa.field("score", pa.float64()),
                pa.field("note", pa.large_string()),
            ]
        ),
    )


KEYS = ["subject", "session"]


@pytest.fixture
def store() -> Iterator[fake.FakeArborStore]:
    with fake.install() as installed:
        installed.create(PROJECT, "sessions", _rows())
        yield installed


def _source(**options: Any) -> SpiralDBTableSource:
    options.setdefault("record_id_columns", KEYS)
    options.setdefault("tag_only_columns", True)
    return SpiralDBTableSource(PROJECT, "sessions", backend="arbor", **options)


def _record_ids(source: SpiralDBTableSource) -> list[str]:
    table = source.as_table(columns={"system_tags": True})
    (name,) = [c for c in table.column_names if c.startswith("_tag_record_id")]
    return [str(value) for value in table.column(name).to_pylist()]


class TestBuild:
    def test_default_source_id_names_project_table_and_table_id(
        self, store: fake.FakeArborStore
    ) -> None:
        with _source() as source:
            table_id = store.tables[(PROJECT, "sessions")].resource_id
            assert source.table_id == table_id
            assert (
                source.source_id == f"spiraldb_table_v1:{PROJECT}/sessions@{table_id}"
            )

    def test_the_key_columns_are_the_default_tags_in_the_order_given(
        self, store: fake.FakeArborStore
    ) -> None:
        for keys in (["subject", "session"], ["session", "subject"]):
            with _source(record_id_columns=keys) as source:
                tags, data = source.keys()
                assert tags == tuple(keys)
                assert data == ("score", "note")

    def test_a_source_reads_no_row_when_built(self, store: fake.FakeArborStore) -> None:
        with _source():
            assert store.opened[-1].scans == []

    @pytest.mark.parametrize(
        ("options", "match"),
        [
            ({"dataset": "default"}, "no datasets"),
            ({"limit": 2}, "limit is not offered"),
            ({"asof": 1}, "asof is not offered"),
            ({"record_id_columns": None}, "record_id_columns"),
            ({"record_id_columns": ()}, "the position"),
            ({"record_id_columns": ["nope"]}, "'nope' is not a column"),
            ({"record_id_columns": ["score"]}, "'score' has type double"),
        ],
    )
    def test_arguments_an_arbor_source_does_not_take_are_refused(
        self, store: fake.FakeArborStore, options: dict[str, Any], match: str
    ) -> None:
        with pytest.raises(ValueError, match=match):
            _source(**options)

    def test_an_unknown_backend_is_refused(self, store: fake.FakeArborStore) -> None:
        with pytest.raises(ValueError, match="backend must be one of"):
            SpiralDBTableSource(PROJECT, "sessions", backend="other")

    def test_a_missing_table_is_named(self, store: fake.FakeArborStore) -> None:
        with pytest.raises(ValueError, match="'nope' not found"):
            SpiralDBTableSource(
                PROJECT, "nope", backend="arbor", record_id_columns=KEYS
            )


class TestReading:
    def test_rows_are_read_in_stored_order_with_key_record_ids(
        self, store: fake.FakeArborStore
    ) -> None:
        with _source() as source:
            table = source.as_table()
            assert table.column("subject").to_pylist() == ["s2", "s1", "s2", "s1"]
            assert table.column("score").to_pylist() == [0.5, 1.5, 2.5, 3.5]
            assert table.schema.field("subject").type == pa.large_string()
            assert [json.loads(r) for r in _record_ids(source)] == [
                {"subject": "s2", "session": 1},
                {"subject": "s1", "session": 2},
                {"subject": "s2", "session": 0},
                {"subject": "s1", "session": 1},
            ]

    def test_record_ids_follow_the_key_order_given_and_nothing_else(
        self, store: fake.FakeArborStore
    ) -> None:
        with _source(record_id_columns=["session", "subject"]) as source:
            assert json.loads(_record_ids(source)[0]) == {"session": 1, "subject": "s2"}
        with _source(
            record_id_columns=["subject", "session"], tag_columns=["session"]
        ) as other:
            assert json.loads(_record_ids(other)[0]) == {"subject": "s2", "session": 1}

    @pytest.mark.parametrize(
        ("batch_rows", "match"),
        [(8192, "appears in rows 0 and 2"), (1, "appears in two rows")],
    )
    def test_a_key_repeated_in_two_rows_is_refused_within_and_across_batches(
        self, store: fake.FakeArborStore, batch_rows: int, match: str
    ) -> None:
        with _source(record_id_columns=["subject"], batch_rows=batch_rows) as source:
            with pytest.raises(RowIdentifierError, match=match):
                source.as_table()

    @pytest.mark.parametrize(
        "restrict",
        [
            lambda s: s.where(subject="s2", session=0),
            lambda s: s.where(session=0, subject="s2"),
            lambda s: s.where(Condition.of(subject="s2")).where(session=0),
            lambda s: s.where((col("session") < 1) & col("subject").is_in(["s2", "x"])),
        ],
    )
    def test_where_restricts_rows_and_leaves_identity(
        self, store: fake.FakeArborStore, restrict: Any
    ) -> None:
        with _source() as source:
            restricted = restrict(source)
            try:
                assert restricted.as_table().column("score").to_pylist() == [2.5]
                assert restricted.content_hash() == source.content_hash()
                assert restricted.pipeline_hash() == source.pipeline_hash()
                assert restricted.source_id == source.source_id
            finally:
                restricted.close()

    def test_where_at_construction_is_pushed_down(
        self, store: fake.FakeArborStore
    ) -> None:
        with _source(where={"subject": "s1"}) as source:
            assert source.as_table().column("session").to_pylist() == [2, 1]
            scan = store.opened[-1].scans[-1]
            assert scan["filter"].equalities == [("subject", "s1")]

    def test_head_reads_a_bounded_first_slice_and_counts(
        self, store: fake.FakeArborStore
    ) -> None:
        with _source() as source:
            view = source.head(2)
            assert view.total_rows == 4
            assert view.as_table().column("score").to_pylist() == [0.5, 1.5]
            assert store.opened[-1].scans[0]["limit"] == 2

    def test_row_count_estimate_is_the_version_count(
        self, store: fake.FakeArborStore
    ) -> None:
        with _source() as source:
            assert source.row_count_estimate == 4

    def test_max_rows_refuses_a_larger_read(self, store: fake.FakeArborStore) -> None:
        from orcapod.errors import SourceTooLargeError

        with _source(max_rows=3) as source:
            with pytest.raises(SourceTooLargeError):
                source.as_table()

    def test_insert_is_refused(self, store: fake.FakeArborStore) -> None:
        with _source() as source:
            with pytest.raises(
                InputValidationError, match="keyed SpiralDB tables only"
            ):
                source.insert(_rows())


class TestVersions:
    def test_a_check_pins_the_next_version_and_reads_it(
        self, store: fake.FakeArborStore
    ) -> None:
        with _source() as source:
            assert source.pinned_version is None  # an arbor version is an id
            assert source.check_for_new_data() is False
            assert source.has_newer_version() is False
            more = (
                _rows()
                .slice(0, 1)
                .set_column(
                    1, pa.field("session", pa.int64(), nullable=False), pa.array([7])
                )
            )
            store.append(PROJECT, "sessions", more)
            assert source.as_table().num_rows == 4  # the pinned version
            assert source.has_newer_version() is True
            assert source.check_for_new_data() is True
            assert source.has_newer_version() is False
            assert source.as_table().num_rows == 5
            assert source.check_for_new_data() is False

    def test_a_pinned_snapshot_keeps_its_version(
        self, store: fake.FakeArborStore
    ) -> None:
        with _source() as source:
            snapshot = source.pinned_snapshot()
            more = (
                _rows()
                .slice(0, 1)
                .set_column(
                    1, pa.field("session", pa.int64(), nullable=False), pa.array([7])
                )
            )
            store.append(PROJECT, "sessions", more)
            assert source.check_for_new_data() is True
            try:
                assert snapshot.as_table().num_rows == 4
                assert source.as_table().num_rows == 5
            finally:
                snapshot.close()

    def test_a_table_created_again_is_refused_by_the_check_and_reads(
        self, store: fake.FakeArborStore
    ) -> None:
        with _source() as source:
            store.drop(PROJECT, "sessions")
            store.create(PROJECT, "sessions", _rows())
            with pytest.raises(ValueError, match="dropped and created again"):
                source.check_for_new_data()
            with pytest.raises(ValueError, match="dropped and created again"):
                source.as_table()

    # CodeRabbit on #741: a table dropped (not created again) is a held refusal, as for a
    # keyed table; reads must not go on scanning the pinned version.
    def test_a_dropped_table_is_refused_by_the_check_and_every_later_read(
        self, store: fake.FakeArborStore
    ) -> None:
        with _source() as source:
            store.drop(PROJECT, "sessions")
            with pytest.raises(ValueError, match="'sessions'"):
                source.check_for_new_data()
            with pytest.raises(ValueError, match="'sessions'"):
                source.as_table()
            with pytest.raises(ValueError, match="'sessions'"):
                source.head(2)
            store.create(PROJECT, "sessions", _rows())
            # Another table now: refused again, for that reason.
            with pytest.raises(ValueError, match="dropped and created again"):
                source.check_for_new_data()

    def test_changed_columns_are_refused_by_the_check(
        self, store: fake.FakeArborStore
    ) -> None:
        with _source() as source:
            table = store.tables[(PROJECT, "sessions")]
            wider = _rows().append_column("extra", pa.array([1, 2, 3, 4], pa.int64()))
            store.tables[(PROJECT, "sessions")] = fake.FakeArborTable(
                table.resource_id,
                "v-wider",
                fake._plain(wider),  # pyright: ignore[reportPrivateUsage]  # the fake's storage form
            )
            with pytest.raises(ValueError, match="Build the source again"):
                source.check_for_new_data()


class TestConfig:
    def test_round_trip_saves_the_backend_and_no_dataset(
        self, store: fake.FakeArborStore
    ) -> None:
        with _source(where={"subject": "s1"}) as source:
            config = source.to_config()
            assert config["backend"] == "arbor"
            assert config["dataset"] is None
            assert config["record_id_columns"] == KEYS
            with SpiralDBTableSource.from_config(config) as loaded:
                assert loaded.source_id == source.source_id
                assert loaded.content_hash() == source.content_hash()
                assert loaded.condition == source.condition
                assert loaded.as_table().equals(source.as_table())

    def test_a_saved_table_id_that_moved_is_refused(
        self, store: fake.FakeArborStore
    ) -> None:
        with _source() as source:
            config = source.to_config()
        store.drop(PROJECT, "sessions")
        store.create(PROJECT, "sessions", _rows())
        with pytest.raises(ValueError, match="different table"):
            SpiralDBTableSource.from_config(config)


def test_a_job_runs_reruns_and_reloads(
    store: fake.FakeArborStore, tmp_path: Path
) -> None:
    calls: list[int] = []

    @function_pod(output_keys="doubled")
    def doubled(score: float | None) -> float | None:
        calls.append(1)
        return None if score is None else 2 * score

    def build() -> PipelineJob:
        job = PipelineJob(
            name="arbor_job", database=DeltaTableDatabase(tmp_path / "db")
        )
        with job:
            doubled.pod(_source().select_data_columns(["score"]), label="doubled")
        return job

    job = build()
    job.run()
    rows = job.nodes["doubled"].as_table().to_pylist()
    assert sorted((r["subject"], r["session"], r["doubled"]) for r in rows) == [
        ("s1", 1, 7.0),
        ("s1", 2, 3.0),
        ("s2", 0, 5.0),
        ("s2", 1, 1.0),
    ]
    assert len(calls) == 4
    calls.clear()
    rerun = build()
    rerun.run()
    assert calls == []
    path = tmp_path / "job.json"
    rerun.save(path)
    # The function is local to the test, so the loaded node is read-only.
    with pytest.warns(FunctionRestorationWarning):
        loaded = PipelineJob.load(path, database=DeltaTableDatabase(tmp_path / "db"))
    assert loaded.unbound_sources == []
    records = loaded.nodes["doubled"].get_all_records()
    assert records is not None and records.num_rows == 4
