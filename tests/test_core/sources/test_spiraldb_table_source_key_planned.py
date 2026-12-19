"""A SpiralDB table that one scan cannot read within SpiralDB's request memory budget is
read in key-planned pieces (ITL-2026).

The fake models the budget (``fragment_row_budget``): a scan of a value column is
refused, after handing out some rows, when the keys it touches were written by too
many overlapping writes; a scan of the key columns alone never is. The table here is
shaped like the case that needs the fallback: a leading key column with few values (a
version hash), selective later key columns, and rows written three times over the same
keys. Synthetic data only.
"""

from __future__ import annotations

import asyncio
import warnings
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pytest

from orcapod.databases import SpiralDBKeyedConnector
from orcapod.databases.spiraldb_keyed import connector as connector_module
from orcapod.databases.spiraldb_keyed import key_planned as key_planned_module
from orcapod.databases.spiraldb_keyed.key_planned import (
    forget_key_planned_tables,
    key_planned_piece_rows,
    mark_key_planned,
    piece_bounds,
)
from orcapod.errors import SpiralDBKeyPlannedReadError, SpiralDBScanEstimateWarning
from orcapod.sources import SpiralDBTableSource
from orcapod.types import col, cols
from tests.test_databases import fake_spiral_sdk

_PROJECT = "key-planned-sample"
_HASHES = ("h1", "h2")
_PROBES = (10, 20, 30, 40)
_UNITS = (1, 2, 3)
_KEYS = len(_HASHES) * len(_PROBES) * len(_UNITS)
_WRITES = 3
_BUDGET = 20
"""Each key costs three fragment rows (three writes): a scan of at most six keys reads."""


def _rows(generation: int) -> pa.Table:
    """Return every key's row as the write ``generation`` gives it."""
    hashes, probes, units = [], [], []
    for version in _HASHES:
        for probe in _PROBES:
            for unit in _UNITS:
                hashes.append(version)
                probes.append(probe)
                units.append(unit)
    return pa.table(
        {
            "version": hashes,
            "probe": pa.array(probes, pa.int64()),
            "unit": pa.array(units, pa.int64()),
            "gen": pa.array([generation] * len(units), pa.int64()),
            "payload": pa.array(
                [f"{h}-{p}-{u}-{generation}" for h, p, u in zip(hashes, probes, units)],
                pa.string(),
            ),
        }
    )


@pytest.fixture()
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Provide a fake project with ``wide``, written three times over the same keys,
    and no budget yet."""
    monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 2)
    monkeypatch.setattr(connector_module, "_PIECE_RETRY_DELAY_S", 0.0)
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        project = fake_spiral_sdk.ExternalProject(_PROJECT)
        table = project.create_table(
            "default.wide",
            key_schema=pa.schema(
                [("version", pa.string()), ("probe", pa.int64()), ("unit", pa.int64())]
            ),
        )
        for generation in range(_WRITES):
            table.write(_rows(generation))
        fake_spiral_sdk.scan_log.clear()
        fake_spiral_sdk.count_log.clear()
        yield table
        fake_spiral_sdk.scan_log.clear()
        fake_spiral_sdk.count_log.clear()


@pytest.fixture()
def budget(monkeypatch: pytest.MonkeyPatch):
    """Turn the fake's request memory budget on."""
    monkeypatch.setattr(fake_spiral_sdk, "fragment_row_budget", _BUDGET)


def _source(**kwargs: Any) -> SpiralDBTableSource:
    """A source over ``wide`` with every tag column tag-only."""
    kwargs.setdefault("tag_only_columns", True)
    return SpiralDBTableSource(_PROJECT, "wide", **kwargs)


def _keys(table: pa.Table) -> list[tuple[str, int, int]]:
    """The keys of ``table``'s rows, in row order."""
    return list(
        zip(
            cast("list[str]", table["version"].to_pylist()),
            cast("list[int]", table["probe"].to_pylist()),
            cast("list[int]", table["unit"].to_pylist()),
            strict=True,
        )
    )


def _all_keys() -> list[tuple[str, int, int]]:
    """Every key of ``wide``, in key order."""
    return [(h, p, u) for h in _HASHES for p in _PROBES for u in _UNITS]


def _full_scans() -> list[fake_spiral_sdk.ScanRecord]:
    """The scans of whole rows (the fake logs scans of chosen columns apart)."""
    return list(fake_spiral_sdk.scan_log)


def _key_scans(columns: tuple[str, ...] = ("version", "probe", "unit")):
    """The key scans of a key-planned read: the fake logs every scan of chosen columns
    in ``count_log``, so they are the entries that chose exactly the key columns."""
    return [r for r in fake_spiral_sdk.count_log if tuple(r.columns or ()) == columns]


class TestATableThatReadsFine:
    def test_one_scan_and_no_key_scan(self, project):
        table = _source().as_table()

        assert sorted(_keys(table)) == _all_keys()
        assert len(_full_scans()) == 1
        assert _full_scans()[0].key_ranges is None
        assert _key_scans() == []

    def test_the_table_is_not_marked(self, project):
        _source().as_table()

        assert key_planned_piece_rows(project.table_id) is None


class TestRecoveryOfARefusedRead:
    def test_the_whole_table_reads_without_repeats_or_losses(self, project, budget):
        table = _source().as_table()

        assert _keys(table) == _all_keys()
        assert table["gen"].to_pylist() == [_WRITES - 1] * _KEYS
        # The single scan handed out rows before SpiralDB refused it.
        assert _full_scans()[0].refused
        assert _full_scans()[0].rows_read > 0

    def test_the_refusal_marks_the_table(self, project, budget):
        _source().as_table()

        # The single scan hands out two rows; a piece of the leading value's other
        # ten keys hands out two more before its refusal; the eight left are halved.
        assert key_planned_piece_rows(project.table_id) == 4

    def test_pieces_planned_before_a_halving_start_at_the_smaller_size(
        self, project, budget
    ):
        _source().as_table()

        # The single scan and the first piece of the first leading value are refused;
        # the second leading value's keys are read four at a time from the start.
        assert sum(r.refused for r in _full_scans()) == 2

    def test_the_rows_come_in_key_order_through_the_connector(self, project, budget):
        with SpiralDBKeyedConnector(_PROJECT, "default") as connector:
            batches = list(connector.lookup_table("wide").scan_batches())

        keys = _keys(pa.Table.from_batches(batches))
        assert keys == _all_keys()

    def test_the_rows_hashes_and_record_ids_equal_one_scan(self, project, budget):
        refused = _source().as_table(all_info=True)
        forget_key_planned_tables()
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(fake_spiral_sdk, "fragment_row_budget", None)
            single = _source().as_table(all_info=True)

        assert refused.equals(single)

    def test_a_restricted_read_equals_one_scan(self, project, budget):
        restricted = _source().where(col("probe").is_in([20, 40]), gen=_WRITES - 1)
        refused = restricted.as_table(all_info=True)
        forget_key_planned_tables()
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(fake_spiral_sdk, "fragment_row_budget", None)
            single = restricted.as_table(all_info=True)

        assert refused.num_rows == 12
        assert refused.equals(single)

    @pytest.mark.parametrize("limit", [1, 2, 3, 7, _KEYS, _KEYS + 5])
    def test_a_limit_counts_the_rows_before_and_after_the_refusal(
        self, project, budget, limit
    ):
        with SpiralDBKeyedConnector(_PROJECT, "default") as connector:
            batches = list(connector.lookup_table("wide").scan_batches(limit=limit))

        assert _keys(pa.Table.from_batches(batches)) == _all_keys()[:limit]

    def test_a_projection_without_the_key_columns_reads_every_row_once(
        self, project, budget
    ):
        with SpiralDBKeyedConnector(_PROJECT, "default") as connector:
            batches = list(
                connector.lookup_table("wide").scan_batches(columns=["payload"])
            )

        table = pa.Table.from_batches(batches)
        assert table.schema.names == ["payload"]
        assert table["payload"].to_pylist() == [
            f"{h}-{p}-{u}-{_WRITES - 1}" for h, p, u in _all_keys()
        ]
        # The single scan's call is that of a table that reads fine.
        assert fake_spiral_sdk.count_log[0].columns == ["payload"]


class TestTheMark:
    def test_a_second_source_object_skips_the_single_scan(self, project, budget):
        _source().as_table()
        fake_spiral_sdk.scan_log.clear()
        fake_spiral_sdk.count_log.clear()

        table = _source(source_id="another").as_table()

        assert _keys(table) == _all_keys()
        assert len(_key_scans()) == 1
        # Every scan of whole rows is a piece: a key range, never refused.
        assert _full_scans()
        assert all(r.key_ranges is not None for r in _full_scans())
        assert not any(r.refused for r in _full_scans())
        # The piece size learned by the first read: four keys a piece, three pieces
        # for each leading value's twelve keys.
        assert sum(r.rows_read for r in _full_scans()) == _KEYS
        assert len(_full_scans()) == _KEYS // 4

    def test_a_marked_table_reads_without_a_budget_too(self, project):
        mark_key_planned(project.table_id)

        table = _source().as_table()

        assert _keys(table) == _all_keys()
        assert len(_key_scans()) == 1

    def test_the_mark_is_in_no_identity_or_config(self, project, budget):
        before = _source()
        identity = (
            before.content_hash(),
            before.pipeline_hash(),
            before.source_id,
            before.to_config(),
        )
        before.as_table()
        after = _source()

        assert key_planned_piece_rows(project.table_id) is not None
        assert (
            after.content_hash(),
            after.pipeline_hash(),
            after.source_id,
            after.to_config(),
        ) == identity


class TestRestrictions:
    def test_a_non_leading_key_column_reads_one_leading_value(self, project, budget):
        mark_key_planned(project.table_id)

        table = _source().where(probe=30).as_table()

        assert _keys(table) == [(h, 30, u) for h in _HASHES for u in _UNITS]
        (key_scan,) = _key_scans()
        assert "probe == 30" in repr(key_scan.filter)
        # One piece per leading value, each the narrow range of the probe's keys.
        assert [r.range_rows for r in _full_scans()] == [3, 3]

    def test_a_non_leading_key_column_recovers_from_the_single_scan(
        self, project, budget, monkeypatch
    ):
        # A filter on a key column narrows what the single scan touches: make
        # every touched key cost more so that it is refused anyway.
        monkeypatch.setattr(fake_spiral_sdk, "fragment_row_budget", 5)

        table = _source().where(unit=2).as_table()

        assert _keys(table) == [(h, p, 2) for h in _HASHES for p in _PROBES]
        assert _full_scans()[0].refused

    def test_a_restriction_on_data_columns_only(self, project, budget):
        table = _source().where(gen=_WRITES - 1).as_table()

        assert _keys(table) == _all_keys()
        (key_scan,) = _key_scans()
        assert key_scan.filter is None

    def test_a_data_only_restriction_that_matches_nothing(self, project, budget):
        table = _source().where(gen=99).as_table()

        assert table.num_rows == 0

    def test_a_tuple_membership_of_key_and_data_columns(self, project, budget):
        wanted = cols("probe", "gen").is_in([(20, _WRITES - 1), (40, 0)])

        table = _source().where(wanted).as_table()

        assert _keys(table) == [(h, 20, u) for h in _HASHES for u in _UNITS]

    def test_a_leading_key_equality(self, project, budget):
        table = _source().where(version="h2").as_table()

        assert _keys(table) == [(h, p, u) for h, p, u in _all_keys() if h == "h2"]

    def test_head_of_a_marked_table_reads_its_first_rows_directly(
        self, project, budget
    ):
        """A marked table's preview reads its first rows with no key-planned scan.

        A read of the first rows starts with direct requests whatever the table's
        mark (ITL-2331).
        """
        mark_key_planned(project.table_id)

        head = _source().head(2)

        assert _keys(head.as_table()) == _all_keys()[:2]
        assert _key_scans() == []
        assert [r.limit for r in _full_scans()] == [2]


class TestPieces:
    def test_pieces_split_at_each_leading_value_and_size(self):
        leading = pa.array(["a", "a", "a", "b", "b", "c"])

        assert piece_bounds(leading, 0, 6, 2) == [(0, 2), (2, 3), (3, 5), (5, 6)]
        assert piece_bounds(leading, 1, 6, 10) == [(1, 3), (3, 5), (5, 6)]
        assert piece_bounds(leading, 6, 6, 10) == []

    def test_a_key_still_refused_alone_raises_naming_it(
        self, project, budget, monkeypatch
    ):
        monkeypatch.setattr(fake_spiral_sdk, "fragment_row_budget", 2)
        monkeypatch.setattr(fake_spiral_sdk, "refuse_after_batches", 0)

        with pytest.raises(SpiralDBKeyPlannedReadError) as raised:
            _source().as_table()

        message = str(raised.value)
        assert "'version': 'h1'" in message and "'probe': 10" in message
        assert "key-planned-sample/default/wide" in message

    def test_a_failing_piece_is_retried(self, project, budget, monkeypatch):
        mark_key_planned(project.table_id)
        failures = _fail_piece_scans(monkeypatch, times=2)

        table = _source().as_table()

        assert _keys(table) == _all_keys()
        assert failures == [0]

    def test_a_piece_that_keeps_failing_raises_naming_it(
        self, project, budget, monkeypatch
    ):
        mark_key_planned(project.table_id)
        _fail_piece_scans(monkeypatch, times=100)

        with pytest.raises(SpiralDBKeyPlannedReadError, match="after 3 attempts"):
            _source().as_table()

    def test_a_failure_after_some_rows_goes_on_after_them(
        self, project, budget, monkeypatch
    ):
        mark_key_planned(project.table_id, 6)
        original = fake_spiral_sdk.FakeReader.read_next_batch
        failed: list[bool] = []

        def fail_once(self: fake_spiral_sdk.FakeReader) -> pa.RecordBatch:
            """Fail a piece's reader (a scan with a key range) once, after a batch."""
            record = self._record  # pyright: ignore[reportPrivateUsage]
            if (
                record.key_ranges is not None
                and record.batches_read == 1
                and not failed
            ):
                failed.append(True)
                raise fake_spiral_sdk.SpiralError("status 503")
            return original(self)

        monkeypatch.setattr(fake_spiral_sdk.FakeReader, "read_next_batch", fail_once)

        table = _source().as_table()

        assert failed
        assert _keys(table) == _all_keys()

    def test_an_error_preparing_a_piece_batch_is_not_retried(
        self, project, budget, monkeypatch
    ):
        mark_key_planned(project.table_id)
        original = connector_module._Reading.prepare  # pyright: ignore[reportPrivateUsage]
        value_batches: list[int] = []

        def broken(reading: Any, batch: pa.RecordBatch, **kwargs: Any) -> Any:
            """Prepare key batches as usual; refuse the first batch of a piece."""
            if "payload" not in batch.schema.names:
                return original(reading, batch, **kwargs)
            value_batches.append(batch.num_rows)
            raise ValueError("bad batch")

        monkeypatch.setattr(connector_module._Reading, "prepare", broken)  # pyright: ignore[reportPrivateUsage]

        with pytest.raises(ValueError, match="bad batch"):
            _source().as_table()
        assert len(value_batches) == 1
        assert len(_key_scans()) == 1


def _fail_piece_scans(monkeypatch: pytest.MonkeyPatch, times: int) -> list[int]:
    """Make the next ``times`` scans of whole rows over a key range fail; return the
    number of failures still to come, as a one-item list."""
    left = [times]
    original = fake_spiral_sdk.FakeKeyedTable.scan

    def failing(self: Any, columns: Any = None, **kwargs: Any) -> Any:
        """Fail the planning of a piece: a scan of every column with a key range."""
        if kwargs.get("key_ranges") is not None and columns is None and left[0] > 0:
            left[0] -= 1
            raise fake_spiral_sdk.SpiralError("status 503")
        return original(self, columns, **kwargs)

    monkeypatch.setattr(fake_spiral_sdk.FakeKeyedTable, "scan", failing)
    return left


class TestNoEstimate:
    def test_no_splits_is_no_estimate(self, project, monkeypatch):
        # A keyed table plans no splits (ITL-2311): warn, never read it as 0 bytes.
        monkeypatch.setattr(fake_spiral_sdk, "split_estimates", [])

        with pytest.warns(SpiralDBScanEstimateWarning, match="no estimate"):
            table = _source(max_scan_bytes=1).where(gen=_WRITES - 1).as_table()

        assert table.num_rows == _KEYS

    def test_a_marked_table_read_on_data_columns_only_warns(self, project):
        mark_key_planned(project.table_id)

        with pytest.warns(SpiralDBScanEstimateWarning, match="no estimate"):
            _source().where(gen=_WRITES - 1).as_table()

    def test_a_marked_table_warns_as_one_scan_does(self, project, monkeypatch):
        # A later key column leaves the leading one free: one scan of a keyed table
        # (no splits) warns there, and so does the key-planned read.
        monkeypatch.setattr(fake_spiral_sdk, "split_estimates", [])
        with pytest.warns(SpiralDBScanEstimateWarning, match="no estimate"):
            _source().where(probe=20).as_table()
        mark_key_planned(project.table_id)

        with pytest.warns(SpiralDBScanEstimateWarning, match="no estimate"):
            table = _source().where(probe=20).as_table()

        assert table.num_rows == len(_HASHES) * len(_UNITS)

    def test_a_marked_table_read_on_the_leading_key_does_not_warn(self, project):
        mark_key_planned(project.table_id)

        with warnings.catch_warnings():
            warnings.simplefilter("error", SpiralDBScanEstimateWarning)
            table = _source().where(version="h1", probe=20).as_table()

        assert table.num_rows == len(_UNITS)


class TestReviewFindings:
    """Regressions for the first review of the key-planned read (ITL-2026)."""

    def test_a_key_that_takes_no_key_range_is_never_marked(self, tmp_path, monkeypatch):
        """A refused read of such a table fails alone; later reads keep one scan."""
        monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 2)
        with fake_spiral_sdk.install(tmp_path / "spiral"):
            table = fake_spiral_sdk.ExternalProject(_PROJECT).create_table(
                "default.floats", key_schema=pa.schema([("x", pa.float64())])
            )
            rows = pa.table(
                {
                    "x": [float(i) for i in range(12)],
                    "value": [f"v{i}" for i in range(12)],
                }
            )
            for _ in range(_WRITES):
                table.write(rows)
            monkeypatch.setattr(fake_spiral_sdk, "fragment_row_budget", _BUDGET)
            with SpiralDBKeyedConnector(_PROJECT, "default") as connector:
                floats = connector.lookup_table("floats")
                with pytest.raises(
                    SpiralDBKeyPlannedReadError, match="takes no key range"
                ):
                    list(floats.scan_batches())
                assert key_planned_piece_rows(table.table_id) is None
                keys = pa.Table.from_batches(list(floats.scan_batches(columns=["x"])))
                monkeypatch.setattr(fake_spiral_sdk, "fragment_row_budget", None)
                whole = pa.Table.from_batches(list(floats.scan_batches()))

        assert keys.num_rows == 12
        assert whole.num_rows == 12

    def test_a_key_only_read_of_a_marked_table_is_one_scan(self, project, budget):
        mark_key_planned(project.table_id)
        names = ["version", "probe", "unit"]

        with SpiralDBKeyedConnector(_PROJECT, "default") as connector:
            batches = list(connector.lookup_table("wide").scan_batches(columns=names))

        assert _keys(pa.Table.from_batches(batches)) == _all_keys()
        scans = [r for r in fake_spiral_sdk.count_log if r.columns == names]
        assert len(scans) == 1 and scans[0].key_ranges is None
        assert _full_scans() == []

    def test_the_key_scan_stops_at_the_limit_with_a_local_condition(
        self, project, budget
    ):
        mark_key_planned(project.table_id)
        # Too many values to push: the membership is compared after the read.
        wanted = col("probe").is_in([20, *range(1_000, 1_600)])

        with SpiralDBKeyedConnector(_PROJECT, "default") as connector:
            batches = list(
                connector.lookup_table("wide").scan_batches(where=wanted, limit=2)
            )

        assert _keys(pa.Table.from_batches(batches)) == [("h1", 20, 1), ("h1", 20, 2)]
        (key_scan,) = _key_scans()
        # Probe 10's three keys, then probe 20's first two: never all 24 keys.
        assert key_scan.rows_read <= 6

    def test_a_data_only_restriction_with_no_match_is_still_refused_first(
        self, project, budget
    ):
        table = _source().where(gen=99).as_table()

        assert table.num_rows == 0
        assert _full_scans()[0].refused
        assert key_planned_piece_rows(project.table_id) is not None


class TestSecondReviewFindings:
    """Regressions for the second review of the key-planned read (ITL-2026)."""

    def test_a_refusal_does_not_retire_the_client(self, project, budget):
        with SpiralDBKeyedConnector(_PROJECT, "default") as connector:
            batches = list(connector.lookup_table("wide").scan_batches())
            health = connector._health  # pyright: ignore[reportPrivateUsage]  # the test is about it

            assert pa.Table.from_batches(batches).num_rows == _KEYS
            assert _full_scans()[0].refused
            assert health.failed is False

    def test_another_failure_still_retires_the_client(self, project, monkeypatch):
        mark_key_planned(project.table_id)
        _fail_piece_scans(monkeypatch, times=1)

        with SpiralDBKeyedConnector(_PROJECT, "default") as connector:
            batches = list(connector.lookup_table("wide").scan_batches())
            health = connector._health  # pyright: ignore[reportPrivateUsage]  # the test is about it

            assert pa.Table.from_batches(batches).num_rows == _KEYS
            assert health.failed is True

    def test_an_unprintable_error_is_not_a_refusal(self):
        class Unprintable(fake_spiral_sdk.SpiralError):
            def __str__(self) -> str:
                raise RuntimeError("cannot print")

        assert (
            key_planned_module.is_budget_refusal(
                Unprintable(), fake_spiral_sdk.SpiralError
            )
            is False
        )

    def test_a_forked_child_starts_unmarked_under_a_new_lock(self, project):
        mark_key_planned(project.table_id)
        held = key_planned_module._lock  # pyright: ignore[reportPrivateUsage]  # the test is about it
        # As if another thread of the parent held the lock at the fork.
        assert held.acquire(timeout=1)
        try:
            key_planned_module._forget_in_child()  # pyright: ignore[reportPrivateUsage]  # what the fork hook runs

            assert key_planned_piece_rows(project.table_id) is None
            mark_key_planned(project.table_id)
            assert key_planned_piece_rows(project.table_id) is not None
        finally:
            held.release()


class TestTheFakeBudget:
    """The fake's model of the budget (``fragment_row_budget``)."""

    def test_a_key_only_disjunction_narrows_the_count(self, project):
        client = fake_spiral_sdk.FakeClient()
        snapshot = client.keyed_table_by_id(project.table_id)
        either = fake_spiral_sdk.or_(
            fake_spiral_sdk.eq(
                fake_spiral_sdk.column("probe"), fake_spiral_sdk.literal(10, pa.int64())
            ),
            fake_spiral_sdk.eq(
                fake_spiral_sdk.column("probe"), fake_spiral_sdk.literal(20, pa.int64())
            ),
        )
        mixed = fake_spiral_sdk.or_(
            fake_spiral_sdk.eq(
                fake_spiral_sdk.column("probe"), fake_spiral_sdk.literal(10, pa.int64())
            ),
            fake_spiral_sdk.eq(
                fake_spiral_sdk.column("gen"), fake_spiral_sdk.literal(0, pa.int64())
            ),
        )

        narrowed = snapshot.scan(filter=either)
        whole = snapshot.scan(filter=mixed)

        keys_of_two_probes = len(_HASHES) * 2 * len(_UNITS)
        assert narrowed._record.fragment_rows == keys_of_two_probes * _WRITES  # pyright: ignore[reportPrivateUsage]
        assert whole._record.fragment_rows == _KEYS * _WRITES  # pyright: ignore[reportPrivateUsage]

    def test_a_key_staged_twice_in_one_write_counts_once(self, tmp_path):
        with fake_spiral_sdk.install(tmp_path / "spiral"):
            table = fake_spiral_sdk.ExternalProject(_PROJECT).create_table(
                "default.twice", key_schema=pa.schema([("k", pa.int64())])
            )
            client = fake_spiral_sdk.FakeClient()
            writer = client.keyed_table_by_id(table.table_id).writer()
            rows = pa.table({"k": pa.array([1, 2], pa.int64()), "v": ["a", "b"]})
            writer.append(rows)
            writer.append(rows)
            snapshot = writer.finish()

            scan = snapshot.scan()

        assert scan._record.fragment_rows == 2  # pyright: ignore[reportPrivateUsage]

    def test_a_refused_scan_with_no_rows_does_not_end_cleanly(
        self, project, monkeypatch
    ):
        monkeypatch.setattr(fake_spiral_sdk, "fragment_row_budget", 0)
        client = fake_spiral_sdk.FakeClient()
        snapshot = client.keyed_table_by_id(project.table_id)
        nothing = fake_spiral_sdk.eq(
            fake_spiral_sdk.column("gen"), fake_spiral_sdk.literal(99, pa.int64())
        )

        with pytest.raises(pa.ArrowInvalid, match="BudgetExceeded"):
            list(snapshot.scan(filter=nothing).to_reader())


# ----------------------------------------------------------------------------- ITL-2319

_IN_READ_REFUSAL = fake_spiral_sdk._BUDGET_REFUSAL  # pyright: ignore[reportPrivateUsage]  # the service's text
_PLANNING_REFUSAL = fake_spiral_sdk._PLANNING_REFUSAL  # pyright: ignore[reportPrivateUsage]  # the service's text
_QUOTING_CAST_ERROR = (
    "Failed to parse string: 'Scandal:BudgetExceeded (message: the Keyed scan work "
    "needs more than the request's memory budget of 536870912)' as a scalar of type "
    "int64"
)
"""A cast error on a string value that holds the refusal's text: not a refusal."""


def _is_refusal(error: BaseException) -> bool:
    """``is_budget_refusal`` with the fake SDK's error class."""
    return key_planned_module.is_budget_refusal(error, fake_spiral_sdk.SpiralError)


def _raised_from(error: BaseException, cause: BaseException) -> BaseException:
    """Return ``error`` raised from ``cause``."""
    try:
        raise error from cause
    except BaseException as raised:  # noqa: BLE001  # the test builds the chain
        return raised


def _pairs(source: SpiralDBTableSource) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """Every ``(tag, data)`` pair ``source`` reads (sync), as dicts."""
    return [(tag.as_dict(), data.as_dict()) for tag, data in source.iter_data()]


def _async_pairs(
    source: SpiralDBTableSource,
) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """Every ``(tag, data)`` pair ``source`` reads (async), as dicts."""

    async def collect() -> list[tuple[dict[str, Any], dict[str, Any]]]:
        return [
            (tag.as_dict(), data.as_dict())
            async for tag, data in source.async_iter_data()
        ]

    return asyncio.run(collect())


def _single_scan_table(source: SpiralDBTableSource) -> pa.Table:
    """``source``'s rows as one scan with no budget gives them."""
    forget_key_planned_tables()
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(fake_spiral_sdk, "fragment_row_budget", None)
        patch.setattr(fake_spiral_sdk, "key_range_budget", None)
        return source.as_table(all_info=True)


class TestTheRefusalShapes:
    """Only SpiralDB's refusal as the service sends it is a refusal (ITL-2319)."""

    def test_the_nested_refusal_during_a_read(self):
        assert _is_refusal(pa.ArrowInvalid(_IN_READ_REFUSAL))

    def test_a_flat_refusal_during_a_read(self):
        assert _is_refusal(
            pa.ArrowInvalid(
                "External error: Scandal:BudgetExceeded (message: over the budget)"
            )
        )

    def test_the_refusal_at_planning(self):
        assert _is_refusal(fake_spiral_sdk.SpiralError(_PLANNING_REFUSAL))

    @pytest.mark.parametrize(
        "refusal",
        [
            pa.ArrowInvalid(_IN_READ_REFUSAL),
            fake_spiral_sdk.SpiralError(_PLANNING_REFUSAL),
        ],
        ids=["in-read", "planning"],
    )
    def test_a_refusal_an_error_was_raised_from(self, refusal: BaseException):
        assert _is_refusal(_raised_from(RuntimeError("wrapped"), refusal))

    @pytest.mark.parametrize(
        "error",
        [
            pa.ArrowInvalid(_QUOTING_CAST_ERROR),
            # The envelope without the prefix of a read's refusal.
            pa.ArrowInvalid(_PLANNING_REFUSAL),
            # The word without the envelope.
            fake_spiral_sdk.SpiralError("BudgetExceeded"),
            fake_spiral_sdk.SpiralError("Scandal:BudgetExceeded"),
            # The whole text, in an error of another kind.
            ValueError(_IN_READ_REFUSAL),
            RuntimeError(_PLANNING_REFUSAL),
            pa.ArrowTypeError(_IN_READ_REFUSAL),
        ],
        ids=[
            "cast-error-quoting-it",
            "arrow-without-prefix",
            "sdk-word-only",
            "sdk-marker-without-message",
            "value-error",
            "runtime-error",
            "arrow-type-error",
        ],
    )
    def test_an_error_quoting_the_text_is_not_a_refusal(self, error: BaseException):
        assert not _is_refusal(error)
        assert not _is_refusal(_raised_from(RuntimeError("wrapped"), error))


class TestAnErrorQuotingTheRefusal:
    """An error whose text quotes the refusal is raised unchanged (ITL-2319)."""

    def test_a_cast_error_during_the_read_is_raised_unchanged(
        self, project, monkeypatch
    ):
        error = pa.ArrowInvalid(_QUOTING_CAST_ERROR)

        def broken(self: fake_spiral_sdk.FakeReader) -> pa.RecordBatch:
            """Fail every read of whole rows with the cast error."""
            raise error

        monkeypatch.setattr(fake_spiral_sdk.FakeReader, "read_next_batch", broken)

        with pytest.raises(pa.ArrowInvalid) as raised:
            _source().as_table()

        assert raised.value is error
        assert key_planned_piece_rows(project.table_id) is None
        assert _key_scans() == []
        assert len(_full_scans()) == 1

    def test_an_sdk_error_at_planning_without_the_envelope_is_raised_unchanged(
        self, project, monkeypatch
    ):
        error = fake_spiral_sdk.SpiralError("BudgetExceeded, but not as SpiralDB says")
        original = fake_spiral_sdk.FakeKeyedTable.scan

        def refusing(self: Any, columns: Any = None, **kwargs: Any) -> Any:
            """Fail the planning of every scan of whole rows."""
            if columns is None:
                raise error
            return original(self, columns, **kwargs)

        monkeypatch.setattr(fake_spiral_sdk.FakeKeyedTable, "scan", refusing)

        with pytest.raises(fake_spiral_sdk.SpiralError) as raised:
            _source().as_table()

        assert raised.value is error
        assert key_planned_piece_rows(project.table_id) is None
        assert _key_scans() == []


_PAIRS = [(h, p) for h in _HASHES for p in _PROBES]


def _planned(record: fake_spiral_sdk.ScanRecord) -> int:
    """The key ranges the fake plans for a scan (``planning-budget``)."""
    return fake_spiral_sdk._planned_key_ranges(  # pyright: ignore[reportPrivateUsage]  # the fake's own model
        record.key_ranges, record.filter, ("version", "probe", "unit")
    )


class TestARefusalAtPlanning:
    """SpiralDB refuses a scan that plans too many key ranges before any batch
    (``key_range_budget``); the read goes on in key-planned pieces with fewer key
    ranges per request (ITL-2319)."""

    @pytest.fixture()
    def ranges(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """At most three key ranges a scan."""
        monkeypatch.setattr(fake_spiral_sdk, "key_range_budget", 3)

    @staticmethod
    def _restricted() -> SpiralDBTableSource:
        """Every (version, probe) pair and two units: 16 keys over 16 key ranges; a
        piece's filter compares the probes of its keys."""
        return _source().where(
            cols("version", "probe").is_in(_PAIRS), col("unit").is_in([1, 3])
        )

    def test_the_read_finishes_with_the_rows_of_one_scan(self, project, ranges):
        source = self._restricted()

        table = source.as_table(all_info=True)

        assert key_planned_piece_rows(project.table_id) is not None
        assert fake_spiral_sdk.planning_refusals
        assert table.num_rows == 16
        assert table.equals(_single_scan_table(self._restricted()))

    def test_the_rows_come_in_key_order(self, project, ranges):
        table = self._restricted().as_table()

        assert _keys(table) == [(h, p, u) for h, p, u in _all_keys() if u in (1, 3)]

    def test_the_async_read_gives_the_rows_of_the_sync_read(self, project, ranges):
        expected = _pairs(self._restricted())
        forget_key_planned_tables()
        fake_spiral_sdk.planning_refusals.clear()

        pairs = _async_pairs(self._restricted())

        assert pairs == expected
        assert len(pairs) == 16
        assert fake_spiral_sdk.planning_refusals

    def test_no_request_plans_more_key_ranges_than_the_budget(self, project, ranges):
        self._restricted().as_table()

        # The scans that read: the key scans split into groups of at most three
        # key ranges, and each piece's filter compares at most three values of one
        # key column: only the probes its keys hold.
        records = [*_key_scans(), *_full_scans()]
        assert records
        assert all(_planned(record) <= 3 for record in records)

    def test_the_membership_values_given_in_another_order_read_the_same_rows(
        self, project, ranges
    ):
        expected = self._restricted().as_table(all_info=True)
        forget_key_planned_tables()

        reordered = _source().where(
            col("unit").is_in([3, 1]),
            cols("probe", "version").is_in([(p, h) for h, p in reversed(_PAIRS)]),
        )

        assert reordered.as_table(all_info=True).equals(expected)

    def test_a_tuple_membership_of_key_columns(self, project, ranges):
        wanted = [("h1", 10, 1), ("h1", 30, 2), ("h2", 20, 3), ("h2", 40, 1)]
        source = _source().where(cols("version", "probe", "unit").is_in(wanted))

        table = source.as_table(all_info=True)

        assert sorted(_keys(table)) == sorted(wanted)
        assert table.equals(
            _single_scan_table(
                _source().where(cols("version", "probe", "unit").is_in(wanted))
            )
        )

    def test_a_tuple_membership_given_in_another_order(self, project, ranges):
        wanted = [("h1", 10, 1), ("h1", 30, 2), ("h2", 20, 3), ("h2", 40, 1)]
        expected = _source().where(cols("version", "probe", "unit").is_in(wanted))
        expected_table = expected.as_table(all_info=True)
        forget_key_planned_tables()

        reordered = _source().where(
            cols("unit", "version", "probe").is_in(
                [(u, h, p) for h, p, u in reversed(wanted)]
            )
        )

        assert reordered.as_table(all_info=True).equals(expected_table)

    def test_with_a_refusal_during_the_read_too(self, project, budget, ranges):
        table = self._restricted().as_table(all_info=True)

        assert table.equals(_single_scan_table(self._restricted()))

    def test_a_piece_refused_at_planning_alone_raises_naming_its_key(
        self, project, monkeypatch
    ):
        original = fake_spiral_sdk.FakeKeyedTable.scan

        def refusing(self: Any, columns: Any = None, **kwargs: Any) -> Any:
            """Refuse the planning of every scan of whole rows; read key scans."""
            if columns is None:
                raise fake_spiral_sdk.SpiralError(_PLANNING_REFUSAL)
            return original(self, columns, **kwargs)

        monkeypatch.setattr(fake_spiral_sdk.FakeKeyedTable, "scan", refusing)

        with pytest.raises(SpiralDBKeyPlannedReadError) as raised:
            _source().as_table()

        message = str(raised.value)
        assert "the read of the one key" in message
        assert "'version': 'h1'" in message and "'probe': 10" in message
        assert "Rewriting the table" in message
        assert isinstance(raised.value.__cause__, fake_spiral_sdk.SpiralError)

    def test_a_key_scan_refused_for_one_key_range_raises(self, project, monkeypatch):
        monkeypatch.setattr(fake_spiral_sdk, "key_range_budget", 0)

        with pytest.raises(
            SpiralDBKeyPlannedReadError, match="for a single key range"
        ) as raised:
            _source().where(col("version").is_in(["h1", "h2"]), probe=10).as_table()

        assert isinstance(raised.value.__cause__, fake_spiral_sdk.SpiralError)
        # Two key ranges, then one: never looped.
        assert fake_spiral_sdk.planning_refusals == [2, 2, 1]

    def test_a_key_scan_of_no_key_range_refused_raises(self, project, monkeypatch):
        monkeypatch.setattr(fake_spiral_sdk, "key_range_budget", 0)

        with pytest.raises(
            SpiralDBKeyPlannedReadError, match="even the scan of its key columns"
        ):
            _source().as_table()

        assert fake_spiral_sdk.planning_refusals == [1, 1]

    def test_a_refused_key_scan_is_split_in_key_order(self, project, monkeypatch):
        monkeypatch.setattr(fake_spiral_sdk, "key_range_budget", 3)
        mark_key_planned(project.table_id)

        table = self._restricted().as_table()

        assert _keys(table) == [(h, p, u) for h, p, u in _all_keys() if u in (1, 3)]
        # 16 ranges refused, then 8, then 4, each first half first; groups of 2 read.
        assert fake_spiral_sdk.planning_refusals[:3] == [16, 8, 4]
        groups = [len(r.key_ranges or ()) for r in _key_scans()]
        assert groups == [2] * 8

    def test_a_connector_read_with_a_limit(self, project, ranges):
        where = self._restricted().condition
        with SpiralDBKeyedConnector(_PROJECT, "default") as connector:
            batches = list(
                connector.lookup_table("wide").scan_batches(where=where, limit=5)
            )

        assert (
            _keys(pa.Table.from_batches(batches))
            == [(h, p, u) for h, p, u in _all_keys() if u in (1, 3)][:5]
        )


class TestNarrowingCost:
    """A key-planned read builds each membership's values once, whatever the number of
    its pieces (ITL-2319, review: the narrowing rescanned every membership per piece)."""

    @staticmethod
    def _built(monkeypatch: pytest.MonkeyPatch, project: Any, piece_rows: int) -> int:
        """Return how many arrays of the whole tuple membership (all its pairs) one
        marked read builds; a piece builds only its own, narrowed values."""
        forget_key_planned_tables()
        mark_key_planned(project.table_id, piece_rows)
        original = connector_module._membership_values  # pyright: ignore[reportPrivateUsage]  # the test is about it
        calls: list[int] = []

        def counting(values: tuple[object, ...], arrow_type: pa.DataType) -> Any:
            calls.append(len(values))
            return original(values, arrow_type)

        with monkeypatch.context() as patch:
            patch.setattr(connector_module, "_membership_values", counting)
            table = (
                _source()
                .where(
                    cols("version", "probe").is_in(_PAIRS),
                    col("unit").is_in([3, 1]),
                )
                .as_table()
            )
        assert _keys(table) == [(h, p, u) for h, p, u in _all_keys() if u in (1, 3)]
        return sum(count == len(_PAIRS) for count in calls)

    def test_the_arrays_built_do_not_grow_with_the_pieces(self, project, monkeypatch):
        one_piece_per_leading_value = self._built(monkeypatch, project, 1_024)
        one_piece_per_key = self._built(monkeypatch, project, 1)

        assert one_piece_per_key == one_piece_per_leading_value
        # Built for the read, once per column of the tuple membership; never per piece.
        assert one_piece_per_key <= 2 * len(("version", "probe"))

    def test_a_piece_looks_up_its_own_keys_only(self, project, monkeypatch):
        # A membership of 2,002 units, of which the table holds two: each piece of one
        # key looks up its one unit, never the membership's other values.
        mark_key_planned(project.table_id, 1)
        original = connector_module._index  # pyright: ignore[reportPrivateUsage]  # the test is about it
        lookups: list[int] = []

        class Counting(dict[object, list[int]]):
            def get(self, key: object, default: Any = None) -> Any:
                lookups.append(cast("int", key))
                return super().get(key, default)

        monkeypatch.setattr(
            connector_module,
            "_index",
            lambda values: Counting(original(values)),
        )
        units = [1, 3, *range(100, 2_100)]

        table = _source().where(col("unit").is_in(units)).as_table()

        assert _keys(table) == [(h, p, u) for h, p, u in _all_keys() if u in (1, 3)]
        # One lookup per piece: the unit of its one key.
        assert sorted(lookups) == sorted(u for _, _, u in _keys(table))
