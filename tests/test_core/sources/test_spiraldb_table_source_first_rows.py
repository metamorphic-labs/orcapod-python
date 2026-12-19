"""A read of the first rows of a large keyed SpiralDB table (ITL-2331).

On a large keyed table written in many overlapping writes, SpiralDB's work for a scan
grows with the rows the scan asks for: a direct scan of a few rows reads, a scan of
many rows is refused for the request memory budget, and so is a scan of the key
columns alone. The fake models it with ``limited_row_budget``. A read with ``limit``
and no ``where`` therefore never takes the key-planned path, whose key scan is refused:
it reads by direct requests, half as many rows after each refusal, each going on after
the last row handed out. Synthetic data only.
"""

from __future__ import annotations

import importlib.util
import logging
import math
from pathlib import Path
from types import ModuleType
from typing import Any, cast

import pyarrow as pa
import pytest

from orcapod.databases import SpiralDBKeyedConnector
from orcapod.databases.spiraldb_keyed import connector as connector_module
from orcapod.databases.spiraldb_keyed.key_planned import (
    forget_key_planned_tables,
    key_planned_piece_rows,
    mark_key_planned,
)
from orcapod.databases.spiraldb_keyed.connector import (
    ScanBudgetExceededError,
    SpiralDBTable,
)
from orcapod.errors import SpiralDBKeyPlannedReadError
from orcapod.sources import SpiralDBScanTooLargeError, SpiralDBTooManyRowsError
from orcapod.sources import SpiralDBTableSource
from tests.test_databases import fake_spiral_sdk

_PROJECT = "first-rows-sample"
_SCRIPT = Path(__file__).parents[3] / "scripts" / "migrate_spiral_schemas.py"
_GROUPS = ("a", "b", "c")
_ITEMS = 20
_KEYS = len(_GROUPS) * _ITEMS
_WRITES = 3


def _rows(generation: int) -> pa.Table:
    """Return every key's row as the write ``generation`` gives it."""
    groups = [g for g in _GROUPS for _ in range(_ITEMS)]
    items = [i for _ in _GROUPS for i in range(_ITEMS)]
    return pa.table(
        {
            "group": groups,
            "item": pa.array(items, pa.int64()),
            "gen": pa.array([generation] * _KEYS, pa.int64()),
            "payload": pa.array(
                [f"{g}-{i}-{generation}" for g, i in zip(groups, items)], pa.string()
            ),
        }
    )


@pytest.fixture()
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Provide a fake project with ``large``, written three times over the same keys,
    and no budget yet."""
    monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 4)
    monkeypatch.setattr(connector_module, "_PIECE_RETRY_DELAY_S", 0.0)
    forget_key_planned_tables()
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        project = fake_spiral_sdk.ExternalProject(_PROJECT)
        table = project.create_table(
            "default.large",
            key_schema=pa.schema([("group", pa.string()), ("item", pa.int64())]),
        )
        for generation in range(_WRITES):
            table.write(_rows(generation))
        fake_spiral_sdk.scan_log.clear()
        fake_spiral_sdk.count_log.clear()
        fake_spiral_sdk.planning_refusals.clear()
        yield table
        fake_spiral_sdk.scan_log.clear()
        fake_spiral_sdk.count_log.clear()
        fake_spiral_sdk.planning_refusals.clear()
    forget_key_planned_tables()


@pytest.fixture()
def budget(monkeypatch: pytest.MonkeyPatch):
    """Turn on the fake's budget on the rows a scan asks for: at most 8."""
    monkeypatch.setattr(fake_spiral_sdk, "limited_row_budget", 8)


def _source(**kwargs: Any) -> SpiralDBTableSource:
    """A source over ``large`` with every tag column tag-only."""
    kwargs.setdefault("tag_only_columns", True)
    kwargs.setdefault("max_rows", None)
    return SpiralDBTableSource(_PROJECT, "large", **kwargs)


def _keys(table: pa.Table) -> list[tuple[str, int]]:
    """The keys of ``table``'s rows, in row order."""
    return list(
        zip(
            cast("list[str]", table["group"].to_pylist()),
            cast("list[int]", table["item"].to_pylist()),
            strict=True,
        )
    )


def _first_keys(n: int) -> list[tuple[str, int]]:
    """The first ``n`` keys of ``large``, in key order."""
    return [(g, i) for g in _GROUPS for i in range(_ITEMS)][:n]


def _read(limit: int, **kwargs: Any) -> pa.Table:
    """Read through the connector, with ``limit``."""
    with SpiralDBKeyedConnector(_PROJECT, "default") as connector:
        handle = connector.lookup_table("large")
        batches = list(handle.scan_batches(limit=limit, **kwargs))
        return pa.Table.from_batches(batches, schema=handle.arrow_schema())


def _key_scans() -> list[fake_spiral_sdk.ScanRecord]:
    """The scans of the key columns alone (the fake logs them in ``count_log``)."""
    return [
        r
        for r in fake_spiral_sdk.count_log
        if tuple(r.columns or ()) == ("group", "item")
    ]


class TestTheCause:
    """What fails on a large keyed table without the first-rows read."""

    def test_a_key_only_scan_of_the_table_is_refused(self, project, budget):
        """A key-only scan of the table is refused."""
        client = fake_spiral_sdk.FakeClient()
        table = client.keyed_table(_PROJECT, "default", "large")

        with pytest.raises(fake_spiral_sdk.SpiralError, match="BudgetExceeded"):
            table.scan(["group", "item"])

    def test_the_key_planned_route_is_refused_for_twenty_rows(self, project, budget):
        """The key-planned route is refused for twenty rows.

        The route a limit read took before ITL-2331: one scan of 20 rows, refused, then
        the key-planned read, whose scan of the key columns is refused too.
        """
        with pytest.raises(
            SpiralDBKeyPlannedReadError, match="even the scan of its key columns"
        ):
            _read(20, limit_bounds_whole_read=True)


class TestTheFirstRows:
    """A read of the first rows within SpiralDB's budget."""

    @pytest.mark.parametrize(
        ("limit", "requests"),
        [(3, [3]), (4, [4]), (7, [7]), (8, [8])],
    )
    def test_a_limit_within_the_budget_is_one_scan(
        self, project, budget, limit, requests
    ):
        """A limit within the budget is one scan."""
        rows = _read(limit)

        assert _keys(rows) == _first_keys(limit)
        assert [r.limit for r in fake_spiral_sdk.scan_log] == requests
        # Batches of at most ``limit`` rows (and never above 8,192).
        assert [r.batch_rows for r in fake_spiral_sdk.scan_log] == [min(limit, 8_192)]
        assert _key_scans() == []

    def test_a_limit_smaller_than_one_batch(self, project, budget):
        """A limit smaller than one batch."""
        rows = _read(2)

        assert _keys(rows) == _first_keys(2)
        assert fake_spiral_sdk.scan_log[0].batches_read == 1

    def test_a_limit_spanning_several_batches(self, project, budget):
        """A limit spanning several batches."""
        rows = _read(7)

        assert _keys(rows) == _first_keys(7)
        assert fake_spiral_sdk.scan_log[0].batches_read == 2

    def test_a_limit_past_the_table_reads_every_row(self, project):
        """A limit past the table reads every row."""
        rows = _read(_KEYS + 10)

        assert _keys(rows) == _first_keys(_KEYS)
        assert len(fake_spiral_sdk.scan_log) == 1

    def test_a_limit_of_zero_reads_nothing(self, project, budget):
        """A limit of zero reads nothing."""
        rows = _read(0)

        assert rows.num_rows == 0
        assert fake_spiral_sdk.scan_log == []

    def test_the_rows_are_the_latest_write(self, project, budget):
        """The rows are the latest write."""
        rows = _read(20)

        assert rows["gen"].to_pylist() == [_WRITES - 1] * 20


class TestARefusedRequest:
    """Direct requests refused for the budget: halving, and the last resort."""

    def test_twenty_rows_read_after_a_refusal_at_planning(self, project, budget):
        """Twenty rows read after a refusal at planning."""
        rows = _read(20)

        assert _keys(rows) == _first_keys(20)
        # 20 is refused, then requests of 10 are, then 5s read on from the last key.
        assert fake_spiral_sdk.planning_refusals == [1, 1]
        assert [r.limit for r in fake_spiral_sdk.scan_log] == [5, 5, 5, 5]
        assert fake_spiral_sdk.scan_log[0].key_ranges is None
        assert all(r.key_ranges for r in fake_spiral_sdk.scan_log[1:])
        assert _key_scans() == []

    def test_a_refusal_during_the_read_repeats_and_loses_no_row(
        self, project, budget, monkeypatch
    ):
        """A refusal during the read repeats and loses no row."""
        monkeypatch.setattr(fake_spiral_sdk, "limited_refusal", "read")

        rows = _read(20)

        assert _keys(rows) == _first_keys(20)
        assert rows["gen"].to_pylist() == [_WRITES - 1] * 20
        refused = [r for r in fake_spiral_sdk.scan_log if r.refused]
        assert refused and all(r.rows_read > 0 for r in refused)

    @pytest.mark.parametrize("limit", [9, 20, 33, _KEYS])
    def test_halving_is_bounded(self, project, budget, limit):
        """Halving is bounded."""
        _read(limit)

        assert len(fake_spiral_sdk.planning_refusals) <= math.ceil(math.log2(limit))

    def test_one_info_log_per_read(self, project, budget, caplog):
        """One info log per read."""
        with caplog.at_level(logging.INFO, logger=connector_module.logger.name):
            _read(_KEYS)

        logged = [r for r in caplog.records if "smaller requests" in r.getMessage()]
        assert len(logged) == 1
        assert logged[0].levelno == logging.INFO

    def test_a_refused_request_of_one_row_raises_naming_the_limit(
        self, project, monkeypatch
    ):
        """A refused request of one row raises naming the limit."""
        monkeypatch.setattr(fake_spiral_sdk, "limited_row_budget", 0)

        with pytest.raises(ScanBudgetExceededError) as raised:
            _read(20)

        message = str(raised.value)
        assert "limit=20" in message
        assert f"{_PROJECT}/default/large" in message
        assert "so this read cannot continue" in message
        # The key-planned fallback was tried too: its key scan was refused.
        assert isinstance(raised.value.__cause__, SpiralDBKeyPlannedReadError)
        assert isinstance(raised.value.__cause__.__cause__, fake_spiral_sdk.SpiralError)

    def test_a_refusal_after_rows_says_how_many_read(self, project, monkeypatch):
        """A refusal after rows says how many read.

        Requests that go on after a row are refused: 20, 10 and 5 rows are refused, 2
        read, and every request after them is refused.
        """
        scan = fake_spiral_sdk.FakeKeyedTable.scan

        def refuse_ranged(self: Any, *args: Any, **kwargs: Any) -> Any:
            """Refuse, at planning, every scan given key ranges; read any other."""
            if kwargs.get("key_ranges"):
                raise fake_spiral_sdk.SpiralError(fake_spiral_sdk._PLANNING_REFUSAL)  # pyright: ignore[reportPrivateUsage]
            return scan(self, *args, **kwargs)

        monkeypatch.setattr(fake_spiral_sdk.FakeKeyedTable, "scan", refuse_ranged)
        monkeypatch.setattr(fake_spiral_sdk, "limited_row_budget", 4)

        with pytest.raises(
            ScanBudgetExceededError, match=r"ask for fewer rows \(2 were read"
        ):
            _read(20)

    def test_a_key_without_key_ranges_never_goes_on_after_a_row(self, project, budget):
        """A key without key ranges never goes on after a row.

        Review finding: a float key takes no key bound, so after the refusals of 20 and
        10 rows and a read of 5, the read stops instead of sending a bound.
        """
        floats = fake_spiral_sdk.ExternalProject(_PROJECT).create_table(
            "default.floats", key_schema=pa.schema([("x", pa.float64())])
        )
        for generation in range(_WRITES):
            floats.write(
                pa.table(
                    {
                        "x": pa.array([float(i) for i in range(30)], pa.float64()),
                        "gen": pa.array([generation] * 30, pa.int64()),
                    }
                )
            )
        fake_spiral_sdk.scan_log.clear()

        with SpiralDBKeyedConnector(_PROJECT, "default") as connector:
            batches = connector.lookup_table("floats").scan_batches(limit=20)
            with pytest.raises(
                ScanBudgetExceededError,
                match=r"ask for fewer rows \(5 were read before the refusal\)",
            ):
                list(batches)

        assert all(r.key_ranges is None for r in fake_spiral_sdk.scan_log)

    def test_another_failure_is_raised_and_not_retried(self, project, monkeypatch):
        """Another failure is raised and not retried."""
        calls: list[int] = []

        def failing(self: Any, *args: Any, **kwargs: Any) -> Any:
            """Fail every scan with a 503, counting the calls."""
            calls.append(1)
            raise fake_spiral_sdk.SpiralError("remote service returned status 503")

        monkeypatch.setattr(fake_spiral_sdk.FakeKeyedTable, "scan", failing)

        with pytest.raises(fake_spiral_sdk.SpiralError, match="status 503"):
            _read(20)
        assert calls == [1]

    def test_every_request_reads_the_first_snapshot(self, project, budget):
        """Every request reads the first snapshot."""
        with SpiralDBKeyedConnector(_PROJECT, "default") as connector:
            batches = connector.lookup_table("large").scan_batches(limit=20)
            first = next(batches)
            # A write between two requests: a new value for every key.
            project.write(_rows(99))
            rows = pa.Table.from_batches([first, *batches])

        assert _keys(rows) == _first_keys(20)
        assert rows["gen"].to_pylist() == [_WRITES - 1] * 20
        assert len({r.version for r in fake_spiral_sdk.scan_log}) == 1


def _refuse_direct_requests(
    monkeypatch: pytest.MonkeyPatch, *, first_hands_out: bool = False
) -> None:
    """Make SpiralDB refuse every direct request of whole rows (no key range, or one
    open at its end) at planning, while a scan of the key columns and a piece (a
    closed key range) read. With ``first_hands_out`` the first direct request hands
    out one batch, then is refused during the read."""
    scan = fake_spiral_sdk.FakeKeyedTable.scan
    calls: list[int] = []

    def refusing(self: Any, columns: Any = None, **kwargs: Any) -> Any:
        """Refuse every direct first-rows scan for the budget; read key scans and pieces."""
        ranges = kwargs.get("key_ranges")
        key_only = columns is not None and set(columns) <= set(self.key_columns)
        direct = not key_only and (not ranges or ranges[0].end is None)
        if direct:
            calls.append(1)
            if first_hands_out and len(calls) == 1:
                planned = scan(self, columns, **kwargs)
                planned._refused = True  # pyright: ignore[reportPrivateUsage]
                return planned
            raise fake_spiral_sdk.SpiralError(fake_spiral_sdk._PLANNING_REFUSAL)  # pyright: ignore[reportPrivateUsage]
        return scan(self, columns, **kwargs)

    monkeypatch.setattr(fake_spiral_sdk.FakeKeyedTable, "scan", refusing)


class TestTheKeyPlannedFallback:
    """Key-planned pieces after a refused request of one row."""

    def test_a_refused_one_row_request_reads_on_in_pieces(self, project, monkeypatch):
        """A refused one-row request reads on in pieces."""
        _refuse_direct_requests(monkeypatch)

        rows = _read(20)

        assert _keys(rows) == _first_keys(20)
        assert rows["gen"].to_pylist() == [_WRITES - 1] * 20
        # The key scan stops at the limit.
        (key_scan,) = _key_scans()
        assert key_scan.limit == 20

    def test_the_pieces_start_after_the_rows_already_handed_out(
        self, project, monkeypatch
    ):
        """The pieces start after the rows already handed out.

        Review finding: the pieces never read a row handed out before (the first request
        hands out one batch of 4 rows, then is refused).
        """
        _refuse_direct_requests(monkeypatch, first_hands_out=True)

        rows = _read(20)

        assert _keys(rows) == _first_keys(20)
        (key_scan,) = _key_scans()
        assert key_scan.limit == 20
        starts: list[tuple[Any, ...]] = []
        for record in fake_spiral_sdk.scan_log:
            if not record.key_ranges:
                continue
            (piece,) = record.key_ranges
            if piece.start is not None and piece.end is not None:
                starts.append(tuple(literal.value for literal in piece.start.values))
        assert starts == [("a", 4)]

    def test_the_fallback_neither_reads_nor_sets_the_mark(self, project, monkeypatch):
        """The fallback neither reads nor sets the mark."""
        _refuse_direct_requests(monkeypatch)
        mark_key_planned(project.table_id, 1)

        rows = _read(20)

        assert _keys(rows) == _first_keys(20)
        # Pieces of the first size, not the marked one: one piece per leading value.
        pieces = [r for r in fake_spiral_sdk.scan_log if r.key_ranges]
        assert len(pieces) == 1
        assert key_planned_piece_rows(project.table_id) == 1

    def test_the_fallback_marks_nothing_when_a_piece_is_refused(
        self, project, monkeypatch
    ):
        """The fallback marks nothing when a piece is refused."""
        _refuse_direct_requests(monkeypatch)
        monkeypatch.setattr(fake_spiral_sdk, "fragment_row_budget", 12)

        rows = _read(20)

        assert _keys(rows) == _first_keys(20)
        assert key_planned_piece_rows(project.table_id) is None

    def test_a_refused_key_scan_raises_the_too_large_error(self, project, monkeypatch):
        """A refused key scan raises the too-large error.

        Every request of 9 rows or more is refused, key scans included, and so is every
        direct request: no route reads 20 rows.
        """
        _refuse_direct_requests(monkeypatch)
        monkeypatch.setattr(fake_spiral_sdk, "limited_row_budget", 8)

        with pytest.raises(ScanBudgetExceededError, match="limit=20") as raised:
            _read(20)

        assert isinstance(raised.value.__cause__, SpiralDBKeyPlannedReadError)


class TestTheFallbacksOtherFailures:
    """Failures of the fallback other than a budget refusal."""

    @pytest.mark.parametrize("failing", ["key scan", "piece"])
    def test_another_failure_is_raised_as_it_is_without_retry(
        self, project, monkeypatch, failing
    ):
        """Another failure is raised as it is without retry.

        Review finding: a service failure in the fallback is neither retried nor
        reported as a budget refusal.
        """
        _refuse_direct_requests(monkeypatch)
        scan = fake_spiral_sdk.FakeKeyedTable.scan
        calls: list[int] = []

        def failing_scan(self: Any, columns: Any = None, **kwargs: Any) -> Any:
            """Fail with a 503 the key scan or a closed-range piece, as ``failing`` says."""
            key_only = columns is not None and set(columns) <= set(self.key_columns)
            ranges = kwargs.get("key_ranges")
            piece = bool(ranges) and ranges[0].end is not None
            if (failing == "key scan" and key_only) or (failing == "piece" and piece):
                calls.append(1)
                raise fake_spiral_sdk.SpiralError("remote service returned status 503")
            return scan(self, columns, **kwargs)

        monkeypatch.setattr(fake_spiral_sdk.FakeKeyedTable, "scan", failing_scan)

        with pytest.raises(fake_spiral_sdk.SpiralError, match="status 503"):
            _read(20)
        assert calls == [1]


class TestTheKeyPlannedMark:
    """A read of the first rows neither sets nor obeys the key-planned mark."""

    def test_a_refused_read_of_the_first_rows_does_not_mark_the_table(
        self, project, budget
    ):
        """A refused read of the first rows does not mark the table."""
        _read(20)

        assert key_planned_piece_rows(project.table_id) is None

    def test_a_marked_table_reads_its_first_rows_directly(self, project, budget):
        """A marked table reads its first rows directly."""
        mark_key_planned(project.table_id)

        rows = _read(20)

        assert _keys(rows) == _first_keys(20)
        assert _key_scans() == []


class TestTheCapProbe:
    """The read one row past ``max_rows`` is a whole read, not a first-rows read."""

    @pytest.mark.parametrize("limit", [5, 6])
    def test_a_cap_probe_obeys_the_mark_whatever_the_limit(
        self, project, monkeypatch, limit
    ):
        """A read one row past ``max_rows`` is a whole read, also at ``limit=cap+1``.

        Review finding: with ``max_rows=4`` and ``limit=5`` the probe of 5 rows
        equalled the limit and was taken for a read of the first rows, so it ignored
        the table's key-planned mark; with ``limit=6`` it obeyed it.
        """
        mark_key_planned(project.table_id)
        whole: list[bool] = []
        scan_batches = SpiralDBTable.scan_batches

        def recording(self: Any, *args: Any, **kwargs: Any) -> Any:
            """Record whether each scan reads the whole table (the cap probe)."""
            whole.append(kwargs.get("limit_bounds_whole_read", False))
            return scan_batches(self, *args, **kwargs)

        monkeypatch.setattr(SpiralDBTable, "scan_batches", recording)

        with pytest.raises(SpiralDBTooManyRowsError):
            _source(limit=limit, max_rows=4).as_table()
        assert whole == [True]
        assert _key_scans() != []


class TestTheSource:
    """``SpiralDBTableSource`` over a first-rows read: rows, preview, identity, errors."""

    def test_as_table_with_a_limit(self, project, budget):
        """``as_table`` with a limit."""
        table = _source(limit=20).as_table()

        assert _keys(table) == _first_keys(20)

    def test_a_refused_read_is_the_sources_too_large_error(self, project, monkeypatch):
        """A refused read is the source's too-large error.

        The connector's internal refusal reaches the caller as the source's own error,
        naming the source, with SpiralDB's refusal kept as its cause.
        """
        _refuse_direct_requests(monkeypatch)
        monkeypatch.setattr(fake_spiral_sdk, "limited_row_budget", 8)
        source = _source(limit=20)

        with pytest.raises(SpiralDBScanTooLargeError, match="limit=20") as raised:
            source.as_table()
        assert raised.value.source is source
        assert isinstance(raised.value.__cause__, SpiralDBKeyPlannedReadError)

    def test_head_shows_its_rows_when_the_count_is_refused(self, project, budget):
        """``head()`` shows its rows when the count is refused."""
        head = _source().head(20)

        assert _keys(head.as_table()) == _first_keys(20)
        assert head.description == "first 20 rows; row count not available"
        assert head.total_rows is None
        assert key_planned_piece_rows(project.table_id) is None

    def test_head_sorted_by_tags_when_the_count_is_refused(self, project, budget):
        """``head()`` sorted by tags when the count is refused."""
        head = _source().head(5, columns={"sort_by_tags": True})

        assert (
            head.description == "5 rows read, sorted by tags; row count not available"
        )

    def test_head_of_a_preview_without_rows_when_the_count_is_refused(
        self, project, budget, monkeypatch
    ):
        """``head()`` of a preview without rows when the count is refused."""
        monkeypatch.setattr(SpiralDBTableSource, "_preview_reads_rows", False)

        head = _source().head(5)

        assert head.description == "rows not read; row count not available"

    def test_head_counts_as_before_without_a_refusal(self, project):
        """``head()`` counts as before without a refusal."""
        head = _source().head(5)

        assert head.description == f"first 5 rows of about {_KEYS}"
        assert head.total_rows == _KEYS

    def test_another_failure_of_the_count_is_raised(self, project, monkeypatch):
        """Another failure of the count is raised."""

        def failing(self: Any, *args: Any, **kwargs: Any) -> Any:
            """Fail the row count with a 503."""
            raise fake_spiral_sdk.SpiralError("remote service returned status 503")

        monkeypatch.setattr(connector_module.SpiralDBTable, "count_rows", failing)

        with pytest.raises(fake_spiral_sdk.SpiralError, match="status 503"):
            _source().head(5)

    def test_the_limit_is_in_no_identity(self, project, budget):
        """The limit is in no identity."""
        limited = _source(limit=20)
        whole = _source()

        assert limited.source_id == whole.source_id
        assert limited.content_hash() == whole.content_hash()
        assert limited.pipeline_hash() == whole.pipeline_hash()
        limited_rows = limited.as_table(all_info=True)
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(fake_spiral_sdk, "limited_row_budget", None)
            whole_rows = whole.as_table(all_info=True)
        assert limited_rows.equals(whole_rows.slice(0, 20))

    def test_a_restricted_limited_read_keeps_its_route(self, project, monkeypatch):
        """A restricted limited read keeps its route.

        ``limit`` with ``where`` is unchanged: one scan, key planned after a refusal.
        """
        monkeypatch.setattr(fake_spiral_sdk, "fragment_row_budget", 6)

        table = _source(limit=5).where(group="b").as_table()

        assert _keys(table) == [("b", i) for i in range(5)]
        assert fake_spiral_sdk.scan_log[0].kwargs["where"] is not None


@pytest.fixture()
def tool() -> ModuleType:
    """The migration script as a module."""
    spec = importlib.util.spec_from_file_location("migrate_spiral_schemas", _SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_migration_scripts_first_rows_read(project, monkeypatch, tool):
    """The migration script's first-rows read."""
    with SpiralDBKeyedConnector(_PROJECT, "default") as connector:
        expected = tool.first_rows_digest(connector, "large")
    monkeypatch.setattr(fake_spiral_sdk, "limited_row_budget", 8)
    with SpiralDBKeyedConnector(_PROJECT, "default") as connector:
        found = tool.first_rows_digest(connector, "large")

    assert found == expected
    assert fake_spiral_sdk.planning_refusals
