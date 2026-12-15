"""A restricted SpiralDB read that plans no key range is bounded by ``max_scan_bytes``
(ITL-2259).

When nothing in a restriction fixes or bounds the table's leading key column, SpiralDB
has no key range to read: it scans the whole table and filters it. Before such a read
starts, the source checks SpiralDB's estimate of the planned scan (``Scan.splits()``)
against ``max_scan_bytes``: above it, ``SpiralDBScanTooLargeError``; with no estimate,
a ``SpiralDBScanEstimateWarning`` and the read goes on. Runs against the disk-backed
pyspiral fake, on synthetic data, with injected split estimates.
"""

from __future__ import annotations

import asyncio
import warnings
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pytest

from orcapod.errors import SpiralDBScanEstimateWarning
from orcapod.databases import SpiralDBKeyedConnector
from orcapod.databases.spiraldb_keyed.connector import ScanBudgetExceededError
from orcapod.sources import (
    SpiralDBReadTooLargeError,
    SpiralDBScanTooLargeError,
    SpiralDBTableSource,
    SpiralDBTooManyRowsError,
)
from orcapod.types import Condition, col, cols
from tests.test_databases import fake_spiral_sdk

_PROJECT = "scan-bound-sample"

_MIB = 1024 * 1024
_HUGE = 6 * 1024 * _MIB
"""An estimate far above the default bound (6 GiB)."""


def _wide_table() -> pa.Table:
    """Return a keyed table ``(group, t, unit)`` with two data columns."""
    groups, times, units = [], [], []
    for group in ("A", "B", "C"):
        for t in range(4):
            for unit in range(5):
                groups.append(group)
                times.append(t)
                units.append(unit)
    return pa.table(
        {
            "group": groups,
            "t": pa.array(times, pa.int64()),
            "unit": pa.array(units, pa.int64()),
            "value": pa.array(range(len(units)), pa.int64()),
            "extra": pa.array([f"x{i}" for i in range(len(units))], pa.string()),
        }
    )


def _numbered_table() -> pa.Table:
    """Return a keyed table ``(n, kind)`` whose leading key column is an integer."""
    return pa.table(
        {
            "n": pa.array([n for n in range(6) for _ in range(2)], pa.int64()),
            "kind": ["a", "b"] * 6,
            "value": pa.array(range(12), pa.int64()),
        }
    )


@pytest.fixture()
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Provide a fake project with ``wide`` (key group, t, unit) and ``numbered``
    (key n, kind)."""
    monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 7)
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        project = fake_spiral_sdk.ExternalProject(_PROJECT)
        project.create_table(
            "default.wide",
            key_schema=pa.schema(
                [("group", pa.string()), ("t", pa.int64()), ("unit", pa.int64())]
            ),
        ).write(_wide_table())
        project.create_table(
            "default.numbered",
            key_schema=pa.schema([("n", pa.int64()), ("kind", pa.string())]),
        ).write(_numbered_table())
        fake_spiral_sdk.scan_log.clear()
        yield project
        fake_spiral_sdk.scan_log.clear()


@pytest.fixture()
def estimates(monkeypatch: pytest.MonkeyPatch):
    """Set the split estimates the fake's planned scans report."""

    def set_estimates(*values: int | None) -> None:
        monkeypatch.setattr(fake_spiral_sdk, "split_estimates", list(values))

    return set_estimates


def _source(table: str = "wide", **kwargs: Any) -> SpiralDBTableSource:
    kwargs.setdefault("tag_only_columns", True)
    return SpiralDBTableSource(_PROJECT, table, **kwargs)


def _units(source: SpiralDBTableSource) -> list[tuple[str, int, int]]:
    table = source.as_table()
    groups = cast("list[str]", table["group"].to_pylist())
    times = cast("list[int]", table["t"].to_pylist())
    units = cast("list[int]", table["unit"].to_pylist())
    return sorted(zip(groups, times, units, strict=True))


def _ns(table: pa.Table) -> list[int]:
    return sorted(cast("list[int]", table["n"].to_pylist()))


_UNKEYED = [
    pytest.param(lambda s: s.where(unit=3), id="data-key-equality"),
    pytest.param(lambda s: s.where(col("t") >= 2), id="later-key-range"),
    pytest.param(
        lambda s: s.where(cols("t", "unit").is_in({(0, 3), (2, 1)})),
        id="tuples-without-the-leading-column",
    ),
    pytest.param(lambda s: s.where(col("value").is_in([1, 5, 9])), id="membership"),
]
"""Restrictions that fix and bound nothing on the leading key column ``group``."""


class TestRefusal:
    @pytest.mark.parametrize("restrict", _UNKEYED)
    def test_above_the_bound_is_refused_before_any_row_is_read(
        self, project, estimates, restrict
    ):
        estimates(_HUGE // 2, _HUGE // 2)
        source = restrict(_source())

        with pytest.raises(SpiralDBScanTooLargeError) as caught:
            source.as_table()

        message = str(caught.value)
        assert "'group'" in message
        assert f"{_HUGE:,} bytes" in message
        assert f"max_scan_bytes={512 * _MIB:,}" in message
        assert "max_scan_bytes=None" in message
        assert "col('group') == value" in message
        assert source.condition.text() in message
        # Planned, never read.
        assert fake_spiral_sdk.scan_log == []

    def test_the_error_is_a_read_too_large_error_naming_its_source(
        self, project, estimates
    ):
        """The refusal is a ``SpiralDBReadTooLargeError`` carrying the refused source,
        and not the row-count error (ITL-2267)."""
        estimates(_HUGE)
        source = _source().where(unit=3)
        with pytest.raises(SpiralDBReadTooLargeError) as caught:
            source.as_table()
        assert isinstance(caught.value, SpiralDBScanTooLargeError)
        assert not isinstance(caught.value, SpiralDBTooManyRowsError)
        assert isinstance(caught.value, ValueError)
        assert caught.value.source is source

    def test_the_real_size_of_the_scan_is_what_is_estimated(self, project):
        """The fake's default estimate is the bytes the scan would read."""
        source = _source(max_scan_bytes=100).where(unit=3)

        with pytest.raises(SpiralDBScanTooLargeError):
            source.as_table()

    @pytest.mark.parametrize(
        ("restrict", "expected"),
        [
            pytest.param(
                lambda s: s.where(kind="a"),
                "range (col('n') >= start, col('n') < stop)",
                id="integer-leading-key",
            ),
        ],
    )
    def test_a_range_is_offered_where_the_leading_key_takes_one(
        self, project, estimates, restrict, expected
    ):
        estimates(_HUGE)
        with pytest.raises(SpiralDBScanTooLargeError, match="'n'") as caught:
            restrict(_source("numbered")).as_table()
        assert expected in str(caught.value)

    def test_a_string_leading_key_is_offered_no_range(self, project, estimates):
        estimates(_HUGE)
        with pytest.raises(SpiralDBScanTooLargeError) as caught:
            _source().where(unit=3).as_table()
        remedy = str(caught.value).split("Nothing was read. ")[1]
        assert remedy.startswith("To read less, fix the leading key column 'group'")
        assert "range" not in remedy

    def test_every_read_path_is_refused(self, project, estimates):
        estimates(_HUGE)
        source = _source().where(unit=3)

        with pytest.raises(SpiralDBScanTooLargeError):
            list(source.iter_data())

        async def consume() -> None:
            async for _ in source.async_iter_data():
                pass

        with pytest.raises(SpiralDBScanTooLargeError):
            asyncio.run(consume())
        assert fake_spiral_sdk.scan_log == []


class TestNotRefused:
    @pytest.mark.parametrize("restrict", _UNKEYED)
    def test_below_the_bound_reads(self, project, estimates, restrict):
        estimates(10, 20)
        source = restrict(_source())
        expected = _units(restrict(_source(max_scan_bytes=None)))

        assert _units(source) == expected
        assert fake_spiral_sdk.scan_log[-1].splits_asked

    @pytest.mark.parametrize("restrict", _UNKEYED)
    def test_the_opt_out_reads_and_asks_for_no_estimate(
        self, project, estimates, restrict
    ):
        estimates(_HUGE)
        source = restrict(_source(max_scan_bytes=None))

        assert _units(source)
        assert not fake_spiral_sdk.scan_log[-1].splits_asked

    @pytest.mark.parametrize(
        "restrict",
        [
            pytest.param(lambda s: s.where(group="A"), id="equality"),
            pytest.param(
                lambda s: s.where(col("group").is_in(["A"])), id="one-value-membership"
            ),
            pytest.param(
                lambda s: s.where(col("group").is_in(["A", "C"])), id="membership"
            ),
            pytest.param(
                lambda s: s.where(cols("group", "unit").is_in({("A", 1), ("C", 2)})),
                id="tuples-with-the-leading-column",
            ),
            pytest.param(
                lambda s: s.where(group="A").where(cols("t", "unit").is_in({(0, 3)})),
                id="equality-then-tuples",
            ),
        ],
    )
    def test_a_ranged_plan_is_never_refused(self, project, estimates, restrict):
        estimates(_HUGE)
        source = restrict(_source())

        assert _units(source)
        scan = fake_spiral_sdk.scan_log[-1]
        assert scan.key_ranges is not None
        assert not scan.splits_asked

    @pytest.mark.parametrize(
        "restrict",
        [
            pytest.param(lambda s: s.where(group="B").where(unit=3), id="equality"),
            pytest.param(
                lambda s: s.where(col("group").is_in(["B", "C"])).where(unit=3),
                id="membership",
            ),
        ],
    )
    def test_a_named_leading_key_column_is_never_refused(
        self, project, estimates, restrict
    ):
        """With an equality, the planner plans no range, because a later key column
        has a condition after a gap (ITL-1775); the leading column is still named,
        so the read is not refused, and no estimate is asked for."""
        estimates(_HUGE)
        source = restrict(_source())

        rows = _units(source)

        assert rows and all(g >= "B" and u >= 3 for g, _, u in rows)
        assert not fake_spiral_sdk.scan_log[-1].splits_asked

    def test_a_named_leading_integer_key_with_a_gap_is_never_refused(
        self, project, estimates
    ):
        """An integer leading key bounded by a range: not refused, however the
        planner reads it."""
        estimates(_HUGE)
        table = _source("numbered").where(col("n") >= 4).where(kind="a").as_table()

        assert _ns(table) == [4, 5]
        assert not fake_spiral_sdk.scan_log[-1].splits_asked

    def test_a_ranged_plan_on_an_integer_key(self, project, estimates):
        estimates(_HUGE)
        table = _source("numbered").where(col("n") >= 4).as_table()

        assert _ns(table) == [4, 4, 5, 5]
        assert not fake_spiral_sdk.scan_log[-1].splits_asked

    def test_an_unrestricted_read_is_not_checked(self, project, estimates):
        estimates(_HUGE)
        table = _source().as_table()

        assert table.num_rows == 60
        assert not fake_spiral_sdk.scan_log[-1].splits_asked

    def test_head_is_not_checked(self, project, estimates):
        estimates(_HUGE)
        source = _source().where(unit=3)

        shown = source.head(2)

        assert len(shown.as_table()) == 2
        assert not fake_spiral_sdk.scan_log[-1].splits_asked

    def test_no_estimate_warns_and_reads(self, project, estimates):
        estimates(10, None)
        source = _source().where(unit=3)

        with pytest.warns(SpiralDBScanEstimateWarning, match="'group'") as caught:
            rows = _units(source)

        assert len(caught) == 1
        assert "col('group') == value" in str(caught[0].message)
        assert rows == [(g, t, 3) for g in "ABC" for t in range(4)]

    def test_no_estimate_with_the_opt_out_does_not_warn(self, project, estimates):
        estimates(None)
        with warnings.catch_warnings():
            warnings.simplefilter("error", SpiralDBScanEstimateWarning)
            assert _units(_source(max_scan_bytes=None).where(unit=3))


class TestOption:
    def test_kept_by_where_and_saved_in_the_config(self, project, estimates):
        source = _source(max_scan_bytes=1_000).where(unit=3)

        config = source.to_config()
        assert config["max_scan_bytes"] == 1_000
        loaded = SpiralDBTableSource.from_config(config)
        estimates(2_000)
        with pytest.raises(SpiralDBScanTooLargeError, match="max_scan_bytes=1,000"):
            loaded.as_table()
        with pytest.raises(SpiralDBScanTooLargeError, match="max_scan_bytes=1,000"):
            source.as_table()

    def test_the_opt_out_is_saved(self, project, estimates):
        source = _source(max_scan_bytes=None).where(unit=3)
        loaded = SpiralDBTableSource.from_config(source.to_config())
        estimates(_HUGE)

        assert loaded.to_config()["max_scan_bytes"] is None
        assert _units(loaded) == _units(source)

    def test_the_default_is_saved_and_a_config_without_it_loads_the_default(
        self, project
    ):
        source = _source().where(unit=3)
        config = source.to_config()

        assert config["max_scan_bytes"] == 512 * _MIB
        del config["max_scan_bytes"]
        assert (
            SpiralDBTableSource.from_config(config).to_config()["max_scan_bytes"]
            == 512 * _MIB
        )

    def test_not_part_of_the_identity(self, project):
        hashes = {
            (
                restricted.content_hash().to_string(),
                restricted.pipeline_hash().to_string(),
                restricted.source_id,
            )
            for restricted in (
                _source(max_scan_bytes=bound).where(unit=3)
                for bound in (None, 1, 512 * _MIB)
            )
        }
        assert len(hashes) == 1

    @pytest.mark.parametrize("bad", [0, -1, 1.5, True, "1"])
    def test_a_bound_that_is_not_a_positive_integer_is_refused(self, project, bad):
        with pytest.raises(ValueError, match="max_scan_bytes"):
            _source(max_scan_bytes=bad)


class TestProjection:
    """A projected read without the leading key column is still checked (review items
    on PR 769).

    The source always scans its key columns, so this is reached through the table's
    own ``scan_batches``: the bound check names the leading key column from the
    stored schema, not from the projected one.
    """

    def _scan(self, **kwargs: Any) -> pa.Table:
        with SpiralDBKeyedConnector(_PROJECT) as connector:
            table = connector.lookup_table("wide")
            return pa.Table.from_batches(
                list(
                    table.scan_batches(
                        where=Condition.of(unit=3), columns=["value"], **kwargs
                    )
                )
            )

    def test_below_the_bound_reads(self, project, estimates):
        estimates(1)
        read = self._scan(max_scan_bytes=512 * _MIB)
        assert read.column_names == ["value"]
        assert read.num_rows == 12

    def test_above_the_bound_names_the_leading_key(self, project, estimates):
        estimates(_HUGE)
        # The table is internal: its refusal is the connector's own error, which
        # the source raises as ``SpiralDBScanTooLargeError`` (ITL-2267).
        with pytest.raises(ScanBudgetExceededError, match="'group'"):
            self._scan(max_scan_bytes=512 * _MIB)

    def test_no_estimate_warns_and_reads(self, project, estimates):
        estimates(None)
        with pytest.warns(SpiralDBScanEstimateWarning, match="'group'"):
            read = self._scan(max_scan_bytes=512 * _MIB)
        assert read.num_rows == 12
