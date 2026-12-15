"""``SpiralDBTableSource.where()`` with several windows of one column (ITL-2245).

``col("t").in_ranges(rows, by="session", closed="left")``, or the same written as an or
(``|``) of ranges, keeps the rows whose ``t`` lies in one of its session's windows. When
``t`` is the key column after the ``by`` prefix, each window is one key range; otherwise
the scan filter takes covering bounds. An exact check always follows the read. Runs
against the disk-backed pyspiral fake, on synthetic data.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import random
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any, cast

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.databases import DeltaTableDatabase
from orcapod.databases.spiraldb_keyed import connector as connector_module
from orcapod.databases.spiraldb_keyed.key_planned import (
    forget_key_planned_tables,
    mark_key_planned,
)
from orcapod.errors import SpiralDBScanTooLargeError
from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
from orcapod.sources import SpiralDBTableSource
from orcapod.types import Condition, col, cols
from tests.test_databases import fake_spiral_sdk

_PROJECT = "range-sample"
_SESSIONS = ("s0", "s1", "s2", "s3")
_TIMES = 60
_UNITS = (1, 2)

_LAYOUTS = {
    "session-t-unit": ("session", "t", "unit"),
    "session-unit-t": ("session", "unit", "t"),
    "t-session-unit": ("t", "session", "unit"),
}
"""Key layouts: windows on the key column after the prefix, after a gap, and leading."""

_WINDOWS = [
    ("s0", 0, 5),
    ("s0", 10, 20),
    ("s0", 15, 25),  # overlaps the one before
    ("s0", 25, 27),  # touches the one before
    ("s1", 30, 31),
    ("s1", 50, 59),
    ("s2", 0, 60),
]
"""Windows by session; ``s3`` has none."""


def _table() -> pa.Table:
    """Return four sessions of 60 times and two units; ``v`` holds nulls."""
    sessions, times, units = [], [], []
    for session in _SESSIONS:
        for t in range(_TIMES):
            for unit in _UNITS:
                sessions.append(session)
                times.append(t)
                units.append(unit)
    n = len(times)
    return pa.table(
        {
            "session": sessions,
            "t": pa.array(times, pa.int64()),
            "unit": pa.array(units, pa.int64()),
            "v": pa.array([None if i % 7 == 3 else i for i in range(n)], pa.int64()),
            "label": [f"x{i % 5}" for i in range(n)],
        }
    )


_TABLE_IDS: dict[str, str] = {}
"""The fake's table id of each layout's table, set by the ``project`` fixture."""


def _name(layout: str) -> str:
    """Return the name of the table of ``layout``."""
    return "w_" + layout.replace("-", "_")


@pytest.fixture()
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Provide a fake project with one table per key layout, all holding ``_table()``."""
    monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 37)
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        project = fake_spiral_sdk.ExternalProject(_PROJECT)
        rows = _table()
        for layout, keys in _LAYOUTS.items():
            table = project.create_table(
                f"default.{_name(layout)}",
                key_schema=pa.schema([rows.schema.field(k) for k in keys]),
            )
            table.write(rows)
            _TABLE_IDS[layout] = table.table_id
        fake_spiral_sdk.scan_log.clear()
        fake_spiral_sdk.count_log.clear()
        yield project
        forget_key_planned_tables()
        fake_spiral_sdk.scan_log.clear()
        fake_spiral_sdk.count_log.clear()


def _source(layout: str = "session-t-unit", **kwargs: Any) -> SpiralDBTableSource:
    """Return a source over the table of ``layout``; session, t and unit are tags."""
    kwargs.setdefault("tag_only_columns", True)
    kwargs.setdefault("tag_columns", ["session", "t", "unit"])
    return SpiralDBTableSource(_PROJECT, _name(layout), **kwargs)


def _keys(table: pa.Table) -> list[tuple[str, int, int]]:
    """Return the ``(session, t, unit)`` keys of ``table``, sorted (never the read's
    own order: compare rows, not scan order)."""
    return sorted(
        zip(
            cast("list[str]", table["session"].to_pylist()),
            cast("list[int]", table["t"].to_pylist()),
            cast("list[int]", table["unit"].to_pylist()),
            strict=True,
        )
    )


def _expected(keep: Callable[[dict[str, Any]], bool]) -> list[tuple[str, int, int]]:
    """Return the sorted keys of the rows of ``_table()`` that ``keep`` admits."""
    return _keys(pa.Table.from_pylist([r for r in _table().to_pylist() if keep(r)]))


def _in_windows(
    windows: Iterable[tuple[Any, ...]], closed: str = "left", column: str = "t"
) -> Callable[[dict[str, Any]], bool]:
    """An independent evaluation of ``in_ranges`` by session."""
    held = list(windows)
    low_in = closed in ("left", "both")
    high_in = closed in ("both", "right")

    def keep(row: dict[str, Any]) -> bool:
        """Return whether a window of the row's session holds its value."""
        value = row[column]
        if value is None:
            return False
        return any(
            session == row["session"]
            and (low < value or (low_in and low == value))
            and (value < high or (high_in and high == value))
            for session, low, high in held
        )

    return keep


def _ranges(scan: Any) -> list[tuple[tuple[Any, ...], bool, tuple[Any, ...], bool]]:
    """Return a scan's key ranges as (start values, inclusive, end values, inclusive)."""
    assert scan.key_ranges is not None
    return [
        (
            tuple(v.value for v in r.start.values),
            r.start.inclusive,
            tuple(v.value for v in r.end.values),
            r.end.inclusive,
        )
        for r in scan.key_ranges
    ]


def _membership(closed: str = "left") -> Condition:
    """Return ``_WINDOWS`` as a membership by session."""
    return col("t").in_ranges(_WINDOWS, by="session", closed=closed)  # pyright: ignore[reportArgumentType]  # one of the four


# -----------------------------------------------------------------------------
# Semantics, in every key layout
# -----------------------------------------------------------------------------


@pytest.mark.parametrize("layout", list(_LAYOUTS))
class TestSemantics:
    """The rows read equal an independent evaluation, in every key layout."""

    @pytest.mark.parametrize("closed", ["left", "both", "right", "none"])
    def test_rows_are_the_windows_of_their_session(self, project, layout, closed):
        restricted = _source(layout).where(_membership(closed))
        assert _keys(restricted.as_table()) == _expected(_in_windows(_WINDOWS, closed))

    def test_the_or_spelling_reads_the_same_rows_and_condition(self, project, layout):
        written = None
        for session, low, high in _WINDOWS:
            window = (col("session") == session) & (col("t") >= low) & (col("t") < high)
            written = window if written is None else written | window
        assert written is not None
        by_or = _source(layout).where(written)
        by_membership = _source(layout).where(_membership())
        assert by_or.condition == by_membership.condition
        assert _keys(by_or.as_table()) == _keys(by_membership.as_table())

    def test_an_equality_on_by_excludes_windows(self, project, layout):
        restricted = _source(layout).where(_membership(), session="s1")
        assert _keys(restricted.as_table()) == _expected(
            lambda r: r["session"] == "s1" and _in_windows(_WINDOWS)(r)
        )

    def test_a_plain_range_clips_the_windows(self, project, layout):
        restricted = _source(layout).where(_membership(), col("t") >= 18, col("t") < 52)
        assert _keys(restricted.as_table()) == _expected(
            lambda r: 18 <= r["t"] < 52 and _in_windows(_WINDOWS)(r)
        )

    def test_two_memberships_on_one_column_intersect(self, project, layout):
        other = [("s0", 3, 12), ("s1", 0, 60), ("s2", 40, 45)]
        restricted = (
            _source(layout)
            .where(_membership())
            .where(col("t").in_ranges(other, by="session", closed="left"))
        )
        assert _keys(restricted.as_table()) == _expected(
            lambda r: _in_windows(_WINDOWS)(r) and _in_windows(other)(r)
        )

    def test_with_a_tuple_membership(self, project, layout):
        restricted = _source(layout).where(
            _membership(), cols("session", "unit").is_in({("s0", 2), ("s2", 1)})
        )
        assert _keys(restricted.as_table()) == _expected(
            lambda r: (
                (r["session"], r["unit"]) in {("s0", 2), ("s2", 1)}
                and _in_windows(_WINDOWS)(r)
            )
        )

    def test_two_by_columns(self, project, layout):
        rows = [("s0", 1, 0, 10), ("s0", 2, 20, 30), ("s2", 2, 5, 6)]
        restricted = _source(layout).where(
            col("t").in_ranges(rows, by=("session", "unit"), closed="left")
        )
        assert _keys(restricted.as_table()) == _expected(
            lambda r: any(
                (r["session"], r["unit"]) == (s, u) and lo <= r["t"] < hi
                for s, u, lo, hi in rows
            )
        )

    def test_a_data_column_range_with_nulls(self, project, layout):
        restricted = _source(layout).where(
            col("v").in_ranges([(0, 40), (100, 130)], closed="left")
        )
        assert _keys(restricted.as_table()) == _expected(
            lambda r: r["v"] is not None and (0 <= r["v"] < 40 or 100 <= r["v"] < 130)
        )

    def test_limit_keeps_the_first_matching_rows_in_key_order(self, project, layout):
        """The limit counts matching rows only, and a SpiralDB scan hands rows out in
        key order: the rows are the first five matching keys of the layout."""
        table = _source(layout, limit=5).where(_membership()).as_table()
        names = _LAYOUTS[layout]
        matching = [r for r in _table().to_pylist() if _in_windows(_WINDOWS)(r)]
        first = sorted(matching, key=lambda r: tuple(r[n] for n in names))[:5]
        assert _keys(table) == sorted((r["session"], r["t"], r["unit"]) for r in first)


# -----------------------------------------------------------------------------
# Several items: windows, prefixes, by columns and rows in several orders
# -----------------------------------------------------------------------------


@pytest.mark.parametrize("layout", list(_LAYOUTS))
@pytest.mark.parametrize("seed", [1, 2])
def test_row_and_by_order_never_count(project, layout, seed):
    rows = [("s0", 1, 0, 10), ("s0", 2, 20, 30), ("s2", 2, 5, 6), ("s1", 1, 40, 59)]
    shuffled = list(rows)
    random.Random(seed).shuffle(shuffled)
    swapped = [(u, s, lo, hi) for s, u, lo, hi in shuffled]
    base = _source(layout).where(
        col("t").in_ranges(rows, by=("session", "unit"), closed="left")
    )
    other = _source(layout).where(
        col("t").in_ranges(swapped, by=("unit", "session"), closed="left")
    )
    assert other.condition == base.condition
    assert other.to_config() == base.to_config()
    assert other.as_table(all_info=True).equals(base.as_table(all_info=True))


@pytest.mark.parametrize("reverse", [False, True], ids=["tags", "tags-reversed"])
@pytest.mark.parametrize("role", ["tag", "data-tag", "data"])
def test_the_ranged_column_in_every_role(project, role, reverse):
    tags = ["session", "unit"] if role == "data" else ["session", "t", "unit"]
    if reverse:
        tags.reverse()
    source = SpiralDBTableSource(
        _PROJECT,
        _name("session-t-unit"),
        tag_columns=tags,
        tag_only_columns=role != "data-tag",
    )
    restricted = source.where(_membership())

    def key(tag: Any, data: Any) -> tuple[Any, ...]:
        """Return the row's ``(session, t, unit)``."""
        row = {**tag.as_dict(), **data.as_dict()}
        return row["session"], row["t"], row["unit"]

    async def collect() -> list[tuple[Any, ...]]:
        return [key(t, d) async for t, d in restricted.async_iter_data()]

    sync = sorted(key(t, d) for t, d in restricted.iter_data())
    assert sync == _expected(_in_windows(_WINDOWS))
    assert sorted(asyncio.run(collect())) == sync


# -----------------------------------------------------------------------------
# Plans
# -----------------------------------------------------------------------------


class TestPlan:
    """The key ranges and filter a read sends (recorded by the fake)."""

    def test_one_key_range_per_prefix_and_window(self, project):
        _source().where(_membership()).as_table()
        assert _ranges(fake_spiral_sdk.scan_log[-1]) == [
            (("s0", 0), True, ("s0", 5), False),
            (("s0", 10), True, ("s0", 27), False),
            (("s1", 30), True, ("s1", 31), False),
            (("s1", 50), True, ("s1", 59), False),
            (("s2", 0), True, ("s2", 60), False),
        ]

    def test_closed_sets_the_inclusive_ends(self, project):
        _source().where(
            col("t").in_ranges([("s1", 30, 31)], by="session", closed="right")
        )
        _source().where(
            col("t").in_ranges(
                [("s1", 30, 31), ("s1", 40, 41)], by="session", closed="right"
            )
        ).as_table()
        assert _ranges(fake_spiral_sdk.scan_log[-1]) == [
            (("s1", 30), False, ("s1", 31), True),
            (("s1", 40), False, ("s1", 41), True),
        ]

    def test_windows_are_clipped_and_dropped(self, project):
        _source().where(_membership(), col("t") >= 12, col("t") <= 50).as_table()
        assert _ranges(fake_spiral_sdk.scan_log[-1]) == [
            (("s0", 12), True, ("s0", 27), False),
            (("s1", 30), True, ("s1", 31), False),
            (("s1", 50), True, ("s1", 50), True),
            (("s2", 12), True, ("s2", 50), True),
        ]

    def test_without_by_on_the_leading_key_column(self, project):
        restricted = _source("t-session-unit").where(
            col("t").in_ranges([(0, 3), (40, 42)], closed="left")
        )
        assert _keys(restricted.as_table()) == _expected(
            lambda r: 0 <= r["t"] < 3 or 40 <= r["t"] < 42
        )
        assert _ranges(fake_spiral_sdk.scan_log[-1]) == [
            ((0,), True, (3,), False),
            ((40,), True, (42,), False),
        ]

    @pytest.mark.parametrize("layout", ["session-unit-t", "t-session-unit"])
    def test_elsewhere_the_filter_takes_covering_bounds(self, project, layout):
        restricted = _source(layout).where(_membership())
        assert _keys(restricted.as_table()) == _expected(_in_windows(_WINDOWS))
        text = str(fake_spiral_sdk.scan_log[-1].filter)
        assert "t >= 0" in text and "t <= 60" in text

    def test_the_cap_joins_the_smallest_gaps_within_a_prefix(
        self, project, monkeypatch
    ):
        monkeypatch.setattr(connector_module, "_MAX_KEY_RANGES", 4)
        windows = [
            ("s0", 0, 2),
            ("s0", 4, 6),
            ("s0", 20, 22),
            ("s1", 7, 8),
            ("s1", 9, 10),
        ]
        restricted = _source().where(
            col("t").in_ranges(windows, by="session", closed="left")
        )
        assert _keys(restricted.as_table()) == _expected(_in_windows(windows))
        # Gaps: s0 2 and 14, s1 1; the s1 gap (1) is joined first, never s0 with s1.
        assert _ranges(fake_spiral_sdk.scan_log[-1]) == [
            (("s0", 0), True, ("s0", 2), False),
            (("s0", 4), True, ("s0", 6), False),
            (("s0", 20), True, ("s0", 22), False),
            (("s1", 7), True, ("s1", 10), False),
        ]

    def test_points_at_the_cap_keep_one_range_each(self, project, monkeypatch):
        monkeypatch.setattr(connector_module, "_MAX_KEY_RANGES", 2)
        restricted = _source().where(_membership())
        assert _keys(restricted.as_table()) == _expected(_in_windows(_WINDOWS))
        # Three sessions with windows: more points than the cap, one range per point.
        assert _ranges(fake_spiral_sdk.scan_log[-1]) == [
            (("s0", 0), True, ("s0", 27), False),
            (("s1", 30), True, ("s1", 59), False),
            (("s2", 0), True, ("s2", 60), False),
        ]

    def test_past_the_planning_work_limit_one_range_per_point(
        self, project, monkeypatch
    ):
        """The prefix (three sessions) fits the limit; its windows do not."""
        monkeypatch.setattr(connector_module, "_MAX_PLANNING_WORK", 4)
        monkeypatch.setattr(connector_module, "_PLANNING_WORK_PER_VALUE", 0)
        restricted = _source().where(_membership())
        assert _keys(restricted.as_table()) == _expected(_in_windows(_WINDOWS))
        assert _ranges(fake_spiral_sdk.scan_log[-1]) == [
            (("s0", 0), True, ("s0", 27), False),
            (("s1", 30), True, ("s1", 59), False),
            (("s2", 0), True, ("s2", 60), False),
        ]

    def test_past_the_planning_work_limit_without_by(self, project, monkeypatch):
        monkeypatch.setattr(connector_module, "_MAX_PLANNING_WORK", 1)
        monkeypatch.setattr(connector_module, "_PLANNING_WORK_PER_VALUE", 0)
        restricted = _source("t-session-unit", max_scan_bytes=1).where(
            col("t").in_ranges([(0, 3), (40, 42)], closed="left")
        )
        assert _keys(restricted.as_table()) == _expected(
            lambda r: 0 <= r["t"] < 3 or 40 <= r["t"] < 42
        )
        assert _ranges(fake_spiral_sdk.scan_log[-1]) == [((0,), True, (42,), False)]

    def test_a_prefix_past_the_limit_reads_exactly(self, project, monkeypatch):
        """No key range is planned at all: the rows are still exact."""
        monkeypatch.setattr(connector_module, "_MAX_PLANNING_WORK", 1)
        monkeypatch.setattr(connector_module, "_PLANNING_WORK_PER_VALUE", 0)
        restricted = _source().where(_membership())
        assert _keys(restricted.as_table()) == _expected(_in_windows(_WINDOWS))


# -----------------------------------------------------------------------------
# Exactness on a large synthetic keyed table
# -----------------------------------------------------------------------------


_BIG_SESSIONS = 20
_BIG_TIMES = 5_000
_BIG_WINDOWS = 500


def _big_windows() -> list[tuple[str, int, int]]:
    """Return 500 windows per session, some touching, with random gaps."""
    rng = random.Random(2245)
    windows = []
    for s in range(_BIG_SESSIONS):
        start = 0
        for _ in range(_BIG_WINDOWS):
            start += rng.choice([0, 0, 1, 2, 5, 9])  # some touching (gap 0)
            width = rng.randint(1, 8)
            windows.append((f"s{s:02d}", start, start + width))
            start += width
    return windows


@pytest.mark.parametrize("cap", [None, 50], ids=["cap-default", "cap-low"])
@pytest.mark.parametrize(
    "keys",
    [("session", "t", "unit"), ("session", "unit", "t"), ("t", "session", "unit")],
    ids=["session-t-unit", "session-unit-t", "t-session-unit"],
)
def test_exact_on_a_large_table(tmp_path, monkeypatch, keys, cap):
    """About 200k rows, 20 sessions of 500 windows each: the read equals an
    independent pyarrow evaluation of the windows, whatever the plan."""
    monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 8_192)
    if cap is not None:
        monkeypatch.setattr(connector_module, "_MAX_KEY_RANGES", cap)

    sessions = pa.array([f"s{s:02d}" for s in range(_BIG_SESSIONS)])
    times = pa.array(range(_BIG_TIMES), pa.int64())
    n = _BIG_SESSIONS * _BIG_TIMES * 2
    rows = pa.table(
        {
            "session": pc.take(
                sessions, pa.array([i // (_BIG_TIMES * 2) for i in range(n)])
            ),
            "t": pc.take(times, pa.array([(i // 2) % _BIG_TIMES for i in range(n)])),
            "unit": pa.array([i % 2 for i in range(n)], pa.int64()),
            "v": pa.array(range(n), pa.int64()),
        }
    )
    windows = _big_windows()
    # The independent evaluation: per session, a row is kept when a window holds t.
    # One flag per (session, time), set window by window, repeated for the two units
    # (rows are session-major, then time, then unit).
    in_window = np.zeros((_BIG_SESSIONS, _BIG_TIMES), dtype=bool)
    for session, low, high in windows:
        in_window[int(session[1:]), low:high] = True
    keep = np.repeat(in_window.reshape(-1), 2)
    wanted = sorted(
        zip(
            cast("list[int]", rows.filter(pa.array(keep))["v"].to_pylist()),
        )
    )
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        project = fake_spiral_sdk.ExternalProject(_PROJECT)
        project.create_table(
            "default.big", key_schema=pa.schema([rows.schema.field(k) for k in keys])
        ).write(rows)
        source = SpiralDBTableSource(
            _PROJECT, "big", tag_only_columns=True, tag_columns=list(keys)
        )
        got = source.where(
            col("t").in_ranges(windows, by="session", closed="left")
        ).as_table()
        assert sorted(zip(cast("list[int]", got["v"].to_pylist()))) == wanted
        fake_spiral_sdk.scan_log.clear()


# -----------------------------------------------------------------------------
# Sync and async, identity, saved jobs
# -----------------------------------------------------------------------------


def test_every_read_path_gives_the_same_rows(project):
    restricted = _source().where(_membership())

    def rows(pairs: Iterable[tuple[Any, Any]]) -> list[dict[str, Any]]:
        """Return each pair as one dict of every column."""
        return [
            {**t.as_dict(all_info=True), **d.as_dict(all_info=True)} for t, d in pairs
        ]

    async def collect() -> list[dict[str, Any]]:
        return rows([pair async for pair in restricted.async_iter_data()])

    sync = rows(restricted.iter_data())
    assert asyncio.run(collect()) == sync
    streamed = [
        row
        for stream in restricted.snapshot_batch_streams()
        for row in rows(stream.iter_data())
    ]
    assert sorted(map(json.dumps, map(_plain, streamed))) == sorted(
        map(json.dumps, map(_plain, sync))
    )
    assert _keys(restricted.as_table()) == _expected(_in_windows(_WINDOWS))


def _plain(row: dict[str, Any]) -> dict[str, Any]:
    """Return a row as sorted text, for comparing rows in any order."""
    return {k: str(v) for k, v in sorted(row.items())}


def test_identity_schema_and_rows_are_the_unrestricted_sources(project):
    source = _source(source_id="windows")
    restricted = source.where(_membership())
    assert restricted.content_hash() == source.content_hash()
    assert restricted.pipeline_hash() == source.pipeline_hash()
    assert restricted.source_id == source.source_id
    assert restricted.output_schema() == source.output_schema()
    every = {
        (r["session"], r["t"], r["unit"]): r
        for r in source.as_table(all_info=True).to_pylist()
    }
    for row in restricted.as_table(all_info=True).to_pylist():
        assert row == every[(row["session"], row["t"], row["unit"])]


def test_source_config_round_trip(project):
    restricted = _source().where(_membership("both"))
    loaded = SpiralDBTableSource.from_config(
        json.loads(json.dumps(restricted.to_config()))
    )
    assert loaded.condition == restricted.condition
    assert _keys(loaded.as_table()) == _keys(restricted.as_table())


def test_the_constructor_takes_the_or_spelling(project):
    written = ((col("t") >= 0) & (col("t") < 5)) | ((col("t") >= 10) & (col("t") < 12))
    built = _source("t-session-unit", where=written)
    assert built.condition == col("t").in_ranges([(0, 5), (10, 12)], closed="left")


@pytest.mark.parametrize("orchestrator", [None, AsyncPipelineOrchestrator])
def test_a_job_reports_and_reloads_the_restriction(project, tmp_path, orchestrator):
    @function_pod(output_keys="twice")
    def twice(v: int | None) -> int | None:
        return None if v is None else v * 2

    restricted = _source(source_id="windows").where(_membership())
    job = PipelineJob(name="windows", database=DeltaTableDatabase(tmp_path / "db"))
    with job:
        twice.pod(restricted, label="twice")
    summary = job.run(orchestrator=orchestrator() if orchestrator else None)

    assert summary.conditions == {"windows": _membership()}
    assert _keys(job.nodes["twice"].as_table()) == _expected(_in_windows(_WINDOWS))
    path = tmp_path / "job.json"
    job.save(path)
    loaded = PipelineJob.load(path, database=DeltaTableDatabase(tmp_path / "db"))
    loaded_source = loaded.nodes["windows"].bound_source
    assert isinstance(loaded_source, SpiralDBTableSource)
    assert loaded_source.condition == restricted.condition
    assert loaded.run(load_only=True).conditions == summary.conditions


# -----------------------------------------------------------------------------
# max_scan_bytes (ITL-2259)
# -----------------------------------------------------------------------------


class TestScanBound:
    """``max_scan_bytes`` applies only when no key range is planned (ITL-2259)."""

    def test_windows_on_the_leading_key_are_never_checked(self, project, monkeypatch):
        monkeypatch.setattr(fake_spiral_sdk, "split_estimates", [10**12])
        restricted = _source(max_scan_bytes=1).where(_membership())
        assert _keys(restricted.as_table()) == _expected(_in_windows(_WINDOWS))
        restricted = _source("t-session-unit", max_scan_bytes=1).where(
            col("t").in_ranges([(0, 3), (40, 42)], closed="left")
        )
        assert restricted.as_table().num_rows == 10 * len(_SESSIONS)

    def test_windows_leaving_the_leading_key_free_are_checked(
        self, project, monkeypatch
    ):
        monkeypatch.setattr(fake_spiral_sdk, "split_estimates", [10**12])
        with pytest.raises(SpiralDBScanTooLargeError):
            _source("t-session-unit", max_scan_bytes=1).where(_membership()).as_table()


# -----------------------------------------------------------------------------
# The key-planned path (ITL-2026)
# -----------------------------------------------------------------------------


class TestKeyPlanned:
    """A table read in key-planned pieces (ITL-2026) reads the same rows."""

    @pytest.mark.parametrize("layout", list(_LAYOUTS))
    def test_a_marked_table_reads_the_same_rows(self, project, layout):
        expected = _keys(_source(layout).where(_membership()).as_table())
        source = _source(layout)
        mark_key_planned(_TABLE_IDS[layout], piece_rows=8)
        assert _keys(source.where(_membership()).as_table()) == expected
        assert expected == _expected(_in_windows(_WINDOWS))

    @pytest.mark.parametrize("cap", [None, 1])
    def test_no_piece_spans_the_gap_between_two_windows(
        self, project, monkeypatch, cap
    ):
        if cap is not None:
            monkeypatch.setattr(connector_module, "_MAX_KEY_RANGES", cap)
        source = _source()
        mark_key_planned(_TABLE_IDS["session-t-unit"], piece_rows=64)
        fake_spiral_sdk.scan_log.clear()
        assert _keys(source.where(_membership()).as_table()) == _expected(
            _in_windows(_WINDOWS)
        )
        merged = {
            "s0": [(0, 5), (10, 27)],
            "s1": [(30, 31), (50, 59)],
            "s2": [(0, 60)],
        }
        pieces = [
            s for s in fake_spiral_sdk.scan_log if s.columns is None and s.key_ranges
        ]
        assert pieces
        for scan in pieces:
            for start, _, end, _ in _ranges(scan):
                assert start[0] == end[0]
                assert any(
                    lo <= start[1] and end[1] < hi for lo, hi in merged[start[0]]
                )

    def test_no_piece_spans_a_gap_between_two_prefix_points(self, project):
        """CodeRabbit (spec, 4.6): with key (session, unit, t) and unit fixed by a
        membership, two unit points share each session's windows; a piece must still
        stop at the next unit, or its key range would reach that unit's gap."""
        mark_key_planned(_TABLE_IDS["session-unit-t"], piece_rows=64)
        fake_spiral_sdk.scan_log.clear()
        windows = [("s0", 0, 10), ("s0", 20, 30)]
        restricted = _source("session-unit-t").where(
            col("t").in_ranges(windows, by="session", closed="left"),
            col("unit").is_in([1, 2]),
            # Clipped to the first window: unit 1's last matching key and unit 2's
            # first are in the same window, with unit 1's gap between them.
            col("t") < 10,
        )
        assert _keys(restricted.as_table()) == _expected(
            lambda r: r["t"] < 10 and _in_windows(windows)(r)
        )
        pieces = [
            s for s in fake_spiral_sdk.scan_log if s.columns is None and s.key_ranges
        ]
        assert pieces
        for scan in pieces:
            for start, _, end, _ in _ranges(scan):
                assert start[:2] == end[:2]
                assert any(lo <= start[2] and end[2] < hi for _, lo, hi in windows)

    def test_windows_on_a_later_key_column_stay_exact(self, project):
        windows = [("s0", 1, 2), ("s1", 2, 3)]
        source = _source()
        mark_key_planned(_TABLE_IDS["session-t-unit"], piece_rows=8)
        restricted = source.where(
            col("unit").in_ranges(windows, by="session", closed="left")
        )
        assert _keys(restricted.as_table()) == _expected(
            lambda r: (r["session"], r["unit"]) in {("s0", 1), ("s1", 2)}
        )


_BASE = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)


@pytest.mark.parametrize(
    ("arrow_type", "values", "windows", "ranged"),
    [
        pytest.param(
            pa.date32(),
            [dt.date(2026, 1, d) for d in range(1, 11)],
            [
                ("a", dt.date(2026, 1, 2), dt.date(2026, 1, 4)),
                ("a", dt.date(2026, 1, 8), dt.date(2026, 1, 9)),
            ],
            True,
            id="date32",
        ),
        *(
            pytest.param(
                pa.timestamp(unit, tz="UTC"),
                [_BASE + dt.timedelta(seconds=s) for s in range(1, 11)],
                [
                    (
                        "a",
                        _BASE + dt.timedelta(seconds=2),
                        _BASE + dt.timedelta(seconds=4),
                    ),
                    (
                        "a",
                        _BASE + dt.timedelta(seconds=8),
                        _BASE + dt.timedelta(seconds=9),
                    ),
                ],
                unit == "us",
                id=f"timestamp-{unit}",
            )
            for unit in ("us", "ns")
        ),
    ],
)
@pytest.mark.parametrize("keys", [("s", "t"), ("t", "s")], ids=["s-t", "t-s"])
def test_temporal_windows(tmp_path, arrow_type, values, windows, ranged, keys):
    """Dates and microsecond timestamps take key ranges after the prefix; other units
    (and a ranged column ahead of its prefix) take covering bounds. Rows are exact."""
    rows = pa.table(
        {
            "s": ["a"] * 9 + ["b"],
            "t": pa.array(values, arrow_type),
            "v": pa.array(range(10), pa.int64()),
        }
    )
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        project = fake_spiral_sdk.ExternalProject(_PROJECT)
        project.create_table(
            "default.temporal",
            key_schema=pa.schema([rows.schema.field(k) for k in keys]),
        ).write(rows)
        source = SpiralDBTableSource(_PROJECT, "temporal", tag_only_columns=True)
        got = source.where(col("t").in_ranges(windows, by="s", closed="left"))
        assert sorted(cast("list[int]", got.as_table()["v"].to_pylist())) == [1, 2, 7]
        scan = fake_spiral_sdk.scan_log[-1]
        if ranged and keys == ("s", "t"):
            assert scan.key_ranges is not None and len(scan.key_ranges) == 2
        else:
            assert "t >=" in str(scan.filter) and "t <=" in str(scan.filter)
        fake_spiral_sdk.scan_log.clear()


def test_a_negative_zero_or_beside_a_positive_zero_one_is_refused(tmp_path):
    """CodeRabbit (outside the diff): ``where(p, n)``, ``n`` the same or of ranges as
    ``p`` with ``s == -0.0``, is refused as ``where(n)`` is; it used to keep ``p``."""

    def windows(zero: float) -> Condition:
        return (col("s") == zero) & (col("t") >= 0) & (col("t") < 1) | (
            col("s") == zero
        ) & (col("t") >= 5) & (col("t") < 6)

    rows = pa.table(
        {
            "k": pa.array([1, 2], pa.int64()),
            "s": pa.array([0.0, 1.0]),
            "t": pa.array([0, 5], pa.int64()),
        }
    )
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        project = fake_spiral_sdk.ExternalProject(_PROJECT)
        project.create_table(
            "default.zeros", key_schema=pa.schema([rows.schema.field("k")])
        ).write(rows)
        source = SpiralDBTableSource(_PROJECT, "zeros", tag_only_columns=True)
        for args in ((windows(0.0), windows(-0.0)), (windows(-0.0),)):
            with pytest.raises(TypeError, match=r"no equality to -0\.0"):
                source.where(*args)
        assert source.where(windows(0.0)).condition == col("t").in_ranges(
            [(0.0, 0, 1), (0.0, 5, 6)], by="s", closed="left"
        )
