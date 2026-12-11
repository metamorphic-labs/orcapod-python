"""``SpiralDBTableSource.where()`` takes exact membership in a set of key tuples (ITL-2242).

``col(a).is_in(...) & col(b).is_in(...)`` keeps every combination of the two sets (their
cross product). ``cols(a, b).is_in(tuples)`` keeps only the rows whose ``(a, b)`` is one
of the tuples. SpiralDB prunes on the leading key prefix the tuples fix (one point range
per tuple); the rest of each tuple is checked exactly, in the scan or here. Runs against
the disk-backed pyspiral fake, on synthetic data.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import time
import tracemalloc
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.databases import DeltaTableDatabase
from orcapod.databases.spiraldb_keyed import connector as connector_module
from orcapod.pipeline.async_orchestrator import AsyncPipelineOrchestrator
from orcapod.sources import SpiralDBTableSource
from orcapod.types import Condition, col, cols
from orcapod.types.condition import Term
from tests.test_databases import fake_spiral_sdk

_PROJECT = "tuple-sample"

_WANTED = {("A", 5), ("A", 9), ("B", 12)}
"""The wanted ``(group, unit)`` tuples; their per-column cross product has 3 more."""

_CROSS_ONLY = {("A", 12), ("B", 5), ("B", 9)}
"""What ``group in {A, B} & unit in {5, 9, 12}`` also admits, and the tuples must not."""


def _pairs_table() -> pa.Table:
    """Return every ``(group, unit)`` of groups A to C and units 5, 9, 12, 20."""
    groups, units = [], []
    for group in ("A", "B", "C"):
        for unit in (5, 9, 12, 20):
            groups.append(group)
            units.append(unit)
    return pa.table(
        {
            "group": groups,
            "unit": pa.array(units, pa.int64()),
            "score": pa.array([float(u) / 2 for u in units], pa.float64()),
            "label": [f"{g}{u}" for g, u in zip(groups, units, strict=True)],
        }
    )


_TIMES = 50
"""Times per ``(group, unit)`` in the wide table."""


def _wide_table() -> pa.Table:
    """Return a keyed table ``(group, t, unit)``: a time between the group and the unit."""
    groups, times, units = [], [], []
    for group in ("A", "B", "C", "D"):
        for t in range(_TIMES):
            for unit in range(30):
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


@pytest.fixture()
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Provide a fake project with ``pairs`` (key group, unit) and ``wide``
    (key group, t, unit)."""
    monkeypatch.setattr(fake_spiral_sdk, "scan_batch_rows", 5)
    with fake_spiral_sdk.install(tmp_path / "spiral"):
        project = fake_spiral_sdk.ExternalProject(_PROJECT)
        project.create_table(
            "default.pairs",
            key_schema=pa.schema([("group", pa.string()), ("unit", pa.int64())]),
        ).write(_pairs_table())
        project.create_table(
            "default.wide",
            key_schema=pa.schema(
                [("group", pa.string()), ("t", pa.int64()), ("unit", pa.int64())]
            ),
        ).write(_wide_table())
        fake_spiral_sdk.scan_log.clear()
        yield project
        fake_spiral_sdk.scan_log.clear()


def _source(table: str = "pairs", **kwargs: Any) -> SpiralDBTableSource:
    kwargs.setdefault("tag_only_columns", True)
    return SpiralDBTableSource(_PROJECT, table, **kwargs)


def _pairs(source: SpiralDBTableSource) -> set[tuple[str, int]]:
    rows = source.as_table().select(["group", "unit"]).to_pylist()
    return {(row["group"], row["unit"]) for row in rows}


def _point_ranges(scan: Any) -> list[tuple[Any, ...]]:
    """Return the scan's key ranges as point prefixes (each range one point)."""
    assert scan.key_ranges is not None
    points = []
    for key_range in scan.key_ranges:
        assert key_range.start == key_range.end and key_range.start.inclusive
        points.append(tuple(v.value for v in key_range.start.values))
    return points


def _pushed(scan: Any) -> dict[str, set[Any]]:
    """Return the values each column's equalities take anywhere in the scan's filter
    (an OR of equalities is a membership); ``{}`` without a filter."""
    found: dict[str, set[Any]] = {}

    def walk(predicate: Any) -> None:
        for name, wanted, op in predicate.terms:
            if op == "==":
                found.setdefault(name, set()).add(wanted.value)
        for left, right in predicate.disjunctions:
            walk(left)
            walk(right)

    if scan.filter is not None:
        walk(scan.filter)
    return found


class TestCondition:
    """The condition: one requirement over several columns, held canonically."""

    def test_column_order_and_tuple_order_do_not_count(self):
        forward = cols("group", "unit").is_in(_WANTED)
        backward = cols("unit", "group").is_in([(u, g) for g, u in _WANTED])
        repeated = cols("group", "unit").is_in([*sorted(_WANTED), ("A", 5)])

        assert forward == backward == repeated
        assert hash(forward) == hash(backward) == hash(repeated)
        assert forward.to_config() == backward.to_config()
        assert forward.text() == backward.text()
        assert forward.text() == "(group, unit) in [('A', 5), ('A', 9), ('B', 12)]"

    def test_text_summarizes_a_large_set_and_the_config_keeps_it_all(self):
        wanted = {("A", u) for u in range(50)}
        condition = cols("group", "unit").is_in(wanted)

        assert condition.text() == (
            "(group, unit) in [('A', 0), ('A', 1), ('A', 10), ... (50 tuples)]"
        )
        saved = condition.to_config()
        assert Condition.from_config(saved) == condition
        assert len(json.dumps(saved)) > 50 * len('["A", 0]')

    def test_rows_typed_as_lists_are_accepted(self):
        """A typed ``list[list[int]]`` passes the annotation (checked by basedpyright
        on this file) and gives the tuples' condition (CodeRabbit, PR 763)."""
        rows: list[list[int]] = [[1, 5], [2, 9]]

        assert cols("t", "unit").is_in(rows) == cols("t", "unit").is_in(
            {(1, 5), (2, 9)}
        )

    def test_it_differs_from_the_cross_product(self):
        cross = col("group").is_in(["A", "B"]) & col("unit").is_in([5, 9, 12])

        assert cols("group", "unit").is_in(_WANTED) != cross
        assert cols("group", "unit").is_in(_WANTED) != cols("group", "unit").is_in(
            _WANTED | {("C", 5)}
        )

    def test_config_round_trip(self):
        condition = cols("unit", "group").is_in(_WANTED_SWAPPED) & col("score").is_in(
            [2.5, 4.5]
        )

        saved = json.loads(json.dumps(condition.to_config()))

        assert Condition.from_config(saved) == condition
        assert condition.columns == frozenset({"group", "unit", "score"})

    @pytest.mark.parametrize(
        ("build", "error", "match"),
        [
            (lambda: cols("a", "b").is_in([]), ValueError, "at least one tuple"),
            (lambda: cols("a", "b").is_in([(1, None)]), ValueError, "None is refused"),
            (lambda: cols("a", "b").is_in([(1, 2, 3)]), ValueError, "2 values"),
            (
                lambda: cols("a", "b").is_in([1]),  # pyright: ignore[reportArgumentType]  # the refusal under test
                TypeError,
                "tuple of 2 values",
            ),
            (
                lambda: cols("a", "b").is_in("ab"),  # pyright: ignore[reportArgumentType]  # the refusal under test
                TypeError,
                "collection of tuples",
            ),
            (
                lambda: cols("a", "b").is_in([(1, 2), ("x", 3)]),
                TypeError,
                "of one type",
            ),
            (
                lambda: cols("a", "b").is_in([(1, {"x": 1})]),
                TypeError,
                r"column 'b': the value \{'x': 1\} is a dict",
            ),
            (lambda: cols("a").is_in([(1,)]), ValueError, "two or more"),
            (lambda: cols("a", "a"), ValueError, "each column once"),
            (lambda: cols("a", ""), ValueError, "not empty"),
        ],
    )
    def test_refusals(self, build, error, match):
        with pytest.raises(error, match=match):
            build()

    def test_filter_refuses_it(self):
        from orcapod.sources import DictSource

        stream = DictSource(
            [{"group": "A", "unit": 5, "score": 1.0}], tag_columns=["group", "unit"]
        )
        with pytest.raises(Exception, match="only by a SpiralDB table source"):
            stream.filter(cols("group", "unit").is_in(_WANTED)).as_table()


_WANTED_SWAPPED = {(u, g) for g, u in _WANTED}


class TestWholeKey:
    """Tuples over the whole key: exact point ranges, nothing compared later."""

    def test_only_the_tuples_are_read_never_the_cross_product(self, project):
        restricted = _source().where(cols("group", "unit").is_in(_WANTED))

        assert _pairs(restricted) == _WANTED
        assert not _pairs(restricted) & _CROSS_ONLY
        scan = fake_spiral_sdk.scan_log[-1]
        assert _point_ranges(scan) == [("A", 5), ("A", 9), ("B", 12)]
        assert scan.filter is None

    def test_the_cross_product_condition_admits_extra_rows(self, project):
        """The pitfall the tuple form avoids."""
        cross = _source().where(
            col("group").is_in(["A", "B"]), col("unit").is_in([5, 9, 12])
        )

        assert _pairs(cross) == _WANTED | _CROSS_ONLY

    @pytest.mark.parametrize(
        "condition",
        [
            cols("group", "unit").is_in(_WANTED),
            cols("unit", "group").is_in(_WANTED_SWAPPED),
            cols("group", "unit").is_in(sorted(_WANTED, reverse=True)),
        ],
        ids=["given", "columns-swapped", "tuples-reversed"],
    )
    def test_every_spelling_reads_the_same_rows(self, project, condition):
        restricted = _source().where(condition)

        assert _pairs(restricted) == _WANTED
        assert restricted.condition == Condition.of(
            cols("group", "unit").is_in(_WANTED)
        )

    def test_chaining_with_a_single_column_membership_intersects(self, project):
        restricted = (
            _source()
            .where(cols("group", "unit").is_in(_WANTED))
            .where(col("unit").is_in([5, 12, 20]))
        )

        assert _pairs(restricted) == {("A", 5), ("B", 12)}
        assert _point_ranges(fake_spiral_sdk.scan_log[-1]) == [("A", 5), ("B", 12)]

    def test_chaining_with_an_equality_intersects(self, project):
        restricted = _source().where(cols("group", "unit").is_in(_WANTED), group="A")

        assert _pairs(restricted) == {("A", 5), ("A", 9)}

    def test_a_disjoint_membership_reads_no_row(self, project):
        restricted = _source().where(
            cols("group", "unit").is_in(_WANTED), col("unit").is_in([20])
        )

        assert _pairs(restricted) == set()

    def test_a_conflicting_equality_is_still_refused(self, project):
        with pytest.raises(ValueError, match="already restricted"):
            _source().where(cols("group", "unit").is_in(_WANTED), group="A").where(
                group="B"
            )

    def test_identity_schema_and_rows_are_the_unrestricted_sources(self, project):
        source = _source(source_id="pairs", tag_only_columns=True)
        restricted = source.where(cols("group", "unit").is_in(_WANTED))

        assert restricted.content_hash() == source.content_hash()
        assert restricted.pipeline_hash() == source.pipeline_hash()
        assert restricted.source_id == source.source_id
        assert restricted.output_schema() == source.output_schema()
        every = {
            (row["group"], row["unit"]): row
            for row in source.as_table(all_info=True).to_pylist()
        }
        for row in restricted.as_table(all_info=True).to_pylist():
            assert row == every[(row["group"], row["unit"])]

    def test_limit_counts_matching_rows(self, project):
        restricted = _source(limit=2).where(cols("group", "unit").is_in(_WANTED))

        assert _pairs(restricted) == {("A", 5), ("A", 9)}

    def test_async_yields_the_rows_of_the_sync_read(self, project):
        restricted = _source().where(cols("group", "unit").is_in(_WANTED))

        async def collect() -> list[dict[str, Any]]:
            return [
                {**tag.as_dict(all_info=True), **data.as_dict(all_info=True)}
                async for tag, data in restricted.async_iter_data()
            ]

        sync = [
            {**tag.as_dict(all_info=True), **data.as_dict(all_info=True)}
            for tag, data in restricted.iter_data()
        ]
        assert asyncio.run(collect()) == sync
        assert {(row["group"], row["unit"]) for row in sync} == _WANTED


class TestKeyPrefixAndRest:
    """Key (group, t, unit): only group is a pushed prefix; unit is matched exactly."""

    @pytest.mark.parametrize(
        "wanted", [_WANTED, _WANTED | {("D", u) for u in range(30)}]
    )
    def test_the_prefix_is_pushed_and_the_rest_matched_after_the_read(
        self, project, wanted
    ):
        """The plan for a small set and a large one: point ranges on the key prefix,
        no scan filter, the whole tuple matched exactly after the read."""
        restricted = _source("wide").where(cols("group", "unit").is_in(wanted))

        table = restricted.as_table()
        found = {
            (g, u)
            for g, u in zip(
                table.column("group").to_pylist(),
                table.column("unit").to_pylist(),
                strict=True,
            )
        }
        assert found == wanted
        assert table.num_rows == len(wanted) * _TIMES
        scan = fake_spiral_sdk.scan_log[-1]
        assert _point_ranges(scan) == sorted({(g,) for g, _ in wanted})
        # No range narrows the prefixes: the units the tuples allow are pushed too.
        assert _pushed(scan) == {"unit": {u for _, u in wanted}}

    def test_one_range_per_distinct_prefix_on_the_longest_prefix(self, project):
        """Many tuples sharing a prefix give one range for it; a key column the
        tuples also fix (``t``) extends the prefix."""
        many = {("A", u) for u in range(30)} | {("B", 1)}
        _source("wide").where(cols("group", "unit").is_in(many)).as_table()
        assert _point_ranges(fake_spiral_sdk.scan_log[-1]) == [("A",), ("B",)]

        fixed = {("A", 3, 1), ("A", 3, 2), ("A", 4, 1), ("C", 0, 7)}
        table = (
            _source("wide").where(cols("group", "t", "unit").is_in(fixed)).as_table()
        )
        assert _point_ranges(fake_spiral_sdk.scan_log[-1]) == sorted(fixed)
        assert fake_spiral_sdk.scan_log[-1].filter is None
        assert table.num_rows == len(fixed)

    def test_a_large_set_is_matched_exactly_after_the_scan(
        self, project, monkeypatch: pytest.MonkeyPatch
    ):
        """Beyond the budget the tuples are compared here; rows read stay exact."""
        monkeypatch.setattr(connector_module, "_MAX_SCAN_COMPARISONS", 4)
        wanted = {("A", u) for u in range(0, 30, 3)} | {("C", 7), ("D", 29)}

        table = (
            _source("wide")
            .where(cols("unit", "group").is_in({(u, g) for g, u in wanted}))
            .as_table()
        )

        found = list(
            zip(
                table.column("group").to_pylist(),
                table.column("unit").to_pylist(),
                strict=True,
            )
        )
        assert set(found) == wanted
        assert len(found) == len(wanted) * _TIMES
        scan = fake_spiral_sdk.scan_log[-1]
        assert _point_ranges(scan) == [("A",), ("C",), ("D",)]
        assert scan.filter is None

    def test_limit_applies_after_the_exact_match(
        self, project, monkeypatch: pytest.MonkeyPatch
    ):
        monkeypatch.setattr(connector_module, "_MAX_SCAN_COMPARISONS", 4)

        table = (
            _source("wide", limit=7)
            .where(cols("group", "unit").is_in(_WANTED))
            .as_table()
        )

        assert table.num_rows == 7
        assert {
            (g, u)
            for g, u in zip(
                table.column("group").to_pylist(),
                table.column("unit").to_pylist(),
                strict=True,
            )
        } <= _WANTED

    def test_tuples_not_starting_the_key_are_matched_exactly(self, project):
        """No key prefix is fixed: no key range, still exact."""
        table = (
            _source("wide").where(cols("t", "unit").is_in({(0, 5), (3, 9)})).as_table()
        )

        assert sorted(
            zip(
                table.column("t").to_pylist(),
                table.column("unit").to_pylist(),
                strict=True,
            )
        ) == sorted([(0, 5), (3, 9)] * 4)
        assert fake_spiral_sdk.scan_log[-1].key_ranges is None


def _ranges(scan: Any) -> list[tuple[Any, Any]]:
    """Return each key range as ``(start values, inclusive), (end values, inclusive)``."""
    assert scan.key_ranges is not None
    return [
        (
            (tuple(v.value for v in r.start.values), r.start.inclusive),
            (tuple(v.value for v in r.end.values), r.end.inclusive),
        )
        for r in scan.key_ranges
    ]


class TestPlan:
    """The scan plan, pinned: key ranges, the scan's filter, rows transferred (the rows
    the scan hands out) and rows returned. The rest of each tuple is always compared
    after the read: an OR per tuple in the scan measured slower on a keyed table.

    Times are printed (``-s``) for the fake SDK only; they say nothing of SpiralDB.
    """

    @staticmethod
    def _run(condition: Any, *more: Any) -> tuple[Any, pa.Table, float]:
        start = time.perf_counter()
        table = _source("wide").where(condition, *more).as_table()
        seconds = time.perf_counter() - start
        return fake_spiral_sdk.scan_log[-1], table, seconds

    def test_a_few_tuples_on_one_prefix(self, project):
        scan, table, seconds = self._run(
            cols("group", "unit").is_in({("A", 5), ("A", 9)})
        )
        print(f"\nfew tuples, one prefix: {seconds:.3f} s")

        assert _point_ranges(scan) == [("A",)]
        assert _pushed(scan) == {"unit": {5, 9}}
        assert scan.range_rows == _TIMES * 30
        assert scan.rows_read == 2 * _TIMES
        assert table.num_rows == 2 * _TIMES

    def test_many_tuples_on_one_prefix(self, project):
        wanted = {("A", u) for u in range(0, 30, 2)}
        scan, table, seconds = self._run(cols("group", "unit").is_in(wanted))
        print(f"\nmany tuples, one prefix: {seconds:.3f} s")

        assert _point_ranges(scan) == [("A",)]
        assert _pushed(scan) == {"unit": set(range(0, 30, 2))}
        assert scan.rows_read == len(wanted) * _TIMES
        assert table.num_rows == len(wanted) * _TIMES

    def test_tuples_over_many_prefixes(self, project):
        wanted = {("A", 1), ("B", 2), ("C", 3), ("D", 4)}
        scan, table, seconds = self._run(cols("group", "unit").is_in(wanted))
        print(f"\ntuples over many prefixes: {seconds:.3f} s")

        assert _point_ranges(scan) == [("A",), ("B",), ("C",), ("D",)]
        # A superset: each group's rows of every wanted unit pass the filter, and
        # the exact match keeps one unit per group.
        assert _pushed(scan) == {"unit": {1, 2, 3, 4}}
        assert scan.rows_read == 4 * 4 * _TIMES
        assert table.num_rows == len(wanted) * _TIMES

    @pytest.mark.parametrize(
        ("bounds", "start_inclusive", "end_inclusive"),
        [
            ((col("t") >= 10, col("t") < 20), True, False),
            ((col("t") > 9, col("t") <= 19), False, True),
        ],
    )
    def test_a_range_on_the_next_key_column_is_folded_into_the_ranges(
        self, project, bounds, start_inclusive, end_inclusive
    ):
        wanted = {("A", 5), ("B", 9)}
        scan, table, seconds = self._run(cols("group", "unit").is_in(wanted), *bounds)
        print(f"\ntuples and a later-key range: {seconds:.3f} s")

        low, high = bounds[0].root.children[0].value, bounds[1].root.children[0].value
        assert _ranges(scan) == [
            ((("A", low), start_inclusive), (("A", high), end_inclusive)),
            ((("B", low), start_inclusive), (("B", high), end_inclusive)),
        ]
        # The ranges alone select the window: a filter alone would select it too
        # (rows_read), but not what the ranges cover (range_rows).
        assert scan.range_rows == 2 * 10 * 30
        assert scan.rows_read == 2 * 10 * 30
        # A narrowing range: nothing of the tuples is pushed beside it.
        assert _pushed(scan) == {}
        assert sorted(
            zip(
                table.column("group").to_pylist(),
                table.column("t").to_pylist(),
                table.column("unit").to_pylist(),
                strict=True,
            )
        ) == sorted((g, t, u) for g, u in wanted for t in range(10, 20))

    def test_a_range_with_a_gap_before_it_is_not_folded(self, project):
        """A range on a key column after the next one stays in the filter only."""
        scan, table, _ = self._run(
            cols("group", "unit").is_in({("A", 5)}), col("unit") >= 0
        )

        assert _point_ranges(scan) == [("A",)]
        assert table.num_rows == _TIMES

    def test_a_projection_scans_only_the_columns_needed(self, project):
        restricted = _source("wide").where(cols("group", "unit").is_in({("A", 5)}))

        fake_spiral_sdk.count_log.clear()
        table = restricted.projected_table(["value"])

        # The fake logs a scan of some columns only in count_log.
        scan = fake_spiral_sdk.count_log[-1]
        assert scan.columns is not None
        assert set(scan.columns) == {"group", "t", "unit", "value"}
        assert table is not None and table.num_rows == _TIMES
        assert _point_ranges(scan) == [("A",)]


class TestRefusals:
    """The rules of single-column membership hold for each tuple value."""

    @pytest.mark.parametrize(
        ("condition", "error", "match"),
        [
            (cols("group", "missing").is_in({("A", 1)}), ValueError, "does not have"),
            (cols("group", "unit").is_in({("A", "5")}), TypeError, "column 'unit'"),
            (cols("group", "unit").is_in({("A", 1.5)}), TypeError, "column 'unit'"),
            (cols("group", "score").is_in({("A", -0.0)}), TypeError, "-0.0"),
            (cols("group", "score").is_in({("A", float("nan"))}), TypeError, "nan"),
            (
                cols("group", "score").is_in([("A", 0.0), ("A", -0.0)]),
                TypeError,
                "-0.0",
            ),
            (~cols("group", "unit").is_in(_WANTED), TypeError, "where takes"),
            (
                cols("group", "unit").is_in(_WANTED) | col("unit").is_in([20]),
                TypeError,
                "where takes",
            ),
        ],
    )
    def test_refused_and_nothing_is_read(self, project, condition, error, match):
        with pytest.raises(error, match=match):
            _source().where(condition)
        assert fake_spiral_sdk.scan_log == []


def test_a_struct_value_is_refused_naming_its_column(project):
    """A dict (a struct value) is refused when the condition is built, naming the
    column and the type, before anything is read."""
    source = _source()
    with pytest.raises(TypeError, match=r"column 'group': the value .* is a dict"):
        source.where(cols("group", "unit").is_in([({"x": 1}, 5)]))
    assert fake_spiral_sdk.scan_log == []


class TestSaved:
    """A restriction to tuples is saved, loaded and reported like any other."""

    def test_source_config_round_trip(self, project):
        restricted = _source().where(cols("unit", "group").is_in(_WANTED_SWAPPED))

        config = json.loads(json.dumps(restricted.to_config()))
        loaded = SpiralDBTableSource.from_config(config)

        assert loaded.condition == restricted.condition
        assert _pairs(loaded) == _WANTED

    @pytest.mark.parametrize("orchestrator", [None, AsyncPipelineOrchestrator])
    def test_a_job_reports_and_reloads_the_restriction(
        self, project, tmp_path, orchestrator
    ):
        @function_pod(output_keys="half")
        def halve(score: float | None) -> float | None:
            return None if score is None else score / 2

        restricted = _source(source_id="pairs", tag_only_columns=True).where(
            cols("group", "unit").is_in(_WANTED)
        )
        job = PipelineJob(name="tuples", database=DeltaTableDatabase(tmp_path / "db"))
        with job:
            halve.pod(restricted, label="halve")

        summary = job.run(orchestrator=orchestrator() if orchestrator else None)

        assert summary.conditions == {"pairs": cols("group", "unit").is_in(_WANTED)}
        rows = job.nodes["halve"].as_table().select(["group", "unit"]).to_pylist()
        assert {(r["group"], r["unit"]) for r in rows} == _WANTED
        path = tmp_path / "job.json"
        job.save(path)
        loaded = PipelineJob.load(path, database=DeltaTableDatabase(tmp_path / "db"))
        loaded_source = loaded.nodes["pairs"].bound_source
        assert isinstance(loaded_source, SpiralDBTableSource)
        assert loaded_source.condition == restricted.condition
        assert loaded.run(load_only=True).conditions == summary.conditions


# -----------------------------------------------------------------------------
# Codex review of 476758d (ITL-2242): physical residual matching, the plan
# -----------------------------------------------------------------------------

_MIDNIGHT = dt.date(1970, 1, 1)


def _write(
    project: Any, name: str, rows: pa.Table, keys: list[str]
) -> SpiralDBTableSource:
    key_schema = pa.schema([rows.schema.field(key) for key in keys])
    project.create_table(f"default.{name}", key_schema=key_schema).write(rows)
    return SpiralDBTableSource(_PROJECT, name, tag_only_columns=True)


def _epoch(zone: str | None) -> dt.datetime:
    return dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc if zone else None)


# Each case: the stored type, the stored counts (the wanted value's first; the others
# on the same day or out of Python's range), the wanted value.
_TEMPORAL = [
    pytest.param(pa.date64(), [0, 3_600_000, 1], _MIDNIGHT, id="date64"),
    pytest.param(
        pa.date32(), [0, 2_147_483_647, -2_147_483_648], _MIDNIGHT, id="date32"
    ),
    *(
        pytest.param(
            pa.timestamp(unit, tz="UTC") if zone else pa.timestamp(unit),
            [0, 1, 2**62],
            _epoch(zone),
            id=f"timestamp-{unit}-{zone or 'naive'}",
        )
        for unit in ("s", "ms", "us", "ns")
        for zone in (None, "UTC")
    ),
]


def _temporal_source(project: Any, arrow_type: pa.DataType, counts: list[int]):
    storage = pa.int32() if arrow_type == pa.date32() else pa.int64()
    rows = pa.table(
        {
            "k": pa.array([1, 2, 3], pa.int64()),
            "tag": ["z", "z", "z"],
            "when": pa.array(counts, storage).view(arrow_type),
            "payload": pa.array([10, 20, 30], pa.int64()),
        }
    )
    return _write(project, "temporal", rows, ["k"])


def _payloads(source: SpiralDBTableSource) -> list[int]:
    return sorted(int(cast("int", v)) for v in source.as_table()["payload"].to_pylist())


def _async_payloads(source: SpiralDBTableSource) -> list[int]:
    async def collect() -> list[int]:
        return [
            int(cast("int", data.as_dict()["payload"]))
            async for _, data in source.async_iter_data()
        ]

    return sorted(asyncio.run(collect()))


class TestPhysicalResidual:
    """The rest of a tuple is matched on the stored values, as SpiralDB matches them:
    two counts of one day never compare equal, and a value outside Python's range is
    compared, never converted (Codex P1 items 1 and 2)."""

    @pytest.mark.parametrize(("arrow_type", "counts", "wanted"), _TEMPORAL)
    def test_a_non_prefix_temporal_tuple_column_matches_by_its_count(
        self, project, arrow_type, counts, wanted
    ):
        source = _temporal_source(project, arrow_type, counts)
        whole = cols("tag", "when").is_in([("z", wanted)])
        short = cols("tag", "payload").is_in([("z", 10), ("z", 20), ("z", 30)])

        singles = source.where(col("tag").is_in(["z"]), col("when").is_in([wanted]))
        assert _payloads(singles) == [10]
        for restricted in (
            source.where(whole),
            source.where(whole).where(short),
            source.where(short).where(whole),
            source.where(short, whole),
        ):
            assert _payloads(restricted) == [10]
            assert _async_payloads(restricted) == [10]
            loaded = SpiralDBTableSource.from_config(
                json.loads(json.dumps(restricted.to_config()))
            )
            assert _payloads(loaded) == [10]

    def test_date64_on_a_key_prefix_and_in_a_residual_agree(self, project):
        """The order of ``where()`` once moved the date from the residual check to
        the key range, and the rows changed with it."""
        rows = pa.table(
            {
                "a": ["X", "X"],
                "day": pa.array([0, 3_600_000], pa.int64()).view(pa.date64()),
                "tag": ["z", "z"],
                "id": pa.array([1, 2], pa.int64()),
                "payload": pa.array([10, 20], pa.int64()),
            }
        )
        source = _write(project, "days", rows, ["a", "day", "tag", "id"])
        short = cols("a", "payload").is_in([("X", 10), ("X", 20)])
        whole = cols("a", "day", "tag").is_in([("X", _MIDNIGHT, "z")])

        first = source.where(short).where(whole)
        for restricted in (first, source.where(whole).where(short)):
            assert _payloads(restricted) == [10]
            assert _async_payloads(restricted) == [10]
        loaded = SpiralDBTableSource.from_config(
            json.loads(json.dumps(first.to_config()))
        )
        assert _payloads(loaded) == [10]


def _ab_source(project: Any) -> SpiralDBTableSource:
    rows = pa.table(
        {
            "a": ["A", "A", "B", "B"],
            "b": pa.array([1, 2, 1, 2], pa.int64()),
            "payload": pa.array([10, 20, 30, 40], pa.int64()),
        }
    )
    return _write(project, "ab", rows, ["a", "b"])


class TestPlanUsesEveryCondition:
    """The plan takes every condition together, whatever their order (Codex P2
    item 3)."""

    def test_both_orders_give_the_narrowest_plan(self, project):
        source = _ab_source(project)
        first = cols("a", "payload").is_in([("A", 10), ("B", 40)])
        second = cols("b", "a").is_in([(2, "B")])

        for restricted in (
            source.where(first, second),
            source.where(second, first),
            source.where(first).where(second),
            source.where(second).where(first),
        ):
            assert _payloads(restricted) == [40]
            scan = fake_spiral_sdk.scan_log[-1]
            assert _point_ranges(scan) == [("B", 2)]
            assert scan.rows_read == 1

    @pytest.mark.parametrize("reverse", [False, True])
    def test_a_membership_fills_a_prefix_gap_before_a_tuple(self, project, reverse):
        conditions = [
            col("group").is_in(["A"]),
            cols("t", "unit").is_in({(3, 5), (9, 7)}),
        ]
        if reverse:
            conditions.reverse()
        table = _source("wide").where(*conditions).as_table()

        scan = fake_spiral_sdk.scan_log[-1]
        assert _point_ranges(scan) == [("A", 3, 5), ("A", 9, 7)]
        assert scan.filter is None
        assert sorted(
            zip(table["t"].to_pylist(), table["unit"].to_pylist(), strict=True)
        ) == [(3, 5), (9, 7)]

    @pytest.mark.parametrize(
        "fixed",
        [
            {"group": "A"},
            col("group") == "A",
            col("group").is_in(["A"]),
        ],
        ids=["where-keyword", "equality", "one-value-membership"],
    )
    @pytest.mark.parametrize("before", [True, False], ids=["before", "after"])
    def test_a_fixed_leading_key_column_heads_the_prefix_of_the_tuples(
        self, project, fixed, before
    ):
        """An equality (or a one-value membership) on the leading key column fixes it,
        so the tuples over the next key columns give full point ranges (ITL-2259)."""
        tuples = cols("t", "unit").is_in({(3, 5), (9, 7)})
        source = _source("wide")
        restricted = (
            source.where(fixed).where(tuples)
            if before
            else source.where(tuples).where(fixed)
        )
        table = restricted.as_table()

        scan = fake_spiral_sdk.scan_log[-1]
        assert _point_ranges(scan) == [("A", 3, 5), ("A", 9, 7)]
        assert scan.range_rows == 2
        assert sorted(
            zip(
                table["group"].to_pylist(),
                table["t"].to_pylist(),
                table["unit"].to_pylist(),
                strict=True,
            )
        ) == [("A", 3, 5), ("A", 9, 7)]

    def test_a_membership_on_the_next_key_column_gives_points(self, project):
        wanted = {("A", 5), ("B", 9)}
        table = (
            _source("wide")
            .where(cols("group", "unit").is_in(wanted))
            .where(col("t").is_in([1, 2, 30]), col("t") < 3)
            .as_table()
        )

        scan = fake_spiral_sdk.scan_log[-1]
        # t joins the prefix, and then the tuples fix unit: full key points.
        assert _point_ranges(scan) == [
            ("A", 1, 5),
            ("A", 2, 5),
            ("B", 1, 9),
            ("B", 2, 9),
        ]
        assert scan.range_rows == 4
        assert scan.filter is not None and _pushed(scan) == {}
        assert sorted(
            zip(
                table["group"].to_pylist(),
                table["t"].to_pylist(),
                table["unit"].to_pylist(),
                strict=True,
            )
        ) == sorted((g, t, u) for g, u in wanted for t in (1, 2))


class _Recorded(connector_module._TupleCheck):  # pyright: ignore[reportPrivateUsage]  # the test is about it
    made: list[tuple[str, ...]] = []

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        _Recorded.made.append(self.columns)


class TestResidualColumns:
    """The check after the read compares the rest of each tuple, and the prefix
    columns only where the rest differs between the prefixes read (Codex P2 item
    4)."""

    @pytest.mark.parametrize(
        ("wanted", "more", "compared"),
        [
            ({("A", 5), ("A", 9)}, {}, ("unit",)),
            ({("A", 5), ("B", 5)}, {}, ("unit",)),
            ({("A", 5), ("B", 9)}, {"group": "A"}, ("unit",)),
            ({("A", 5), ("B", 9)}, {}, ("group", "unit")),
        ],
        ids=["one-prefix", "same-rest", "equality-leaves-one", "rest-differs"],
    )
    def test_what_is_compared(
        self, project, monkeypatch: pytest.MonkeyPatch, wanted, more, compared
    ):
        monkeypatch.setattr(connector_module, "_TupleCheck", _Recorded)
        _Recorded.made = []

        table = (
            _source("wide")
            .where(cols("group", "unit").is_in(wanted), **more)
            .as_table()
        )

        assert _Recorded.made == [compared]
        expected = {(g, u) for g, u in wanted if more.get("group", g) == g}
        assert sorted(
            zip(table["group"].to_pylist(), table["unit"].to_pylist(), strict=True)
        ) == sorted((g, u) for g, u in expected for _ in range(_TIMES))


class TestFolding:
    """Chained restrictions keep folding the tightest bounds (Codex P2 item 5)."""

    @pytest.mark.parametrize(
        ("bounds", "low", "high"),
        [
            ((col("t") > 0, col("t") >= 0), ((0,), False), None),
            ((col("t") >= 0, col("t") > 0), ((0,), False), None),
            (
                (col("t") >= 5, col("t") >= 10, col("t") < 20, col("t") <= 30),
                ((10,), True),
                ((20,), False),
            ),
            ((col("t") <= 19, col("t") < 19), None, ((19,), False)),
        ],
        ids=["redundant-lower", "redundant-lower-reversed", "two-each-side", "upper"],
    )
    def test_tightest_bounds_fold(self, project, bounds, low, high):
        wanted = {("A", 5), ("B", 9)}
        restricted = _source("wide").where(cols("group", "unit").is_in(wanted))
        for bound in bounds:
            restricted = restricted.where(bound)
        table = restricted.as_table()

        scan = fake_spiral_sdk.scan_log[-1]
        expected = []
        for group in ("A", "B"):
            start = (((group, *low[0]), low[1])) if low else (((group,), True))
            end = (((group, *high[0]), high[1])) if high else (((group,), True))
            expected.append((start, end))
        assert _ranges(scan) == expected
        times = [t for t in range(_TIMES) if all(_holds(b, t) for b in bounds)]
        assert scan.range_rows == 2 * len(times) * 30
        assert sorted(
            zip(table["group"].to_pylist(), table["t"].to_pylist(), strict=True)
        ) == sorted((g, t) for g, _ in wanted for t in times)


def _holds(bound: Condition, value: int) -> bool:
    (term,) = bound.root.children
    assert isinstance(term, Term)
    limit = cast("int", term.value)
    return {
        "<": value < limit,
        "<=": value <= limit,
        ">": value > limit,
        ">=": value >= limit,
    }[term.operator]


def test_a_projection_scans_a_data_only_tuple_column(project):
    """A tuple column that is no key and not asked for is scanned for the check, then
    dropped (Codex P3 item 6)."""
    restricted = _source("wide").where(
        cols("group", "extra").is_in({("A", "x5"), ("A", "x36")})
    )

    fake_spiral_sdk.count_log.clear()
    table = restricted.projected_table(["value"])

    scan = fake_spiral_sdk.count_log[-1]
    assert scan.columns is not None and "extra" in scan.columns
    assert table is not None
    assert "extra" not in table.column_names
    assert table["value"].to_pylist() == [5, 36]


_LAYOUTS = {
    "key-first": ["group", "unit", "score", "label"],
    "key-last": ["label", "score", "unit", "group"],
}


@pytest.mark.parametrize("layout", sorted(_LAYOUTS))
@pytest.mark.parametrize("role", ["tags", "data-tags", "data"])
@pytest.mark.parametrize(
    "reverse", [False, True], ids=["tag-order", "tag-order-reversed"]
)
def test_residual_matching_in_every_role_layout_and_path(
    project, layout, role, reverse
):
    """Several items: the tuple columns as tags, data-tags or data, two table
    layouts, both tag orders, sync and async (Codex P3 item 6)."""
    rows = _pairs_table().select(_LAYOUTS[layout])
    name = f"pairs_{layout.replace('-', '_')}"
    project.create_table(
        f"default.{name}",
        key_schema=pa.schema([("group", pa.string()), ("unit", pa.int64())]),
    ).write(rows)
    tags = ["unit"] if role == "data" else ["group", "label"]
    if reverse:
        tags.reverse()
    source = SpiralDBTableSource(
        _PROJECT,
        name,
        tag_columns=tags,
        record_id_columns=["group", "unit"],
        tag_only_columns=role != "data-tags",
    )
    # The rest (label) differs between the two groups: compared with the group.
    restricted = source.where(
        cols("label", "group").is_in({("A5", "A"), ("B12", "B"), ("B5", "A")})
    )

    def pair(tag: Any, data: Any) -> tuple[Any, Any]:
        row = {**tag.as_dict(), **data.as_dict()}
        return row["group"], row["unit"]

    async def collect() -> list[tuple[Any, Any]]:
        return [pair(tag, data) async for tag, data in restricted.async_iter_data()]

    sync = [pair(tag, data) for tag, data in restricted.iter_data()]
    assert sorted(sync) == [("A", 5), ("B", 12)]
    assert sorted(asyncio.run(collect())) == sorted(sync)


def _wide_keys_source(project: Any, name: str) -> SpiralDBTableSource:
    rows = pa.table(
        {
            "a": pa.array([1, 2, 3, 700], pa.int64()),
            "b": pa.array([1, 700, 2, 3], pa.int64()),
            "payload": pa.array([0, 0, 5, 0], pa.int64()),
        }
    )
    return _write(project, name, rows, ["a", "b"])


class TestPlanningCost:
    """Planning a scan stays bounded however large two independent conditions are
    (CodeRabbit, PR 763)."""

    def test_a_large_product_is_never_built(self, project, monkeypatch):
        """``(a, payload)`` tuples over 600 values of ``a`` and ``b`` in 600 values:
        the 360,000 points of ``a`` times ``b`` exceed the budget, and are refused
        while they grow, never built first."""
        n = 600
        restricted = _wide_keys_source(project, "big_product").where(
            cols("a", "payload").is_in({(i, 0) for i in range(n)}),
            col("b").is_in(range(n)),
        )
        peaks: list[int] = []
        plan = connector_module._plan_tuples  # pyright: ignore[reportPrivateUsage]  # the test is about it

        def measured(*args: Any, **kwargs: Any) -> Any:
            tracemalloc.start()
            try:
                return plan(*args, **kwargs)
            finally:
                peaks.append(tracemalloc.get_traced_memory()[1])
                tracemalloc.stop()

        monkeypatch.setattr(connector_module, "_plan_tuples", measured)
        table = restricted.as_table()

        assert sorted(
            zip(table["a"].to_pylist(), table["b"].to_pylist(), strict=True)
        ) == [(1, 1)]
        scan = fake_spiral_sdk.scan_log[-1]
        # The prefix stops at a: one range per value of a, b bounded inside it.
        assert scan.key_ranges is not None and len(scan.key_ranges) == n
        # 360,000 two-value tuples take well over 20 MB; the bounded plan a fraction.
        assert peaks and max(peaks) < 4_000_000

    def test_values_shared_by_every_point_are_computed_once(self, project, monkeypatch):
        """``b``'s allowed values do not depend on the point of ``a``: they are
        filtered by the range on ``b`` once, not once per point."""
        n = 300
        restricted = _wide_keys_source(project, "shared_values").where(
            cols("a", "payload").is_in({(i, 0) for i in range(n)}),
            col("b").is_in(range(n)),
            col("b") >= 1,
        )
        calls = 0
        physical = connector_module._physical_key_value  # pyright: ignore[reportPrivateUsage]  # the test is about it

        def counted(*args: Any, **kwargs: Any) -> Any:
            nonlocal calls
            calls += 1
            return physical(*args, **kwargs)

        monkeypatch.setattr(connector_module, "_physical_key_value", counted)
        table = restricted.as_table()

        assert sorted(
            zip(table["a"].to_pylist(), table["b"].to_pylist(), strict=True)
        ) == [(1, 1)]
        # Each range of a covers b from 1 to n - 1 (the range and the membership).
        assert _ranges(fake_spiral_sdk.scan_log[-1]) == [
            (((a, 1), True), ((a, n - 1), True)) for a in range(n)
        ]
        # Linear in the conditions' sizes, never their product (n * n = 90,000).
        assert calls < 20 * n


def test_an_unfiltered_ranged_fake_scan_replays_its_ranges_once(project, monkeypatch):
    """The fake replays a scan's key ranges once when no filter runs (CodeRabbit,
    PR 763)."""
    calls = 0
    replay = fake_spiral_sdk._replay_key_ranges  # pyright: ignore[reportPrivateUsage]  # the test is about it

    def counted(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return replay(*args, **kwargs)

    monkeypatch.setattr(fake_spiral_sdk, "_replay_key_ranges", counted)
    table = (
        _source("wide")
        .where(col("group").is_in(["A"]), cols("t", "unit").is_in({(3, 5), (9, 7)}))
        .as_table()
    )

    scans = [s for s in fake_spiral_sdk.scan_log if s.key_ranges is not None]
    assert scans and all(s.filter is None for s in scans)
    assert calls == len(scans)
    assert table.num_rows == 2


def _planning_work(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Record every planning work counter a scan creates (``_PlanningWork``)."""
    made: list[Any] = []
    base = connector_module._PlanningWork  # pyright: ignore[reportPrivateUsage]  # the test is about it

    class Recorded(base):
        def __init__(self, limit: int) -> None:
            super().__init__(limit)
            made.append(self)

    monkeypatch.setattr(connector_module, "_PlanningWork", Recorded)
    return made


def _three_keys_source(
    project: Any, name: str, keys: list[str], rows: list[tuple[int, ...]]
) -> SpiralDBTableSource:
    """Return a source keyed by ``keys`` (int64) holding ``rows``, each followed by its
    payload, the row's position times ten."""
    arrays = [pa.array([row[i] for row in rows], pa.int64()) for i in range(len(keys))]
    arrays.append(pa.array([10 * i for i in range(len(rows))], pa.int64()))
    table = pa.Table.from_arrays(arrays, names=[*keys, "payload"])
    return _write(project, name, table, keys)


def _sorted_payloads(table: pa.Table) -> list[int]:
    """Return the table's payloads, sorted."""
    return sorted(cast("list[int]", table["payload"].to_pylist()))


def _planned(work: list[Any]) -> int:
    """Return the values the last scan's planning examined."""
    assert work
    return work[-1].spent


class TestPlanningWork:
    """Planning is linear in the conditions' sizes, counted in values examined, never
    quadratic in them (Codex round 2 and the coordinator, PR 763)."""

    def test_overlapping_tuple_prefixes_plan_in_linear_work(self, project, monkeypatch):
        """``(x, a)`` and ``(x, b)`` tuples sharing ``x``: every point of ``(x, a)``
        allows the same ``n`` values of ``b``. They are computed and bounded once, not
        copied and rescanned once per point (n * n = 400,000,000 values)."""
        n = 20_000
        source = _three_keys_source(
            project, "overlap", ["x", "a", "b"], [(0, 1, 1), (0, 2, n + 5), (1, 1, 1)]
        )
        work = _planning_work(monkeypatch)
        table = source.where(
            cols("x", "a").is_in([(0, i) for i in range(n)]),
            cols("x", "b").is_in([(0, i) for i in range(n)]),
        ).as_table()

        assert table["payload"].to_pylist() == [0]
        assert _planned(work) < 10 * n
        # Point ranges over (x, a), each with b bounded by the values allowed.
        ranges = _ranges(fake_spiral_sdk.scan_log[-1])
        assert len(ranges) == n
        assert ranges[0] == (((0, 0, 0), True), ((0, 0, n - 1), True))

    def test_leading_membership_and_a_large_tuple_set(self, project, monkeypatch):
        """Three values of the leading key ``v`` and 20,000 ``(a, b)`` tuples: the
        values of ``b`` each ``a`` allows are computed once per ``a``, not once per
        ``(v, a)``, and the plan keeps point ranges over ``(v, a)``."""
        tuples = [(a, b) for a in range(100) for b in range(200)]
        source = _three_keys_source(
            project,
            "leading_in",
            ["v", "a", "b"],
            [(1, 5, 7), (2, 5, 250), (4, 5, 7), (3, 99, 199), (2, 100, 0)],
        )
        work = _planning_work(monkeypatch)
        table = source.where(
            col("v").is_in({1, 2, 3}), cols("a", "b").is_in(tuples)
        ).as_table()

        assert _sorted_payloads(table) == [0, 30]
        assert _planned(work) < 4 * len(tuples)
        ranges = _ranges(fake_spiral_sdk.scan_log[-1])
        # 3 * 100 points of (v, a); 3 * 20,000 points of (v, a, b) pass the budget.
        assert ranges == [
            (((v, a, 0), True), ((v, a, 199), True))
            for v in (1, 2, 3)
            for a in range(100)
        ]

    def test_leading_equality_and_a_large_tuple_set(self, project, monkeypatch):
        """An equality on ``v`` with the same tuples: one point range per tuple."""
        tuples = [(a, b) for a in range(100) for b in range(200)]
        source = _three_keys_source(
            project,
            "leading_eq",
            ["v", "a", "b"],
            [(2, 5, 7), (2, 5, 250), (1, 5, 7), (2, 99, 199)],
        )
        work = _planning_work(monkeypatch)
        table = source.where(col("v") == 2, cols("a", "b").is_in(tuples)).as_table()

        assert _sorted_payloads(table) == [0, 30]
        assert _planned(work) < 4 * len(tuples)
        assert _point_ranges(fake_spiral_sdk.scan_log[-1]) == [
            (2, a, b) for a, b in tuples
        ]

    def test_two_constant_equalities_and_a_large_tuple_set(self, project, monkeypatch):
        """Equalities on two leading key columns and the tuples on the next two: one
        point range per tuple, in linear work."""
        tuples = [(a, b) for a in range(100) for b in range(200)]
        source = _three_keys_source(
            project,
            "two_equalities",
            ["p", "q", "a", "b"],
            [(1, 2, 5, 7), (1, 3, 5, 7), (1, 2, 5, 250), (1, 2, 99, 199)],
        )
        work = _planning_work(monkeypatch)
        table = source.where(
            col("p") == 1, col("q") == 2, cols("a", "b").is_in(tuples)
        ).as_table()

        assert _sorted_payloads(table) == [0, 30]
        assert _planned(work) < 4 * len(tuples)
        assert _point_ranges(fake_spiral_sdk.scan_log[-1]) == [
            (1, 2, a, b) for a, b in tuples
        ]

    def test_past_the_limit_the_bare_prefix_ranges_keep_the_rows(
        self, project, monkeypatch
    ):
        """Past the work limit the prefix stops and its ranges stay bare; the tuples
        are matched after the read, so the rows are those of the narrowed plan."""
        source = _three_keys_source(
            project,
            "work_limit",
            ["x", "a", "b"],
            [(0, 1, 3), (0, 2, 9), (0, 1, 9), (0, 3, 3), (1, 1, 3)],
        )

        def rows() -> list[int]:
            return _sorted_payloads(
                source.where(
                    cols("x", "a").is_in({(0, 1), (0, 2)}),
                    cols("x", "b").is_in({(0, 3), (0, 9)}),
                ).as_table()
            )

        narrowed = rows()
        assert _point_ranges(fake_spiral_sdk.scan_log[-1]) == [
            (0, 1, 3),
            (0, 1, 9),
            (0, 2, 3),
            (0, 2, 9),
        ]
        monkeypatch.setattr(connector_module, "_MAX_PLANNING_WORK", 1)
        monkeypatch.setattr(connector_module, "_PLANNING_WORK_PER_VALUE", 0)
        assert rows() == narrowed == [0, 10, 20]
        assert _ranges(fake_spiral_sdk.scan_log[-1]) == [(((0,), True), ((0,), True))]
