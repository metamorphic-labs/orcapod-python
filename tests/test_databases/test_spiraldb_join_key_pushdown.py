"""A job reads a keyed SpiralDB table joined with a small input only at that input's
key tuples (ITL-2256), and gives exactly what the whole read gives.

The pushdown is an execution detail: every test runs the same job twice, once as it is
and once with the pushdown turned off (``join_key_pushdown=False``), and compares every
node's sorted rows (a join promises no row order), the record ids, system tags and
source info tokens, the content and pipeline hashes, and every stored table. Runs
against the disk-backed pyspiral fake, on synthetic data.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.core.sources.spiraldb_table_source import DEFAULT_MAX_SCAN_BYTES
from orcapod.databases import InMemoryArrowDatabase
from orcapod.databases.spiraldb_keyed import connector as connector_module
from orcapod.errors import (
    InputValidationError,
    RowFailuresWarning,
    RowIdentifierError,
)
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.pipeline import key_demand
from orcapod.sources import (
    ArrowTableSource,
    DictSource,
    SpiralDBScanTooLargeError,
    SpiralDBTableSource,
    SpiralDBTooManyRowsError,
)
from orcapod.types import CacheMode, Condition, col, cols
from tests.test_databases import fake_spiral_sdk as fake

_GROUPS = ("A", "B", "C", "D")
_TIMES = 6
_UNITS = 25


def _wide_table() -> pa.Table:
    """A keyed table ``(group, t, unit)`` with two data columns."""
    rows = [
        {
            "group": group,
            "t": t,
            "unit": unit,
            "value": index,
            "label": f"{group}{t}-{unit}",
        }
        for index, (group, t, unit) in enumerate(
            (g, t, u) for g in _GROUPS for t in range(_TIMES) for u in range(_UNITS)
        )
    ]
    return pa.Table.from_pylist(
        rows,
        schema=pa.schema(
            [
                pa.field("group", pa.large_string(), False),
                pa.field("t", pa.int64(), False),
                pa.field("unit", pa.int64(), False),
                pa.field("value", pa.int64()),
                pa.field("label", pa.large_string()),
            ]
        ),
    )


_WIDE_ROWS = len(_GROUPS) * _TIMES * _UNITS


@pytest.fixture()
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """A fake project with ``wide`` keyed ``(group, t, unit)``, and ``units`` and
    ``counts`` keyed ``(unit, group)`` (the key columns in the other order)."""
    monkeypatch.setattr(connector_module, "_warned_unrecorded", set())
    monkeypatch.setattr(fake, "scan_batch_rows", 40)
    with fake.install(tmp_path / "spiral"):
        made = fake.ExternalProject("p")
        wide = _wide_table()
        units = wide.filter(
            pc.equal(wide.column("t"), pa.scalar(0, pa.int64()))
        ).drop_columns("t")
        made.create_table(
            "default.wide",
            key_schema=[wide.schema.field(n) for n in ("group", "t", "unit")],
        ).write(wide)
        made.create_table(
            "default.units",
            key_schema=[wide.schema.field(n) for n in ("unit", "group")],
        ).write(units)
        counts = units.select(["unit", "group", "value"]).rename_columns(
            ["unit", "group", "count"]
        )
        made.create_table(
            "default.counts",
            key_schema=[wide.schema.field(n) for n in ("unit", "group")],
        ).write(counts)
        fake.migrate(
            "p", {"wide": wide.schema, "units": units.schema, "counts": counts.schema}
        )
        fake.scan_log.clear()
        yield made
        fake.scan_log.clear()


# The small input: (group, unit) pairs, two data columns, tags in two orders.
_WANTED = [("A", 3), ("A", 17), ("C", 3), ("D", 24)]


def _small(tag_order: tuple[str, str], rows: list[tuple[str, int]] = _WANTED) -> Any:
    """Build the small join input in the requested tag order."""
    return DictSource(
        [
            {"group": g, "unit": u, "weight": float(u) / 2, "note": f"n{g}{u}"}
            for g, u in rows
        ],
        tag_columns=list(tag_order),
        source_id="small",
        tag_only_columns=True,
    )


@function_pod(output_keys=("score", "flag"))
def score(weight: float, note: str) -> tuple[float, bool]:
    """Compute two data columns for the small side of the join."""
    return weight * 3, note.endswith("3")


Steps = Callable[[Any], None]
"""Builds a job's steps over the small input."""


def _view(
    table: str = "wide",
    *,
    max_scan_bytes: int | None = DEFAULT_MAX_SCAN_BYTES,
    **source_args: Any,
) -> Steps:
    """The per-unit view: a function's results over the small input, joined with the
    keyed table (``where``, ``limit`` and the like given to the table source)."""

    def steps(small: Any) -> None:
        """Join the scoring pod's output to the configured source."""
        results: Any = score.pod(small, label="results")
        big = SpiralDBTableSource(
            "p",
            table,
            tag_only_columns=True,
            max_rows=source_args.get("max_rows"),
            max_scan_bytes=max_scan_bytes,
        )
        restrict = source_args.get("restrict")
        if restrict is not None:
            big = big.where(restrict)
        results.join(big, label="view")

    # An operator cache over a restricted source is refused (ITL-1219): no LOG.
    steps.log = "restrict" not in source_args  # pyright: ignore[reportFunctionMemberAccess]
    return steps


# Columns that hold a time or a random result id: equal in kind, never in value.
_UNREPEATABLE = {
    "__recorded_at",
    "__pod_ts",
    "__data_id",
    "__pipeline_record_id",
    "__pipeline_run_id",
    "_source_score",
    "_source_flag",
}


def _sorted_rows(table: pa.Table | None) -> list[tuple[Any, ...]]:
    """``table``'s sorted rows, with repeatable columns only."""
    assert table is not None
    kept = table.drop_columns([c for c in table.column_names if c in _UNREPEATABLE])
    # Compare temporal values at Arrow precision, including dates outside Python's range.
    for i, field in enumerate(kept.schema):
        if pa.types.is_date(field.type) or pa.types.is_timestamp(field.type):
            physical = pa.int32() if pa.types.is_date32(field.type) else pa.int64()
            kept = kept.set_column(i, field.name, kept.column(i).cast(physical))
    names = sorted(kept.column_names)
    return sorted(
        (tuple((n, _frozen(row[n])) for n in names) for row in kept.to_pylist()),
        key=repr,
    )


def _frozen(value: Any) -> Any:
    """Convert nested lists and dictionaries to comparable tuples."""
    if isinstance(value, list):
        return tuple(_frozen(v) for v in value)
    if isinstance(value, dict):
        return tuple(sorted((k, _frozen(v)) for k, v in value.items()))
    return value


def _schema(table: pa.Table) -> dict[str, pa.DataType]:
    """Return the types of the columns participating in row comparisons."""
    return {f.name: f.type for f in table.schema if f.name not in _UNREPEATABLE}


Route = Literal["sync", "async", "load_only", "node_run"]


def _run(
    steps: Steps,
    route: Route,
    pushdown: bool,
    tag_order: tuple[str, str],
    rows: list[tuple[str, int]],
    monkeypatch: pytest.MonkeyPatch,
) -> dict[str, Any]:
    """Run a job and capture its scans before materializing lazy node outputs.

    Args:
        steps: Callback that builds the job from the small input.
        route: Entry point used to run the job.
        pushdown: Whether to enable join-key pushdown.
        tag_order: Order of the small input's tag columns.
        rows: Key tuples for the small input.
        monkeypatch: Fixture used to disable planning for implicit orchestrators.

    Returns:
        The scans, run conditions, source configurations, node rows, schemas,
        hashes, and stored rows used for comparison between runs.
    """
    job = PipelineJob(name="j", database=InMemoryArrowDatabase())
    with job:
        steps(_small(tag_order, rows))
    log = InMemoryArrowDatabase()
    logged = getattr(steps, "log", True)
    if logged:
        job.nodes["view"].attach_databases(
            pipeline_database=log, cache_mode=CacheMode.LOG
        )
    fake.scan_log.clear()
    with monkeypatch.context() as m:
        if route == "sync":
            job.run(orchestrator=SyncPipelineOrchestrator(join_key_pushdown=pushdown))
        elif route == "async":
            job.run(orchestrator=AsyncPipelineOrchestrator(join_key_pushdown=pushdown))
        else:
            if not pushdown:
                # These routes take the default orchestrator: plan nothing.
                m.setattr(key_demand, "plan_key_pushdowns", lambda graph, held=(): {})
            if route == "load_only":
                # The function's results are stored first; the load-only run then
                # loads them and joins.
                job.nodes["results"].run()
                fake.scan_log.clear()
                job.run(load_only=True)
            else:
                job.nodes["view"].run()
    scans = list(fake.scan_log)
    labels = sorted(job.nodes)
    nodes = {label: job.nodes[label].as_table(all_info=True) for label in labels}
    database = job.database
    assert isinstance(database, InMemoryArrowDatabase)
    return {
        "scans": scans,
        "conditions": job.last_run.conditions if job.last_run is not None else None,
        "source_configs": {
            label: source.to_config()
            for label, node in job.nodes.items()
            if isinstance(node, SourceJobNode)
            and isinstance(source := node.bound_source, SpiralDBTableSource)
        },
        "rows": {label: _sorted_rows(t) for label, t in nodes.items()},
        "schemas": {label: _schema(t) for label, t in nodes.items()},
        "hashes": {
            label: (
                job.nodes[label].content_hash(),
                job.nodes[label].pipeline_hash(),
                job.nodes[label].keys(),
                job.nodes[label].output_schema(all_info=True),
            )
            for label in labels
        },
        "stored": {
            path: _sorted_rows(log.get_all_records(path))
            for path in sorted(log.list_table_paths())
        },
        "job_stored": {
            path: _sorted_rows(database.get_all_records(path))
            for path in sorted(database.list_table_paths())
        },
    }


def _compare(
    monkeypatch: pytest.MonkeyPatch,
    steps: Steps,
    route: Route,
    tag_order: tuple[str, str] = ("group", "unit"),
    rows: list[tuple[str, int]] = _WANTED,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Run the job with and without the pushdown; require the same results."""
    got = _run(steps, route, True, tag_order, rows, monkeypatch)
    expected = _run(steps, route, False, tag_order, rows, monkeypatch)
    assert got["rows"] == expected["rows"]
    assert got["schemas"] == expected["schemas"]
    assert got["hashes"] == expected["hashes"]
    assert got["conditions"] == expected["conditions"]
    assert got["source_configs"] == expected["source_configs"]
    assert got["stored"] == expected["stored"]
    if route != "load_only" and getattr(steps, "log", True):
        assert got["stored"], "the LOG node stores its rows"
    assert got["job_stored"] == expected["job_stored"]
    return got, expected


ROUTES: list[Route] = ["sync", "async", "load_only", "node_run"]
TAG_ORDERS = [("group", "unit"), ("unit", "group")]


def _expected_view(rows: list[tuple[str, int]]) -> int:
    """Count the joined rows over all times for the distinct requested pairs."""
    return len({r for r in rows}) * _TIMES


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("tag_order", TAG_ORDERS)
def test_a_join_reads_only_the_small_inputs_keys(
    project: Any,
    monkeypatch: pytest.MonkeyPatch,
    route: Route,
    tag_order: tuple[str, str],
) -> None:
    """Use only the demanded group and unit pairs to join the wide table."""
    got, expected = _compare(monkeypatch, _view(), route, tag_order)
    (scan,) = got["scans"]
    # The key is (group, t, unit): one point range per wanted group, the units
    # filtered in the scan, every pair of the two sets matched exactly here.
    groups = {g for g, _ in _WANTED}
    units = {u for _, u in _WANTED}
    assert scan.key_ranges is not None and len(scan.key_ranges) == len(groups)
    assert scan.range_rows == len(groups) * _TIMES * _UNITS
    assert scan.rows_read == len(groups) * _TIMES * len(units)
    assert [s.rows_read for s in expected["scans"]] == [_WIDE_ROWS]
    assert len(got["rows"]["view"]) == _expected_view(_WANTED)
    # Only the pairs wanted, never their cross product.
    pairs = {(dict(r)["group"], dict(r)["unit"]) for r in got["rows"]["view"]}
    assert pairs == set(_WANTED)


@pytest.mark.parametrize("route", ["sync", "async"])
@pytest.mark.parametrize("tag_order", TAG_ORDERS)
def test_a_table_keyed_by_the_join_keys_reads_exactly_the_wanted_rows(
    project: Any,
    monkeypatch: pytest.MonkeyPatch,
    route: Route,
    tag_order: tuple[str, str],
) -> None:
    # ``units`` is keyed (unit, group): both join keys form its whole key, in the
    # other order than the small input's tags.
    """Read one matching row for each demand when the join covers the primary key."""
    got, expected = _compare(monkeypatch, _view("units"), route, tag_order)
    (scan,) = got["scans"]
    assert scan.key_ranges is not None and len(scan.key_ranges) == len(_WANTED)
    assert scan.rows_read == len(_WANTED)
    assert [s.rows_read for s in expected["scans"]] == [len(_GROUPS) * _UNITS]
    assert len(got["rows"]["view"]) == len(_WANTED)


@pytest.mark.parametrize("route", ["sync", "async"])
@pytest.mark.parametrize("limit", ["MAX_KEY_TUPLES", "MAX_KEY_ROWS"])
def test_more_keys_than_the_threshold_read_the_table_whole(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: Route, limit: str
) -> None:
    """Fall back to the whole read when either pushdown threshold is exceeded."""
    monkeypatch.setattr(key_demand, limit, len(_WANTED) - 1)
    got, _ = _compare(monkeypatch, _view(), route)
    assert [(s.key_ranges, s.rows_read) for s in got["scans"]] == [(None, _WIDE_ROWS)]


@pytest.mark.parametrize("route", ["sync", "async"])
def test_keys_at_the_threshold_are_pushed(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: Route
) -> None:
    """Push demands that meet both inclusive thresholds."""
    monkeypatch.setattr(key_demand, "MAX_KEY_TUPLES", len(_WANTED))
    monkeypatch.setattr(key_demand, "MAX_KEY_ROWS", len(_WANTED))
    got, _ = _compare(monkeypatch, _view(), route)
    (scan,) = got["scans"]
    assert scan.key_ranges is not None


@pytest.mark.parametrize("route", ["sync", "async"])
def test_pushdown_preserves_the_sources_row_cap(project: Any, route: Route) -> None:
    """Keep the source's row cap in effect with either pushdown setting."""
    job = PipelineJob(name="capped", database=InMemoryArrowDatabase())
    with job:
        _view(max_rows=100)(_small(("group", "unit")))
    orchestrator_type = (
        SyncPipelineOrchestrator if route == "sync" else AsyncPipelineOrchestrator
    )
    for pushdown in (True, False):
        with pytest.raises(SpiralDBTooManyRowsError, match="max_rows=100"):
            job.run(orchestrator=orchestrator_type(join_key_pushdown=pushdown))


@pytest.mark.parametrize("route", ["sync", "async"])
def test_pushdown_does_not_bypass_the_sources_scan_budget(
    project: Any, route: Route
) -> None:
    """A leading join key cannot make an over-budget public restriction succeed."""
    orchestrator = (
        SyncPipelineOrchestrator if route == "sync" else AsyncPipelineOrchestrator
    )
    for pushdown in (True, False):
        job = PipelineJob(name="scan_budget", database=InMemoryArrowDatabase())
        with job:
            big = SpiralDBTableSource(
                "p", "wide", tag_only_columns=True, max_rows=None, max_scan_bytes=1
            ).where(col("t") < 3)
            _small(("group", "unit")).join(big, label="view")
        with pytest.raises(SpiralDBScanTooLargeError, match="max_scan_bytes=1"):
            job.run(orchestrator=orchestrator(join_key_pushdown=pushdown))
    assert fake.scan_log == []


@pytest.mark.parametrize("route", ["sync", "async"])
def test_pushdown_does_not_introduce_a_scan_budget(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: Route
) -> None:
    """A join on a nonleading column keeps an unrestricted read under a byte cap."""

    def steps(_small_input: Any) -> None:
        """Build a join on ``unit`` alone, leaving the source's leading key free."""
        other = DictSource([{"unit": 3, "note": "match"}], tag_columns=["unit"])
        big = SpiralDBTableSource(
            "p", "wide", tag_only_columns=True, max_rows=None, max_scan_bytes=1
        )
        other.join(big, label="view")

    got, _ = _compare(monkeypatch, steps, route)
    assert [scan.rows_read for scan in got["scans"]] == [_WIDE_ROWS]
    assert len(got["rows"]["view"]) == len(_GROUPS) * _TIMES


@pytest.mark.parametrize("route", ["sync", "async"])
@pytest.mark.parametrize("tag_order", TAG_ORDERS)
def test_the_sources_own_restriction_is_combined(
    project: Any,
    monkeypatch: pytest.MonkeyPatch,
    route: Route,
    tag_order: tuple[str, str],
) -> None:
    # The table's own where() keeps groups A and D and the first times: the join
    # sees its rows only, with or without the pushdown.
    """Intersect the pushed keys with the source's existing restriction."""
    restrict = col("group").is_in(["A", "D"]) & (col("t") < 3)
    got, expected = _compare(monkeypatch, _view(restrict=restrict), route, tag_order)
    (scan,) = got["scans"]
    (whole,) = expected["scans"]
    # The table's own restriction alone reads groups A and D at the first times.
    # With the join's keys, one range per wanted group narrowed by the time range
    # (ITL-2242 then filters no unit in the scan): never more rows.
    assert whole.rows_read == 2 * 3 * _UNITS
    assert scan.key_ranges is not None and len(scan.key_ranges) == 2
    assert scan.rows_read <= whole.rows_read
    pairs = {(dict(r)["group"], dict(r)["unit"]) for r in got["rows"]["view"]}
    assert pairs == {("A", 3), ("A", 17), ("D", 24)}
    assert len(got["rows"]["view"]) == 3 * 3


@pytest.mark.parametrize("route", ["sync", "async"])
def test_a_source_with_a_limit_is_read_as_before(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: Route
) -> None:
    """Apply the source's row limit before matching join keys."""

    def steps(small: Any) -> None:
        """Join the scoring results to a source with a row limit."""
        results: Any = score.pod(small, label="results")
        big = SpiralDBTableSource("p", "wide", tag_only_columns=True, limit=200)
        results.join(big, label="view")

    steps.log = False  # pyright: ignore[reportFunctionMemberAccess]  # a limit is a restriction
    got, _ = _compare(monkeypatch, steps, route)
    assert all(s.key_ranges is None for s in got["scans"])


@pytest.mark.parametrize("route", ["sync", "async"])
def test_a_source_with_another_successor_is_read_whole(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: Route
) -> None:
    """Keep the full read when another branch also consumes the source."""

    def steps(small: Any) -> None:
        """Use the keyed source in both a join and a tag projection."""
        results: Any = score.pod(small, label="results")
        big = SpiralDBTableSource("p", "wide", tag_only_columns=True, max_rows=None)
        results.join(big, label="view")
        big.select_tag_columns(["group"], label="groups")

    got, _ = _compare(monkeypatch, steps, route)
    assert [(s.key_ranges, s.rows_read) for s in got["scans"]] == [(None, _WIDE_ROWS)]


@pytest.mark.parametrize("route", ["sync", "async"])
def test_two_keyed_tables_joined_are_both_read_whole(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: Route
) -> None:
    """Read both keyed tables whole when neither supplies a small input."""

    def steps(small: Any) -> None:
        """Join two independently scanned keyed tables."""
        score.pod(small, label="results")
        wide = SpiralDBTableSource("p", "wide", tag_only_columns=True, max_rows=None)
        counts = SpiralDBTableSource(
            "p", "counts", tag_only_columns=True, max_rows=None
        )
        wide.join(counts, label="view")

    got, _ = _compare(monkeypatch, steps, route)
    assert sorted(s.rows_read for s in got["scans"]) == sorted(
        [_WIDE_ROWS, len(_GROUPS) * _UNITS]
    )
    assert all(s.key_ranges is None for s in got["scans"])


@pytest.mark.parametrize("route", ["sync", "async"])
def test_an_input_with_no_row_reads_the_table_whole(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: Route
) -> None:
    """Keep the full read when the other input supplies no keys."""

    def steps(small: Any) -> None:
        """Join the keyed source to a filter that produces no rows."""
        results: Any = score.pod(small, label="results")
        # No unit 99: the filter keeps no row of the small input.
        empty = results.filter(col("unit") == 99, label="none")
        big = SpiralDBTableSource("p", "wide", tag_only_columns=True, max_rows=None)
        empty.join(big, label="view")

    steps.log = False  # pyright: ignore[reportFunctionMemberAccess]  # nothing to store
    got, _ = _compare(monkeypatch, steps, route)
    assert got["rows"]["view"] == []
    assert [s.key_ranges for s in got["scans"]] == [None]


@pytest.mark.parametrize("route", ["sync", "async"])
def test_a_restricted_scan_with_no_matching_rows(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: Route
) -> None:
    """Keep the same empty join result when no pushed key exists in the table."""
    got, _ = _compare(
        monkeypatch,
        _view(restrict=col("t") < 3, max_scan_bytes=None),
        route,
        rows=[("Z", 3), ("Z", 17)],
    )
    assert got["rows"]["view"] == []
    (scan,) = got["scans"]
    assert scan.key_ranges is not None and scan.rows_read == 0


@pytest.mark.parametrize("route", ["sync", "async"])
def test_a_join_over_stored_results_of_another_job(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: Route
) -> None:
    """The per-unit view over another job's stored function results
    (``node.stored_source()``): the stored results are the small input."""
    database = InMemoryArrowDatabase()
    first = PipelineJob(name="first", database=database)
    with first:
        score.pod(_small(("unit", "group")), label="results")
    first.run()
    stored = first.nodes["results"].stored_source()

    def steps(small: Any) -> None:
        """Join the prior job's stored output to the keyed source."""
        big = SpiralDBTableSource("p", "wide", tag_only_columns=True, max_rows=None)
        stored.join(big, label="view")

    got, _ = _compare(monkeypatch, steps, route)
    (scan,) = got["scans"]
    assert scan.key_ranges is not None
    assert len(got["rows"]["view"]) == _expected_view(_WANTED)


def test_the_switch_is_an_orchestrator_argument(
    project: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Off on either orchestrator: the table is read whole (the comparisons above
    # turn it off the same way); on by default.
    """Check the default and the disabled behavior on both orchestrators."""
    assert SyncPipelineOrchestrator()._join_key_pushdown is True  # pyright: ignore[reportPrivateUsage]
    assert AsyncPipelineOrchestrator()._join_key_pushdown is True  # pyright: ignore[reportPrivateUsage]
    for route in ("sync", "async"):
        off = _run(_view(), route, False, ("group", "unit"), _WANTED, monkeypatch)
        assert [(s.key_ranges, s.rows_read) for s in off["scans"]] == [
            (None, _WIDE_ROWS)
        ]


@pytest.mark.parametrize("route", ["sync", "async"])
def test_the_source_nodes_own_output_is_its_whole_read(
    project: Any, route: Route
) -> None:
    """The source node's output in the run's result is the whole table, read when
    first read; the join alone received the restricted rows."""
    results: list[Any] = []

    class KeepingSync(SyncPipelineOrchestrator):
        """Capture the sync run result for inspection."""

        def run(self, graph: Any, **kwargs: Any) -> Any:  # pyright: ignore[reportImplicitOverride, reportIncompatibleMethodOverride]
            """Save and return the sync run result."""
            result = super().run(graph, **kwargs)
            results.append(result)
            return result

    class KeepingAsync(AsyncPipelineOrchestrator):
        """Capture the async run result for inspection."""

        async def run_async(self, graph: Any, **kwargs: Any) -> Any:  # pyright: ignore[reportImplicitOverride, reportIncompatibleMethodOverride]
            """Save and return the async run result."""
            result = await super().run_async(graph, **kwargs)
            results.append(result)
            return result

    outputs = []
    for pushdown in (True, False):
        job = PipelineJob(name="j", database=InMemoryArrowDatabase())
        with job:
            _view()(_small(("group", "unit")))
        fake.scan_log.clear()
        if route == "sync":
            job.run(orchestrator=KeepingSync(join_key_pushdown=pushdown))
        else:
            asyncio.run(
                job.run_async(orchestrator=KeepingAsync(join_key_pushdown=pushdown))
            )
        assert [s.key_ranges is not None for s in fake.scan_log] == [pushdown]
        result = results.pop()
        (source,) = [
            n
            for n in result.node_outputs
            if isinstance(n, SourceJobNode)
            and isinstance(n.bound_source, SpiralDBTableSource)
        ]
        whole = result.node_outputs[source].as_table(all_info=True)
        assert whole.num_rows == _WIDE_ROWS
        outputs.append(_sorted_rows(whole))
        assert [s.key_ranges is not None for s in fake.scan_log] == (
            [True, False] if pushdown else [False]
        )
    assert outputs[0] == outputs[1]


def _write_key_table(
    project: fake.ExternalProject, table: pa.Table, key: tuple[str, ...]
) -> None:
    """Publish a table used by the typed-key and record-ID tests."""
    project.create_table(
        "default.typed", key_schema=[table.schema.field(name) for name in key]
    ).write(table)
    fake.migrate("p", {"typed": table.schema})


@pytest.mark.parametrize("route", ["sync", "async"])
@pytest.mark.parametrize("multiple", [False, True], ids=["single", "three-data-tags"])
@pytest.mark.parametrize(
    ("arrow_type", "values"),
    [
        (pa.bool_(), [True, False]),
        (pa.large_binary(), [b"\x00", b"\xff"]),
        (pa.date32(), [-10, 20]),
        (pa.timestamp("us"), [-10, 20]),
        (pa.timestamp("us", tz="UTC"), [-10, 20]),
        (pa.timestamp("us", tz="America/New_York"), [-10, 20]),
    ],
    ids=["bool", "binary", "date", "naive", "utc", "new-york"],
)
def test_typed_join_keys_with_nulls_match_the_whole_read(
    project: fake.ExternalProject,
    monkeypatch: pytest.MonkeyPatch,
    route: Route,
    multiple: bool,
    arrow_type: pa.DataType,
    values: list[Any],
) -> None:
    """Match typed keys exactly and exclude null keys from the demand."""
    first, second = values
    table = pa.table(
        {
            "row_key": [1, 2, 3, 4, 5],
            "key": pa.array([first, second, first, second, second], arrow_type),
            "probe": ["A", "A", "B", "B", "A"],
            "unit": [1, 2, 1, 2, 1],
            "value": [10, 20, 30, 40, 50],
        }
    )
    primary = ("probe", "unit", "row_key") if multiple else ("row_key",)
    _write_key_table(project, table, primary)

    restrictions: list[Condition] = []
    where = SpiralDBTableSource.where

    def capture_where(
        source: SpiralDBTableSource, condition: Condition
    ) -> SpiralDBTableSource:
        """Record and apply the private condition passed to the source."""
        restrictions.append(condition)
        return where(source, condition)

    monkeypatch.setattr(SpiralDBTableSource, "where", capture_where)

    def steps(_small_input: Any) -> None:
        """Join typed keys, including a null, against the registered table."""
        tags = ["unit", "key", "probe"] if multiple else ["key"]
        small_table = pa.table(
            {
                "note": ["wanted", "null", "also wanted"],
                "unit": [1, 2, 2],
                "key": pa.array([first, None, second], arrow_type),
                "probe": ["A", "B", "B"],
                "weight": [0.5, 0.75, 1.0],
            }
        )
        if not multiple:
            small_table = small_table.slice(0, 2).select(["note", "key", "weight"])
        other = ArrowTableSource(
            small_table,
            tag_columns=tags,
            tag_only_columns=not multiple,
            source_id="typed_small",
        )
        big = SpiralDBTableSource(
            "p",
            "typed",
            max_rows=None,
            max_scan_bytes=None,
            tag_columns=["probe", "key", "unit"] if multiple else ["key"],
            tag_only_columns=True,
        )
        other.join(big, label="view")

    got, whole = _compare(monkeypatch, steps, route)
    expected_matches = 2
    assert len(got["rows"]["view"]) == expected_matches
    (scan,) = got["scans"]
    (full_scan,) = whole["scans"]
    if multiple:
        # The scan can return a superset of the requested tuples within these prefixes.
        assert scan.rows_read == 3
        keys = table.column("key")
        assert restrictions == [
            cols("probe", "unit", "key").is_in(
                [("A", 1, keys[0].as_py()), ("B", 2, keys[1].as_py())]
            )
        ]
    else:
        assert scan.rows_read == expected_matches
    assert full_scan.rows_read == table.num_rows
    assert (scan.key_ranges is not None) == multiple


@pytest.mark.parametrize("route", ["sync", "async"])
@pytest.mark.parametrize(
    ("arrow_type", "outside_python"),
    [(pa.date32(), 4_000_000), (pa.timestamp("us"), 320_000_000_000_000_000)],
    ids=["date", "timestamp"],
)
def test_a_temporal_key_outside_python_range_falls_back_to_the_whole_read(
    project: fake.ExternalProject,
    monkeypatch: pytest.MonkeyPatch,
    route: Route,
    arrow_type: pa.DataType,
    outside_python: int,
) -> None:
    """Use a whole read when a temporal demand cannot be represented in Python."""
    table = pa.table(
        {"row_key": [1, 2], "key": pa.array([0, 1], arrow_type), "value": [10, 20]}
    )
    _write_key_table(project, table, ("row_key",))

    def steps(_small_input: Any) -> None:
        """Build a join whose small input has an out-of-range temporal key."""
        other = ArrowTableSource(
            pa.table(
                {
                    "key": pa.array([0, outside_python], arrow_type),
                    "note": ["match", "outside"],
                }
            ),
            tag_columns=["key"],
            tag_only_columns=True,
            source_id="temporal_small",
        )
        big = SpiralDBTableSource(
            "p",
            "typed",
            max_rows=None,
            max_scan_bytes=None,
            tag_columns=["key"],
            tag_only_columns=True,
        )
        other.join(big, label="view")

    got, whole = _compare(monkeypatch, steps, route)
    assert len(got["rows"]["view"]) == 1
    assert (
        [(s.filter, s.rows_read) for s in got["scans"]]
        == [(s.filter, s.rows_read) for s in whole["scans"]]
        == [(None, table.num_rows)]
    )


@pytest.mark.parametrize("route", ["sync", "async"])
def test_mismatched_join_key_types_are_refused_with_or_without_pushdown(
    project: Any, route: Route
) -> None:
    """Raise the same validation error for mismatched Arrow key types."""
    orchestrator = (
        SyncPipelineOrchestrator if route == "sync" else AsyncPipelineOrchestrator
    )
    errors = []
    for pushdown in (True, False):
        job = PipelineJob(name="mismatched", database=InMemoryArrowDatabase())
        with pytest.raises(InputValidationError, match="unit") as failure:
            with job:
                other = ArrowTableSource(
                    pa.table(
                        {"unit": pa.array([1, 2], pa.int32()), "note": ["one", "two"]}
                    ),
                    tag_columns=["unit"],
                    tag_only_columns=True,
                )
                big = SpiralDBTableSource(
                    "p", "wide", tag_only_columns=True, max_rows=None
                )
                other.join(big, label="view")
            job.run(orchestrator=orchestrator(join_key_pushdown=pushdown))
        errors.append(str(failure.value))
    assert errors[0] == errors[1]


@pytest.mark.parametrize("route", ["sync", "async"])
@pytest.mark.parametrize(
    ("primary", "record_id_columns", "values", "message"),
    [
        (("row_key",), ("rid",), [7, 7], "key values must be unique"),
        (("row_key",), ("row_key", "rid"), [7, None], "null"),
        (
            ("key", "rid"),
            None,
            pa.array([0, 320_000_000_000_000_000], pa.timestamp("us")),
            "outside years 1 to 9999",
        ),
    ],
    ids=["duplicate-custom-id", "null-extra-id-column", "timestamp-primary-key"],
)
def test_the_join_does_not_skip_source_record_id_validation(
    project: fake.ExternalProject,
    route: Route,
    primary: tuple[str, ...],
    record_id_columns: tuple[str, ...] | None,
    values: list[int | None] | pa.Array[Any],
    message: str,
) -> None:
    """Raise the same error for invalid record IDs outside the demanded keys."""
    table = pa.table({"row_key": [1, 2], "rid": values, "key": ["wanted", "other"]})
    _write_key_table(project, table, primary)
    orchestrator = (
        SyncPipelineOrchestrator if route == "sync" else AsyncPipelineOrchestrator
    )
    errors = []
    for pushdown in (True, False):
        job = PipelineJob(name="invalid_ids", database=InMemoryArrowDatabase())
        with job:
            other = DictSource(
                [{"key": "wanted", "note": "match"}],
                tag_columns=["key"],
                tag_only_columns=True,
            )
            big = SpiralDBTableSource(
                "p",
                "typed",
                max_rows=None,
                tag_columns=["key"],
                tag_only_columns=True,
                record_id_columns=record_id_columns,
            )
            other.join(big, label="view")
        with pytest.raises(RowIdentifierError, match=message) as failure:
            job.run(orchestrator=orchestrator(join_key_pushdown=pushdown))
        errors.append(str(failure.value))
    assert errors[0] == errors[1]


@pytest.mark.parametrize("route", ["sync", "async"])
@pytest.mark.parametrize("record_id_columns", TAG_ORDERS)
def test_custom_record_id_columns_covering_the_primary_key_allow_pushdown(
    project: Any,
    monkeypatch: pytest.MonkeyPatch,
    route: Route,
    record_id_columns: tuple[str, str],
) -> None:
    """Allow pushdown when custom record IDs still cover the full primary key."""

    def steps(small: Any) -> None:
        """Join the small input to a source with custom record ID columns."""
        big = SpiralDBTableSource(
            "p",
            "units",
            max_rows=None,
            tag_only_columns=True,
            record_id_columns=record_id_columns,
        )
        small.join(big, label="view")

    got, whole = _compare(monkeypatch, steps, route)
    assert [s.rows_read for s in got["scans"]] == [len(_WANTED)]
    assert [s.rows_read for s in whole["scans"]] == [len(_GROUPS) * _UNITS]


@function_pod(output_keys=("score", "flag"))
def score_or_fail(weight: float, note: str) -> tuple[float, bool]:
    """Score the row unless its note identifies the test failure."""
    if note == "nA17":
        raise RuntimeError("the join's other input failed")
    return weight * 3, note.endswith("3")


@pytest.mark.parametrize("route", ["sync", "async"])
def test_a_failed_row_on_the_other_input_is_skipped_under_continue(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: Route
) -> None:
    """Join the successful rows when the other input has a failed row."""

    def steps(small: Any) -> None:
        """Join the keyed source to a pod with one failing input row."""
        results: Any = score_or_fail.pod(small, label="results")
        big = SpiralDBTableSource("p", "wide", tag_only_columns=True, max_rows=None)
        results.join(big, label="view")

    with pytest.warns(
        RowFailuresWarning, match="1 of 4 rows failed in node 'results'"
    ) as warnings:
        got, _ = _compare(monkeypatch, steps, route)
    assert len(warnings) == 2
    assert len(got["rows"]["view"]) == _expected_view(
        [pair for pair in _WANTED if pair != ("A", 17)]
    )


@pytest.mark.parametrize("route", ["sync", "async"])
def test_a_failure_on_the_other_input_is_raised_under_fail_fast(
    project: Any, route: Route
) -> None:
    """Propagate a failing input row under either fail-fast orchestrator."""
    for pushdown in (True, False):
        job = PipelineJob(name="failing_other", database=InMemoryArrowDatabase())
        with job:
            results: Any = score_or_fail.pod(_small(("group", "unit")), label="results")
            big = SpiralDBTableSource("p", "wide", tag_only_columns=True, max_rows=None)
            results.join(big, label="view")
        with pytest.raises(RuntimeError, match="the join's other input failed"):
            if route == "sync":
                job.run(
                    orchestrator=SyncPipelineOrchestrator(
                        error_policy="fail_fast", join_key_pushdown=pushdown
                    )
                )
            else:
                asyncio.run(
                    asyncio.wait_for(
                        job.run_async(
                            orchestrator=AsyncPipelineOrchestrator(
                                error_policy="fail_fast", join_key_pushdown=pushdown
                            )
                        ),
                        timeout=30,
                    )
                )


@pytest.mark.asyncio
@pytest.mark.parametrize("pushdown", [True, False])
async def test_the_async_run_can_be_cancelled_before_the_other_input_yields_keys(
    project: Any, pushdown: bool
) -> None:
    """Allow cancellation while the other input has produced no demand."""
    started = asyncio.Event()
    release = asyncio.Event()

    @function_pod(output_keys=("score", "flag"))
    async def waiting_score(weight: float, note: str) -> tuple[float, bool]:
        """Signal that scoring started and wait for the test to release it."""
        started.set()
        await release.wait()
        return weight * 3, note.endswith("3")

    job = PipelineJob(name="cancelled", database=InMemoryArrowDatabase())
    with job:
        results: Any = waiting_score.pod(_small(("group", "unit")), label="results")
        big = SpiralDBTableSource("p", "wide", tag_only_columns=True, max_rows=None)
        results.join(big, label="view")

    task = asyncio.create_task(
        job.run_async(
            orchestrator=AsyncPipelineOrchestrator(join_key_pushdown=pushdown)
        )
    )
    try:
        await asyncio.wait_for(started.wait(), timeout=30)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=30)
    assert job.last_run is None


@pytest.mark.parametrize(
    ("arrow_type", "pushed"),
    [
        (pa.int8(), True),
        (pa.uint64(), True),
        (pa.large_string(), True),
        (pa.string(), True),
        (pa.binary(), True),
        (pa.bool_(), True),
        (pa.date32(), True),
        (pa.timestamp("us", tz="UTC"), True),
        (pa.timestamp("ns", tz="UTC"), False),
        (pa.float64(), False),
        (pa.float32(), False),
        (pa.date64(), False),
        (pa.large_list(pa.int64()), False),
        (pa.struct([("a", pa.int64())]), False),
    ],
)
def test_only_exactly_matched_key_types_are_pushed(
    arrow_type: pa.DataType, pushed: bool
) -> None:
    """Admit only Arrow key types supported by exact pushdown."""
    assert key_demand.exact_key_type(arrow_type) is pushed


def test_key_tuples_leave_out_nulls_and_repeats_in_any_column_order() -> None:
    """Extract distinct, non-null tuples in the requested column order."""
    table = pa.table(
        {
            "unit": pa.array([3, 3, None, 17, 3], pa.int64()),
            "group": pa.array(["A", "A", "B", None, "C"], pa.large_string()),
            "x": [1.0, 2.0, 3.0, 4.0, 5.0],
        }
    )
    schema = pa.schema([("group", pa.large_string()), ("unit", pa.int64())])
    tuples = key_demand.key_tuples(table, ("group", "unit"), schema)
    assert tuples is not None and sorted(tuples) == [("A", 3), ("C", 3)]
    reordered = table.select(["x", "group", "unit"])
    again = key_demand.key_tuples(reordered, ("group", "unit"), schema)
    assert again is not None and sorted(again) == sorted(tuples)
    # Every row holds a null: nothing to push.
    nulls = table.filter(pc.is_null(table.column("group")))
    assert key_demand.key_tuples(nulls, ("group", "unit"), schema) is None
    # A key of another type than the source's: the join decides, as before.
    other = pa.schema([("group", pa.large_string()), ("unit", pa.int32())])
    assert key_demand.key_tuples(table, ("group", "unit"), other) is None


def test_a_key_restricted_read_joins_the_scans_small_batches(project: Any) -> None:
    """The scan gives one batch per key range; the restricted copy hands them on as
    batches of up to ``batch_rows`` rows (each batch pays a read's per-batch work
    once), with the same rows in the same order."""
    source = SpiralDBTableSource(
        "p",
        "units",
        tag_only_columns=True,
        batch_rows=3,
        max_rows=None,
        max_scan_bytes=123,
    )
    tuples = [(unit, group) for group, unit in _WANTED]
    restricted = source.restricted_to_keys(("unit", "group"), tuples)
    assert restricted is not None
    assert restricted.to_config()["max_scan_bytes"] == 123
    streams = list(restricted.snapshot_batch_streams())
    # Four key ranges, one row each: two batches of up to three rows, not four.
    assert [s.as_table().num_rows for s in streams] == [3, 1]
    joined = pa.concat_tables([s.as_table(all_info=True) for s in streams])
    whole = source.as_table(all_info=True)
    keep = [
        (group, unit) in set(_WANTED)
        for group, unit in zip(
            whole.column("group").to_pylist(),
            whole.column("unit").to_pylist(),
            strict=True,
        )
    ]
    assert _sorted_rows(joined) == _sorted_rows(whole.filter(pa.array(keep)))
    # The source's own reads keep the scan's batches.
    assert source._coalesce_batches is False  # pyright: ignore[reportPrivateUsage]


def test_only_a_restrictable_source_answers_restricted_to_keys(project: Any) -> None:
    """Check eligibility and the identity of a private single-key copy."""
    small = _small(("group", "unit"))
    assert small.restricted_to_keys(("group", "unit"), _WANTED) is None
    limited = SpiralDBTableSource("p", "wide", tag_only_columns=True, limit=5)
    assert limited.restricted_to_keys(("group", "unit"), _WANTED) is None
    source = SpiralDBTableSource("p", "wide", tag_only_columns=True, max_rows=None)
    assert source.restricted_to_keys(("group", "unit"), []) is None
    # A value where() refuses (not of the column's type): read whole.
    assert source.restricted_to_keys(("group", "unit"), [("A", "3")]) is None
    one = source.restricted_to_keys(("group",), [("A",), ("C",)])
    assert one is not None
    assert set(one.as_table().column("group").to_pylist()) == {"A", "C"}
    # The restriction is the copy's alone.
    assert source.condition.is_empty
    assert one.content_hash() == source.content_hash()
    assert one.source_id == source.source_id
