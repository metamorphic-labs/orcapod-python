"""In a job, a SpiralDB source node read only by column selections scans only the
columns they keep (ITL-1798), and the job gives exactly the rows, stored rows and
hashes of the whole read.

The projection is an execution detail: every test runs the same job twice, once as it
is and once with the projection turned off (``projected_table`` disabled, the read
before ITL-1776), and compares every node's rows, every stored table, the node hashes
and stored paths, and which columns were scanned.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast

import pyarrow as pa
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.core.operators.static_output_pod import ProjectedOutput
from orcapod.core.sources import spiraldb_table_source as source_module
from orcapod.databases import InMemoryArrowDatabase
from orcapod.databases import spiraldb_connector as connector_module
from orcapod.pipeline import (
    AsyncPipelineOrchestrator,
    SyncPipelineOrchestrator,
    column_demand,
)
from orcapod.core.streams.base import schema_requires_io, typed_zero_row_table
from orcapod.core.streams.view import display_name
from orcapod.pipeline.dag import OrcaDAG
from orcapod.protocols.core_protocols import SourceProtocol, StreamProtocol
from orcapod.sources import SpiralDBTableSource
from orcapod.types import CacheMode, ColumnConfig, Condition
from tests.test_databases import fake_spiral_sdk as fake

if TYPE_CHECKING:
    from orcapod.pipeline.dag import GraphProtocol

_WRITTEN = pa.schema(
    [
        pa.field("unit", pa.large_string(), False),
        pa.field("t", pa.int64(), False),
        pa.field("x", pa.float64(), False),
        pa.field("y", pa.int32()),
        pa.field("blob", pa.large_binary()),
    ]
)
_ALL = ["blob", "t", "unit", "x", "y"]


def _rows() -> pa.Table:
    return pa.Table.from_pylist(
        [
            {"unit": u, "t": t, "x": t * 0.5, "y": t, "blob": bytes(50) + bytes([t])}
            for u in ("u2", "u1")
            for t in (3, 1, 2)
        ],
        schema=_WRITTEN,
    )


@pytest.fixture()
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(connector_module, "_warned_unrecorded", set())
    with fake.install(tmp_path / "spiral"):
        made = fake.ExternalProject("p")
        made.create_table(
            "default.wide", key_schema=[_WRITTEN.field("unit"), _WRITTEN.field("t")]
        ).write(_rows())
        fake.migrate("p", {"wide": _WRITTEN})
        yield made


def _read_whole(monkeypatch: pytest.MonkeyPatch) -> None:
    """Turn the projection off: every source is read whole, as before ITL-1776."""
    monkeypatch.setattr(
        source_module.SpiralDBTableSource,
        "projected_table",
        lambda self, data_columns, *, columns=None: None,
    )


def _row_scans() -> list[list[str]]:
    """The sorted columns each row scan requested (a count reads one column)."""
    scans: list[list[str]] = []
    for record in fake.scan_log + fake.count_log:
        if record.columns is None:
            scans.append(_ALL)
        elif len(record.columns) > 1:
            scans.append(sorted(record.columns))
    return sorted(scans)


# Columns that hold a time or a random result id: equal in kind, never in value.
_UNREPEATABLE = {
    "__recorded_at",
    "__pod_ts",
    "__data_id",
    "__pipeline_record_id",
    "__pipeline_run_id",
}


def _repeatable(table: pa.Table, outputs: tuple[str, ...] = ()) -> pa.Table:
    """``table`` without the columns two runs never repeat (a time, a result id, and
    the source-info token of a function output, which holds the result id)."""
    drop = _UNREPEATABLE | {f"_source_{name}" for name in outputs}
    return table.drop_columns([c for c in table.column_names if c in drop])


def _as_set(table: pa.Table) -> pa.Table:
    """``table`` in a canonical row order: a stored table is a set of rows, and the
    async route writes them in the order its tasks finish."""
    keys: list[tuple[str, Literal["ascending", "descending"]]] = [
        (name, "ascending")
        for name, column in zip(table.column_names, table.columns, strict=True)
        if pa.types.is_string(column.type)
        or pa.types.is_large_string(column.type)
        or pa.types.is_integer(column.type)
        or pa.types.is_floating(column.type)
        or pa.types.is_boolean(column.type)
        or pa.types.is_large_binary(column.type)
        or pa.types.is_binary(column.type)
    ]
    return table.sort_by(keys) if keys else table


def _same(got: pa.Table, expected: pa.Table) -> None:
    assert got.schema.equals(expected.schema, check_metadata=True)
    assert got.equals(expected)


Build = Callable[[], tuple[PipelineJob, InMemoryArrowDatabase]]


def _stored(
    database: InMemoryArrowDatabase, outputs: tuple[str, ...]
) -> dict[tuple[str, ...], pa.Table]:
    tables = {}
    for path in sorted(database.list_table_paths()):
        table = database.get_all_records(path)
        assert table is not None
        tables[path] = _as_set(_repeatable(table, outputs))
    return tables


def _run(
    build: Build,
    route: str,
    labels: list[str],
    outputs: tuple[str, ...] = (),
) -> dict[str, Any]:
    """Run the job built by ``build`` on ``route`` and return what the run gives."""
    job, log = build()
    fake.scan_log.clear()
    fake.count_log.clear()
    if route == "sync":
        job.run()
    elif route == "async":
        asyncio.run(job.run_async())
    elif route == "load_only":
        job.run(load_only=True)
    else:  # one node's own run: the nodes it depends on run first
        for label in labels:
            job.nodes[label].run()
    scans = _row_scans()
    nodes = {
        label: _repeatable(job.nodes[label].as_table(all_info=True), outputs)
        for label in labels
    }
    hashes = {
        label: (
            job.nodes[label].content_hash(),
            job.nodes[label].pipeline_hash(),
            job.nodes[label].keys(),
            job.nodes[label].output_schema(all_info=True),
        )
        for label in labels
    }
    return {
        "scans": scans,
        "nodes": nodes,
        "hashes": hashes,
        "stored": _stored(job.database, outputs),  # pyright: ignore[reportArgumentType]
        "log": _stored(log, outputs),
    }


def _compare(
    monkeypatch: pytest.MonkeyPatch,
    build: Build,
    route: str,
    labels: list[str],
    outputs: tuple[str, ...] = (),
) -> tuple[dict[str, Any], dict[str, Any]]:
    got = _run(build, route, labels, outputs)
    with monkeypatch.context() as m:
        _read_whole(m)
        expected = _run(build, route, labels, outputs)
    # One whole read per run (a node's own run reads the source again).
    runs = len(labels) if route == "node_run" else 1
    assert expected["scans"] == [_ALL] * runs
    for label in labels:
        _same(got["nodes"][label], expected["nodes"][label])
    assert got["hashes"] == expected["hashes"]
    for key in ("stored", "log"):
        assert list(got[key]) == list(expected[key])
        for path, table in got[key].items():
            _same(table, expected[key][path])
    return got, expected


ROUTES = ["sync", "async", "load_only", "node_run"]


def _job(
    steps: Callable[[SpiralDBTableSource], object],
    log_labels: tuple[str, ...] = (),
    **source_args: Any,
) -> Build:
    """A builder of a job over the wide table; ``log_labels`` store their rows."""

    def build() -> tuple[PipelineJob, InMemoryArrowDatabase]:
        job = PipelineJob(name="j", database=InMemoryArrowDatabase())
        with job:
            arguments: dict[str, Any] = {"tag_only_columns": True, **source_args}
            steps(SpiralDBTableSource("p", "wide", **arguments))
        log = InMemoryArrowDatabase()
        for label in log_labels:
            job.nodes[label].attach_databases(
                pipeline_database=log, cache_mode=CacheMode.LOG
            )
        return job, log

    return build


@pytest.mark.parametrize("route", ROUTES)
def test_a_selection_in_a_job_scans_only_what_it_keeps(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: str
) -> None:
    build = _job(lambda s: s.select_data_columns(["x"], label="sx"), log_labels=("sx",))
    got, _ = _compare(monkeypatch, build, route, ["sx"])
    assert got["scans"] == [["t", "unit", "x"]]
    if route != "load_only":
        assert got["log"], "the LOG node stores its rows"


@pytest.mark.parametrize("route", ROUTES)
def test_two_selections_read_the_union_of_their_columns(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: str
) -> None:
    def steps(s: SpiralDBTableSource) -> None:
        s.select_data_columns(["y", "x"], label="sxy")
        s.select_columns(["t", "y"], label="sty")

    build = _job(steps, log_labels=("sxy", "sty"))
    got, _ = _compare(monkeypatch, build, route, ["sxy", "sty"])
    if route == "node_run":
        # Each node's own run plans its own dependencies: one read per run.
        assert got["scans"] == [["t", "unit", "x", "y"], ["t", "unit", "y"]]
    else:
        assert got["scans"] == [["t", "unit", "x", "y"]]


@function_pod(output_keys="size")
def every_column(x: float, y: int | None, blob: bytes | None) -> int:
    return len(blob or b"") + int(x) + (y or 0)


@pytest.mark.parametrize("route", ["sync", "async"])
@pytest.mark.parametrize(
    "other",
    ["drop", "function", "plain"],
)
def test_a_consumer_that_is_not_a_selection_reads_the_whole_table(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: str, other: str
) -> None:
    def steps(s: SpiralDBTableSource) -> None:
        s.select_data_columns(["x"], label="sx")
        if other == "drop":
            s.drop_data_columns(["blob"], label="other")
        elif other == "function":
            # A function node directly on the source reads every data column.
            every_column.pod(s, label="other")
        else:
            s.select_tag_columns(["unit"], label="other")

    build = _job(steps)
    outputs = ("size",) if other == "function" else ()
    got, _ = _compare(monkeypatch, build, route, ["sx", "other"], outputs=outputs)
    assert got["scans"] == [_ALL]


@pytest.mark.parametrize("route", ROUTES)
def test_a_function_pod_on_the_source_reads_only_its_parameters(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: str
) -> None:
    @function_pod(output_keys="z")
    def double(x: float) -> float:
        return 2 * x

    # The automatic selection before the pod is the source node's one successor.
    build = _job(lambda s: double.pod(s, label="doubled"))
    got, _ = _compare(monkeypatch, build, route, ["doubled"], outputs=("z",))
    assert got["scans"] == [["t", "unit", "x"]]


SHAPES: list[tuple[str, dict[str, Any], list[str], list[str] | None]] = [
    # (id, source arguments, selected data columns, the scan)
    ("data_tags", {"tag_only_columns": False}, ["x"], ["t", "unit", "x"]),
    (
        "data_tag_selected_away",
        {"tag_only_columns": False},
        ["unit", "x"],
        ["t", "unit", "x"],
    ),
    (
        "where_and_limit",
        {"where": Condition.of(unit="u1"), "limit": 2},
        ["x"],
        ["t", "unit", "x"],
    ),
    (
        "where_on_an_unselected_column",
        {"where": Condition.of(y=2)},
        ["x"],
        ["t", "unit", "x", "y"],
    ),
    ("where_matching_no_row", {"where": Condition.of(y=99)}, ["x"], None),
    ("key_column_is_data", {"tag_columns": ["unit"]}, ["x"], ["t", "unit", "x"]),
    (
        "tags_as_data_kept",
        {"tags_as_data": {"t": "t_copy"}},
        ["t_copy", "x"],
        ["t", "unit", "x"],
    ),
]


@pytest.mark.parametrize("route", ["sync", "async"])
@pytest.mark.parametrize("shape", SHAPES, ids=[s[0] for s in SHAPES])
def test_source_shapes_give_the_rows_of_the_whole_read(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: str, shape: Any
) -> None:
    _, source_args, selected, scanned = shape
    # A restricted read is never kept in an operator cache (ITL-1218).
    restricted = "where" in source_args or "limit" in source_args
    build = _job(
        lambda s: s.select_data_columns(selected, label="sel"),
        log_labels=() if restricted else ("sel",),
        **source_args,
    )
    got, _ = _compare(monkeypatch, build, route, ["sel"])
    if scanned is not None:
        assert got["scans"] == [scanned]
    else:
        # No row: one narrow scan; the empty result is the whole node's zero-row form.
        assert len(got["scans"]) == 1 and _ALL not in got["scans"]


def test_the_projected_output_describes_the_whole_node(project: Any) -> None:
    """Keys and identity are the whole node's; a whole read is made only on demand."""
    job = PipelineJob(name="j", database=InMemoryArrowDatabase())
    with job:
        SpiralDBTableSource("p", "wide", tag_only_columns=True).select_data_columns(
            ["x"], label="sx"
        )
    node = next(n for n in job.nodes.values() if n.node_type == "source")
    whole = node.execute()
    fake.scan_log.clear()
    fake.count_log.clear()
    output = node.execute(read_columns=["x"])
    assert isinstance(output, ProjectedOutput)
    assert _row_scans() == [["t", "unit", "x"]]
    assert output.keys() == whole.keys()
    assert output.content_hash() == whole.content_hash()
    assert output.pipeline_hash() == whole.pipeline_hash()
    config = {"source": True, "system_tags": True, "context": True}
    narrowed = output.projected_table(["x"], columns=config)
    assert narrowed is not None
    _same(
        narrowed,
        whole.as_table(columns=config).drop_columns(
            ["y", "blob", "_source_y", "_source_blob"]
        ),
    )
    # A request beyond the read, or a row hash, is answered from the whole read.
    assert output.projected_table(["y"], columns=config) is None
    assert output.projected_table(["x"], columns={"content_hash": True}) is None
    assert _row_scans() == [["t", "unit", "x"]]
    # Any other read is the whole output's, read whole once.
    _same(output.as_table(all_info=True), whole.as_table(all_info=True))
    assert _row_scans() == [_ALL, ["t", "unit", "x"]]


class _Graph:
    """The one member ``read_columns`` reads of a run's graph."""

    def __init__(self, successors: dict[Any, list[Any]]) -> None:
        self._successors = successors

    def successors(self, node: Any) -> list[Any]:
        return self._successors.get(node, [])


def test_demand_is_known_only_for_selections_directly_on_the_source(
    project: Any,
) -> None:
    job = PipelineJob(name="j", database=InMemoryArrowDatabase())
    with job:
        source = SpiralDBTableSource("p", "wide", tag_only_columns=True)
        source.select_data_columns(["x"], label="sx")
        source.select_columns(["unit", "y"], label="suy")
        source.drop_data_columns(["blob"], label="drop")
        every_column.pod(source, label="f")
        source.select_data_columns(["x"]).select_data_columns(["x"], label="deeper")
    node = next(n for n in job.nodes.values() if n.node_type == "source")
    sx, suy, drop, f = (job.nodes[k] for k in ("sx", "suy", "drop", "f"))

    def demand(*successors: Any) -> Any:
        graph = cast(
            "GraphProtocol[Any]", cast(object, _Graph({node: list(successors)}))
        )
        return column_demand.read_columns(node, graph)

    assert demand(sx) == {"x"}
    # Two selections: the union; a tag named by a selection is read anyway.
    assert demand(sx, suy) == {"x", "y"}
    # No successor, a drop, a function node, or a node not directly on the source:
    # every column.
    assert demand() is None
    assert demand(sx, drop) is None
    assert demand(sx, f) is None
    assert demand(job.nodes["deeper"]) is None


@pytest.mark.parametrize("route", ["sync", "async"])
def test_the_orchestrator_result_holds_the_whole_source_output(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: str
) -> None:
    """A projected source node's collected output is the whole node's, as without the
    projection: its keys, rows, row hashes and table (review of PR 687, F1)."""

    def collected(*, whole: bool) -> tuple[Any, Any]:
        job = PipelineJob(name="j", database=InMemoryArrowDatabase())
        with job:
            source = SpiralDBTableSource("p", "wide", tag_only_columns=True)
            source.select_data_columns(["x"], label="sx")
            source.select_data_columns(["y", "x"], label="sxy")
        node = next(n for n in job.nodes.values() if n.node_type == "source")
        dag: OrcaDAG[Any] = OrcaDAG()
        dag.add_edge(node, job.nodes["sx"])
        dag.add_edge(node, job.nodes["sxy"])
        orchestrator = (
            SyncPipelineOrchestrator()
            if route == "sync"
            else AsyncPipelineOrchestrator()
        )
        fake.scan_log.clear()
        fake.count_log.clear()
        with monkeypatch.context() as m:
            if whole:
                _read_whole(m)
            result = orchestrator.run(dag)
            scans = _row_scans()
            outputs = result.node_outputs
            source_output = outputs[node]
            rows = [
                (tag.as_dict(), data.as_dict(), data.content_hash())
                for tag, data in source_output.iter_data()
            ]
            return (
                scans,
                (
                    source_output.keys(),
                    rows,
                    source_output.as_table(all_info=True),
                    source_output.content_hash(),
                    outputs[job.nodes["sx"]].as_table(all_info=True),
                    outputs[job.nodes["sxy"]].as_table(all_info=True),
                ),
            )

    got_scans, got = collected(whole=False)
    expected_scans, expected = collected(whole=True)
    assert got_scans == [["t", "unit", "x", "y"]]
    assert expected_scans == [_ALL]
    assert got[0] == expected[0] == (("unit", "t"), ("blob", "x", "y"))
    assert got[1] == expected[1]
    for g, e in zip(got[2:], expected[2:], strict=True):
        if isinstance(g, pa.Table):
            _same(g, e)
        else:
            assert g == e


def test_a_direct_projected_read_with_a_row_hash_is_refused(project: Any) -> None:
    """``projected_table`` asked for a row hash returns ``None``: a row hash covers
    every data column, so the caller reads the whole table (PR #679's contract)."""
    source = SpiralDBTableSource("p", "wide", tag_only_columns=True)
    assert source.projected_table(["x"], columns={"content_hash": True}) is None
    narrowed = source.projected_table(["x"])
    assert narrowed is not None


def _projected(project: Any) -> tuple[Any, Any, SpiralDBTableSource]:
    """A source node's projected output (``x`` read), its whole output, and the source."""
    source = SpiralDBTableSource("p", "wide", tag_only_columns=True)
    job = PipelineJob(name="j", database=InMemoryArrowDatabase())
    with job:
        source.select_data_columns(["x"], label="sx")
    node = next(n for n in job.nodes.values() if n.node_type == "source")
    whole = node.execute()
    output = node.execute(read_columns=["x"])
    assert isinstance(output, ProjectedOutput)
    return output, whole, source


def test_probing_the_projected_output_reads_nothing(project: Any) -> None:
    """A protocol check, ``hasattr`` and the private members library helpers ask for
    read no row: on Python 3.11 ``isinstance`` against a runtime protocol looks each
    member up on the instance, which used to read the source whole (review of PR 687,
    thread 1)."""
    output, whole, _ = _projected(project)
    fake.scan_log.clear()
    fake.count_log.clear()
    assert not isinstance(output, SourceProtocol)
    for name in ("source_id", "condition", "row_limit", "to_config", "_no_such"):
        assert not hasattr(output, name)
    assert isinstance(output, StreamProtocol)
    zero_rows = typed_zero_row_table(output)
    expected = typed_zero_row_table(whole)
    assert zero_rows is not None and expected is not None
    assert zero_rows.schema.equals(expected.schema, check_metadata=True)
    assert schema_requires_io(output, ColumnConfig()) is False
    assert display_name(output) == display_name(whole)
    assert _row_scans() == []


@pytest.mark.parametrize("route", ["sync", "async"])
def test_a_select_only_job_makes_no_whole_read(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: str
) -> None:
    """The column selection's input check never reads the source whole, on every
    supported Python (review of PR 687, thread 1)."""
    whole_reads = 0
    original = source_module.SpiralDBTableSource.as_table

    def counted(self: Any, *args: Any, **kwargs: Any) -> pa.Table:
        nonlocal whole_reads
        whole_reads += 1
        return original(self, *args, **kwargs)

    monkeypatch.setattr(source_module.SpiralDBTableSource, "as_table", counted)
    build = _job(lambda s: s.select_data_columns(["x"], label="sx"))
    job, _ = build()
    fake.scan_log.clear()
    fake.count_log.clear()
    if route == "sync":
        job.run()
    else:
        asyncio.run(job.run_async())
    assert whole_reads == 0
    assert _row_scans() == [["t", "unit", "x"]]


def _write_newer_version(project: Any) -> None:
    """Write a newer version of the wide table: two rows with other ``x`` values."""
    newer = _rows().slice(0, 2)
    project.table("default.wide").write(
        newer.set_column(2, "x", pa.array([9.0, 9.0], pa.float64()))
    )


@pytest.mark.parametrize("move", ["check", "job_run"])
@pytest.mark.parametrize("route", ["sync", "async"])
def test_a_kept_run_output_reads_the_version_its_run_used(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: str, move: str
) -> None:
    """A run's source output read whole after the source moved to a newer version
    gives the rows of the version the run used, as without the projection (on main a
    source node's output is materialized when produced; review of PR 687, thread 2).
    """

    def first_run(*, whole: bool) -> tuple[Callable[[], None], Callable[[], Any]]:
        """Run a select-only job; return how to move its source and how to read the
        run's kept outputs."""
        with monkeypatch.context() as m:
            if whole:
                _read_whole(m)
            job = PipelineJob(name="j", database=InMemoryArrowDatabase())
            with job:
                source = SpiralDBTableSource("p", "wide", tag_only_columns=True)
                source.select_data_columns(["x"], label="sx")
            node = next(n for n in job.nodes.values() if n.node_type == "source")
            dag: OrcaDAG[Any] = OrcaDAG()
            dag.add_edge(node, job.nodes["sx"])
            orchestrator = (
                SyncPipelineOrchestrator()
                if route == "sync"
                else AsyncPipelineOrchestrator()
            )
            outputs = orchestrator.run(dag).node_outputs

        def move_source() -> None:
            if move == "check":
                assert source.check_for_new_data() is True
            else:
                job.run()
            assert (
                source.pinned_version
                == project.table("default.wide").last_modified_at()
            )

        def read() -> tuple[Any, ...]:
            source_output = outputs[node]
            return (
                source_output.as_table(all_info=True),
                [
                    (tag.as_dict(), data.as_dict(), data.content_hash())
                    for tag, data in source_output.iter_data()
                ],
                outputs[job.nodes["sx"]].as_table(all_info=True),
            )

        return move_source, read

    move_expected, read_expected = first_run(whole=True)
    move_got, read_got = first_run(whole=False)
    _write_newer_version(project)
    move_expected()
    move_got()
    expected = read_expected()
    got = read_got()
    _same(got[0], expected[0])
    assert got[1] == expected[1]
    _same(got[2], expected[2])
    # The version the run used: six rows, none with the newer values.
    assert got[0].num_rows == 6
    assert 9.0 not in got[0].column("x").to_pylist()


def test_a_whole_read_after_the_pin_moved_reads_the_pinned_version(
    project: Any,
) -> None:
    """The whole rows of a projected output are of the version its narrowed rows
    were read at, also after a check pinned a newer one (review of PR 687, thread 2)."""
    output, whole, source = _projected(project)
    narrowed = output.projected_table(["x"])
    assert narrowed is not None
    expected = whole.as_table(all_info=True)
    _write_newer_version(project)
    assert source.check_for_new_data() is True
    _same(output.as_table(all_info=True), expected)
    # The narrowed rows are still those read at production.
    again = output.projected_table(["x"])
    assert again is not None
    _same(again, narrowed)


def test_a_whole_read_at_the_pin_of_production_is_allowed(project: Any) -> None:
    """Without a pin move the whole read is made, once, of the same version."""
    output, whole, source = _projected(project)
    assert source.check_for_new_data() is False
    _same(output.as_table(all_info=True), whole.as_table(all_info=True))


@pytest.mark.parametrize("route", ["sync", "async"])
def test_a_source_without_a_snapshot_is_read_whole(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: str
) -> None:
    """A source that cannot keep a version (``pinned_snapshot`` is ``None``) is read
    whole, as on main, never projected and never refused (review of PR 687)."""
    monkeypatch.setattr(
        source_module.SpiralDBTableSource, "pinned_snapshot", lambda self: None
    )
    _, expected = _compare(
        monkeypatch,
        _job(lambda s: s.select_data_columns(["x"], label="sx")),
        route,
        ["sx"],
    )
    got = _run(_job(lambda s: s.select_data_columns(["x"], label="sx")), route, ["sx"])
    assert got["scans"] == expected["scans"] == [_ALL]
