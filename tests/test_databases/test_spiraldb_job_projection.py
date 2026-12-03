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
import copy
import dataclasses
import datetime
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast

import pyarrow as pa
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.core.operators.static_output_pod import (
    RowsOnRead,
    _RowsOfStream,  # pyright: ignore[reportPrivateUsage]  # main's sync output class
)
from orcapod.core.sources import spiraldb_table_source as source_module
from orcapod.core.streams.arrow_table_stream import pending_whole_read
from orcapod.core.streams.base import schema_requires_io, typed_zero_row_table
from orcapod.core.streams.view import display_name
from orcapod.databases import InMemoryArrowDatabase
from orcapod.databases.spiraldb_keyed import connector as connector_module
from orcapod.pipeline import (
    AsyncPipelineOrchestrator,
    SyncPipelineOrchestrator,
    column_demand,
)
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
    monkeypatch.setattr(
        source_module.SpiralDBTableSource,
        "projected_batch_streams",
        lambda self, data_columns: None,
    )


def _pair(tag: Any, data: Any) -> tuple[Any, Any, Any]:
    """A row as two runs' rows compare: its tags with its system tags (the source
    id and record id), its data with each column's source-info token, and the data's
    row hash."""
    return (
        tag.as_dict(columns={"system_tags": True}),
        data.as_dict(columns={"source": True}),
        data.content_hash(),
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
    assert type(output) is type(whole)
    assert _row_scans() == [["t", "unit", "x"]]
    assert output.keys() == whole.keys()
    assert output.content_hash() == whole.content_hash()
    assert output.pipeline_hash() == whole.pipeline_hash()
    config = {"source": True, "system_tags": True, "context": True}
    whole_read = pending_whole_read(output)
    assert whole_read is not None
    narrowed = whole_read.projected_table(["x"], columns=config)
    assert narrowed is not None
    _same(
        narrowed,
        whole.as_table(columns=config).drop_columns(
            ["y", "blob", "_source_y", "_source_blob"]
        ),
    )
    # A request beyond the read, or a row hash, is answered from the whole read.
    assert whole_read.projected_table(["y"], columns=config) is None
    assert whole_read.projected_table(["x"], columns={"content_hash": True}) is None
    assert _row_scans() == [["t", "unit", "x"]]
    # Any other read is the whole output's, read whole once.
    _same(output.as_table(all_info=True), whole.as_table(all_info=True))
    assert _row_scans() == [_ALL, ["t", "unit", "x"]]
    # Once read, the output holds the whole rows: no narrowed read is offered.
    assert pending_whole_read(output) is None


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
            rows = [_pair(tag, data) for tag, data in source_output.iter_data()]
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
    assert type(output) is type(whole)
    assert pending_whole_read(output) is not None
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
                [_pair(tag, data) for tag, data in source_output.iter_data()],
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
    whole_read = pending_whole_read(output)
    assert whole_read is not None
    narrowed = whole_read.projected_table(["x"])
    assert narrowed is not None
    expected = whole.as_table(all_info=True)
    _write_newer_version(project)
    assert source.check_for_new_data() is True
    _same(output.as_table(all_info=True), expected)
    # The narrowed rows are still those read at production.
    again = whole_read.projected_table(["x"])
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


# -- Every member of the collected output answers as main's (review of PR 687). --

# Whether a member describes the stream (no row read), says when it was made (no row
# read), reads the rows (one whole read of the pinned snapshot, in total), or builds a
# step over the stream (nothing read until the step's rows are read, then at most one
# whole read). The collected output is main's own class, so every member is main's;
# these cases check that only its row access reads the source.


def _other() -> Any:
    from orcapod.sources import ArrowTableSource

    table = pa.table(
        {
            "unit": pa.array(["u1", "u2"], pa.large_string()),
            "z": pa.array([1, 2], pa.int64()),
        }
    )
    return ArrowTableSource(
        table, tag_columns=["unit"], source_id="other", tag_only_columns=True
    )


def _identity_digest(s: Any) -> Any:
    return s.data_context.semantic_hasher.hash_object(s.identity_structure())


async def _async_rows(s: Any) -> list[Any]:
    return [pair async for pair in s.async_iter_data()]


async def _channel_table(channel: Any) -> pa.Table:
    return (await channel.to_stream()).as_table(all_info=True)


_DESCRIBE: dict[str, Callable[[Any], Any]] = {
    "keys": lambda s: (s.keys(), s.keys(all_info=True)),
    "output_schema": lambda s: (s.output_schema(), s.output_schema(all_info=True)),
    "arrow_schema": lambda s: s.arrow_schema(),
    "arrow_types_declared": lambda s: s.arrow_types_declared,
    "data_tags": lambda s: s.data_tags,
    "data_context": lambda s: s.data_context.context_key,
    "data_context_key": lambda s: s.data_context_key,
    "orcapod_config": lambda s: s.orcapod_config,
    "label": lambda s: s.label,
    "has_assigned_label": lambda s: s.has_assigned_label,
    "computed_label": lambda s: s.computed_label(),
    "producer": lambda s: s.producer,
    "upstreams": lambda s: s.upstreams,
    "explain": lambda s: s.explain().text(),
    "content_hash_generation": lambda s: s.content_hash_generation() is not None,
    "content_hash": lambda s: s.content_hash(),
    "pipeline_hash": lambda s: s.pipeline_hash(),
    "node_hash": lambda s: s.node_hash(),
    "source_chain": lambda s: s.source_chain(),
    "name_chain": lambda s: s.name_chain(),
    "pipeline_identity_structure": lambda s: s.data_context.semantic_hasher.hash_object(
        s.pipeline_identity_structure()
    ),
    # By content (the stream class) or by object (``RowsOnRead``), as main's.
    "__hash__": lambda s: (hash(s) == hash(s), hash(s) == s.content_hash().to_int()),
    "__str__": lambda s: str(s),
    "__repr__": lambda s: repr(s),
    "_display_name": lambda s: display_name(s),
    "_typed_zero_row_table": lambda s: typed_zero_row_table(s),
    "_schema_requires_io": lambda s: (
        schema_requires_io(s, ColumnConfig()),
        schema_requires_io(s, ColumnConfig.handle_config(None, all_info=True)),
    ),
    "_identity_chains": lambda s: (s.content_hash(), s.pipeline_hash()),
    "head(0)": lambda s: s.head(0),
    # Sorted, without a row hash: the zero-row table is sorted, no row is read.
    "head(0, sorted)": lambda s: s.head(0, columns={"sort_by_tags": True}),
    "hasattr": lambda s: tuple(
        hasattr(s, name)
        for name in ("data_tags", "as_polars_df", "_repr_html_", "source_id", "_x")
    ),
    "clear_cache": lambda s: s.clear_cache(),
    # When it was made: present, and the same staleness.
    "last_modified": lambda s: s.last_modified is not None,
    "is_stale": lambda s: s.is_stale,
    "updated_since": lambda s: s.updated_since(
        datetime.datetime(2000, 1, 1, tzinfo=datetime.timezone.utc)
    ),
}

_ROWS: dict[str, Callable[[Any], Any]] = {
    "as_table": lambda s: s.as_table(all_info=True),
    "iter_data": lambda s: list(s.iter_data()),
    "__iter__": lambda s: list(s),
    "flow": lambda s: s.flow(),
    "run": lambda s: s.run(),
    "head": lambda s: s.head(3, all_info=True),
    # ``all_info`` asks for a row hash, sorted: every row is hashed, as on main
    # (review of PR 687 at 267a5edc, finding 2).
    "head(0, all_info)": lambda s: s.head(0, all_info=True),
    "as_df": lambda s: s.as_df(all_info=True),
    "as_polars_df": lambda s: s.as_polars_df(),
    "as_lazy_frame": lambda s: s.as_lazy_frame().collect(),
    "as_pandas_df": lambda s: s.as_pandas_df(index_by_tags=True),
    "identity_structure": _identity_digest,
    "__eq__": lambda s: s == s,
    "_repr_html_": lambda s: s._repr_html_(),
}

_STEPS: dict[str, Callable[[Any], Any]] = {
    "join": lambda s: s.join(_other()),
    "rejoin": lambda s: s.rejoin(),
    "semi_join": lambda s: s.semi_join(_other()),
    "map_tags": lambda s: s.map_tags(unit="u"),
    "map_data": lambda s: s.map_data(x="x2"),
    "map_columns": lambda s: s.map_columns(y="y2"),
    "batch": lambda s: s.batch(4),
    "group_by": lambda s: s.group_by("unit"),
    "polars_filter": lambda s: s.polars_filter(unit="u1"),
    "filter": lambda s: s.filter(unit="u1"),
    "drop_nulls": lambda s: s.drop_nulls(),
    "tag_by": lambda s: s.tag_by("x"),
    "add_tags": lambda s: s.add_tags(cohort="A"),
    "select_tag_columns": lambda s: s.select_tag_columns(["unit"]),
    "select_data_columns": lambda s: s.select_data_columns(["x"]),
    "drop_tag_columns": lambda s: s.drop_tag_columns(["t"]),
    "drop_data_columns": lambda s: s.drop_data_columns(["blob"]),
    "drop_columns": lambda s: s.drop_columns("blob"),
    "select_columns": lambda s: s.select_columns("unit", "t", "x"),
    "pick": lambda s: s.pick("blob", "k"),
    "index": lambda s: s.index("blob", 0),
    "open_channel": lambda s: s.open_channel(),
    "async_iter_data": lambda s: s.async_iter_data(),
}


def _consume(name: str, step: Any) -> Any:
    """Read a step's rows."""
    if name == "open_channel":
        return asyncio.run(_channel_table(step))
    if name == "async_iter_data":
        return asyncio.run(_rows_of_generator(step))
    return step.as_table(all_info=True)


async def _rows_of_generator(generator: Any) -> list[Any]:
    return [pair async for pair in generator]


def _norm(value: Any) -> Any:
    """``value`` in a form two runs' outputs compare by."""
    import pandas as pd
    import polars as pl

    from orcapod.core.streams.view import StreamView

    if isinstance(value, pa.Table):
        return ("table", value.schema.to_string(show_schema_metadata=True), value)
    if isinstance(value, pl.DataFrame):
        return ("polars", _norm(value.to_arrow()))
    if isinstance(value, pd.DataFrame):
        return ("pandas", value.to_dict(orient="split"))
    if isinstance(value, StreamView):
        fields = dataclasses.asdict(value)
        fields["table"] = _norm(value.table)
        return ("view", fields)
    if isinstance(value, list):
        return [_norm(v) for v in value]
    if isinstance(value, tuple) and len(value) == 2 and hasattr(value[1], "as_dict"):
        tag, data = value
        return _pair(tag, data)
    if isinstance(value, tuple):
        return tuple(_norm(v) for v in value)
    return value


def _same_value(got: Any, expected: Any) -> None:
    if isinstance(got, pa.Table):
        _same(got, expected)
        return
    if (
        isinstance(got, tuple)
        and len(got) == 3
        and isinstance(got[0], str)
        and got[0] == "table"
    ):
        assert got[1] == expected[1]
        _same(got[2], expected[2])
        return
    if isinstance(got, (tuple, list)) and not isinstance(got, str):
        assert type(got) is type(expected) and len(got) == len(expected)
        for g, e in zip(got, expected, strict=True):
            _same_value(g, e)
        return
    if isinstance(got, dict):
        assert got.keys() == expected.keys()
        for key in got:
            _same_value(got[key], expected[key])
        return
    assert got == expected


def _outcome(call: Callable[[], Any]) -> tuple[str, Any]:
    try:
        return "value", call()
    except Exception as error:  # noqa: BLE001 - the same exception is the same answer
        return "raises", (type(error).__name__, str(error))


def _collected_output(route: str, *, whole: bool, monkeypatch: Any) -> Any:
    """A select-only job's collected source output, run on ``route``; ``whole`` turns
    the projection off (main's output)."""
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
        output = orchestrator.run(dag).node_outputs[node]
    # Main's own class on each route: the table-built stream, or the rows.
    assert type(output) is (_RowsOfStream if route == "sync" else RowsOnRead)
    return output


_MEMBER_CASES = (
    [pytest.param("describe", name, id=f"describe-{name}") for name in _DESCRIBE]
    + [pytest.param("rows", name, id=f"rows-{name}") for name in _ROWS]
    + [pytest.param("step", name, id=f"step-{name}") for name in _STEPS]
)


@pytest.mark.filterwarnings(
    "ignore::orcapod.core.operators.filters.PolarsFilterWarning"
)
@pytest.mark.parametrize("route", ["sync", "async"])
@pytest.mark.parametrize(("kind", "name"), _MEMBER_CASES)
def test_each_member_answers_as_main_and_reads_only_for_rows(
    project: Any, monkeypatch: pytest.MonkeyPatch, route: str, kind: str, name: str
) -> None:
    """Each member of the collected output gives main's value (or main's exception).
    A member that describes the stream reads no row; a member that reads the rows
    makes exactly one whole scan of the pinned snapshot; a step over the stream reads
    nothing until its rows are read, then at most one whole scan (review of PR 687)."""
    expected_output = _collected_output(route, whole=True, monkeypatch=monkeypatch)
    got_output = _collected_output(route, whole=False, monkeypatch=monkeypatch)
    calls = {"describe": _DESCRIBE, "rows": _ROWS, "step": _STEPS}[kind]
    call = calls[name]

    def answer(output: Any) -> tuple[tuple[str, Any], list[list[str]]]:
        fake.scan_log.clear()
        fake.count_log.clear()
        kind_of, value = _outcome(lambda: call(output))
        built_scans = _row_scans()
        if kind == "step":
            assert built_scans == [], "building a step reads nothing"
            if kind_of == "value":
                kind_of, value = _outcome(lambda: _consume(name, value))
        return (kind_of, _norm(value)), _row_scans()

    expected, _ = answer(expected_output)
    got, scans = answer(got_output)
    assert got[0] == expected[0], (got, expected)
    _same_value(got[1], expected[1])
    if kind == "describe":
        assert scans == []
    elif kind == "rows" and name == "__eq__" and route == "async":
        # Main's output on this route (``RowsOnRead``) compares by object.
        assert scans == []
    elif kind == "rows":
        assert scans == [_ALL]
    else:
        assert scans in ([], [_ALL])


# -- The review findings on the mirror class (review of PR 687, head b3d9eac7). --


def test_outputs_of_two_routes_compare_and_hash_as_main(
    project: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sync and async outputs, and two outputs of one route, compare and hash as
    main's do (the mirror compared a sync and an async output equal with unequal
    hashes)."""

    def answers(*, whole: bool) -> tuple[Any, ...]:
        sync_a = _collected_output("sync", whole=whole, monkeypatch=monkeypatch)
        sync_b = _collected_output("sync", whole=whole, monkeypatch=monkeypatch)
        async_a = _collected_output("async", whole=whole, monkeypatch=monkeypatch)
        async_b = _collected_output("async", whole=whole, monkeypatch=monkeypatch)
        fake.scan_log.clear()
        fake.count_log.clear()
        cross = (
            sync_a == async_a,
            async_a == sync_a,
            sync_a != async_a,
            hash(sync_a) == hash(async_a),
        )
        cross_scans = _row_scans()
        same_route = (
            sync_a == sync_b,
            hash(sync_a) == hash(sync_b),
            async_a == async_b,
            async_a == async_a,
            hash(async_a) == hash(async_b),
        )
        return cross, cross_scans, same_route

    got = answers(whole=False)
    expected = answers(whole=True)
    assert got[0] == expected[0]
    assert got[0][:3] == (False, False, True)
    # Comparing two routes' outputs reads nothing, as on main.
    assert got[1] == expected[1] == []
    assert got[2] == expected[2]


def test_a_shallow_copy_shares_the_one_whole_read(
    project: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A shallow copy of a collected output, made before either is read, reads the
    pinned snapshot at most once with its original: the whole read is held by an
    object both reference (the mirror read it once per copy)."""
    expected = _collected_output("sync", whole=True, monkeypatch=monkeypatch)
    output = _collected_output("sync", whole=False, monkeypatch=monkeypatch)
    fake.scan_log.clear()
    fake.count_log.clear()
    copied = copy.copy(output)
    assert _row_scans() == []
    assert type(copied) is type(expected)
    _same(copied.as_table(all_info=True), expected.as_table(all_info=True))
    _same(output.as_table(all_info=True), expected.as_table(all_info=True))
    assert _row_scans() == [_ALL]
    # A copy of the async output fails as main's does (``RowsOnRead.__getattr__``).
    async_expected = _collected_output("async", whole=True, monkeypatch=monkeypatch)
    async_output = _collected_output("async", whole=False, monkeypatch=monkeypatch)
    got = _outcome(lambda: copy.copy(async_output))
    want = _outcome(lambda: copy.copy(async_expected))
    assert got[0] == want[0]
    if got[0] == "raises":
        assert got[1][0] == want[1][0]


@pytest.mark.parametrize("read_first", [True, False])
def test_the_async_output_keeps_release_built(
    project: Any, monkeypatch: pytest.MonkeyPatch, read_first: bool
) -> None:
    """The async collected output is main's ``RowsOnRead``, with ``release_built``: a
    read after it builds the same table again, from the one whole read of the
    pinned snapshot (the mirror had no ``release_built``)."""
    expected = _collected_output("async", whole=True, monkeypatch=monkeypatch)
    output = _collected_output("async", whole=False, monkeypatch=monkeypatch)
    fake.scan_log.clear()
    fake.count_log.clear()
    if read_first:
        _same(output.as_table(all_info=True), expected.as_table(all_info=True))
    output.release_built()
    expected.release_built()
    assert _row_scans() == ([_ALL] if read_first else [])
    _same(output.as_table(all_info=True), expected.as_table(all_info=True))
    rows = [_pair(t, d) for t, d in output]
    assert rows == [_pair(t, d) for t, d in expected]
    output.release_built()
    _same(output.as_table(all_info=True), expected.as_table(all_info=True))
    assert _row_scans() == [_ALL]


_WITH_MAP = pa.schema(
    [
        pa.field("unit", pa.large_string(), False),
        pa.field("t", pa.int64(), False),
        pa.field("x", pa.float64(), False),
        pa.field("m", pa.map_(pa.int32(), pa.int32())),
    ]
)


def test_a_source_over_a_table_with_a_map_column_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No projected output holds a map: the source refuses the table when it is built,
    as on main (a map cannot be hashed), so a sorted ``head(0)`` asking for a row hash
    cannot meet one there (review of PR 687 at 267a5edc, finding 2)."""
    monkeypatch.setattr(connector_module, "_warned_unrecorded", set())
    rows = pa.Table.from_pylist(
        [{"unit": "u1", "t": 1, "x": 0.5, "m": [(1, 1)]}], schema=_WITH_MAP
    )
    with fake.install(tmp_path / "spiral"):
        made = fake.ExternalProject("p")
        made.create_table(
            "default.maps", key_schema=[_WITH_MAP.field("unit"), _WITH_MAP.field("t")]
        ).write(rows)
        fake.migrate("p", {"maps": _WITH_MAP})
        with pytest.raises(ValueError, match="map"):
            SpiralDBTableSource("p", "maps", tag_only_columns=True)


@pytest.mark.parametrize(
    "config",
    [
        {"sort_by_tags": True, "content_hash": True},
        {"sort_by_tags": True, "content_hash": True, "source": True},
    ],
    ids=["hash", "hash_and_source"],
)
def test_a_sorted_head_0_with_a_row_hash_takes_mains_path_on_a_projected_output(
    project: Any, config: dict[str, Any]
) -> None:
    """Asked for a row hash, a projected output's sorted ``head(0)`` reads its rows
    whole and hashes them all, as main does on the populated table, so it raises what
    main raises; without one it sorts its zero-row table and reads no row (review of
    PR 687 at 267a5edc, finding 2)."""
    output, whole, _ = _projected(project)
    fake.scan_log.clear()
    fake.count_log.clear()
    sorted_only = output.head(0, columns={"sort_by_tags": True})
    assert _row_scans() == []
    expected_sorted = whole.head(0, columns={"sort_by_tags": True})
    assert sorted_only.table.equals(expected_sorted.table, check_metadata=True)
    assert sorted_only.total_rows == expected_sorted.total_rows
    shown = output.head(0, columns=config)
    assert _row_scans() == [_ALL]
    expected = whole.head(0, columns=config)
    assert shown.table.equals(expected.table, check_metadata=True)
    assert shown.total_rows == expected.total_rows
    assert shown.header() == expected.header()


# -- The async route streams the narrowed read batch by batch, as main streams the
# -- whole one (review of PR 687, thread on ``SourceNodeBase.async_execute``). --


class _RecordingWriter:
    """An output channel that records each row sent, in the shared event log."""

    def __init__(self, events: list[tuple[str, int]]) -> None:
        self._events = events
        self.rows: list[Any] = []

    async def send(self, item: Any) -> None:
        self.rows.append(item)
        self._events.append(("send", 1))

    async def close(self) -> None:
        self._events.append(("close", 0))


def _record_scanned_batches(
    monkeypatch: pytest.MonkeyPatch, events: list[tuple[str, int]]
) -> None:
    """Record each batch the source hands on and the end of its scan."""
    original = source_module.SpiralDBTableSource._read_batches  # pyright: ignore[reportPrivateUsage]  # the scan under test

    def recorded(self: Any, *args: Any, **kwargs: Any) -> Any:
        for stream in original(self, *args, **kwargs):
            events.append(("batch", stream.as_table().num_rows))
            yield stream
        events.append(("scan_end", 0))

    monkeypatch.setattr(source_module.SpiralDBTableSource, "_read_batches", recorded)


def _async_source_run(
    monkeypatch: pytest.MonkeyPatch, *, projected: bool, **source_args: Any
) -> tuple[list[tuple[str, int]], list[Any]]:
    """A source node's ``async_execute`` (``x`` read when ``projected``, else main's
    whole route): the events of its scan and sends, and the rows sent."""
    job = PipelineJob(name="j", database=InMemoryArrowDatabase())
    with job:
        SpiralDBTableSource(
            "p", "wide", tag_only_columns=True, **source_args
        ).select_data_columns(["x"], label="sx")
    node = next(n for n in job.nodes.values() if n.node_type == "source")
    events: list[tuple[str, int]] = []
    writer = _RecordingWriter(events)
    with monkeypatch.context() as m:
        _record_scanned_batches(m, events)
        columns = ["x"] if projected else None
        asyncio.run(node.async_execute(writer, read_columns=columns))
    return events, writer.rows


def _most_rows_held(events: list[tuple[str, int]]) -> int:
    """The most rows read from the scan and not yet sent, at any point."""
    held = most = 0
    for kind, rows in events:
        if kind == "batch":
            held += rows
        elif kind == "send":
            held -= rows
        most = max(most, held)
    return most


@pytest.mark.parametrize("batch_rows", [1, 4])
def test_the_async_projected_route_streams_as_mains_whole_route(
    project: Any, monkeypatch: pytest.MonkeyPatch, batch_rows: int
) -> None:
    """The first row reaches the output before the scan ends, and the scan and the
    sends interleave exactly as on main's whole route: at most one batch is held."""
    got, got_rows = _async_source_run(
        monkeypatch, projected=True, batch_rows=batch_rows
    )
    main, main_rows = _async_source_run(
        monkeypatch, projected=False, batch_rows=batch_rows
    )
    assert got.index(("send", 1)) < got.index(("scan_end", 0))
    assert got == main
    assert _most_rows_held(got) == _most_rows_held(main) <= batch_rows
    assert len(got_rows) == len(main_rows) == 6
    # The rows sent are main's, without the data columns no successor reads.
    for (tag, data), (main_tag, main_data) in zip(got_rows, main_rows, strict=True):
        assert tag.as_dict(all_info=True) == main_tag.as_dict(all_info=True)
        assert data.keys() == ("x",)
        assert data.as_dict(all_info=True) == {
            k: v
            for k, v in main_data.as_dict(all_info=True).items()
            if k not in ("y", "blob", "_source_y", "_source_blob")
        }


def test_the_async_projected_route_holds_no_more_than_main(
    project: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Peak memory while sending a larger table's rows: the projected route's is
    main's whole route's, one batch held (Python allocations, ``tracemalloc``)."""
    import tracemalloc

    monkeypatch.setattr(fake, "scan_batch_rows", 64)
    many = pa.Table.from_pylist(
        [
            {"unit": f"u{i % 7}", "t": i, "x": i * 0.5, "y": i, "blob": bytes(256)}
            for i in range(3000)
        ],
        schema=_WRITTEN,
    )
    project.table("default.wide").write(many)

    def peak(*, projected: bool) -> int:
        job = PipelineJob(name="j", database=InMemoryArrowDatabase())
        with job:
            SpiralDBTableSource(
                "p", "wide", tag_only_columns=True, batch_rows=64
            ).select_data_columns(["x"], label="sx")
        node = next(n for n in job.nodes.values() if n.node_type == "source")

        class _Dropping:
            async def send(self, item: Any) -> None:
                del item

            async def close(self) -> None:
                pass

        tracemalloc.start()
        try:
            asyncio.run(
                node.async_execute(
                    _Dropping(), read_columns=["x"] if projected else None
                )
            )
            return tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()

    # Each route once untraced first, so one-time costs (imports, caches, the first
    # thread pool) count for neither; then the lowest of three traced runs, since a
    # tracer or coverage adds noise to a single one.
    peak(projected=False)
    peak(projected=True)
    main = min(peak(projected=False) for _ in range(3))
    got = min(peak(projected=True) for _ in range(3))
    # Both hold one batch: locally the peaks differ by about 2% (the narrowed batch's
    # own stream). A route that kept the narrowed read whole held 14 times main's
    # peak on this table, growing with its rows; the margin absorbs the noise of a
    # traced run under coverage without letting that through.
    assert got <= main * 1.5, (got, main)


# -- Several columns kept, in both orders, as plain tags and as data-tags (review of
# -- PR 687, thread on the selection cases). --

_SEVERAL: dict[str, Callable[[SpiralDBTableSource, list[str]], object]] = {
    "select_data_columns": lambda s, names: s.select_data_columns(names, label="sel"),
    "select_columns": lambda s, names: s.select_columns(*names, label="sel"),
}


@pytest.mark.filterwarnings(
    "ignore::orcapod.core.data_tags.DataTagMaterializationWarning"
)
@pytest.mark.parametrize("route", ["sync", "async"])
@pytest.mark.parametrize("operator", sorted(_SEVERAL))
@pytest.mark.parametrize("data_tags", [False, True], ids=["plain_tags", "data_tags"])
def test_several_kept_columns_in_either_order_give_the_whole_reads_rows(
    project: Any,
    monkeypatch: pytest.MonkeyPatch,
    route: str,
    operator: str,
    data_tags: bool,
) -> None:
    """Two data columns kept and one left out, named in either order: the scan holds
    exactly the kept columns, the rows, stored rows and hashes are the whole read's,
    and the result keeps the source's column order whatever the order named. With
    data-tags, ``select_data_columns`` names one data-tag (``unit``) and leaves the
    other (``t``) a plain tag; ``select_columns`` names both."""
    names = ["x", "y"]
    if operator == "select_columns":
        names = ["t", "unit", *names]
    if data_tags:
        names = [*names, "unit"] if operator == "select_data_columns" else names
    results = []
    for order in (names, list(reversed(names))):
        build = _job(
            lambda s, order=order: _SEVERAL[operator](s, order),
            log_labels=("sel",),
            tag_only_columns=not data_tags,
        )
        got, _ = _compare(monkeypatch, build, route, ["sel"])
        assert got["scans"] == [["t", "unit", "x", "y"]]
        results.append(got)
    forward, backward = results
    _same(backward["nodes"]["sel"], forward["nodes"]["sel"])
    assert backward["hashes"]["sel"][2] == forward["hashes"]["sel"][2]
    tag_keys, data_keys = forward["hashes"]["sel"][2]
    assert tag_keys == ("unit", "t")
    expected_data = ("unit", "x", "y") if data_tags else ("x", "y")
    if data_tags and operator == "select_columns":
        expected_data = ("unit", "t", "x", "y")
    assert data_keys == expected_data


# -- Two concurrent readers of one projected output (review of PR 687, threads on
# -- ``RowsOnRead.iter_data`` and ``head(0)``). --


def _interleave(output: Any, other_reader: Callable[[], Any]) -> list[Any]:
    """Make ``output``'s first read of its pending whole read wait while another
    thread runs ``other_reader`` to its end (which takes the rows and clears the
    pending read): the interleaving two concurrent readers can meet. Returns the
    other thread's outcome, once it ran."""
    import threading

    pending = output.__dict__.pop("_row_loader")
    outcome: list[Any] = []
    state = {"waited": False}

    class Interleaved:
        def __get__(self, instance: Any, owner: Any) -> Any:
            if instance is None:
                return self
            value = instance.__dict__["_interleaved_loader"]
            if not state["waited"]:
                # The first reader has read the attribute; the other one runs now.
                state["waited"] = True
                other = threading.Thread(
                    target=lambda: outcome.append(_outcome(other_reader))
                )
                other.start()
                other.join()
            return value

        def __set__(self, instance: Any, value: Any) -> None:
            instance.__dict__["_interleaved_loader"] = value

    output.__dict__["_interleaved_loader"] = pending
    output.__class__ = type(
        type(output).__name__, (type(output),), {"_row_loader": Interleaved()}
    )
    return outcome


def test_two_threads_reading_the_async_output_both_get_mains_rows(
    project: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``iter_data`` reads the pending whole read once: a second thread that takes the
    rows between the check and the call leaves the first one main's rows."""
    expected_output = _collected_output("async", whole=True, monkeypatch=monkeypatch)
    expected = [_pair(t, d) for t, d in expected_output.iter_data()]
    output = _collected_output("async", whole=False, monkeypatch=monkeypatch)
    fake.scan_log.clear()
    fake.count_log.clear()
    other = _interleave(output, lambda: [_pair(t, d) for t, d in output.iter_data()])
    got = _outcome(lambda: [_pair(t, d) for t, d in output.iter_data()])
    assert other == [("value", expected)]
    assert got == ("value", expected)
    assert _row_scans() == [_ALL]


@pytest.mark.parametrize("sort", [False, True], ids=["unsorted", "sorted"])
def test_two_threads_head_0_and_a_full_read_both_answer_as_main(
    project: Any, sort: bool
) -> None:
    """``head(0)`` reads the pending whole read once: a full read in another thread
    that takes the rows between the check and the count leaves it main's head."""
    output, whole, _ = _projected(project)
    columns = {"sort_by_tags": sort}
    expected = whole.head(0, columns=columns)
    fake.scan_log.clear()
    fake.count_log.clear()
    other = _interleave(output, lambda: output.as_table(all_info=True))
    shown = _outcome(lambda: output.head(0, columns=columns))
    assert _row_scans() == [_ALL]
    assert len(other) == 1 and other[0][0] == "value"
    _same(other[0][1], whole.as_table(all_info=True))
    assert shown[0] == "value", shown
    assert shown[1].table.equals(expected.table, check_metadata=True)
    assert shown[1].total_rows == expected.total_rows == 6
