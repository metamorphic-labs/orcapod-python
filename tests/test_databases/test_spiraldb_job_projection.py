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
import os
import threading
from collections.abc import AsyncIterator, Callable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast

import pyarrow as pa
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.channels import _ChannelWriter  # pyright: ignore[reportPrivateUsage]
from orcapod.core.function_pod import FunctionPod
from orcapod.core.nodes.function_node import (
    _TAG_NODE_INPUT_REF,  # pyright: ignore[reportPrivateUsage]
    FunctionJobNode,
)
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.core.operators.static_output_pod import (
    BatchStreams,
    RowsOnRead,
    _RowsOfStream,  # pyright: ignore[reportPrivateUsage]  # main's sync output class
)
from orcapod.core.sources import spiraldb_table_source as source_module
from orcapod.core.streams.arrow_table_stream import ArrowTableStream, pending_whole_read
from orcapod.core.streams.base import schema_requires_io, typed_zero_row_table
from orcapod.core.streams.view import display_name
from orcapod.databases import InMemoryArrowDatabase
from orcapod.databases.spiraldb_keyed import connector as connector_module
from orcapod.errors import SourceCheckFailedWarning
from orcapod.pipeline import (
    AsyncPipelineOrchestrator,
    SyncPipelineOrchestrator,
    column_demand,
)
from orcapod.pipeline.dag import OrcaDAG
from orcapod.pipeline.observer import NoOpObserver
from orcapod.protocols.core_protocols import SourceProtocol, StreamProtocol
from orcapod.sources import DictSource, SpiralDBTableSource
from orcapod.types import CacheMode, ColumnConfig, Condition, PodConfig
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
    "head(0, sorted)": lambda s: s.head(0, columns={"sort_by_tags": True}),
    "head(0, all_info)": lambda s: s.head(0, all_info=True),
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
    # Main's sync class on both routes: the table-built stream. On the async route a
    # source node's output is its record batches' stream (ITL-1347, stage 5a), which
    # is the sync route's own form, no longer main's async ``RowsOnRead``.
    assert type(output) is _RowsOfStream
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
    elif kind == "rows":
        assert scans == [_ALL]
    else:
        assert scans in ([], [_ALL])


# -- The review findings on the mirror class (review of PR 687, head b3d9eac7). --


def test_outputs_of_two_routes_compare_and_hash_as_main(
    project: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sync and async outputs, and two outputs of one route, compare and hash
    consistently (the mirror compared a sync and an async output equal with unequal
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
    # Both routes now collect one stream form (ITL-1347, stage 5a): a sync and an
    # async output compare equal (main: unequal, ``RowsOnRead`` against a stream).
    assert got[0] == (True, True, False, True)
    # Comparing them compares their identities, which read their rows, as comparing
    # two sync outputs does on main: each projected output takes its one whole read
    # then (a whole output holds its rows already).
    assert got[1] == [_ALL, _ALL]
    assert expected[1] == []
    assert got[2] == expected[2]
    assert got[2] == (True, True, True, True, True)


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
    # A copy of the async output behaves as a copy of the whole read's output.
    async_expected = _collected_output("async", whole=True, monkeypatch=monkeypatch)
    async_output = _collected_output("async", whole=False, monkeypatch=monkeypatch)
    got = _outcome(lambda: copy.copy(async_output))
    want = _outcome(lambda: copy.copy(async_expected))
    assert got[0] == want[0]
    if got[0] == "raises":
        assert got[1][0] == want[1][0]


def test_the_async_output_reads_its_whole_rows_once(
    project: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The async collected output of a projected source node is the sync route's
    form (ITL-1347, stage 5a; main's async output was ``RowsOnRead``): its rows are
    the whole read's, read from the pinned snapshot once, when first read, and every
    later read takes that read."""
    expected = _collected_output("async", whole=True, monkeypatch=monkeypatch)
    output = _collected_output("async", whole=False, monkeypatch=monkeypatch)
    fake.scan_log.clear()
    fake.count_log.clear()
    _same(output.as_table(all_info=True), expected.as_table(all_info=True))
    rows = [_pair(t, d) for t, d in output.iter_data()]
    assert rows == [_pair(t, d) for t, d in expected.iter_data()]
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
    """The source refuses map columns when it is built."""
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
def test_a_sorted_head_0_with_a_row_hash_leaves_the_whole_read_pending(
    project: Any, config: dict[str, Any]
) -> None:
    """A sorted zero-row head can show its hash column without reading any rows."""
    output, whole, _ = _projected(project)
    fake.scan_log.clear()
    fake.count_log.clear()
    sorted_only = output.head(0, columns={"sort_by_tags": True})
    assert fake.scan_log == []
    assert fake.count_log == []
    expected_sorted = whole.head(0, columns={"sort_by_tags": True})
    assert sorted_only.table.equals(expected_sorted.table, check_metadata=True)
    assert sorted_only.total_rows == expected_sorted.total_rows
    shown = output.head(0, columns=config)
    assert fake.scan_log == []
    assert fake.count_log == []
    expected = whole.head(0, columns=config)
    assert shown.table.equals(expected.table, check_metadata=True)
    assert shown.total_rows == expected.total_rows
    assert shown.header() == expected.header()
    _same(output.as_table(), whole.as_table())
    assert _row_scans() == [_ALL]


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


@pytest.mark.parametrize("policy", ["continue", "fail_fast"])
@pytest.mark.parametrize("projected", [True, False])
def test_a_logging_operator_stores_nothing_after_its_source_fails_mid_scan(
    project: Any,
    monkeypatch: pytest.MonkeyPatch,
    policy: Literal["continue", "fail_fast"],
    projected: bool,
) -> None:
    """e7, the scan case: the scan fails on its third record batch, after two were
    sent. The LOG operator node after the source stores nothing, on main and here.
    Here it holds by construction: the node reads the failure from its input
    channel (``UpstreamFailedError``), raises, and never reaches its store; on main
    its input ended normally and the run's cancellation came first."""
    if not projected:
        _read_whole(monkeypatch)
    monkeypatch.setattr(fake, "scan_batch_rows", 1)
    original = fake.FakeReader.read_next_batch
    data_batches: list[int] = []

    def failing(self: Any) -> Any:
        """Fail a scan of the table's rows (never a count) on its third batch."""
        if _reads_rows(self._record):
            if self._record.batches_read == 2:
                raise RuntimeError("the scan failed on its third batch")
            data_batches.append(self._record.batches_read)
        return original(self)

    monkeypatch.setattr(fake.FakeReader, "read_next_batch", failing)
    job = PipelineJob(name="j", database=InMemoryArrowDatabase())
    with job:
        SpiralDBTableSource(
            "p", "wide", tag_only_columns=True, batch_rows=1
        ).select_data_columns(["x", "y"], label="sxy")
    log = InMemoryArrowDatabase()
    job.nodes["sxy"].attach_databases(pipeline_database=log, cache_mode=CacheMode.LOG)
    with pytest.raises(Exception, match="third batch"):
        asyncio.run(
            job.run_async(orchestrator=AsyncPipelineOrchestrator(error_policy=policy))
        )
    # The data scan delivered two batches before it failed (CodeRabbit on PR #696:
    # the failure must not come from the count's reads).
    assert data_batches == [0, 1]
    assert not any(
        (log.get_all_records(path) or pa.table({})).num_rows
        for path in log.list_table_paths()
    )


# Calls of ``x_twice``, and an event set at each call (stage 5a's delivery tests).
X_CALLS: list[float] = []
X_CALLED = threading.Event()


@function_pod(output_keys="x2")
def x_twice(x: float) -> float:
    """Twice ``x``; records the call (``X_CALLS``, ``X_CALLED``): a function call
    began, not that its result was committed."""
    X_CALLS.append(x)
    X_CALLED.set()
    return 2 * x


def _reads_rows(record: Any) -> bool:
    """Whether a scan reads the table's rows: all columns or several (a count reads
    one, a schema read another table)."""
    return record not in fake.schema_scan_log and (
        record.columns is None or len(record.columns) > 1
    )


def _gate_scan(
    monkeypatch: pytest.MonkeyPatch, before_batch: int, action: Callable[[], None]
) -> None:
    """Run ``action`` on the scan's reading thread before it reads ``before_batch``
    (counted from 1) of a scan of the table's rows."""
    original = fake.FakeReader.read_next_batch

    def gated(self: Any) -> Any:
        if _reads_rows(self._record) and (
            self._record.batches_read == before_batch - 1
        ):
            action()
        return original(self)

    monkeypatch.setattr(fake.FakeReader, "read_next_batch", gated)


def _function_job(
    monkeypatch: pytest.MonkeyPatch,
    database: InMemoryArrowDatabase | None = None,
    *,
    pod_config: PodConfig | None = None,
) -> PipelineJob:
    """A source read one row per record batch, a select and ``x_twice``."""
    monkeypatch.setattr(fake, "scan_batch_rows", 1)
    job = PipelineJob(name="j", database=database or InMemoryArrowDatabase())
    with job:
        selected = SpiralDBTableSource(
            "p", "wide", tag_only_columns=True, batch_rows=1
        ).select_data_columns(["x"], label="sx")
        FunctionPod(x_twice.pod.data_function, pod_config=pod_config)(
            selected, label="fn"
        )
    return job


@pytest.mark.parametrize("policy", ["continue", "fail_fast"])
def test_a_function_node_computes_the_first_batch_while_the_scan_reads(
    project: Any,
    monkeypatch: pytest.MonkeyPatch,
    policy: Literal["continue", "fail_fast"],
) -> None:
    """D1, early delivery: the scan does not read its second record batch until the
    function node after the select has computed a row of the first."""
    X_CALLS.clear()
    X_CALLED.clear()
    waited: list[bool] = []
    _gate_scan(monkeypatch, 2, lambda: waited.append(X_CALLED.wait(timeout=60)))
    job = _function_job(monkeypatch)
    asyncio.run(
        job.run_async(orchestrator=AsyncPipelineOrchestrator(error_policy=policy))
    )
    assert waited == [True]
    assert len(list(job.nodes["fn"].iter_data())) == 6


@pytest.mark.parametrize("policy", ["continue", "fail_fast"])
def test_a_failing_scan_leaves_the_rows_before_it_computed(
    project: Any,
    monkeypatch: pytest.MonkeyPatch,
    policy: Literal["continue", "fail_fast"],
) -> None:
    """Fail the scan after both earlier rows reach the recorder in reverse order."""
    X_CALLS.clear()
    X_CALLED.clear()
    expected = sorted(
        row["x"]
        for row in sorted(_rows().to_pylist(), key=lambda r: (r["unit"], r["t"]))[:2]
    )
    second_sent = asyncio.Event()
    both_recorded = threading.Event()
    recorded: list[float] = []
    send = _ChannelWriter.send
    add_record = FunctionJobNode._add_pipeline_record  # pyright: ignore[reportPrivateUsage]

    async def reverse_results(writer: Any, item: Any) -> None:
        """Hold the first result until the second result is queued."""
        if isinstance(item, tuple) and len(item) == 2:
            tag, data = item
            if "x2" in data and tag.get_meta_value(_TAG_NODE_INPUT_REF, None):
                if data.as_dict()["x2"] == 2 * expected[0]:
                    await asyncio.wait_for(second_sent.wait(), timeout=60)
                await send(writer, item)
                second_sent.set()
                return
        await send(writer, item)

    def record(
        node: FunctionJobNode, tag: Any, data: Any, *args: Any, **kwargs: Any
    ) -> None:
        """Signal the scan thread once both pipeline records have been submitted."""
        add_record(node, tag, data, *args, **kwargs)
        if node.label == "fn":
            recorded.append(data.as_dict()["x"])
            if len(recorded) == 2:
                both_recorded.set()

    def fail_after_recording() -> None:
        """Fail the scan's third batch after both earlier submissions."""
        assert both_recorded.wait(timeout=60)
        raise RuntimeError("the scan failed on its third batch")

    monkeypatch.setattr(_ChannelWriter, "send", reverse_results)
    monkeypatch.setattr(FunctionJobNode, "_add_pipeline_record", record)
    _gate_scan(monkeypatch, 3, fail_after_recording)
    # Exercise a single-CPU default. The first send needs the second row in flight.
    monkeypatch.setattr(
        os,
        "process_cpu_count" if hasattr(os, "process_cpu_count") else "cpu_count",
        lambda: 1,
    )
    database = InMemoryArrowDatabase()
    job = _function_job(monkeypatch, database, pod_config=PodConfig(max_concurrency=2))
    with pytest.raises(Exception, match="third batch"):
        asyncio.run(
            job.run_async(orchestrator=AsyncPipelineOrchestrator(error_policy=policy))
        )
    assert sorted(X_CALLS) == expected
    assert recorded == expected[::-1]
    # The two computed rows are stored, as on main: two results and two pipeline
    # records of the function node, nothing else.
    stored: dict[str, pa.Table] = {}
    for path in database.list_table_paths():
        table = database.get_all_records(path)
        assert table is not None
        stored[path[-1]] = table
    assert sorted(stored) == ["pdb_v3", "rdb_v1"]
    results = cast("list[float]", stored["rdb_v1"].column("x2").to_pylist())
    assert sorted(results) == [2 * x for x in expected]
    assert stored["pdb_v3"].num_rows == 2


def test_cancelling_a_run_mid_scan_closes_the_scan_on_its_thread(
    project: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A run cancelled while the scan reads: the scan's reader is closed on the thread
    that read it, and no task of the run is left."""
    reading = threading.Event()
    release = threading.Event()
    closed = threading.Event()
    threads: dict[str, int] = {}

    def wait_for_release() -> None:
        """Record the reading thread, signal that the scan reached the gate
        (``reading``) and hold it until the test releases it."""
        threads["read"] = threading.get_ident()
        reading.set()
        assert release.wait(timeout=60)

    _gate_scan(monkeypatch, 2, wait_for_release)
    original_close = fake.FakeReader.close

    def recorded_close(self: Any) -> None:
        """Record the thread that closes a scan of the table's rows, and signal
        the close (``closed``)."""
        if _reads_rows(self._record):
            threads["close"] = threading.get_ident()
            closed.set()
        original_close(self)

    monkeypatch.setattr(fake.FakeReader, "close", recorded_close)
    job = _function_job(monkeypatch)

    async def main() -> set[asyncio.Task[Any]]:
        run = asyncio.ensure_future(job.run_async())
        try:
            # The gate or the run's end, whichever comes first, within a deadline.
            deadline = asyncio.get_running_loop().time() + 60
            while not reading.is_set():
                if run.done():
                    run.result()  # raises the run's own error, if any
                    pytest.fail("the run ended before the scan reached the gate")
                if asyncio.get_running_loop().time() > deadline:
                    pytest.fail("the scan did not reach the gate within 60 s")
                await asyncio.sleep(0.01)
            run.cancel()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await run
        return asyncio.all_tasks() - {asyncio.current_task()}

    left = asyncio.run(main())
    assert left == set()
    assert closed.wait(timeout=60)
    assert threads["close"] == threads["read"]


@pytest.mark.parametrize("batch_rows", [1, 2, None])
def test_every_scan_layout_shows_the_sync_runs_rows(
    project: Any, monkeypatch: pytest.MonkeyPatch, batch_rows: int | None
) -> None:
    """A keyed scan in record batches of one row, two rows or the whole table,
    through a chain of region operators to a function node: the async run shows what
    the sync run shows, row order included."""
    monkeypatch.setattr(fake, "scan_batch_rows", batch_rows or 1000)

    def build() -> PipelineJob:
        job = PipelineJob(name="j", database=InMemoryArrowDatabase())
        with job:
            source = SpiralDBTableSource(
                "p", "wide", tag_only_columns=True, batch_rows=batch_rows or 1000
            )
            kept = source.drop_nulls(["y"], label="kept").map_data(
                {"y": "why"}, label="renamed"
            )
            pairs = kept.batch(batch_size=2, label="pairs")
            kept.group_by(["unit"], label="grouped")
            x_twice.pod(kept.select_data_columns(["x"], label="sx"), label="fn")
            pairs.select_data_columns(["x", "why"], label="pairs_x")
        return job

    sync = build()
    sync.run(orchestrator=SyncPipelineOrchestrator())
    got = build()
    got.run(orchestrator=AsyncPipelineOrchestrator())
    for label in ("kept", "renamed", "pairs", "grouped", "sx", "pairs_x"):
        assert (
            got.nodes[label]
            .as_table(all_info=True)
            .equals(sync.nodes[label].as_table(all_info=True))
        ), label
    # The function node keeps main's async form: rows in completion order. Its
    # rows are compared as (tags, values) pairs, in no order.
    assert sorted(
        repr((_pair(t, d)[0], d.as_dict())) for t, d in got.nodes["fn"].iter_data()
    ) == sorted(
        repr((_pair(t, d)[0], d.as_dict())) for t, d in sync.nodes["fn"].iter_data()
    )


@pytest.mark.parametrize("whole", [False, True])
def test_a_source_that_sends_no_row_collects_every_column(
    project: Any, monkeypatch: pytest.MonkeyPatch, whole: bool
) -> None:
    """A source whose read holds no row (a restriction that matches nothing), its
    successor reading one column: the async collected output keeps every column of
    the node, the unread ones and their source-info columns included, as the sync
    route's output does (CodeRabbit on PR #696: the projected read collected the
    narrowed columns). Every collected entry, the source's and its successor's, is
    of the sync route's class (``RowsOnRead``), also where the source cannot make
    the narrowed read and sends a narrowed form of its whole read (delta review of
    PR #696, finding 2: that source was collected as its whole batches' stream)."""

    def collected(route: str) -> tuple[Any, Any]:
        with monkeypatch.context() as m:
            if whole:
                _read_whole(m)
            job = PipelineJob(name="j", database=InMemoryArrowDatabase())
            with job:
                source = SpiralDBTableSource(
                    "p", "wide", tag_only_columns=True, where={"unit": "nobody"}
                )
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
            return outputs[node], outputs[job.nodes["sx"]]

    got_source, got_selected = collected("async")
    expected_source, expected_selected = collected("sync")
    assert type(got_source) is type(expected_source) is RowsOnRead
    assert type(got_selected) is type(expected_selected) is RowsOnRead
    assert got_selected.as_table(all_info=True).equals(
        expected_selected.as_table(all_info=True)
    )
    got = got_source.as_table(all_info=True)
    expected = expected_source.as_table(all_info=True)
    assert got.num_rows == expected.num_rows == 0
    assert {"y", "blob", "_source_y", "_source_blob"} <= set(got.column_names)
    assert got.schema.equals(expected.schema)


def test_a_failure_to_close_unsent_snapshot_streams_fails_the_source(
    project: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A source admitted with its snapshot batch streams that sends a projected read
    instead closes the unsent streams before its end hook: a failure to close them
    fails the source's output like any other failure, so its successor raises and
    the source's end is never reported (CodeRabbit on PR #696)."""

    class Unsent:
        """Snapshot batch streams that are never read, and fail to close."""

        def __iter__(self) -> "Unsent":
            return self

        def __next__(self) -> Any:
            raise AssertionError("the unsent streams were read")

        def close(self) -> None:
            raise OSError("closing the unsent scan failed")

    monkeypatch.setattr(
        SpiralDBTableSource, "snapshot_batch_streams", lambda self: Unsent()
    )
    ends: list[str] = []

    class Ends(NoOpObserver):
        """Records each node's end."""

        def contextualize(self, *identity_path: str) -> "Ends":
            return self

        def on_node_end(self, node_label: str, node_hash: str) -> None:
            ends.append(node_label)

    job = PipelineJob(name="j", database=InMemoryArrowDatabase())
    with job:
        SpiralDBTableSource("p", "wide", tag_only_columns=True).select_data_columns(
            ["x"], label="sx"
        )
    log = InMemoryArrowDatabase()
    job.nodes["sx"].attach_databases(pipeline_database=log, cache_mode=CacheMode.LOG)
    with pytest.raises(OSError, match="closing the unsent scan failed"):
        job.run(orchestrator=AsyncPipelineOrchestrator(), observer=Ends())
    assert ends == []
    assert not any(
        (log.get_all_records(path) or pa.table({})).num_rows
        for path in log.list_table_paths()
    )


@pytest.mark.parametrize("read", [["x"], ["x", "y", "blob"]], ids=["one", "all"])
def test_a_closed_source_fails_in_its_own_task_as_on_main(
    project: Any, read: list[str]
) -> None:
    """A keyed source closed before an async run, beside an independent in-memory
    branch: as on main, every node's task starts (the closed source's node, its
    successor and the other branch) and the run raises the source's own error from
    its node's read, never while the batch region is decided before any task starts
    (CodeRabbit on PR #696)."""
    starts: list[str] = []

    class Starts(NoOpObserver):
        """Records each node's start."""

        def contextualize(self, *identity_path: str) -> "Starts":
            return self

        def on_node_start(
            self, node_label: str, node_hash: str, tag_schema: Any = None
        ) -> None:
            starts.append(node_label)

    job = PipelineJob(name="j", database=InMemoryArrowDatabase())
    with job:
        source = SpiralDBTableSource("p", "wide", tag_only_columns=True)
        source.select_data_columns(read, label="sx")
        DictSource(
            [{"k": 1, "v": 2, "w": 3}, {"k": 2, "v": 4, "w": 5}],
            tag_columns=["k"],
            tag_only_columns=True,
            source_id="other",
        ).select_data_columns(["v", "w"], label="other_selected")
    source.close()
    with (
        pytest.warns(SourceCheckFailedWarning, match="is closed"),
        pytest.raises(RuntimeError, match="SpiralDBTableSource is closed"),
    ):
        job.run(orchestrator=AsyncPipelineOrchestrator(), observer=Starts())
    spiral_node = next(
        label
        for label, node in job.nodes.items()
        if node.node_type == "source" and label != "other"
    )
    assert {spiral_node, "sx", "other", "other_selected"} <= set(starts)


@pytest.mark.parametrize("materialize_results", [True, False])
def test_a_run_that_keeps_no_result_keeps_no_whole_source_batches(
    project: Any, monkeypatch: pytest.MonkeyPatch, materialize_results: bool
) -> None:
    """A source read whole while its successors read two columns (no projected read),
    in a run that collects no result: the source keeps no whole-width record batch
    for an output nobody reads; in a run that collects them it keeps them once, its
    output (independent review of PR #696, S2)."""
    monkeypatch.setattr(fake, "scan_batch_rows", 1)
    _read_whole(monkeypatch)
    whole: list[int] = []
    original = BatchStreams.__call__

    def recorded(self: Any, batches: Any, **kwargs: Any) -> Any:
        if batches and "blob" in batches[0].schema.names:
            whole.append(sum(b.num_rows for b in batches))
        return original(self, batches, **kwargs)

    monkeypatch.setattr(BatchStreams, "__call__", recorded)
    job = PipelineJob(name="j", database=InMemoryArrowDatabase())
    with job:
        source = SpiralDBTableSource("p", "wide", tag_only_columns=True, batch_rows=1)
        source.select_data_columns(["x"], label="sx")
        source.select_data_columns(["y"], label="sy")
    job.run(
        orchestrator=AsyncPipelineOrchestrator(),
        materialize_results=materialize_results,
    )
    assert whole == ([6] if materialize_results else [])
    assert len(list(job.nodes["sx"].iter_data())) == 6
    assert len(list(job.nodes["sy"].iter_data())) == 6


@pytest.mark.parametrize("read", [["x"], ["x", "y", "blob"]], ids=["one", "all"])
@pytest.mark.parametrize("declares_rows", [False, True])
@pytest.mark.parametrize("replaced", ["async_iter_data", "snapshot_batch_streams"])
def test_a_subclass_that_replaces_one_reader_keeps_mains_route(
    project: Any, replaced: str, declares_rows: bool, read: list[str]
) -> None:
    """A keyed source subclass that replaces only its async reader, or only its
    snapshot batches, is not read through its batches in an async job: it stays on
    main's row route, so its own async reader runs, as on main (CodeRabbit on PR
    #696). A subclass is kept off the batch route by ``table_is_rows`` (a library
    source kind's exact class), and, when it declares ``TABLE_IS_ROWS`` itself, by
    the rule that its async reader and its snapshot batches come from one class
    (CodeRabbit on PR #696: such a subclass was sent the inherited scan); read with
    one column and with every column."""
    calls: list[str] = []

    class OwnReader(SpiralDBTableSource):
        if declares_rows:
            TABLE_IS_ROWS = True

        if replaced == "async_iter_data":

            async def async_iter_data(  # pyright: ignore[reportImplicitOverride]  # the reader under test
                self,
            ) -> AsyncIterator[tuple[Any, Any]]:
                calls.append("async")
                for pair in list(self.iter_data())[:2]:
                    yield pair

        else:

            def snapshot_batch_streams(  # pyright: ignore[reportImplicitOverride]  # the batches under test
                self,
            ) -> Iterator[ArrowTableStream]:
                calls.append("snapshot")
                return super().snapshot_batch_streams()

    job = PipelineJob(name="j", database=InMemoryArrowDatabase())
    with job:
        OwnReader("p", "wide", tag_only_columns=True).select_data_columns(
            read, label="sx"
        )
    job.run(orchestrator=AsyncPipelineOrchestrator())
    rows = len(list(job.nodes["sx"].iter_data()))
    if replaced == "async_iter_data" and declares_rows and read == ["x"]:
        # Main's behaviour, kept: with column demand, a subclass that declares
        # ``TABLE_IS_ROWS`` is projected past its own reader on main's route too
        # (ITL-1798's gate; pre-existing, ITL-1879).
        assert calls == []
        assert rows == 6
    elif replaced == "async_iter_data":
        assert calls == ["async"]
        assert rows == 2
    else:
        # Main reads it through the inherited async reader, never its batches.
        assert calls == []
        assert rows == 6


@pytest.mark.parametrize("read", [["x"], ["x", "y", "blob"]], ids=["one", "all"])
@pytest.mark.parametrize("event", ["refused", "closed"])
def test_a_source_refused_after_admission_is_refused_at_its_first_scan(
    project: Any, monkeypatch: pytest.MonkeyPatch, read: list[str], event: str
) -> None:
    """A keyed source admitted to the async batch region whose check records a
    refusal (or which is closed) after admission and before its node's task scans:
    the first scan raises it, as main's row route does when the source's own reader
    first scans, and no row reaches the successor's log (CodeRabbit on PR #696)."""
    job = PipelineJob(name="j", database=InMemoryArrowDatabase())
    with job:
        source = SpiralDBTableSource("p", "wide", tag_only_columns=True)
        source.select_data_columns(read, label="sx")
    log = InMemoryArrowDatabase()
    job.nodes["sx"].attach_databases(pipeline_database=log, cache_mode=CacheMode.LOG)

    def refused(self: Any) -> bool:
        raise ValueError("the table is now another table")

    admit = SourceJobNode.region_snapshot_batches

    def admitted_then_changed(self: SourceJobNode) -> Any:
        streams = admit(self)
        if event == "closed":
            source.close()
        else:
            with monkeypatch.context() as m:
                m.setattr(SpiralDBTableSource, "_check_table", refused)
                with pytest.raises(ValueError, match="now another table"):
                    _ = source.check_for_new_data()
        return streams

    monkeypatch.setattr(SourceJobNode, "region_snapshot_batches", admitted_then_changed)
    expected = (
        (RuntimeError, "SpiralDBTableSource is closed")
        if event == "closed"
        else (ValueError, "now another table")
    )
    with pytest.raises(expected[0], match=expected[1]):
        job.run(orchestrator=AsyncPipelineOrchestrator())
    assert not any(
        (log.get_all_records(path) or pa.table({})).num_rows
        for path in log.list_table_paths()
    )


@pytest.mark.parametrize("event", ["refused", "closed", "advanced"])
def test_projected_snapshot_checks_origin_before_scanning(
    project: Any, monkeypatch: pytest.MonkeyPatch, event: str
) -> None:
    """Check the origin at the first scan and keep the snapshot's pinned version."""
    source = SpiralDBTableSource("p", "wide", tag_only_columns=True)
    streams = source.pinned_snapshot().projected_batch_streams(["x"])
    assert streams is not None

    if event == "advanced":
        _write_newer_version(project)
        assert source.check_for_new_data() is True
        values = [
            value
            for stream in streams
            for value in cast("list[float]", stream.as_table()["x"].to_pylist())
        ]
        assert sorted(values) == [0.5, 0.5, 1.0, 1.0, 1.5, 1.5]
        return

    if event == "closed":
        source.close()
        expected = (RuntimeError, "SpiralDBTableSource is closed")
    else:

        def refused(self: SpiralDBTableSource) -> bool:
            raise ValueError("the table is now another table")

        monkeypatch.setattr(SpiralDBTableSource, "_check_table", refused)
        expected = (ValueError, "now another table")
        with pytest.raises(expected[0], match=expected[1]):
            _ = source.check_for_new_data()

    fake.scan_log.clear()
    fake.count_log.clear()
    with pytest.raises(expected[0], match=expected[1]):
        _ = next(streams)
    assert not fake.scan_log
    assert not fake.count_log
