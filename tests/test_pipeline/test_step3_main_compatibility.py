"""Compare step 3 execution and public containers with the reviewed main."""

from __future__ import annotations

import asyncio
import io
import json
import operator
import os
import re
import subprocess
import sys
from collections.abc import Callable, Collection, Iterator, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone, tzinfo
from itertools import count, product
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch
from uuid import UUID
from zipfile import ZipFile

import pytest
from deltalake import DeltaTable
from typing_extensions import override

from orcapod import Pipeline, PipelineJob, SourceNode, function_pod
from orcapod.channels import ReadableChannel, WritableChannel
from orcapod.core.nodes.operator_node import OperatorJobNode, OperatorNode
from orcapod.core.nodes.source_node import slot_name_for
from orcapod.core.operators import Join, SelectDataColumns, SelectTagColumns
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.errors import InconsistentSourceError, UnboundSourceError
from orcapod.operators import MergeJoin
from orcapod.pipeline import AsyncPipelineOrchestrator, StatusObserver
from orcapod.pipeline.base import InvocationGraph
from orcapod.pipeline.dag import OrcaDAG
from orcapod.pipeline.networkx_backend import NetworkxBackend
from orcapod.pipeline.observer import NoOpObserver
from orcapod.pipeline.pod_invocation import FunctionInvocation
from orcapod.pipeline.run_summary import RunSummary
from orcapod.pipeline.serialization import OPERATOR_REGISTRY, register_operator
from orcapod.protocols.core_protocols import (
    ArgumentGroup,
    DataProtocol,
    StreamProtocol,
    TagProtocol,
)
from orcapod.sources import CSVSource, DictSource
from orcapod.types import ColumnConfig, ContentHash, Schema, SchemaLike

ROOT = Path(__file__).resolve().parents[2]
MAIN = "26efe35aa0079aed07a29249b6a3d6ac071f805b"
CALLS: list[int] = []


@function_pod(output_keys="out")
def double(x: int) -> int:
    CALLS.append(x)
    return x * 2


def source(name: str, value: int) -> DictSource:
    return DictSource(
        [{"id": 1, "x": value}, {"id": 2, "x": value + 1}],
        source_id=name,
        tag_columns=["id"],
        tag_only_columns=True,
    )


class FrozenClock(datetime):
    @classmethod
    @override
    def now(cls, tz: tzinfo | None = None) -> datetime:
        return cls(2026, 1, 1, tzinfo=timezone.utc).astimezone(tz)


def stored_run(path: Path, mode: str) -> dict[str, Any]:
    """Freeze generated fields so every stored column can be compared."""
    CALLS.clear()
    database = DeltaTableDatabase(path / "data")
    observer = StatusObserver(status_database=DeltaTableDatabase(path / "status"))
    with PipelineJob("compat", database=database) as job:
        double.pod(source("a", 3), label="result_a")
    # A single branch gives generated event IDs the same assignment order in
    # both processes even when the async scheduler is under load.
    job.bind(sources={"a": source("left", 3)})
    results = count(1)
    statuses = count(50)
    correlations = count(100)
    with (
        patch(
            "orcapod.core.data_function.uuid7",
            side_effect=lambda: UUID(int=next(results)),
        ),
        patch("orcapod.core.result_cache.datetime", FrozenClock),
        patch("orcapod.core.nodes.function_node.datetime", FrozenClock),
        patch("orcapod.pipeline.status_observer.datetime", FrozenClock),
        patch(
            "orcapod.pipeline.status_observer.uuid7",
            side_effect=lambda: UUID(int=next(statuses)),
        ),
        patch("uuid.uuid4", side_effect=lambda: UUID(int=next(correlations) << 64)),
    ):
        summary = (
            asyncio.run(job.run_async(observer=observer))
            if mode == "async"
            else job.run(observer=observer)
        )
    tables = {}
    for log in path.rglob("_delta_log"):
        table = DeltaTable(str(log.parent)).to_pyarrow_table()
        tables[str(log.parent.relative_to(path))] = {
            "schema": str(table.schema),
            "rows": sorted(table.to_pylist(), key=repr),
        }
    return {
        "calls": sorted(CALLS),
        "summary": {
            "nodes": {label: asdict(node) for label, node in summary.nodes.items()},
            "job_name": summary.job_name,
            "load_only": summary.load_only,
            "target": summary.target,
            "unchecked_sources": summary.unchecked_sources,
            "ran_nothing": summary.ran_nothing,
            "lost_observer_events": summary.lost_observer_events,
            "conditions": summary.conditions,
            "limits": summary.limits,
            "restricted_source_ids": summary.restricted_source_ids,
        },
        "tables": tables,
    }


@pytest.fixture(scope="module")
def baseline(tmp_path_factory: pytest.TempPathFactory) -> Path | None:
    archive = subprocess.run(
        ["git", "archive", "--format=zip", MAIN, "src"],
        cwd=ROOT,
        capture_output=True,
        check=False,
    )
    if archive.returncode:
        return None
    path = tmp_path_factory.mktemp("step3-main")
    with ZipFile(io.BytesIO(archive.stdout)) as contents:
        contents.extractall(path)
    return path / "src"


def probe(package: Path, *args: str) -> dict[str, Any]:
    output = subprocess.check_output(
        [sys.executable, str(Path(__file__).resolve()), *args],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(map(str, (package, ROOT)))},
        text=True,
        timeout=60,
    )
    return json.loads(output)


def public_edge_iteration(receiver: str) -> dict[str, Any]:
    root = source("root", 3)

    def build() -> Pipeline | PipelineJob:
        graph = (
            PipelineJob("edges", database=InMemoryArrowDatabase())
            if receiver == "job"
            else Pipeline("edges")
        )
        with graph:
            double.pod(root, label="result")
        return graph

    graph, other = build(), build()
    own = graph.nodes["root"], graph.nodes["result"]
    foreign = other.nodes["root"], other.nodes["result"]
    assert own == foreign
    assert own[0] is not foreign[0] and own[1] is not foreign[1]

    edges = graph.dag.edges()
    first = next(edges) if isinstance(edges, Iterator) else None
    searched = graph.dag.edges()
    matched = foreign in searched
    return {
        "type": type(edges).__name__,
        "self_iterating": iter(edges) is edges,
        "first_is_held": first is not None
        and first[0] is own[0]
        and first[1] is own[1],
        "listed": [[up.label, down.label] for up, down in graph.dag.edges()],
        "remaining_after_next": [[up.label, down.label] for up, down in edges],
        "foreign_member": matched,
        "mixed_members": [
            (own[0], foreign[1]) in graph.dag.edges(),
            (foreign[0], own[1]) in graph.dag.edges(),
        ],
        "reversed_member": (own[1], own[0]) in graph.dag.edges(),
        "remaining_after_membership": [[up.label, down.label] for up, down in searched],
    }


@pytest.mark.parametrize("receiver", ["pipeline", "job"])
def test_public_edges_match_main(baseline: Path | None, receiver: str) -> None:
    actual = public_edge_iteration(receiver)
    if baseline is not None:
        assert actual == probe(baseline, "edges", receiver)
    assert actual == {
        "type": "generator",
        "self_iterating": True,
        "first_is_held": True,
        "listed": [["root", "result"]],
        "remaining_after_next": [],
        "foreign_member": True,
        "mixed_members": [True, True],
        "reversed_member": False,
        "remaining_after_membership": [],
    }


class CustomSelect(SelectDataColumns):
    """A plain custom operator without step 1 identity support."""


class CustomJoin(Join):
    """Inherit the library's commutative symmetry."""


class ExplicitCommutativeJoin(CustomJoin):
    @override
    def argument_symmetry(self, streams: Collection[StreamProtocol]) -> ArgumentGroup:
        return frozenset(streams)

    @override
    def identity_structure(self) -> Any:
        return ("custom_join", 1)


class OrderedJoin(CustomJoin):
    @override
    def argument_symmetry(self, streams: Collection[StreamProtocol]) -> ArgumentGroup:
        return tuple(streams)


class IdentifiedOrderedJoin(OrderedJoin):
    @override
    def identity_structure(self) -> Any:
        return ("ordered_join", 1)


class ChooseFirst(IdentifiedOrderedJoin):
    """Return the first input so swapping arguments changes the result."""

    @override
    def validate_nonzero_inputs(self, *streams: StreamProtocol) -> None:
        pass

    @override
    def output_schema(
        self,
        *streams: StreamProtocol,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        return streams[0].output_schema(columns=columns, all_info=all_info)

    @override
    def static_process(self, *streams: StreamProtocol) -> StreamProtocol:
        return streams[0]

    @override
    async def async_execute(
        self,
        inputs: Sequence[ReadableChannel[tuple[TagProtocol, DataProtocol]]],
        output: WritableChannel[tuple[TagProtocol, DataProtocol]],
        *,
        input_pipeline_hashes: Sequence[ContentHash],
    ) -> None:
        async def drain() -> None:
            async for _ in inputs[1]:
                pass

        async with asyncio.TaskGroup() as tasks:
            _ = tasks.create_task(drain())
            async for pair in inputs[0]:
                await output.send(pair)
        await output.close()

    @override
    def identity_structure(self) -> tuple[str, int]:
        return ("choose_first", 1)


class IdentifiedSelect(CustomSelect):
    @override
    def argument_symmetry(self, streams: Collection[StreamProtocol]) -> ArgumentGroup:
        return tuple(streams)[0]

    @override
    def identity_structure(self) -> Any:
        return ("custom_select_x", 1)


CUSTOM_OPERATORS = (
    CustomJoin,
    ExplicitCommutativeJoin,
    OrderedJoin,
    IdentifiedOrderedJoin,
    CustomSelect,
    IdentifiedSelect,
)


@function_pod(output_keys="out")
def adjust(x: int, y: int) -> int:
    return x * 100 + y + 1


def custom_operator_case(
    directory: Path,
    operator: str,
    mode: str,
    receiver: str,
    order: str,
    sources: str,
) -> dict[str, Any]:
    """Observe downstream rows, saved bytes and a fresh load of the same job."""
    directory.mkdir(parents=True, exist_ok=True)

    def csv_source(name: str, column: str, value: int) -> CSVSource:
        path = directory / f"{name}.csv"
        _ = path.write_text(f"id,{column}\n1,{value}\n2,{value + 1}\n")
        return CSVSource(
            str(path), source_id=name, tag_columns=["id"], tag_only_columns=True
        )

    operator_class = next(cls for cls in CUSTOM_OPERATORS if cls.__name__ == operator)
    database = InMemoryArrowDatabase()
    graph = (
        Pipeline("custom_operator")
        if receiver == "pipeline"
        else PipelineJob("custom_operator", database=database)
    )
    unary = issubclass(operator_class, CustomSelect)
    original = (csv_source("a", "x", 2), csv_source("b", "x" if unary else "y", 5))
    repeated = (
        original
        if sources == "shared"
        else (csv_source("c", "x", 12), csv_source("d", "x" if unary else "y", 15))
    )
    second_inputs = repeated[::-1] if order == "reverse" else repeated
    first_args = original[:1] if unary else original
    second_args = second_inputs[:1] if unary else second_inputs
    with graph:
        if issubclass(operator_class, CustomSelect):
            first_pod, second_pod = operator_class(["x"]), operator_class(["x"])
        else:
            first_pod, second_pod = operator_class(), operator_class()
        _ = first_pod(*first_args, label="first")
        second = second_pod(*second_args, label="second")
        _ = (double if unary else adjust).pod(second, label="adjusted")
    job = (
        graph
        if isinstance(graph, PipelineJob)
        else PipelineJob.from_pipeline(
            graph,
            sources={
                stream.source_name: stream for stream in (*first_args, *second_args)
            },
            database=database,
        )
    )

    def observe(target: PipelineJob, *, load_only: bool = False) -> dict[str, Any]:
        summary = (
            asyncio.run(target.run_async(load_only=load_only))
            if mode == "async"
            else target.run(load_only=load_only)
        )
        node = target.function_pods["adjusted"]
        return {
            "ok": summary.ok,
            "computed": summary.nodes["adjusted"].computed,
            "rows": sorted(node.as_table()["out"].to_pylist()),
        }

    path = directory / "job.json"
    with (
        patch("orcapod.pipeline.job.uuid", SimpleNamespace(uuid4=lambda: UUID(int=1))),
        patch("orcapod.__version__", "0.4.0"),
        patch.dict(OPERATOR_REGISTRY),
    ):
        register_operator(operator, operator_class)
        live = observe(job)
        job.save(path)
        saved = path.read_bytes().decode()
        restored = PipelineJob.load(path, database=database)
        loaded = observe(restored, load_only=True)
        restored.save(path)
    return {
        "live": live,
        "loaded": loaded,
        "saved": saved,
        "resaved": path.read_bytes().decode(),
        "operators": sorted(job.operator_pods),
    }


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_r82_reversed_custom_join_keeps_downstream_rows(
    tmp_path: Path, mode: str
) -> None:
    actual = custom_operator_case(
        tmp_path, "CustomJoin", mode, "job", "reverse", "shared"
    )
    assert actual["live"] == {
        "ok": True,
        "computed": 2,
        "rows": [206, 307],
    }
    assert actual["loaded"] == {**actual["live"], "computed": 0}


def custom_operator_matrix(path: Path, operator: str) -> dict[str, Any]:
    result = {}
    for case in product(
        ("sync", "async"),
        ("job", "pipeline"),
        ("forward", "reverse"),
        ("shared", "distinct"),
    ):
        key = "-".join(case)
        result[key] = custom_operator_case(path / key, operator, *case)
    return result


def capture_after_mutation(
    path: Path, mutation: str, mode: str, incoming: str, relation: str, clean: bool
) -> dict[str, Any]:
    """Observe a job whose first branch changes before the second capture."""
    initial = source("left", 3)
    other = source("right", 8)
    final = other if relation == "moves_away" else initial
    offered = (
        final
        if relation == "equal"
        else (initial if relation == "moves_away" else other)
    )
    rewires = mutation in ("rewire", "recompile") and not clean
    before = (initial if relation == "moves_away" else other) if rewires else final
    project = SelectDataColumns(["x"])
    holder = OperatorJobNode(project, (before,), label="holder")
    job = PipelineJob("mutation", database=InMemoryArrowDatabase())
    with job:
        double.pod(holder, label="held_result")
    slot_name = slot_name_for(holder)
    if rewires:
        holder.upstreams = (final,)
    if mutation == "bind":
        job.bind(sources={slot_name: holder})
    elif mutation == "rebind":
        slot = job.source_pods[slot_name]
        slot.bound_source = project(initial if final is other else other)
        # Extending a job requires its captured binding to be restored.
        slot.bound_source = holder
    elif mutation == "recompile":
        job.compile()
    _ = holder.run()

    before_labels = sorted(job.nodes)
    external = project(offered, label="incoming") if incoming == "slot" else None
    try:
        with job:
            step = project(offered, label="incoming") if external is None else external
            double.pod(step, label="new_result")
    except InconsistentSourceError as exc:
        assert sorted(job.nodes) == before_labels
        return {"refused": str(exc)}

    with (
        patch("orcapod.pipeline.job.uuid", SimpleNamespace(uuid4=lambda: UUID(int=1))),
        patch("orcapod.__version__", "0.4.0"),
    ):
        try:
            summary = asyncio.run(job.run_async()) if mode == "async" else job.run()
            rows = {
                label: sorted(job.nodes[label].as_table()["out"].to_pylist())
                for label in ("held_result", "new_result")
            }
        except KeyError:
            return {"legacy_missing_input": True}
        job.save(path)
    return {"ok": summary.ok, "rows": rows, "saved": path.read_text()}


def capture_mutation_matrix(directory: Path, mode: str, clean: bool) -> dict[str, Any]:
    directory.mkdir(parents=True, exist_ok=True)
    results = {}
    for mutation, incoming, relation in product(
        ("rewire", "bind", "rebind", "recompile"),
        ("step", "slot"),
        ("distinct", "equal", "moves_away"),
    ):
        key = f"{mutation}-{incoming}-{relation}"
        results[key] = capture_after_mutation(
            directory / f"{key}.json", mutation, mode, incoming, relation, clean
        )
    return results


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_capture_after_mutation_against_main(
    tmp_path: Path, baseline: Path | None, mode: str
) -> None:
    actual = probe(ROOT / "src", "capture-mutation", str(tmp_path / "head"), mode)
    # Main's capture keys are tied to the original input digest. Start main
    # from the final inputs so its expected rows can also cover rewired jobs.
    expected = (
        probe(baseline, "capture-mutation", str(tmp_path / "main"), mode, "clean")
        if baseline is not None
        else {}
    )
    for key, observed in actual.items():
        if key.endswith("-equal"):
            assert "share a legacy execution identity" in observed["refused"], key
        else:
            rows = (
                {"held_result": [16, 18], "new_result": [6, 8]}
                if key.endswith("-moves_away")
                else {"held_result": [6, 8], "new_result": [16, 18]}
            )
            assert observed["ok"] and observed["rows"] == rows, key
            if key in expected:
                assert observed["rows"] == expected[key]["rows"], key
                if key.startswith(("bind-", "rebind-")):
                    assert observed["saved"] == expected[key]["saved"], key


@pytest.mark.parametrize("operator", [cls.__name__ for cls in CUSTOM_OPERATORS])
def test_custom_operator_execution_matrix(
    tmp_path: Path, baseline: Path | None, operator: str
) -> None:
    if baseline is None:
        pytest.skip("The frozen main revision is unavailable.")
    args = ("operators", str(tmp_path), operator)
    main = probe(baseline, *args)
    branch = probe(ROOT / "src", *args)
    assert branch.keys() == main.keys()
    ordered = operator in {"OrderedJoin", "IdentifiedOrderedJoin"}
    for key, outcome in branch.items():
        if ordered:
            # Main used commutative hashes even for these declared tuple groups.
            assert outcome["live"] == main[key]["live"], key
            assert outcome["loaded"] == main[key]["loaded"], key
            assert outcome["saved"] == outcome["resaved"], key
            if key.endswith("reverse-shared"):
                assert outcome["operators"] == ["first", "second"], key
                assert main[key]["operators"] == ["first"], key
        else:
            assert outcome == main[key], key
        for phase in ("live", "loaded"):
            assert outcome[phase]["ok"], (key, phase)
            assert len(outcome[phase]["rows"]) == 2, (key, phase)


def run_job(job: PipelineJob, mode: str, *, load_only: bool = False) -> RunSummary:
    return (
        asyncio.run(job.run_async(load_only=load_only))
        if mode == "async"
        else job.run(load_only=load_only)
    )


def ordered_case(receiver: str, mode: str) -> dict[str, list[int]]:
    a, b = source("a", 3), source("b", 8)
    database = InMemoryArrowDatabase()
    graph = (
        Pipeline("ordered")
        if receiver == "pipeline"
        else PipelineJob(database=database)
    )
    with graph:
        _ = double.pod(ChooseFirst()(a, b, label="left"), label="first")
        _ = double.pod(ChooseFirst()(b, a, label="right"), label="second")
    job = (
        graph
        if isinstance(graph, PipelineJob)
        else PipelineJob.from_pipeline(
            graph, sources={"a": a, "b": b}, database=database
        )
    )
    assert run_job(job, mode).ok
    return {
        label: sorted(node.as_table()["out"].to_pylist())
        for label, node in job.function_pods.items()
    }


@pytest.mark.parametrize("receiver", ["job", "pipeline"])
@pytest.mark.parametrize("mode", ["sync", "async"])
def test_r83_ordered_custom_operator_keeps_both_branches(
    baseline: Path | None, receiver: str, mode: str
) -> None:
    actual = ordered_case(receiver, mode)
    assert actual == {"first": [6, 8], "second": [16, 18]}
    if baseline is not None:
        main = probe(baseline, "ordered", receiver, mode)
        assert main == {"first": actual["first"]}


@pytest.mark.parametrize("receiver", [Pipeline, PipelineJob])
@pytest.mark.parametrize("replace_export", [False, True])
def test_r84_import_refuses_a_foreign_invocation_output(
    baseline: Path | None,
    receiver: type[Pipeline] | type[PipelineJob],
    replace_export: bool,
) -> None:
    with Pipeline("original") as original:
        first = double.pod(source("a", 3), label="first")
        _ = increment.pod(first, label="second")
    with Pipeline("foreign") as foreign:
        _ = double.pod(source("foreign", 8), label="foreign")
    exported = original.to_invocations()
    assert set(receiver.from_invocations(exported).nodes) == {"a", "first", "second"}
    invocations = (
        exported.invocations[0],
        FunctionInvocation(exported.invocations[1].pod, (foreign.foreign,), "second"),
    )
    outputs = (foreign.foreign, exported.outputs[1])
    malformed = (
        replace(exported, invocations=invocations, outputs=outputs)
        if replace_export
        else InvocationGraph(invocations, exported.source_streams, outputs)
    )
    kind = "job" if receiver is PipelineJob else "pipeline"
    message = (
        f"Capturing source slot 'foreign' from outside this {kind} is not supported "
        "yet (ITL-1559). Pass the source itself, or use node.as_source() to read "
        "another job's stored results."
    )
    with pytest.raises(InconsistentSourceError, match=f"^{re.escape(message)}$"):
        _ = receiver.from_invocations(malformed)
    assert set(receiver.from_invocations(exported).nodes) == {"a", "first", "second"}
    if baseline is not None:
        assert probe(baseline, "exports") == {"positional_outputs": False}


@function_pod(output_keys="result")
def increment(out: int) -> int:
    return out + 1


def tagged(name: str, value: int, *, extra: bool = False) -> DictSource:
    rows = [{"id": 1, "x": value}, {"id": 2, "x": value + 1}]
    if extra:
        for row in rows:
            row["extra"] = row["x"] + 100
    return DictSource(
        rows,
        source_id=name,
        tag_columns=["id", "x"],
        tag_only_columns=["id"],
    )


def blueprint_boundary_case(directory: Path, case: str, mode: str) -> dict[str, Any]:
    graph = Pipeline("boundary")
    bindings: dict[str, StreamProtocol]
    if case == "standalone":
        external = OperatorNode(
            Join(), (tagged("a", 3), tagged("b", 3)), label="external"
        )
        with graph:
            _ = external.select_tag_columns(["id"], label="second")
        bindings = {slot_name_for(external): tagged("replacement", 8)}
        column = "x"
    else:
        a = source("a", 3)
        with graph:
            first = double.pod(a, label="first")
        with graph:
            _ = increment.pod(graph.first if case == "held" else first, label="second")
        bindings = {"a": a}
        column = "result"

    path = directory / "blueprint.json"
    with patch("orcapod.__version__", "0.4.0"):
        graph.save(path)
    job = PipelineJob.from_pipeline(
        graph, sources=bindings, database=InMemoryArrowDatabase()
    )
    assert run_job(job, mode).ok
    return {
        "nodes": sorted(graph.nodes),
        "predecessors": sorted(
            node.label for node in graph.dag.predecessors(graph.second)
        ),
        "saved": path.read_text(),
        "rows": sorted(job.second.as_table()[column].to_pylist()),
    }


@pytest.mark.parametrize("case", ["invocation", "standalone"])
@pytest.mark.parametrize("mode", ["sync", "async"])
def test_blueprint_capture_boundary_against_main(
    tmp_path: Path, baseline: Path | None, case: str, mode: str
) -> None:
    args = ("blueprint", str(tmp_path), case, mode)
    actual = probe(ROOT / "src", *args)
    assert actual["rows"] == ([8, 9] if case == "standalone" else [7, 9])
    if baseline is not None:
        assert actual == probe(baseline, *args)


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_r85_refuses_late_capture_of_compiled_blueprint_step(
    tmp_path: Path, baseline: Path | None, mode: str
) -> None:
    a = source("a", 3)
    with Pipeline("boundary") as graph:
        first = double.pod(a, label="first")

    path = tmp_path / "preserved.json"
    with patch("orcapod.__version__", "0.4.0"):
        graph.save(path)
        recorded = path.read_bytes()
        with graph:
            with pytest.raises(
                InconsistentSourceError,
                match="compiled blueprint step 'first'.*original invocation stream",
            ):
                _ = increment.pod(graph.first, label="second")
        graph.save(path)
    assert path.read_bytes() == recorded
    assert set(graph.nodes) == {"a", "first"}

    with graph:
        _ = increment.pod(first, label="second")
    job = PipelineJob.from_pipeline(
        graph, sources={"a": a}, database=InMemoryArrowDatabase()
    )
    assert run_job(job, mode).ok
    assert sorted(job.second.as_table()["result"].to_pylist()) == [7, 9]
    if baseline is not None:
        legacy = probe(baseline, "blueprint", str(tmp_path), "held", mode)
        invocation = probe(baseline, "blueprint", str(tmp_path), "invocation", mode)
        assert legacy["rows"] == []
        assert legacy["predecessors"] != invocation["predecessors"] == ["first"]
        assert legacy["saved"] != invocation["saved"]
        assert len(legacy["nodes"]) == 4


@function_pod(output_keys="out")
def triple(x: int) -> int:
    return x * 3


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("schema_change", [False, True], ids=["wire-key", "schema"])
def test_r87_refuses_rewiring_a_captured_descriptor(
    mode: str, schema_change: bool, tmp_path: Path
) -> None:
    a, b = tagged("a", 3), tagged("b", 3)
    descriptor = OperatorNode(Join(), (a, b), label="external")
    slot = slot_name_for(descriptor)
    path = tmp_path / "blueprint.json"

    def capture(external: OperatorNode) -> tuple[Pipeline, StreamProtocol]:
        with Pipeline("rewired") as graph:
            first = SelectTagColumns(["id"])(external, label="original")
            _ = double.pod(first, label="early")
        return graph, first

    control, original = capture(OperatorNode(Join(), (a, b), label="external"))
    with control:
        _ = triple.pod(original, label="late")
    control.save(path)
    expected = path.read_bytes()

    graph, first = capture(descriptor)
    graph.save(path)
    before = path.read_bytes()
    inputs = (a, tagged("extra", 3, extra=True)) if schema_change else (a, b, b)

    with graph:
        with pytest.raises(
            InconsistentSourceError,
            match="Cannot rewire.*external.*captured blueprint.*new descriptor",
        ):
            descriptor.upstreams = inputs
    graph.save(path)
    assert path.read_bytes() == before
    assert slot_name_for(descriptor) == slot

    descriptor.upstreams = (a, b)
    with graph:
        _ = triple.pod(first, label="late")
    graph.save(path)
    assert path.read_bytes() == expected

    assert set(graph.nodes) == {slot, "original", "early", "late"}
    for label in ("early", "late"):
        assert {node.label for node in graph.dag.predecessors(graph.nodes[label])} == {
            "original"
        }
    job = PipelineJob.from_pipeline(
        graph,
        sources={slot: tagged("replacement", 30)},
        database=InMemoryArrowDatabase(),
    )
    assert run_job(job, mode).ok
    assert sorted(job.early.as_table()["out"].to_pylist()) == [60, 62]
    assert sorted(job.late.as_table()["out"].to_pylist()) == [90, 93]


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_r87_compile_refuses_a_changed_slot_schema(
    mode: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    descriptor = OperatorNode(
        Join(), (tagged("a", 3), tagged("b", 3)), label="external"
    )
    slot = slot_name_for(descriptor)
    with Pipeline("changed_schema") as graph:
        first = SelectTagColumns(["id"])(descriptor, label="original")
        _ = double.pod(SelectDataColumns(["x"])(first), label="early")
    path = tmp_path / "blueprint.json"
    graph.save(path)
    before = path.read_bytes()
    held_slot = graph.nodes[slot]

    # Simulate an external schema refresh independently of the guarded setter.
    replacement = tagged("extra", 3, extra=True)
    with monkeypatch.context() as changing:
        changing.setattr(descriptor, "output_schema", replacement.output_schema)
        changing.setattr(
            descriptor,
            "_typed_zero_row_table",
            replacement._typed_zero_row_table,  # pyright: ignore[reportPrivateUsage]  # coherent Arrow schema for the refreshed metadata
        )
        with pytest.raises(
            InconsistentSourceError, match="Cannot recompile.*slot.*schema changed"
        ):
            with graph:
                pass
        assert graph.nodes[slot] is held_slot

    graph.save(path)
    assert path.read_bytes() == before
    job = PipelineJob.from_pipeline(
        graph,
        sources={slot: tagged("replacement", 30)},
        database=InMemoryArrowDatabase(),
    )
    assert run_job(job, mode).ok
    assert sorted(job.early.as_table()["out"].to_pylist()) == [60, 62]


def cross_store_case(
    directory: Path, case: str, mode: str, action: str
) -> dict[str, Any]:
    directory.mkdir(parents=True, exist_ok=True)
    database = DeltaTableDatabase(directory / "store")
    path = directory / "job.json"

    def csv_source(name: str, column: str, value: int) -> CSVSource:
        csv_path = directory / f"{name}.csv"
        _ = csv_path.write_text(f"id,{column}\n1,{value}\n2,{value + 1}\n")
        return CSVSource(
            str(csv_path), source_id=name, tag_columns=["id"], tag_only_columns=True
        )

    with (
        patch.dict(OPERATOR_REGISTRY),
        patch("orcapod.pipeline.job.uuid", SimpleNamespace(uuid4=lambda: UUID(int=1))),
        patch("orcapod.__version__", "0.4.0"),
    ):
        register_operator("ChooseFirst", ChooseFirst)
        register_operator("CustomJoin", CustomJoin)
        if action == "write":
            with PipelineJob("cross_store", database=database) as job:
                a = csv_source("a", "x", 3)
                if case == "commutative":
                    b = csv_source("b", "y", 5)
                    _ = CustomJoin()(a, b, label="first")
                    joined = CustomJoin()(b, a, label="second")
                    _ = adjust.pod(joined, label="result")
                elif case == "ordered":
                    b = csv_source("b", "x", 8)
                    _ = double.pod(ChooseFirst()(a, b, label="left"), label="first")
                    _ = double.pod(ChooseFirst()(b, a, label="right"), label="second")
                else:
                    first = double.pod(a, label="first")
                    _ = increment.pod(first, label="second")
            summary = run_job(job, mode)
            job.save(path)
        else:
            job = PipelineJob.load(path, database=database)
            summary = run_job(job, mode, load_only=True)
    assert summary.ok
    return {
        label: {
            "rows": sorted(
                node.as_table()[
                    "result" if case == "functions" and label == "second" else "out"
                ].to_pylist()
            ),
            "computed": summary.nodes[label].computed,
            "reused": summary.nodes[label].reused,
        }
        for label, node in job.function_pods.items()
    }


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("case", ["functions", "commutative", "ordered"])
def test_saved_jobs_read_each_others_stores(
    tmp_path: Path, baseline: Path | None, case: str, mode: str
) -> None:
    if baseline is None:
        pytest.skip("The frozen main revision is unavailable.")
    branch = ROOT / "src"
    wire = []
    for index, (writer, reader) in enumerate(((baseline, branch), (branch, baseline))):
        directory = tmp_path / str(index)
        args = ("cross-store", str(directory), case, mode)
        written = probe(writer, *args, "write")
        read = probe(reader, *args, "read")
        assert written.keys() == read.keys()
        if case == "ordered":
            assert {label: values["rows"] for label, values in written.items()} == (
                {"first": [6, 8]}
                if writer == baseline
                else {"first": [6, 8], "second": [16, 18]}
            )
        for label, entry in written.items():
            assert entry == {"rows": read[label]["rows"], "computed": 2, "reused": 0}
            assert read[label]["computed"] == 0
            assert read[label]["reused"] == 2
        wire.append(
            (directory / "job.json")
            .read_bytes()
            .replace(str(directory).encode(), b"<fixture>")
        )
    if case != "ordered":
        assert wire[0] == wire[1]


class NodeStarts(NoOpObserver):
    def __init__(self) -> None:
        self.addresses: dict[str, str] = {}
        self.ends: dict[str, str] = {}
        self.uri = ""

    @override
    def on_run_start(self, run_id: str, pipeline_uri: str = "") -> None:
        self.uri = pipeline_uri

    @override
    def on_node_end(self, node_label: str, node_hash: str) -> None:
        self.ends[node_label] = node_hash

    @override
    def on_node_start(
        self, node_label: str, node_hash: str, tag_schema: SchemaLike | None = None
    ) -> None:
        self.addresses[node_label] = node_hash


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_legacy_keys_and_observer_addresses_survive_binding(mode: str) -> None:
    dataset = source("a", 3)
    with Pipeline("fallback") as blueprint:
        slot = SourceNode.from_stream(dataset, name="a")
        double.pod(CustomSelect(["x"])(slot, label="step"), label="result")
    job = PipelineJob.from_pipeline(blueprint, database=InMemoryArrowDatabase())
    keys = {attrs["label"]: key for key, attrs in job._hash_graph.nodes.items()}
    assert keys["step"].startswith("legacy:")
    assert keys["result"].startswith("legacy:")
    for dataset in (dataset, source("replacement", 13)):
        job.bind(sources={"a": dataset})
        observer = NodeStarts()
        summary = (
            asyncio.run(job.run_async(observer=observer))
            if mode == "async"
            else job.run(observer=observer)
        )
        assert observer.addresses == {
            label: job.nodes[label].content_hash().to_string() for label in keys
        }
        assert set(summary.nodes) == {"result"}
        job.compile()
        assert {
            attrs["label"]: key for key, attrs in job._hash_graph.nodes.items()
        } == keys
        assert set(job._hash_graph.nodes) == set(keys.values())


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_run_rows_and_uri_match_main(
    tmp_path: Path, baseline: Path | None, mode: str
) -> None:
    actual = probe(ROOT / "src", str(tmp_path / "branch"), mode)
    assert actual["calls"] == [3, 4]
    assert set(actual["summary"]["nodes"]) == {"result_a"}
    assert actual["summary"]["nodes"]["result_a"]["computed"] == 2
    if baseline is not None:
        assert actual == probe(baseline, str(tmp_path / "main"), mode)


def public_listings(graph: Pipeline | PipelineJob) -> dict[str, Any]:
    """Record public labels and adjacency with the node each label refers to."""
    dag = graph.dag
    listed = list(dag.nodes())
    assert sorted(map(id, listed)) == sorted(map(id, graph.nodes.values()))
    for label, node in graph.nodes.items():
        assert getattr(graph, label) is node

    def adjacency(node: Any) -> list[Any]:
        values = []
        for related in (
            dag.predecessors(node),
            dag.successors(node),
            dag.ancestors(node),
        ):
            assert isinstance(related, frozenset)
            assert hash(related) == hash(frozenset(iter(related)))
            values.append(sorted(other.label for other in related))
        return [*values, dag.in_degree(node)]

    def identity(node: Any) -> str:
        try:
            return node.content_hash().to_string()
        except UnboundSourceError:
            return node.node_hash().to_string()

    return {
        "nodes": {label: identity(node) for label, node in graph.nodes.items()},
        "source_pods": sorted(graph.source_pods),
        "function_pods": sorted(graph.function_pods),
        "operator_pods": sorted(graph.operator_pods),
        "dag_nodes": sorted(node.label for node in listed),
        "dag_iter": sorted(node.label for node in dag),
        "topological_sort": sorted(node.label for node in dag.topological_sort()),
        "edges": sorted((up.label, down.label) for up, down in dag.edges()),
        "adjacency": {node.label: adjacency(node) for node in listed},
        "runnable": {label: graph.is_runnable(label) for label in graph.nodes}
        if isinstance(graph, PipelineJob)
        else {},
    }


def public_lifecycle(path: Path, mode: str) -> dict[str, Any]:
    """Compare label assignment and observer addresses across the graph lifecycle."""
    database = InMemoryArrowDatabase()
    job = PipelineJob("compat", database=database)

    def csv_source(name: str, first: int) -> CSVSource:
        file = path.with_name(f"{name}.csv")
        file.write_text(f"id,x\n1,{first}\n2,{first + 1}\n")
        return CSVSource(
            str(file), source_id=name, tag_columns=["id"], tag_only_columns=True
        )

    with job:
        double.pod(csv_source("a", 3), label="d")
        select = SelectDataColumns(["x"])(csv_source("b", 8), label="select")
        double.pod(select, label="d")
    public = {
        "captured": public_listings(job),
        "blueprint": public_listings(job.pipeline),
    }
    job.compile()
    public["recompiled"] = public_listings(job)

    def observe(job: PipelineJob, *, load_only: bool = False) -> dict[str, Any]:
        observer = NodeStarts()
        if mode == "async":
            asyncio.run(job.run_async(observer=observer, load_only=load_only))
        else:
            job.run(observer=observer, load_only=load_only)
        return {
            "starts": observer.addresses,
            "ends": observer.ends,
            "uri": observer.uri,
        }

    fixed_run_id = UUID("01234567-89ab-4def-8abc-0123456789ab")
    with (
        patch("orcapod.pipeline.job.uuid", SimpleNamespace(uuid4=lambda: fixed_run_id)),
        patch("orcapod.__version__", "0.4.0"),
    ):
        addresses = {"first": observe(job)}
        job.save(path)
    public["run"] = public_listings(job)
    job.bind(sources={"a": csv_source("replacement", 13)})
    addresses["rebound"] = observe(job)
    loaded = PipelineJob.load(path, database=database)
    public["loaded"] = public_listings(loaded)
    for node in (*loaded.function_pods.values(), *loaded.operator_pods.values()):
        node.clear_cache()
    public["cleared"] = public_listings(loaded)
    addresses["loaded"] = observe(loaded, load_only=True)
    rows = {
        label: sorted(node.as_table()["out"].to_pylist())
        for label, node in loaded.function_pods.items()
    }
    return {
        "listings": public,
        "addresses": addresses,
        "rows": rows,
        "saved": path.read_text(),
    }


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_r65_duplicate_explicit_labels_and_public_lifecycle_match_main(
    tmp_path: Path, baseline: Path | None, mode: str
) -> None:
    actual = probe(ROOT / "src", "public", str(tmp_path / "branch.json"), mode)
    assert set(actual["rows"]) == {"d_1", "d_2"}
    assert sorted(actual["rows"].values()) == [[6, 8], [16, 18]]
    for state in ("first", "rebound", "loaded"):
        addresses = actual["addresses"][state]
        assert addresses["starts"] == addresses["ends"]
        assert addresses["starts"]
        assert all(
            digest.startswith(("content_hash_v1:", "semantic_v1:"))
            for digest in addresses["starts"].values()
        )
    if baseline is not None:
        assert actual == probe(baseline, "public", str(tmp_path / "main.json"), mode)


@dataclass(frozen=True, order=True)
class Vertex:
    key: str
    metadata: str = field(compare=False)


def standalone_edge_operands(alias_end: str) -> dict[str, Any]:
    held = Vertex("held", "vertex registration")
    alias = Vertex("held", "edge registration")
    other = Vertex("other", "other endpoint")
    graph: OrcaDAG[Vertex] = OrcaDAG()
    graph.add_node(other)
    graph.add_node(held)
    up, down = (alias, other) if alias_end == "source" else (other, alias)
    graph.add_edge(up, down)
    # Equal operands on a repeated insertion keep the original edge keys.
    duplicate = (held, other) if alias_end == "source" else (other, held)
    graph.add_edge(*duplicate)
    return {
        "nodes": [node.metadata for node in graph.nodes()],
        "edges": [[u.metadata, v.metadata] for u, v in graph.edges()],
        "successors": [node.metadata for node in graph.successors(up)],
        "predecessors": [node.metadata for node in graph.predecessors(down)],
        "ancestors": [node.metadata for node in graph.ancestors(down)],
        "topological": [node.metadata for node in graph.topological_sort()],
        "deterministic": [
            node.metadata for node in graph.topological_sort_deterministic()
        ],
    }


@pytest.mark.parametrize("alias_end", ["source", "target"])
def test_standalone_dag_retains_edge_operands(
    baseline: Path | None, alias_end: str
) -> None:
    actual = standalone_edge_operands(alias_end)
    if baseline is not None:
        assert actual == probe(baseline, "standalone-edges", alias_end)
    assert actual["nodes"] == ["other endpoint", "vertex registration"]
    if alias_end == "source":
        assert actual["edges"] == [["vertex registration", "other endpoint"]]
        assert actual["predecessors"] == actual["ancestors"] == ["edge registration"]
        assert actual["topological"] == ["edge registration", "other endpoint"]
    else:
        assert actual["edges"] == [["other endpoint", "edge registration"]]
        assert actual["successors"] == ["edge registration"]
        assert actual["deterministic"] == ["other endpoint", "edge registration"]


def standalone_join(binding: str, order: str, state: str) -> dict[str, Any]:
    with Pipeline("blueprint") as blueprint:
        double.pod(source("slot", 0), label="output")
    left = source("left", 3)
    right = left if binding == "same" else source("right", 8)
    first, second = (
        PipelineJob.from_pipeline(
            blueprint, sources={"slot": bound}, database=InMemoryArrowDatabase()
        )
        for bound in (left, right)
    )
    inputs = (first.output, second.output)
    if order == "reverse":
        inputs = inputs[::-1]
    if state == "warm":
        first.run()
        second.run()
    CALLS.clear()
    operator = MergeJoin()
    operator.validate_inputs(*inputs)
    joined = OperatorJobNode(operator, inputs, label="combined")
    return {
        "rows": joined.run().as_table()["out"].to_pylist(),
        "equal_content": inputs[0].content_hash() == inputs[1].content_hash(),
        "computed_inputs": sorted(CALLS),
    }


@pytest.mark.parametrize("binding", ["distinct", "same"])
@pytest.mark.parametrize("order", ["forward", "reverse"])
@pytest.mark.parametrize("state", ["cold", "warm"])
@pytest.mark.filterwarnings("ignore:MergeJoin is provisional")
def test_standalone_join_of_two_job_instances_matches_main(
    baseline: Path | None, binding: str, order: str, state: str
) -> None:
    rows = [[6, 6], [8, 8]] if binding == "same" else [[6, 16], [8, 18]]
    if order == "reverse":
        rows = [row[::-1] for row in rows]
    cold_calls = [3, 4] if binding == "same" else [3, 4, 8, 9]
    expected = {
        "rows": rows,
        "equal_content": binding == "same",
        "computed_inputs": [] if state == "warm" else cold_calls,
    }
    if baseline is not None:
        assert expected == probe(baseline, "standalone-join", binding, order, state)
    assert standalone_join(binding, order, state) == expected


@function_pod(output_keys="adjusted")
def adjust_output(out: int) -> int:
    return out + 1


def standalone_graph_surface() -> dict[str, Any]:
    """Observe public topology, object representatives, views, and graph errors."""

    def caught(call: Callable[[], Any]) -> Any:
        try:
            return call()
        except Exception as error:
            return [type(error).__name__, str(error)]

    def adjacency(nodes: frozenset[Any], describe: Callable[[Any], str]) -> list[Any]:
        return [type(nodes).__name__, sorted(map(describe, nodes))]

    def topology(
        dag: Any, describe: Callable[[Any], str], operands: dict[str, Any]
    ) -> dict[str, Any]:
        return {
            "length": len(dag),
            "iteration": [describe(node) for node in dag],
            "vertices": [describe(node) for node in dag.nodes()],
            "edges": [[describe(up), describe(down)] for up, down in dag.edges()],
            "topological": caught(
                lambda: [describe(node) for node in dag.topological_sort()]
            ),
            "deterministic": caught(
                lambda: [
                    describe(node) for node in dag.topological_sort_deterministic()
                ]
            ),
            "operands": {
                name: {
                    "contains": caught(lambda: node in dag),
                    "attributes": caught(lambda: dict(dag.node_attrs(node))),
                    "in_degree": caught(lambda: dag.in_degree(node)),
                    "successors": caught(
                        lambda: adjacency(dag.successors(node), describe)
                    ),
                    "predecessors": caught(
                        lambda: adjacency(dag.predecessors(node), describe)
                    ),
                    "ancestors": caught(
                        lambda: adjacency(dag.ancestors(node), describe)
                    ),
                }
                for name, node in operands.items()
            },
        }

    def vertex_view(
        view: Any, node: Any, other: Any, describe: Callable[[Any], str]
    ) -> dict[str, Any]:
        def members(vertices: set[Any]) -> list[str]:
            return sorted("missing" if v is other else describe(v) for v in vertices)

        return {
            "length": len(view),
            "member": node in view,
            "disjoint": view.isdisjoint([other]),
            "equal": view == set(view),
            "subset": view <= set(view),
            "proper_subset": view < (set(view) | {other}),
            "superset": view >= {node},
            "proper_superset": view > {node},
            "union": members(view | {other}),
            "intersection": members(view & {node, other}),
            "difference": members(view - {node}),
            "reverse_difference": members({node, other} - view),
            "symmetric_difference": members(view ^ {node, other}),
            "reversed": caught(lambda: list(reversed(view)) == list(view)[::-1]),
        }

    @dataclass(frozen=True, order=True)
    class Vertex:
        key: int
        name: str = field(compare=False)

    cases = {}
    for dag in (OrcaDAG[Vertex](), NetworkxBackend[Vertex]()):
        backend = type(dag).__name__
        root = Vertex(1, "registered root")
        leaf = Vertex(2, "registered leaf")
        alias_root = Vertex(1, "edge root")
        alias_leaf = Vertex(2, "edge leaf")
        missing = Vertex(3, "missing")
        isolated = Vertex(0, "isolated")
        describe = operator.attrgetter("name")
        operands = {
            "root": root,
            "leaf": leaf,
            "root alias": alias_root,
            "leaf alias": alias_leaf,
            "missing": missing,
            "isolated": isolated,
        }
        cases[f"{backend} empty"] = topology(dag, describe, {})
        first_vertex = dag.add_node(root, marker=42)
        dag.add_node(leaf)
        view: Any = dag.nodes()
        attrs: Any = view.mapping if isinstance(dag, OrcaDAG) else view
        before = (
            dict(attrs[root]) if isinstance(attrs[root], dict) else repr(attrs[root])
        )
        dag.add_node(alias_root, label="merged")
        dag.node_attrs(root)["marker"] = 43
        first_edge = dag.add_edge(alias_root, alias_leaf)
        dag.add_edge(root, leaf)
        dag.add_node(isolated)
        after = (
            dict(attrs[root]) if isinstance(attrs[root], dict) else repr(attrs[root])
        )
        cases[backend] = {
            "topology": topology(dag, describe, operands),
            "view": vertex_view(view, root, missing, describe),
            "view_attributes": [before, after],
            "mutator_returns": [first_vertex, first_edge],
        }
        dag.add_edge(leaf, root)
        cyclic = topology(dag, describe, {})
        cases[f"{backend} cycle"] = {
            kind: cyclic[kind] for kind in ("topological", "deterministic")
        }

    for receiver in (Pipeline, PipelineJob):
        root = source("slot", 3)
        with receiver("compiled") as graph:
            output = double.pod(root, label="step")
            adjust_output.pod(output, label="output")
        with receiver("compiled") as other:
            output = double.pod(root, label="step")
            adjust_output.pod(output, label="output")
        own = graph.nodes["slot"], graph.nodes["step"], graph.nodes["output"]
        alias = other.nodes["step"]
        dag = graph.dag
        describe = operator.attrgetter("label")
        topology_before = topology(dag, describe, {node.label: node for node in own})
        view = dag.nodes()
        # Compiled graph policy changes are compared separately from shared behavior.
        cases[receiver.__name__] = {
            "topology": topology_before,
            "view": vertex_view(view, own[0], "unregistered", describe),
            "labels": list(graph.nodes),
            "label_objects": [getattr(graph, node.label) is node for node in own],
            "view_mapping": [
                view.mapping[node] == dag.node_attrs(node) for node in own
            ],
            "policy": {
                "graph_property": hasattr(graph, "graph"),
                "foreign_member": caught(lambda: alias in dag),
                "foreign_view_member": caught(lambda: alias in view),
                "foreign_degree": caught(lambda: dag.in_degree(alias)),
                "add_node": caught(lambda: dag.add_node(alias, marker=42)),
                "add_edge": caught(lambda: dag.add_edge(own[0], own[2])),
            },
        }

    def build_job() -> PipelineJob:
        with PipelineJob("result", database=InMemoryArrowDatabase()) as job:
            double.pod(root_source, label="output")
        return job

    root_source = source("slot", 3)
    job, twin = build_job(), build_job()
    dag = OrcaDAG[Any]()
    dag.add_edge(job.nodes["slot"], job.nodes["output"])
    original, alias = job.nodes["output"], twin.nodes["output"]
    outputs = AsyncPipelineOrchestrator().run(dag).node_outputs
    cases["async equal alias"] = {
        "equal": alias == original,
        "distinct": alias is not original,
        "member": alias in outputs,
        "rows": caught(lambda: outputs[alias].as_table()["out"].to_pylist()),
        "cached_identity": caught(lambda: outputs[alias] is outputs[original]),
        "iterates_original": any(node is original for node in outputs),
    }
    outputs = AsyncPipelineOrchestrator().run(dag).node_outputs
    job.bind(sources={"slot": source("replacement", 8)})
    cases["async result after rebind"] = {
        "member": original in outputs,
        "rows": caught(lambda: outputs[original].as_table()["out"].to_pylist()),
    }

    with Pipeline("blueprint") as blueprint:
        double.pod(source("slot", 0), label="output")
    first, second = (
        PipelineJob.from_pipeline(
            blueprint,
            sources={"slot": source(name, value)},
            database=InMemoryArrowDatabase(),
        )
        for name, value in (("first", 3), ("second", 8))
    )
    first.run()
    second.run()
    inputs = first.nodes["output"], second.nodes["output"]
    join = MergeJoin()
    join.validate_inputs(*inputs)
    combined = OperatorJobNode(join, inputs, label="combined")
    rows = combined.run().as_table()["out"].to_pylist()
    trace = combined.trace({"id": 1}, "out")
    cases["standalone join provenance"] = {
        "rows": rows,
        "matched": trace.matched,
        "cells": [[cell.source_id, cell.value] for cell in trace.source_cells()],
        "absence": {
            name: caught(lambda: combined.why_missing(name, "row_0").status)
            for name in ("first", "second", "dict_v1:first", "dict_v1:second", "slot")
        },
    }
    return cases


@pytest.mark.filterwarnings("ignore:MergeJoin is provisional")
def test_standalone_and_compiled_graph_operations_match_main(
    baseline: Path | None,
) -> None:
    if baseline is None:
        pytest.skip(f"Reviewed main commit {MAIN} is unavailable")
    main = probe(baseline, "graph-surface")
    actual = standalone_graph_surface()
    for receiver in ("Pipeline", "PipelineJob"):
        main_policy = main[receiver].pop("policy")
        policy = actual[receiver].pop("policy")
        assert main_policy == {
            "graph_property": True,
            "foreign_member": True,
            "foreign_view_member": True,
            "foreign_degree": 1,
            "add_node": None,
            "add_edge": None,
        }
        assert policy["graph_property"] is False
        assert policy["foreign_member"][0] == "UndefinedGraphMembershipError"
        assert policy["foreign_view_member"] == policy["foreign_member"]
        assert policy["foreign_degree"][0] == "KeyError"
        assert (
            policy["add_node"]
            == policy["add_edge"]
            == [
                "TypeError",
                "Pipeline DAG topology is read-only. Use the pipeline API.",
            ]
        )
    assert actual == main


if __name__ == "__main__":
    args = sys.argv[1:]
    if args[0] == "graph-surface":
        print(json.dumps(standalone_graph_surface()))
    elif args[0] == "edges":
        print(json.dumps(public_edge_iteration(args[1])))
    elif args[0] == "standalone-edges":
        print(json.dumps(standalone_edge_operands(args[1])))
    elif args[0] == "standalone-join":
        print(json.dumps(standalone_join(args[1], args[2], args[3])))
    elif args[0] == "public":
        print(json.dumps(public_lifecycle(Path(args[1]), args[2]), default=str))
    elif args[0] == "operators":
        print(json.dumps(custom_operator_matrix(Path(args[1]), args[2])))
    elif args[0] == "capture-mutation":
        print(
            json.dumps(capture_mutation_matrix(Path(args[1]), args[2], "clean" in args))
        )
    elif args[0] == "ordered":
        print(json.dumps(ordered_case(args[1], args[2])))
    elif args[0] == "blueprint":
        print(json.dumps(blueprint_boundary_case(Path(args[1]), args[2], args[3])))
    elif args[0] == "cross-store":
        print(json.dumps(cross_store_case(Path(args[1]), args[2], args[3], args[4])))
    elif args[0] == "exports":
        print(
            json.dumps(
                {"positional_outputs": hasattr(InvocationGraph((), {}), "outputs")}
            )
        )
    else:
        print(json.dumps(stored_run(Path(args[0]), args[1]), default=str))
