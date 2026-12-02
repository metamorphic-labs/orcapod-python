"""Compiled graphs keyed by node hash behave as main, but for the accepted refusals.

ITL-1848 (step 3 of ITL-1559) keys a compiled pipeline's or job's nodes by node hash. The
governing condition is that nothing changes main's behaviour without a solid reason. Each
case below runs in this checkout and, in a separate interpreter, on the reviewed main
commit (``MAIN``, extracted with ``git archive``), and the two outcomes are compared. Every
difference is named by its code and asserted on both sides:

- R-IN: ``object in compiled_dag`` is refused for an object that is not one of the DAG's
  own nodes (``UndefinedGraphMembershipError``); main compared by equality.
- R-GRAPH: the ``graph`` attribute of a pipeline or job is gone.
- R-53/54: one source object read through an explicit slot and directly, one name.
- R-MIX: the same, under two names.
- ROWS-37-38: an explicit slot and another source object with the same name (two slots
  with one node hash).
- REWIRE-87: setting a captured step's ``upstreams`` to other streams.
- LOAD-DUP: loading a pipeline file in which two distinct nodes share one node hash.

Everything else (labels, the compiled DAG, rows, stored tables, saved bytes, bind, rebind,
unbind and the ITL-1469 refusals) must be identical. When the main commit is not available
(a shallow clone), only this checkout's outcome is checked.
"""

from __future__ import annotations

import asyncio
import io
import json
import os
import subprocess
import sys
from collections.abc import Callable
from datetime import datetime, timezone, tzinfo
from itertools import count
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import patch
from uuid import UUID
from zipfile import ZipFile

import pytest
from deltalake import DeltaTable
from typing_extensions import override

from orcapod import Pipeline, PipelineJob, SourceNode, function_pod
from orcapod.core.nodes.function_node import FunctionJobNode, FunctionNode
from orcapod.core.nodes.operator_node import OperatorJobNode, OperatorNode
from orcapod.core.operators import Join, SelectDataColumns
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.sources import DictSource

ROOT = Path(__file__).resolve().parents[2]
MAIN = "2075e85e2c9418444ec5368e800f71d354fd0b5e"
MODES = ["sync", "async"]
FIXED_RUN_ID = UUID("01234567-89ab-4def-8abc-0123456789ab")


@function_pod(output_keys="doubled")
def double(x: int) -> int:
    return 2 * x


@function_pod(output_keys="tripled")
def triple(x: int) -> int:
    return 3 * x


@function_pod(output_keys="plus")
def plus_one(doubled: int) -> int:
    return doubled + 1


@function_pod(output_keys="total")
def total(x: int, y: int) -> int:
    return x + y


def source(name: str, base: int, *, column: str = "x") -> DictSource:
    """Two tag columns and two data columns, so every step sees several of each."""
    return DictSource(
        [
            {"id": 1, "part": "p", column: base, f"{column}_note": "n"},
            {"id": 2, "part": "q", column: base + 1, f"{column}_note": "m"},
        ],
        source_id=name,
        tag_columns=["id", "part"],
        tag_only_columns=True,
    )


class FrozenClock(datetime):
    @classmethod
    @override
    def now(cls, tz: tzinfo | None = None) -> datetime:
        return cls(2026, 1, 1, tzinfo=timezone.utc).astimezone(tz)


def caught(action: Callable[[], Any]) -> Any:
    """The action's value, or its error's class name and text."""
    try:
        return ["ok", action()]
    except Exception as error:  # noqa: BLE001  # the outcome is what is compared
        return [type(error).__name__, str(error)]


def run(job: PipelineJob, mode: str, *, load_only: bool = False) -> None:
    if mode == "async":
        _ = asyncio.run(job.run_async(load_only=load_only))
    else:
        _ = job.run(load_only=load_only)


def rows(graph: Pipeline | PipelineJob) -> dict[str, Any]:
    """Every computed node's rows, sorted (row order is not guaranteed)."""
    result = {}
    for label, node in sorted(graph.nodes.items()):
        if node.node_type == "source":
            continue
        table = node.as_table()
        result[label] = sorted(map(repr, table.to_pylist()))
    return result


def listing(graph: Pipeline | PipelineJob) -> dict[str, Any]:
    """The public shape of a compiled graph, by label."""
    dag = graph.dag
    return {
        "labels": sorted(graph.nodes),
        "kinds": {label: node.node_type for label, node in sorted(graph.nodes.items())},
        "dag_nodes": sorted(node.label for node in dag.nodes()),
        "edges": sorted([up.label, down.label] for up, down in dag.edges()),
        "topological": [node.label for node in dag.topological_sort()]
        if len(graph.nodes) < 2
        else sorted(node.label for node in dag.topological_sort()),
        "pipeline_hashes": {
            label: node.pipeline_hash().to_string()
            for label, node in sorted(graph.nodes.items())
        },
        "own_members": all(node in dag for node in graph.nodes.values()),
    }


def saved(job: PipelineJob, path: Path) -> str:
    with patch("orcapod.__version__", "0.4.0"):
        job.save(path)
    return path.read_text()


def frozen_run(job: PipelineJob, mode: str) -> None:
    """Run with every generated id and time fixed, so stored tables compare."""
    results = count(1)
    with (
        patch(
            "orcapod.core.data_function.uuid7",
            side_effect=lambda: UUID(int=next(results)),
        ),
        patch("orcapod.core.result_cache.datetime", FrozenClock),
        patch("orcapod.core.nodes.function_node.datetime", FrozenClock),
        patch("orcapod.pipeline.job.uuid", SimpleNamespace(uuid4=lambda: FIXED_RUN_ID)),
    ):
        run(job, mode)


def stored_tables(path: Path) -> dict[str, Any]:
    tables = {}
    for log in sorted(path.rglob("_delta_log")):
        table = DeltaTable(str(log.parent)).to_pyarrow_table()
        tables[str(log.parent.relative_to(path))] = {
            "schema": str(table.schema),
            "rows": sorted(map(repr, table.to_pylist())),
        }
    return tables


# ---------------------------------------------------------------------------
# Cases that must match main exactly
# ---------------------------------------------------------------------------


def lifecycle_case(directory: Path, mode: str) -> dict[str, Any]:
    """Capture, compile, run, store, save, load and run a several-step job."""
    database = DeltaTableDatabase(directory / "db")
    job = PipelineJob("compat", database=database)
    with job:
        a, b = source("a", 3), source("b", 10, column="y")
        double.pod(SelectDataColumns(["x"])(a, label="pick_a"), label="double_a")
        joined = Join()(b, a, label="joined")
        total.pod(SelectDataColumns(["x", "y"])(joined), label="total")
        triple.pod(SourceNode.from_stream(source("c", 5), name="c"), label="triple_c")
    outcome: dict[str, Any] = {
        "captured": listing(job),
        "blueprint": listing(job.pipeline),
    }
    job.compile()
    outcome["recompiled"] = listing(job)
    frozen_run(job, mode)
    outcome["rows"] = rows(job)
    outcome["stored"] = stored_tables(directory / "db")
    outcome["saved"] = saved(job, directory / "job.json")
    loaded = PipelineJob.load(directory / "job.json", database=database)
    outcome["loaded"] = listing(loaded)
    outcome["loaded_stored"] = {
        label: getattr(node.get_all_records(), "num_rows", None)
        for label, node in sorted(loaded.nodes.items())
        if node.node_type != "source"
    }
    run(loaded, mode, load_only=True)
    outcome["loaded_rows"] = rows(loaded)
    with patch("orcapod.__version__", "0.4.0"):
        job.pipeline.save(directory / "pipeline.json")
    outcome["blueprint_saved"] = (directory / "pipeline.json").read_text()
    blueprint = Pipeline.load(directory / "pipeline.json")
    outcome["blueprint_loaded"] = listing(blueprint)
    return outcome


def bind_case(directory: Path, mode: str) -> dict[str, Any]:
    """Bind, rebind, unbind, the setter, a swap, and each ITL-1469 refusal."""
    database = InMemoryArrowDatabase()
    first, second = source("a", 3), source("b", 20)
    job = PipelineJob("binding", database=database)
    with job:
        double.pod(SourceNode.from_stream(first, name="left"), label="left_doubled")
        double.pod(SourceNode.from_stream(second, name="right"), label="right_doubled")
    job.bind(sources={"left": first, "right": second})
    steps: dict[str, Any] = {}

    def state() -> dict[str, Any]:
        return {
            "sources": {
                name: getattr(bound, "source_id", None)
                for name, bound in sorted(job.sources.items())
            },
            "unbound": sorted(job.unbound_sources),
            "runnable": {label: job.is_runnable(label) for label in sorted(job.nodes)},
        }

    def run_and_read() -> dict[str, Any]:
        frozen_run(job, mode)
        return rows(job)

    steps["initial"] = [state(), caught(run_and_read)]
    replacement = source("a_v2", 30)
    steps["rebind"] = [caught(lambda: job.bind(sources={"left": replacement}))]
    steps["rebind"] += [state(), caught(run_and_read)]

    def capture_after_rebind() -> None:
        with job:
            double.pod(source("late", 1), label="late")

    steps["capture_after_rebind"] = caught(capture_after_rebind)
    unbinding: dict[str, Any] = {"right": None}  # None unbinds a slot
    steps["unbind"] = [caught(lambda: job.bind(sources=unbinding)), state()]
    steps["run_unbound"] = caught(run_and_read)

    def setter() -> None:
        job.nodes["right"].bound_source = second  # pyright: ignore[reportAttributeAccessIssue]  # a source slot

    steps["setter"] = [caught(setter), state(), caught(run_and_read)]
    steps["swap"] = [
        caught(lambda: job.bind(sources={"left": second, "right": replacement})),
        state(),
        caught(run_and_read),
    ]
    steps["restore"] = [
        caught(lambda: job.bind(sources={"left": first, "right": second})),
        state(),
    ]
    steps["own_node"] = caught(
        lambda: job.bind(sources={"left": job.nodes["right_doubled"].as_source()})
    )

    other = PipelineJob("other", database=InMemoryArrowDatabase())
    with other:
        double.pod(SourceNode.from_stream(source("o", 7), name="slot"), label="o")

    def foreign_slot() -> None:
        with job:
            triple.pod(other.nodes["slot"], label="foreign")

    steps["foreign_slot"] = caught(foreign_slot)
    prebuilt = triple.pod(job.nodes["left"])

    def prebuilt_over_own_slot() -> None:
        with job:
            double.pod(SelectDataColumns(["tripled"])(prebuilt), label="prebuilt")

    steps["prebuilt"] = caught(prebuilt_over_own_slot)
    steps["final"] = [state(), caught(run_and_read)]
    steps["saved"] = caught(lambda: saved(job, directory / "bound.json"))
    return steps


class CommutativeJoin(Join):
    """A custom operator: no node hash, held under ``legacy:`` and its capture key."""


class OrderedJoin(Join):
    def argument_symmetry(self, streams: Any) -> Any:
        return tuple(streams)


def custom_operator_case(directory: Path, kind: str, mode: str) -> dict[str, Any]:
    operator_class = {"commutative": CommutativeJoin, "ordered": OrderedJoin}[kind]
    job = PipelineJob("custom", database=InMemoryArrowDatabase())
    with job:
        left, right = source("a", 3), source("b", 10, column="y")
        operator = operator_class()
        total.pod(
            SelectDataColumns(["x", "y"])(operator(left, right, label="ab")),
            label="ab_total",
        )
        total.pod(
            SelectDataColumns(["x", "y"])(operator(right, left, label="ba")),
            label="ba_total",
        )
    outcome = {"listing": listing(job)}
    run(job, mode)
    outcome["rows"] = rows(job)
    return outcome


# ---------------------------------------------------------------------------
# Cases with an accepted difference
# ---------------------------------------------------------------------------


def membership_case(receiver: str) -> dict[str, Any]:
    """R-IN and R-GRAPH."""

    def build() -> Pipeline | PipelineJob:
        graph = (
            PipelineJob("members", database=InMemoryArrowDatabase())
            if receiver == "job"
            else Pipeline("members")
        )
        with graph:
            double.pod(source("root", 3), label="result")
        return graph

    graph, other = build(), build()
    own, foreign = graph.nodes["result"], other.nodes["result"]
    return {
        "own": caught(lambda: own in graph.dag),
        "own_view": caught(lambda: own in graph.dag.nodes()),
        "foreign": caught(lambda: foreign in graph.dag),
        "foreign_view": caught(lambda: foreign in graph.dag.nodes()),
        "foreign_stream": caught(lambda: source("root", 3) in graph.dag),
        "label": caught(lambda: "result" in graph.nodes),
        "graph_attribute": hasattr(graph, "graph"),
    }


def capture_case(case: str, receiver: str, order: str) -> dict[str, Any]:
    """R-53/54, R-MIX and ROWS-37-38, in either capture order."""
    graph = (
        PipelineJob("capture", database=InMemoryArrowDatabase())
        if receiver == "job"
        else Pipeline("capture")
    )
    shared = source("a", 3)
    if case == "slot-and-direct":  # R-53/54
        steps = [
            lambda: double.pod(SourceNode.from_stream(shared, name="a"), label="slot"),
            lambda: triple.pod(shared, label="direct"),
        ]
    elif case == "slot-and-direct-renamed":  # R-MIX
        steps = [
            lambda: double.pod(SourceNode.from_stream(shared, name="b"), label="slot"),
            lambda: triple.pod(shared, label="direct"),
        ]
    else:  # ROWS-37-38: slot x over one object, a root named x
        steps = [
            lambda: double.pod(
                SourceNode.from_stream(source("other", 8), name="a"), label="slot"
            ),
            lambda: triple.pod(shared, label="direct"),
        ]
    if order == "reversed":
        steps.reverse()

    def capture() -> list[str]:
        with graph:
            for step in steps:
                step()
        return sorted(graph.nodes)

    return {"capture": caught(capture)}


def rewire_case(kind: str, receiver: str) -> dict[str, Any]:
    """REWIRE-87: a captured descriptor's inputs are fixed; the same ones are accepted."""
    first, second = source("a", 3), source("b", 9)
    descriptor: Any
    replacement: tuple[Any, ...] = (second,)
    if kind == "operator":
        descriptor_class = OperatorNode if receiver == "pipeline" else OperatorJobNode
        descriptor = descriptor_class(
            SelectDataColumns(["x"]), (first,), label="descriptor"
        )
    else:
        descriptor_class = FunctionNode if receiver == "pipeline" else FunctionJobNode
        # A function reads exactly its parameters: give it the one column.
        descriptor = descriptor_class(
            cast("Any", double.pod), SelectDataColumns(["x"])(first), label="descriptor"
        )
        replacement = (SelectDataColumns(["x"])(second),)
    graph = (
        PipelineJob("rewire", database=InMemoryArrowDatabase())
        if receiver == "job"
        else Pipeline("rewire")
    )
    with graph:
        if kind == "operator":
            double.pod(descriptor, label="downstream")
        else:
            plus_one.pod(descriptor, label="downstream")
    inputs = tuple(descriptor.upstreams)

    def same() -> list[str]:
        descriptor.upstreams = inputs
        graph.compile()
        return sorted(graph.nodes)

    def other() -> list[str]:
        descriptor.upstreams = replacement
        graph.compile()
        return sorted(graph.nodes)

    return {"same": caught(same), "other": caught(other)}


def shared_node_hash_file(path: Path) -> dict[str, Any]:
    """Save, where main allows it, a pipeline holding two nodes with one node hash.

    A pipeline file names its nodes by capture key, so it keeps both. (Main's job file
    keys its blueprint by node hash and keeps only one of the two.)
    """
    pipeline = Pipeline("dup")
    with pipeline:
        double.pod(SourceNode.from_stream(source("other", 8), name="a"), label="slot")
        triple.pod(source("a", 3), label="direct")

    def save() -> list[str]:
        with patch("orcapod.__version__", "0.4.0"):
            pipeline.save(path)
        return sorted(pipeline.nodes)

    return {"saved": caught(save)}


def load_case(path: Path) -> dict[str, Any]:
    """LOAD-DUP: load a pipeline file another revision wrote."""
    return {"pipeline": caught(lambda: sorted(Pipeline.load(path).nodes))}


# ---------------------------------------------------------------------------
# The two interpreters
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def main_package(tmp_path_factory: pytest.TempPathFactory) -> Path | None:
    archive = subprocess.run(
        ["git", "archive", "--format=zip", MAIN, "src"],
        cwd=ROOT,
        capture_output=True,
        check=False,
    )
    if archive.returncode:
        return None
    path = tmp_path_factory.mktemp("itl-1848-main")
    with ZipFile(io.BytesIO(archive.stdout)) as contents:
        contents.extractall(path)
    return path / "src"


def probe(package: Path, *args: str, cwd: Path = ROOT) -> Any:
    """Run one case in a fresh interpreter importing Orcapod from *package*.

    A case that saves a file runs in its own directory (*cwd*) on relative paths, so
    the saved bytes of the two revisions compare.
    """
    output = subprocess.check_output(
        [sys.executable, str(Path(__file__).resolve()), *args],
        cwd=cwd,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(map(str, (package, ROOT)))},
        text=True,
        timeout=300,
    )
    return json.loads(output)


def both(main_package: Path | None, *args: str) -> tuple[Any, Any]:
    """This checkout's outcome and main's (``None`` when main is not available)."""
    branch = probe(ROOT / "src", *args)
    return branch, None if main_package is None else probe(main_package, *args)


def dispatch(args: list[str]) -> Any:
    name, rest = args[0], args[1:]
    if name == "lifecycle":
        return lifecycle_case(Path(rest[0]), rest[1])
    if name == "bind":
        return bind_case(Path(rest[0]), rest[1])
    if name == "custom":
        return custom_operator_case(Path(rest[0]), rest[1], rest[2])
    if name == "membership":
        return membership_case(rest[0])
    if name == "capture":
        return capture_case(rest[0], rest[1], rest[2])
    if name == "rewire":
        return rewire_case(rest[0], rest[1])
    if name == "save-dup":
        return shared_node_hash_file(Path(rest[0]))
    if name == "load":
        return load_case(Path(rest[0]))
    raise ValueError(name)


@pytest.mark.parametrize("mode", MODES)
def test_lifecycle_rows_stores_and_saved_bytes_match_main(
    main_package: Path | None, tmp_path: Path, mode: str
) -> None:
    (tmp_path / "branch").mkdir()
    branch = probe(ROOT / "src", "lifecycle", "work", mode, cwd=tmp_path / "branch")
    assert branch["rows"]["double_a"] == sorted(
        map(
            repr,
            [
                {"id": 1, "part": "p", "doubled": 6},
                {"id": 2, "part": "q", "doubled": 8},
            ],
        )
    )
    if main_package is not None:
        (tmp_path / "main").mkdir()
        assert branch == probe(
            main_package, "lifecycle", "work", mode, cwd=tmp_path / "main"
        )


@pytest.mark.parametrize("mode", MODES)
def test_bind_rebind_unbind_and_itl_1469_refusals_match_main(
    main_package: Path | None, tmp_path: Path, mode: str
) -> None:
    (tmp_path / "branch").mkdir()
    branch = probe(ROOT / "src", "bind", "work", mode, cwd=tmp_path / "branch")
    assert branch["initial"][1][0] == "ok"
    assert branch["own_node"][0] == "SourceSpecMismatchError"
    if main_package is not None:
        (tmp_path / "main").mkdir()
        assert branch == probe(
            main_package, "bind", "work", mode, cwd=tmp_path / "main"
        )


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("kind", ["commutative", "ordered"])
def test_custom_operators_keep_main_nodes_and_rows(
    main_package: Path | None, tmp_path: Path, kind: str, mode: str
) -> None:
    branch, main = both(main_package, "custom", str(tmp_path), kind, mode)
    if kind == "ordered":
        assert {"ab_total", "ba_total"} <= set(branch["listing"]["labels"])
    if main is not None:
        assert branch == main


@pytest.mark.parametrize("receiver", ["pipeline", "job"])
def test_r_in_and_r_graph_membership_differs_from_main_as_accepted(
    main_package: Path | None, receiver: str
) -> None:
    branch, main = both(main_package, "membership", receiver)
    refused = [
        "UndefinedGraphMembershipError",
        "Graph object membership is not defined yet (ITL-1559): this object is not "
        "one of the DAG's own nodes. Access the node by label with job.nodes[label] "
        "or pipeline.nodes[label].",
    ]
    accepted = {"foreign", "foreign_view", "foreign_stream", "graph_attribute"}
    assert branch["foreign"] == branch["foreign_view"] == refused  # R-IN
    assert branch["foreign_stream"] == refused  # R-IN
    assert branch["graph_attribute"] is False  # R-GRAPH
    assert branch["own"] == branch["own_view"] == branch["label"] == ["ok", True]
    if main is not None:
        assert main["foreign"] == main["foreign_view"] == ["ok", True]
        assert main["foreign_stream"][0] == "ok"
        assert main["graph_attribute"] is True
        same = {key: value for key, value in branch.items() if key not in accepted}
        assert same == {
            key: value for key, value in main.items() if key not in accepted
        }


@pytest.mark.parametrize("order", ["forward", "reversed"])
@pytest.mark.parametrize("receiver", ["pipeline", "job"])
@pytest.mark.parametrize(
    ("case", "code"),
    [
        ("slot-and-direct", "R-53/54"),
        ("slot-and-direct-renamed", "R-MIX"),
        ("slot-and-root-one-name", "ROWS-37-38"),
    ],
)
def test_capture_refusals_differ_from_main_as_accepted(
    main_package: Path | None, case: str, code: str, receiver: str, order: str
) -> None:
    branch, main = both(main_package, "capture", case, receiver, order)
    error, message = branch["capture"]
    assert error == "InconsistentSourceError", code
    if code == "ROWS-37-38":
        assert "is another object under the same name" in message
        assert "(ITL-1553)" in message
    else:
        assert (
            "One source object on two slots is not supported yet (ITL-1559, step 6)"
            in message
            or "already declared under slot" in message
        )
    if main is not None:
        # Main accepts each of these captures.
        assert main["capture"][0] == "ok", (code, main)


@pytest.mark.parametrize("receiver", ["pipeline", "job"])
@pytest.mark.parametrize("kind", ["operator", "function"])
def test_rewire_87_differs_from_main_as_accepted(
    main_package: Path | None, kind: str, receiver: str
) -> None:
    branch, main = both(main_package, "rewire", kind, receiver)
    assert branch["same"][0] == "ok"
    assert branch["other"] == [  # REWIRE-87
        "InconsistentSourceError",
        "Cannot rewire 'descriptor' because a pipeline or job captured it as an input "
        "(ITL-1559). Create a new descriptor for the new inputs; rewiring a captured "
        "input is ITL-1847.",
    ]
    if main is not None:
        assert main["same"] == branch["same"]
        assert main["other"][0] == "ok"


def test_load_dup_refuses_a_file_main_writes_with_two_nodes_of_one_hash(
    main_package: Path | None, tmp_path: Path
) -> None:
    if main_package is None:
        pytest.skip(f"The main commit {MAIN} is not available")
    path = tmp_path / "dup.json"
    written = probe(main_package, "save-dup", str(path))
    assert written["saved"][0] == "ok"
    branch = probe(ROOT / "src", "load", str(path))
    main = probe(main_package, "load", str(path))
    assert main["pipeline"][0] == "ok"
    error, message = branch["pipeline"]  # LOAD-DUP
    assert error == "InconsistentSourceError"
    assert "are two distinct nodes with one node hash" in message


if __name__ == "__main__":
    import warnings

    warnings.simplefilter("ignore")
    print(json.dumps(dispatch(sys.argv[1:]), default=str))
