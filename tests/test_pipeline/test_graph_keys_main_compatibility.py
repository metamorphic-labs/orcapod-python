"""Compiled graphs keyed by node hash behave as main, but for the accepted refusals.

ITL-1848 (step 3 of ITL-1559) keys a compiled pipeline's or job's nodes by node hash. The
governing condition is that nothing changes main's behaviour without a solid reason. Each
case below runs in this checkout and, in a separate interpreter, on the reviewed main
commit (``MAIN``, extracted with ``git archive``), and the two outcomes are compared. Every
difference is named by its code and asserted on both sides:

- R-IN: ``object in compiled_dag`` is refused for an object that is not one of the DAG's
  own nodes (``UndefinedGraphMembershipError``); main compared by equality. The compiled
  DAG is a ``CompiledDAG`` (still an ``OrcaDAG``) and its node view a ``CompiledNodeView``.
- R-GRAPH: the ``graph`` attribute of a pipeline or job is gone.
- R-53/54: one source object read through an explicit slot and directly, one name.
- R-MIX: the same, under two names.
- ROWS-37-38: an explicit slot and another source object with the same name (two slots
  with one node hash).
- REWIRE-87: setting a captured step's ``upstreams`` to other streams, whether the step
  was captured directly or imported with ``from_invocations``.
- LOAD-DUP: loading a pipeline file in which two distinct nodes share one node hash.
- DAG-DUP: adding to a compiled DAG a node whose node hash another of its nodes holds.
- PROJECT-DUP: ``as_pipeline()`` of a job whose distinct nodes would share one key (after
  a compiled step's ``upstreams`` setter, which stays as main).
- Unbound slots: a job run warns which slots are unbound and which nodes it skips
  (ITL-2068).
- ITL-2073: function configurations record a Python callable separately from the
  logical name and record explicit schema overrides.
- ITL-2237: pipeline-table and operator-cache rows store ``__node_hash`` under the
  layouts ``pdb_v3`` and ``odb_v4``, and a saved job's run records ``node_hashes``.
  The stored tables are compared without the column and under the earlier layout
  names, and the saved bytes without ``node_hashes`` (checked present here).

Everything else (labels, the compiled DAG, rows, stored tables, saved bytes, bind, rebind,
unbind and the ITL-1469 refusals) must be identical. The main commit is required: without
it the gate fails, it never checks this checkout alone.
"""

from __future__ import annotations

import asyncio
import io
import json
import logging
import os
import subprocess
import sys
from collections.abc import Callable
from datetime import datetime, timezone, tzinfo
import hashlib
import threading
from collections import Counter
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
from orcapod.core.data_function import PythonDataFunction
from orcapod.core.nodes.function_node import FunctionJobNode, FunctionNode
from orcapod.core.nodes.operator_node import OperatorJobNode, OperatorNode
from orcapod.core.operators import Join, SelectDataColumns
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.pipeline.base import InvocationGraph
from orcapod.pipeline.dag import OrcaDAG
from orcapod.pipeline.pod_invocation import FunctionInvocation
from orcapod.sources import DictSource

ROOT = Path(__file__).resolve().parents[2]
MAIN = "924e62f94d481adf2ab6717494d625613b51bc43"
MODES = ["sync", "async"]
# One sequence per interpreter, never restarted, so every run's ids are unique.
FROZEN_RUNS = count(1)
RUN_IDS = count(1)
# Warnings and errors Orcapod logs while a case runs (a write failure among them).
LOGGED: list[str] = []


@function_pod(output_keys="doubled")
def double(x: int) -> int:
    """Double ``x``."""
    return 2 * x


@function_pod(output_keys="tripled")
def triple(x: int) -> int:
    """Triple ``x``."""
    return 3 * x


@function_pod(output_keys="plus")
def plus_one(doubled: int) -> int:
    """Add one to ``doubled``."""
    return doubled + 1


@function_pod(output_keys="total")
def total(x: int, y: int) -> int:
    """Add ``x`` and ``y``."""
    return x + y


# How the lifecycle and bind cases lay out their sources: ``plain`` (tags ``id``,
# ``part``, both tag only) or ``alternate`` (tags in the order ``part``, ``id``, with
# ``part`` a data-tag, and the data columns in the other order).
ARRANGEMENTS = ["plain", "alternate"]
# The arrangement of the case running in this interpreter (set by ``dispatch``).
CASE_SETTINGS = {"arrangement": "plain"}


def source(name: str, base: int, *, column: str = "x") -> DictSource:
    """Two tag columns and two data columns, so every step sees several of each."""
    note = f"{column}_note"
    if CASE_SETTINGS["arrangement"] == "alternate":
        return DictSource(
            [
                {"part": "p", note: "n", column: base, "id": 1},
                {"part": "q", note: "m", column: base + 1, "id": 2},
            ],
            source_id=name,
            tag_columns=["part", "id"],
            tag_only_columns=["id"],
        )
    return DictSource(
        [
            {"id": 1, "part": "p", column: base, note: "n"},
            {"id": 2, "part": "q", column: base + 1, note: "m"},
        ],
        source_id=name,
        tag_columns=["id", "part"],
        tag_only_columns=True,
    )


class FrozenClock(datetime):
    """A clock fixed at 2026-01-01 UTC, so stored times compare."""

    @classmethod
    @override
    def now(cls, tz: tzinfo | None = None) -> datetime:
        """The fixed time, in *tz*."""
        return cls(2026, 1, 1, tzinfo=timezone.utc).astimezone(tz)


def caught(action: Callable[[], Any]) -> Any:
    """The action's value, or its error's class name and text."""
    try:
        return ["ok", action()]
    except Exception as error:  # noqa: BLE001  # the outcome is what is compared
        return [type(error).__name__, str(error)]


def run(job: PipelineJob, mode: str, *, load_only: bool = False) -> dict[str, Any]:
    """Run the job; the summary's counts per node."""
    if mode == "async":
        summary = asyncio.run(job.run_async(load_only=load_only))
    else:
        summary = job.run(load_only=load_only)
    return {
        label: [node.computed, node.reused, node.failed, node.held]
        for label, node in sorted(summary.nodes.items())
    }


def rows(graph: Pipeline | PipelineJob) -> dict[str, Any]:
    """Every computed node's rows, sorted (row order is not guaranteed)."""
    result = {}
    for label, node in sorted(graph.nodes.items()):
        if node.node_type == "source":
            continue
        table = node.as_table()
        result[label] = sorted(map(repr, table.to_pylist()))
    return result


def topological(dag: Any) -> list[str]:
    """The DAG's topological order, checked, then normalized for comparison.

    Every vertex appears once and every edge points forward in the traversal itself;
    the labels are then sorted, since independent nodes may come in any valid order.
    """
    order = list(dag.topological_sort())
    position = {id(node): number for number, node in enumerate(order)}
    assert len(position) == len(order) == len(list(dag.nodes())), "a vertex repeated"
    for up, down in dag.edges():
        assert position[id(up)] < position[id(down)], (up.label, down.label)
    return sorted(node.label for node in order)


def listing(graph: Pipeline | PipelineJob) -> dict[str, Any]:
    """The public shape of a compiled graph, by label."""
    dag = graph.dag
    return {
        "labels": sorted(graph.nodes),
        "kinds": {label: node.node_type for label, node in sorted(graph.nodes.items())},
        "dag_nodes": sorted(node.label for node in dag.nodes()),
        "edges": sorted([up.label, down.label] for up, down in dag.edges()),
        "topological": topological(dag),
        "pipeline_hashes": {
            label: node.pipeline_hash().to_string()
            for label, node in sorted(graph.nodes.items())
        },
        "own_members": all(node in dag for node in graph.nodes.values()),
        "dag_is_orca_dag": isinstance(dag, OrcaDAG),
    }


def saved(job: PipelineJob, path: Path) -> str:
    """The job's saved file, with the library version pinned so bytes compare."""
    with patch("orcapod.__version__", "0.4.0"):
        job.save(path)
    return path.read_text()


class _ResultIds:
    """Result ids fixed by what a result is, never by when it is computed.

    An async run computes rows in no fixed order, so an id taken from a counter at
    computation would land on another row in each interpreter. Here a result's id is
    a digest of the frozen run's number, the function's uri, its output values and
    their occurrence: the same in this checkout and on main, unique across runs.
    """

    def __init__(self) -> None:
        """Start a run's id sequence."""
        self.run = next(FROZEN_RUNS)
        self.seen: Counter[str] = Counter()
        self.lock = threading.Lock()
        self.current = threading.local()
        self.build = PythonDataFunction._build_output_data  # pyright: ignore[reportPrivateUsage]  # wrapped to know the output

    def build_output_data(self, function: Any, values: Any) -> Any:
        """Build a function's output, noting what it is for ``uuid7``."""
        self.current.key = f"{function.uri}|{values!r}"
        try:
            return self.build(function, values)
        finally:
            self.current.key = None

    def uuid7(self) -> UUID:
        """An id from the current output and its occurrence."""
        key = getattr(self.current, "key", None)
        assert key is not None, "a result id outside a function's output"
        with self.lock:
            self.seen[key] += 1
            occurrence = self.seen[key]
        digest = hashlib.sha256(f"{self.run}|{occurrence}|{key}".encode()).digest()
        return UUID(bytes=digest[:16])


def frozen_run(job: PipelineJob, mode: str) -> dict[str, Any]:
    """Run with generated ids and times fixed, so stored tables compare."""
    ids = _ResultIds()
    with (
        patch.object(
            PythonDataFunction,
            "_build_output_data",
            lambda function, values: ids.build_output_data(function, values),
        ),
        patch("orcapod.core.data_function.uuid7", side_effect=ids.uuid7),
        patch("orcapod.core.result_cache.datetime", FrozenClock),
        patch("orcapod.core.nodes.function_node.datetime", FrozenClock),
        patch(
            "orcapod.pipeline.job.uuid",
            SimpleNamespace(uuid4=lambda: UUID(int=next(RUN_IDS) << 64)),
        ),
    ):
        return run(job, mode)


def ids_by_mains_rule(table: Any) -> Any:
    """Check the ids that cover the node hash, and give them by main's rule.

    ITL-2237 puts the node hash into a pipeline row's record id (and so into the
    table's key) and into an operator-cache row's ``_record_hash``. Each stored
    value is checked against this branch's rule, then replaced by the value main
    gives the same row: the same preimage without ``__node_hash``.
    """
    import pyarrow as pa

    from orcapod.contexts import get_default_context

    hasher = get_default_context().arrow_hasher
    rows = [table.slice(i, 1) for i in range(table.num_rows)]
    if "__pipeline_record_id" in table.column_names:
        preimage = [
            "__node_content_hash",
            "__node_hash",
            "__pipeline_instance_id",
            "__data_id",
        ]
        column = "__pipeline_record_id"
    else:
        # A Delta table stores the row key (``_record_hash``) as ``__record_id``.
        column = (
            "_record_hash" if "_record_hash" in table.column_names else "__record_id"
        )
        preimage = [
            name
            for name in table.column_names
            # The writer hashes a row before it appends these columns.
            if name
            not in (
                column,
                "__pipeline_entry_id",
                "__recorded_at",
                "__data_context",
            )
        ]
    mains = {}
    for row in rows:
        stored = row[column][0].as_py()
        assert hasher.hash_table(row.select(preimage)).to_prefixed_digest() == stored
        without = [name for name in preimage if name != "__node_hash"]
        mains[stored] = hasher.hash_table(row.select(without)).to_prefixed_digest()
    for index, field in enumerate(table.schema):
        if pa.types.is_binary(field.type) or pa.types.is_large_binary(field.type):
            values = [
                mains.get(value, value) for value in table[field.name].to_pylist()
            ]
            table = table.set_column(index, field, pa.array(values, type=field.type))
    return table


def stored_tables(path: Path) -> dict[str, Any]:
    """Every Delta table under *path*: its schema and its rows, sorted."""
    tables = {}
    for log in sorted(path.rglob("_delta_log")):
        table = DeltaTable(str(log.parent)).to_pyarrow_table()
        # ITL-2237: compared without the writer's node hash, under main's layouts,
        # with the ids that cover it checked and given again by main's rule.
        if "__node_hash" in table.column_names:
            table = ids_by_mains_rule(table).drop(["__node_hash"])
        name = str(log.parent.relative_to(path))
        for layout, mains in (("pdb_v3", "pdb_v2"), ("odb_v4", "odb_v3")):
            if name.endswith(layout):
                name = name[: -len(layout)] + mains
        tables[name] = {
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
    outcome["summary"] = frozen_run(job, mode)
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
    outcome["loaded_summary"] = run(loaded, mode, load_only=True)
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
        """The job's bindings and which nodes can run."""
        return {
            "sources": {
                name: getattr(bound, "source_id", None)
                for name, bound in sorted(job.sources.items())
            },
            "unbound": sorted(job.unbound_sources),
            "runnable": {label: job.is_runnable(label) for label in sorted(job.nodes)},
        }

    def run_and_read() -> dict[str, Any]:
        """Run the job and read every node's rows."""
        return {"summary": frozen_run(job, mode), "rows": rows(job)}

    def recompile() -> list[str]:
        """Compile again; the compiled labels."""
        job.compile()
        return sorted(node.label for node in job.dag.nodes())

    steps["initial"] = [state(), caught(recompile), caught(run_and_read)]
    replacement = source("a_v2", 30)
    steps["rebind"] = [caught(lambda: job.bind(sources={"left": replacement}))]
    steps["rebind"] += [state(), caught(recompile), caught(run_and_read)]

    def capture_after_rebind() -> None:
        """Capture a new step after a rebind."""
        with job:
            double.pod(source("late", 1), label="late")

    steps["capture_after_rebind"] = caught(capture_after_rebind)
    unbinding: dict[str, Any] = {"right": None}  # None unbinds a slot
    steps["unbind"] = [
        caught(lambda: job.bind(sources=unbinding)),
        state(),
        caught(recompile),
    ]
    steps["run_unbound"] = caught(run_and_read)

    def setter() -> None:
        """Bind the slot through its ``bound_source`` setter."""
        job.nodes["right"].bound_source = second  # pyright: ignore[reportAttributeAccessIssue]  # a source slot

    steps["setter"] = [caught(setter), state(), caught(recompile), caught(run_and_read)]
    steps["swap"] = [
        caught(lambda: job.bind(sources={"left": second, "right": replacement})),
        state(),
        caught(recompile),
        caught(run_and_read),
    ]
    steps["restore"] = [
        caught(lambda: job.bind(sources={"left": first, "right": second})),
        state(),
        caught(recompile),
        caught(run_and_read),
    ]
    steps["own_node"] = caught(
        lambda: job.bind(sources={"left": job.nodes["right_doubled"].as_source()})
    )

    other = PipelineJob("other", database=InMemoryArrowDatabase())
    with other:
        double.pod(SourceNode.from_stream(source("o", 7), name="slot"), label="o")

    def foreign_slot() -> None:
        """Capture another job's slot."""
        with job:
            triple.pod(other.nodes["slot"], label="foreign")

    steps["foreign_slot"] = caught(foreign_slot)
    prebuilt = triple.pod(job.nodes["left"])

    def prebuilt_over_own_slot() -> None:
        """Capture a stream built over the job's own slot."""
        with job:
            double.pod(SelectDataColumns(["tripled"])(prebuilt), label="prebuilt")

    steps["prebuilt"] = caught(prebuilt_over_own_slot)
    steps["final"] = [state(), caught(recompile), caught(run_and_read)]
    steps["saved"] = caught(lambda: saved(job, directory / "bound.json"))
    return steps


class CommutativeJoin(Join):
    """A custom operator: no node hash, held under ``legacy:`` and its capture key."""


class OrderedJoin(Join):
    """A custom operator that keeps its inputs in argument order."""

    def argument_symmetry(self, streams: Any) -> Any:
        """The inputs in argument order."""
        return tuple(streams)


def custom_operator_case(directory: Path, kind: str, mode: str) -> dict[str, Any]:
    """Two custom joins without a node hash, captured, run and read.

    Args:
        directory: Unused; every case takes its working directory.
        kind: ``commutative`` or ``ordered`` (a custom argument symmetry).
        mode: ``sync`` or ``async``.
    """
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
    outcome: dict[str, Any] = {"listing": listing(job)}
    # S1: a node without a defined identity raises main's ValueError, type and text.
    outcome["node_hash"] = {
        label: caught(lambda label=label: job.nodes[label].node_hash())
        for label in ("ab", "ab_total")
    }
    summary = run(job, mode)
    if mode == "async":
        # The two function nodes share one function, so one result store: which of
        # them computes an input and which reuses it follows the async scheduling
        # (ITL-1874), on main as here. Each node's rows handled (computed plus
        # reused), failed and held, and the run's total computed, do not; the
        # split is left out (``None``), the failed and held counts keep their places.
        outcome["summary"] = {
            label: [None, None, counts[2], counts[3]]
            for label, counts in summary.items()
        }
        outcome["handled"] = {
            label: counts[0] + counts[1] for label, counts in summary.items()
        }
        outcome["computed"] = sum(counts[0] for counts in summary.values())
    else:
        outcome["summary"] = summary
    outcome["rows"] = rows(job)
    return outcome


# ---------------------------------------------------------------------------
# Cases with an accepted difference
# ---------------------------------------------------------------------------


def membership_case(receiver: str) -> dict[str, Any]:
    """R-IN and R-GRAPH."""

    def build() -> Pipeline | PipelineJob:
        """A pipeline or job of one function step."""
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
        "dag_type": type(graph.dag).__name__,
        "view_type": type(graph.dag.nodes()).__name__,
        "dag_is_orca_dag": isinstance(graph.dag, OrcaDAG),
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
    elif case == "unnamed-slot-and-direct":  # R-53/54, the slot named by default
        steps = [
            lambda: double.pod(SourceNode.from_stream(shared), label="slot"),
            lambda: triple.pod(shared, label="direct"),
        ]
    elif case == "compiled-slot-and-direct":  # R-MIX after the slot was compiled (D3)
        declared = SourceNode.from_stream(shared, name="b")
        with Pipeline("first"):
            double.pod(declared, label="slot_use")
        steps = [
            lambda: double.pod(declared, label="slot"),
            lambda: triple.pod(shared, label="direct"),
        ]
    elif case == "compiled-implicit-slot-and-direct":
        # ROWS-37-38, wider reading (E3): another pipeline's compiled slot over the
        # source, beside the source itself: two slots with one node hash.
        first = Pipeline("first")
        with first:
            double.pod(shared, label="first_use")
        compiled_slot = first.nodes["a"]
        steps = [
            lambda: double.pod(compiled_slot, label="slot"),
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

    outcome: dict[str, Any] = {}
    with graph:
        for number, step in enumerate(steps, start=1):
            outcome[f"step_{number}"] = caught(lambda: step() and None)
    outcome["nodes"] = caught(lambda: sorted(graph.nodes))
    if case == "compiled-implicit-slot-and-direct":
        outcome["remedies"] = compiled_slot_remedies(shared)
    return outcome


def two_declarations_case(receiver: str, order: str) -> dict[str, Any]:
    """R-MIX after two declarations of one slot from two streams, in either order.

    Two declarations of slot ``alias`` with one schema share a capture key: the
    second adds no slot of its own (a second step reads it). Each origin is kept, so the later direct capture
    of either origin is refused whichever declaration came first (CodeRabbit on PR
    695: only the first origin was kept).
    """
    graph = (
        PipelineJob("declarations", database=InMemoryArrowDatabase())
        if receiver == "job"
        else Pipeline("declarations")
    )
    shared, other = source("a", 3), source("other", 8)
    declarations = [
        SourceNode.from_stream(other, name="alias"),
        SourceNode.from_stream(shared, name="alias"),
    ]
    if order == "shared-first":
        declarations.reverse()
    steps = [
        lambda: double.pod(declarations[0], label="first"),
        lambda: triple.pod(declarations[1], label="second"),
        lambda: double.pod(shared, label="direct"),
    ]
    outcome: dict[str, Any] = {}
    with graph:
        for number, step in enumerate(steps, start=1):
            outcome[f"step_{number}"] = caught(lambda: step() and None)
    outcome["nodes"] = caught(lambda: sorted(graph.nodes))
    return outcome


def compiled_slot_remedies(shared: DictSource) -> dict[str, Any]:
    """The two remedies the compiled-slot refusal names, each in a fresh pipeline."""

    def source_in_its_place() -> list[str]:
        """Capture the source itself where the compiled slot was."""
        graph = Pipeline("remedy_source")
        with graph:
            triple.pod(shared, label="direct")
            double.pod(shared, label="slot")
        return sorted(graph.nodes)

    def one_declared_slot() -> list[str]:
        """Read every use through one declared slot."""
        declared = SourceNode.from_stream(shared, name="b")
        graph = Pipeline("remedy_slot")
        with graph:
            triple.pod(declared, label="direct")
            double.pod(declared, label="slot")
        return sorted(graph.nodes)

    return {
        "source_in_its_place": caught(source_in_its_place),
        "one_declared_slot": caught(one_declared_slot),
    }


def rewire_case(kind: str, receiver: str, route: str) -> dict[str, Any]:
    """REWIRE-87: a captured descriptor's inputs are fixed; the same ones are accepted.

    *route* is ``capture`` (a ``with`` block) or ``import`` (``from_invocations``).
    """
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
    pod = double.pod if kind == "operator" else plus_one.pod
    graph: Pipeline | PipelineJob
    if route == "import":
        from orcapod.core.identity_chains import graph_hash

        imported = InvocationGraph(
            (
                FunctionInvocation(
                    pod=cast("Any", pod),
                    input_streams=(descriptor,),
                    label="downstream",
                ),
            ),
            {graph_hash(descriptor).to_string(): descriptor},
        )
        receiver_class = PipelineJob if receiver == "job" else Pipeline
        graph = cast(
            "Pipeline | PipelineJob",
            receiver_class.from_invocations(imported, name="rewire"),
        )
    else:
        graph = (
            PipelineJob("rewire", database=InMemoryArrowDatabase())
            if receiver == "job"
            else Pipeline("rewire")
        )
        with graph:
            pod(descriptor, label="downstream")
    inputs = tuple(descriptor.upstreams)

    def set_upstreams(value: tuple[Any, ...]) -> None:
        """Set the descriptor's inputs."""
        descriptor.upstreams = value

    def recompile() -> list[str]:
        """Compile again; the compiled labels."""
        graph.compile()
        return sorted(graph.nodes)

    outcome = {
        "same": caught(lambda: set_upstreams(inputs)),
        "same_compile": caught(recompile),
        "other": caught(lambda: set_upstreams(replacement)),
    }
    # Read right after the setter: the descriptor holds its first inputs, by identity.
    kept = tuple(descriptor.upstreams)
    outcome["inputs_kept"] = len(kept) == len(inputs) and all(
        now is before for now, before in zip(kept, inputs, strict=True)
    )
    outcome["other_compile"] = caught(recompile)
    return outcome


def imported_mixed_case(receiver: str, case: str = "renamed") -> dict[str, Any]:
    """The capture refusals through ``from_invocations``.

    *case* is ``renamed`` (R-MIX: one object directly and through a slot of another
    name), ``same`` (R-53/54: through a slot named by default) or ``other-object``
    (ROWS-37-38: a slot ``a`` and another source object named ``a``).
    """
    from orcapod.core.identity_chains import graph_hash

    def narrow(base: int) -> DictSource:
        # One data column: an invocation reads exactly its function's parameters.
        """A source with one data column."""
        return DictSource(
            [{"id": 1, "x": base}, {"id": 2, "x": base + 1}],
            source_id="a",
            tag_columns=["id"],
            tag_only_columns=True,
        )

    shared = narrow(3)
    if case == "renamed":
        slot, direct = SourceNode.from_stream(shared, name="different"), shared
    elif case == "same":
        slot, direct = SourceNode.from_stream(shared), shared
    else:
        slot, direct = SourceNode.from_stream(shared, name="a"), narrow(9)
    imported = InvocationGraph(
        tuple(
            FunctionInvocation(
                pod=cast("Any", double.pod), input_streams=(leaf,), label=label
            )
            for leaf, label in ((direct, "direct"), (slot, "declared"))
        ),
        {graph_hash(leaf).to_string(): leaf for leaf in (direct, slot)},
    )
    receiver_class = PipelineJob if receiver == "job" else Pipeline
    return {
        "import": caught(
            lambda: sorted(
                receiver_class.from_invocations(imported, name="mixed").nodes
            )
        )
    }


def dag_duplicate_case() -> dict[str, Any]:
    """DAG-DUP: a compiled DAG refuses a second node with a node hash it holds."""
    jobs = []
    for name in ("left", "right"):
        blueprint = Pipeline(name)
        with blueprint:
            double.pod(SourceNode.from_stream(source(name, 1), name="slot"), label="d")
        jobs.append(
            PipelineJob.from_pipeline(blueprint, sources={"slot": source(name, 1)})
        )
    left, right = jobs
    held, other = left.nodes["d"], right.nodes["d"]
    return {
        "distinct": held is not other and held != other,
        "one_node_hash": held.node_hash() == other.node_hash(),
        "add_node": caught(lambda: left.dag.add_node(other)),
        "add_edge": caught(lambda: left.dag.add_edge(left.nodes["slot"], other)),
        "dag_nodes": sorted(node.label for node in left.dag.nodes()),
        "refused_edge": refused_edge_route(),
        "after_setter": after_setter_route(),
    }


def one_step_job(label: str, slot: str, source_name: str) -> PipelineJob:
    """A job of one function step over the slot *slot*, bound to a fresh source."""
    data = source(source_name, 1)
    blueprint = Pipeline(label)
    with blueprint:
        double.pod(SourceNode.from_stream(data, name=slot), label=label)
    return PipelineJob.from_pipeline(blueprint, sources={slot: data})


def refused_edge_route() -> dict[str, Any]:
    """D1: a refused edge inserts nothing and reserves nothing."""
    dag = one_step_job("held", "slot_a", "origin").dag
    target = one_step_job("target", "slot_a", "other").nodes["target"]
    candidate = one_step_job("candidate", "slot_b", "first").nodes["candidate"]
    retry = one_step_job("retry", "slot_b", "second").nodes["retry"]
    edge = caught(lambda: dag.add_edge(candidate, target))
    after_edge = [node.label for node in dag.nodes()]
    return {
        "retry_shares_candidate_hash": retry.node_hash() == candidate.node_hash(),
        "edge": edge,
        "after_edge": after_edge,
        "retry": caught(lambda: dag.add_node(retry)),
        "final": [node.label for node in dag.nodes()],
    }


def after_setter_route() -> dict[str, Any]:
    """D2: a vertex moved by the compiled-step setter is checked by its node hash now."""
    job = one_step_job("held", "slot_a", "origin")
    held = job.nodes["held"]
    old_hash = held.node_hash()
    moved = one_step_job("moved", "slot_b", "other").nodes["moved"]
    held.upstreams = moved.upstreams
    slot_a = one_step_job("slot_a_node", "slot_a", "first").nodes["slot_a_node"]
    slot_b = one_step_job("slot_b_node", "slot_b", "second").nodes["slot_b_node"]
    return {
        "slot_a_has_old_hash": slot_a.node_hash() == old_hash,
        "slot_b_has_new_hash": slot_b.node_hash() == held.node_hash(),
        "slot_a_add": caught(lambda: job.dag.add_node(slot_a)),
        "slot_b_add": caught(lambda: job.dag.add_node(slot_b)),
        "final": [node.label for node in job.dag.nodes()],
    }


def projection_duplicate_case() -> dict[str, Any]:
    """PROJECT-DUP: ``as_pipeline()`` never collapses two distinct nodes into one."""
    job = PipelineJob("editable")
    with job:
        double.pod(source("a", 1), label="first")
        double.pod(source("b", 5), label="second")
    first, second = job.nodes["first"], job.nodes["second"]
    setter = caught(
        lambda: setattr(first, "upstreams", second.upstreams)  # noqa: B010  # the setter as main has it
    )

    def project() -> dict[str, Any]:
        """Project the job to a pipeline."""
        blueprint = job.as_pipeline()
        return {
            "nodes": sorted(blueprint.nodes),
            "dag": sorted(node.label for node in blueprint.dag.nodes()),
        }

    return {
        "setter": setter,
        "one_node_hash": first.node_hash() == second.node_hash(),
        "project": caught(project),
    }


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
        """Save the pipeline with the version pinned."""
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
def main_package(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Main's ``src`` at ``MAIN``; the gate fails without it."""
    archive = subprocess.run(
        ["git", "archive", "--format=zip", MAIN, "src"],
        cwd=ROOT,
        capture_output=True,
        check=False,
    )
    if archive.returncode:
        pytest.fail(
            f"The main commit {MAIN} is required by the compatibility gate "
            f"(git archive: {archive.stderr.decode().strip()})."
        )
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


def both(main_package: Path, *args: str) -> tuple[Any, Any]:
    """This checkout's outcome and main's."""
    return probe(ROOT / "src", *args), probe(main_package, *args)


def require_no_write_failure(outcome: dict[str, Any]) -> None:
    """A passing gate holds no logged write failure or failed row (S2)."""
    assert not [line for line in outcome["logged"] if "write" in line.lower()]


def take_unbound_slot_warnings(outcome: dict[str, Any]) -> list[str]:
    """Extract the unbound-slot warnings and retain all other logs for comparison."""
    logs = cast(list[str], outcome["logged"])
    prefix = "WARNING: Source slots "
    outcome["logged"] = [line for line in logs if not line.startswith(prefix)]
    return [line for line in logs if line.startswith(prefix)]


def dispatch(args: list[str]) -> Any:
    """Run one case in this interpreter.

    Args:
        args: The case name, then its arguments as text, in the order its function
            takes them (``lifecycle`` and ``bind``: directory, mode, arrangement).

    Returns:
        The case's outcome, written as JSON by the worker for comparison.
    """
    name, rest = args[0], args[1:]
    if name in ("lifecycle", "bind"):
        CASE_SETTINGS["arrangement"] = rest[2]
        case = lifecycle_case if name == "lifecycle" else bind_case
        return case(Path(rest[0]), rest[1])
    if name == "custom":
        return custom_operator_case(Path(rest[0]), rest[1], rest[2])
    if name == "membership":
        return membership_case(rest[0])
    if name == "capture":
        return capture_case(rest[0], rest[1], rest[2])
    if name == "two-declarations":
        return two_declarations_case(rest[0], rest[1])
    if name == "rewire":
        return rewire_case(rest[0], rest[1], rest[2])
    if name == "imported-mixed":
        return imported_mixed_case(*rest)
    if name == "dag-dup":
        return dag_duplicate_case()
    if name == "project-dup":
        return projection_duplicate_case()
    if name == "save-dup":
        return shared_node_hash_file(Path(rest[0]))
    if name == "load":
        return load_case(Path(rest[0]))
    raise ValueError(name)


def no_failed_rows(summary: dict[str, list[int | None]]) -> bool:
    """Whether no node of a run summary (``run``'s counts) reports a failed row."""
    return all(counts[2] == 0 for counts in summary.values())


def saved_bytes_for_main_comparison(saved_text: str) -> str:
    """Check the new function fields and compare all other saved bytes with main."""
    saved_file = json.loads(saved_text)
    assert json.dumps(saved_file, indent=2) == saved_text
    if "run" in saved_file:
        # ITL-2237: every function and operator node's node hash, text or null.
        node_hashes = saved_file["run"].pop("node_hashes")
        assert isinstance(node_hashes, dict) and node_hashes
    blueprint = saved_file["pipeline"] if "nodes" not in saved_file else saved_file
    for descriptor in blueprint["nodes"].values():
        if descriptor.get("node_type") == "function":
            # ITL-2184: every saved function node holds its ephemeral flag.
            assert descriptor.pop("ephemeral") is False
        if function := descriptor.get("function_config"):
            config = function["data_function"]["config"]
            assert config.pop("function_name") == config["callable_name"]
            assert config.pop("schema_overrides") == {"input": {}, "output": {}}
    return json.dumps(saved_file, indent=2)


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("arrangement", ARRANGEMENTS)
def test_lifecycle_rows_stores_and_saved_bytes_match_main(
    main_package: Path, tmp_path: Path, mode: str, arrangement: str
) -> None:
    """Capture, run, store, save and load give main's outcome exactly, with no failed row."""
    (tmp_path / "branch").mkdir()
    (tmp_path / "main").mkdir()
    args = ("lifecycle", "work", mode, arrangement)
    branch = probe(ROOT / "src", *args, cwd=tmp_path / "branch")
    assert sorted(
        (row["id"], row["part"], row["doubled"])
        for row in map(eval, branch["rows"]["double_a"])
    ) == [(1, "p", 6), (2, "q", 8)]
    assert no_failed_rows(branch["summary"])
    assert no_failed_rows(branch["loaded_summary"])
    assert branch["recompiled"]["dag_is_orca_dag"] is True
    require_no_write_failure(branch)
    assert take_unbound_slot_warnings(branch) == [
        "WARNING: Source slots 'c' are unbound. Skipped nodes 'SelectDataColumns_2', "
        "'triple_c'. Bind the missing sources with job.bind(sources={slot_name: source}).",
        "WARNING: Source slots 'a', 'b', 'c' are unbound. Skipped nodes "
        "'SelectDataColumns_1', 'SelectDataColumns_2', 'double_a', 'joined', 'pick_a', "
        "'total', 'triple_c'. Bind the missing sources with "
        "job.bind(sources={slot_name: source}).",
    ]
    for key in ("saved", "blueprint_saved"):
        branch[key] = saved_bytes_for_main_comparison(branch[key])
    assert branch == probe(main_package, *args, cwd=tmp_path / "main")


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("arrangement", ARRANGEMENTS)
def test_bind_rebind_unbind_and_itl_1469_refusals_match_main(
    main_package: Path, tmp_path: Path, mode: str, arrangement: str
) -> None:
    """Every bind step recompiles, runs and saves as on main, and refuses as main does."""
    (tmp_path / "branch").mkdir()
    (tmp_path / "main").mkdir()
    args = ("bind", "work", mode, arrangement)
    branch = probe(ROOT / "src", *args, cwd=tmp_path / "branch")
    # Every bind, rebind and restore recompiles and runs without a failed row.
    for step in ("initial", "rebind", "setter", "swap", "restore", "final"):
        recompiled, ran = branch[step][-2], branch[step][-1]
        assert recompiled[0] == "ok", (step, recompiled)
        assert ran[0] == "ok", (step, ran)
        assert no_failed_rows(ran[1]["summary"]), (step, ran)
    assert branch["unbind"][2][0] == "ok"
    # The run after unbind is itself required to succeed with no failed row.
    assert branch["run_unbound"][0] == "ok", branch["run_unbound"]
    assert no_failed_rows(branch["run_unbound"][1]["summary"]), branch["run_unbound"]
    assert sorted(
        (row["id"], row["part"], row["doubled"])
        for row in map(eval, branch["rebind"][-1][1]["rows"]["left_doubled"])
    ) == [(1, "p", 60), (2, "q", 62)]
    assert branch["own_node"][0] == "SourceSpecMismatchError"
    # The saved bytes are compared, never two equal save errors.
    assert branch["saved"][0] == "ok", branch["saved"]
    branch["saved"][1] = saved_bytes_for_main_comparison(branch["saved"][1])
    require_no_write_failure(branch)
    assert take_unbound_slot_warnings(branch) == [
        "WARNING: Source slots 'right' are unbound. Skipped nodes 'SelectDataColumns_2', "
        "'right_doubled'. Bind the missing sources with job.bind(sources={slot_name: source})."
    ]
    assert branch == probe(main_package, *args, cwd=tmp_path / "main")


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("kind", ["commutative", "ordered"])
def test_custom_operators_keep_main_nodes_and_rows(
    main_package: Path, tmp_path: Path, kind: str, mode: str
) -> None:
    """Custom operators keep main's nodes, rows and ``node_hash`` error, with no failed row."""
    branch, main = both(main_package, "custom", str(tmp_path), kind, mode)
    if kind == "ordered":
        assert {"ab_total", "ba_total"} <= set(branch["listing"]["labels"])
    assert no_failed_rows(branch["summary"])
    # S1: main's exact ValueError, never another error type.
    assert {error[0] for error in branch["node_hash"].values()} == {"ValueError"}
    require_no_write_failure(branch)
    assert branch == main


@pytest.mark.parametrize("receiver", ["pipeline", "job"])
def test_r_in_and_r_graph_membership_differs_from_main_as_accepted(
    main_package: Path, receiver: str
) -> None:
    """Membership and the ``graph`` attribute differ from main only as R-IN and R-GRAPH."""
    branch, main = both(main_package, "membership", receiver)
    refused = [
        "UndefinedGraphMembershipError",
        "Graph object membership is not defined yet (ITL-1559): this object is not "
        "one of the DAG's own nodes. Access the node by label with job.nodes[label] "
        "or pipeline.nodes[label].",
    ]
    accepted = {
        "foreign",
        "foreign_view",
        "foreign_stream",
        "graph_attribute",
        "dag_type",
        "view_type",
    }
    # R-IN
    assert branch["foreign"] == branch["foreign_view"] == refused
    assert branch["foreign_stream"] == refused
    assert (branch["dag_type"], branch["view_type"]) == (
        "CompiledDAG",
        "CompiledNodeView",
    )
    assert main["foreign"] == main["foreign_view"] == ["ok", True]
    assert main["foreign_stream"][0] == "ok"
    assert (main["dag_type"], main["view_type"]) == ("OrcaDAG", "dict_keys")
    # R-GRAPH
    assert branch["graph_attribute"] is False
    assert main["graph_attribute"] is True
    # The rest as main: own nodes, labels, and the DAG is still an OrcaDAG.
    assert branch["own"] == branch["own_view"] == branch["label"] == ["ok", True]
    assert branch["dag_is_orca_dag"] is True
    same = {key: value for key, value in branch.items() if key not in accepted}
    assert same == {key: value for key, value in main.items() if key not in accepted}


# The one refusal per code, raised by the capture of the second form.
CAPTURE_REFUSALS = {
    "R-53/54": "The same stream is captured directly and through a slot declared "
    "from it (slot 'a'). Use the slot declaration or capture the stream directly, "
    "not both (ITL-1559).",
    "R-MIX": "Source 'dict_v1:a' would be read by slots {first!r} and {second!r}. One "
    "source object on two slots is not supported yet (ITL-1559, step 6). Read it "
    "through one slot and branch from that slot.",
    "ROWS-37-38": "Slot 'a' would be two slots with one node hash: {held} and "
    "{other} are distinct objects. A node hash names one node within a pipeline "
    "(ITL-1559), and a slot holds one source object until source equivalence is "
    "defined (ITL-1553). {remedy}",
}


ROWS_37_38_REMEDIES = {
    "ROWS-37-38": "Read the source through one of them, or give the second its own "
    "slot name with SourceNode.from_stream(stream, name=...).",
    # A compiled slot keeps its name, so the remedy names the source (F2).
    "ROWS-37-38-compiled": "Capture the source itself in place of the compiled slot, "
    "or read every use through one slot declared with "
    "SourceNode.from_stream(source, name=...).",
}


def capture_refusal(code: str, order: str) -> str:
    """The exact refusal of the second capture, by code and capture order."""
    if code == "R-MIX":
        first, second = ("b", "a") if order == "forward" else ("a", "b")
        return CAPTURE_REFUSALS[code].format(first=first, second=second)
    if code in ("ROWS-37-38", "ROWS-37-38-compiled"):
        slot = "compiled slot 'a'" if code.endswith("compiled") else "declared slot 'a'"
        held, other = slot, "source 'dict_v1:a'"
        if order == "reversed":
            held, other = other, held
        return CAPTURE_REFUSALS["ROWS-37-38"].format(
            held=held, other=other, remedy=ROWS_37_38_REMEDIES[code]
        )
    return CAPTURE_REFUSALS[code]


@pytest.mark.parametrize("order", ["forward", "reversed"])
@pytest.mark.parametrize("receiver", ["pipeline", "job"])
@pytest.mark.parametrize(
    ("case", "code"),
    [
        ("slot-and-direct", "R-53/54"),
        ("unnamed-slot-and-direct", "R-53/54"),
        ("slot-and-direct-renamed", "R-MIX"),
        ("compiled-slot-and-direct", "R-MIX"),
        ("compiled-implicit-slot-and-direct", "ROWS-37-38-compiled"),
        ("slot-and-root-one-name", "ROWS-37-38"),
    ],
)
def test_capture_refusals_differ_from_main_as_accepted(
    main_package: Path, case: str, code: str, receiver: str, order: str
) -> None:
    """The second capture is refused with its code's exact text; main accepts both."""
    branch, main = both(main_package, "capture", case, receiver, order)
    second = "direct" if order == "forward" else "slot"
    assert branch["step_1"] == ["ok", None]
    assert branch["step_2"] == [
        "InconsistentSourceError",
        f"While capturing step {second!r}: {capture_refusal(code, order)}",
    ], code
    # Main accepts both captures.
    assert main["step_1"] == main["step_2"] == ["ok", None], (code, main)
    if "remedies" in branch:
        # The remedies the refusal names work, here as on main (F2).
        assert branch["remedies"] == main["remedies"]
        assert all(result[0] == "ok" for result in branch["remedies"].values())
    # The graph keeps what the first capture recorded and nothing of the refused one.
    first = "slot" if order == "forward" else "direct"
    assert branch["nodes"][0] == "ok"
    assert first in branch["nodes"][1] and second not in branch["nodes"][1]


@pytest.mark.parametrize("order", ["other-first", "shared-first"])
@pytest.mark.parametrize("receiver", ["pipeline", "job"])
def test_every_declared_origin_is_kept_for_the_r_mix_refusal(
    main_package: Path, receiver: str, order: str
) -> None:
    """The refusal does not depend on which of two declarations came first."""
    branch, main = both(main_package, "two-declarations", receiver, order)
    for side in (branch, main):
        assert side["step_1"] == side["step_2"] == ["ok", None]
    assert branch["step_3"] == [
        "InconsistentSourceError",
        "While capturing step 'direct': "
        + CAPTURE_REFUSALS["R-MIX"].format(first="alias", second="a"),
    ]
    # Main accepts the direct capture.
    assert main["step_3"] == ["ok", None]
    assert branch["nodes"][0] == main["nodes"][0] == "ok"
    assert {"alias", "first", "second"} <= set(branch["nodes"][1])
    # Auto-select labels are numbered by how many there are, so compare the rest.
    assert {"a", "direct"} <= set(main["nodes"][1])
    assert not {"a", "direct"} & set(branch["nodes"][1])


@pytest.mark.parametrize("route", ["capture", "import"])
@pytest.mark.parametrize("receiver", ["pipeline", "job"])
@pytest.mark.parametrize("kind", ["operator", "function"])
def test_rewire_87_differs_from_main_as_accepted(
    main_package: Path, kind: str, receiver: str, route: str
) -> None:
    """Rewiring a captured descriptor is refused at the setter and leaves its inputs."""
    branch, main = both(main_package, "rewire", kind, receiver, route)
    # The same inputs again: accepted, as main, and the graph compiles.
    assert branch["same"] == main["same"] == ["ok", None]
    assert branch["same_compile"] == main["same_compile"]
    assert branch["same_compile"][0] == "ok"
    # REWIRE-87: refused at the setter itself; main accepts it.
    assert branch["other"] == [
        "InconsistentSourceError",
        "Cannot rewire 'descriptor' because a pipeline or job captured it as an input "
        "(ITL-1559). Create a new descriptor for the new inputs; rewiring a captured "
        "input is ITL-1847.",
    ]
    assert main["other"] == ["ok", None]
    # Refused, the step keeps its inputs, the same objects, and compiles as before.
    assert branch["inputs_kept"] is True
    assert main["inputs_kept"] is False
    assert branch["other_compile"] == branch["same_compile"]


IMPORT_REFUSALS = {
    "renamed": CAPTURE_REFUSALS["R-MIX"].format(first="a", second="different"),
    "same": CAPTURE_REFUSALS["R-53/54"],
    "other-object": CAPTURE_REFUSALS["ROWS-37-38"].format(
        held="source 'dict_v1:a'",
        other="declared slot 'a'",
        remedy=ROWS_37_38_REMEDIES["ROWS-37-38"],
    ),
}


@pytest.mark.parametrize("receiver", ["pipeline", "job"])
@pytest.mark.parametrize(
    ("case", "code"),
    [("renamed", "R-MIX"), ("same", "R-53/54"), ("other-object", "ROWS-37-38")],
)
def test_capture_refusals_through_from_invocations_differ_from_main_as_accepted(
    main_package: Path, receiver: str, case: str, code: str
) -> None:
    """An imported graph is refused as a direct capture is; main imports it."""
    branch, main = both(main_package, "imported-mixed", receiver, case)
    # An imported graph is checked as a direct capture is (B3).
    assert branch["import"] == ["InconsistentSourceError", IMPORT_REFUSALS[case]], code
    main_nodes = {
        "renamed": ["a", "declared", "different", "direct"],
        "same": ["a_1", "a_2", "declared", "direct"],
        "other-object": ["a_1", "a_2", "declared", "direct"],
    }
    assert main["import"] == ["ok", main_nodes[case]], code


def test_dag_dup_differs_from_main_as_accepted(main_package: Path) -> None:
    """A compiled DAG refuses a second node with a held node hash; main adds it."""
    branch, main = both(main_package, "dag-dup")
    refused = [
        "InconsistentSourceError",
        "Nodes 'd' and 'd' are two distinct nodes with one node hash. A node hash is "
        "unique within a pipeline (ITL-1559): give the slots different names, or "
        "build the pipeline again with this version of Orcapod.",
    ]
    for side in (branch, main):
        assert side["distinct"] is True and side["one_node_hash"] is True
    # DAG-DUP
    assert branch["add_node"] == branch["add_edge"] == refused
    assert branch["dag_nodes"].count("d") == 1
    assert main["add_node"] == main["add_edge"] == ["ok", None]
    assert main["dag_nodes"].count("d") == 2
    assert sorted(set(main["dag_nodes"])) == sorted(branch["dag_nodes"])

    def refusal(held: str, other: str) -> list[str]:
        """The DAG-DUP refusal naming *held* and *other*."""
        return [
            refused[0],
            refused[1].replace("'d' and 'd'", f"{held!r} and {other!r}"),
        ]

    # D1: a refused edge inserts nothing and reserves nothing; the retry is added.
    edge, main_edge = branch["refused_edge"], main["refused_edge"]
    assert (
        edge["retry_shares_candidate_hash"]
        is main_edge["retry_shares_candidate_hash"]
        is True
    )
    assert edge["edge"] == refusal("held", "target")
    assert edge["after_edge"] == ["slot_a", "SelectDataColumns", "held"]
    assert edge["retry"] == main_edge["retry"] == ["ok", None]
    assert edge["final"] == [*edge["after_edge"], "retry"]
    assert main_edge["edge"] == ["ok", None]
    # D2: after the setter moves a vertex, its current node hash is the one held.
    moved, main_moved = branch["after_setter"], main["after_setter"]
    for side in (moved, main_moved):
        assert side["slot_a_has_old_hash"] is side["slot_b_has_new_hash"] is True
    assert moved["slot_a_add"] == main_moved["slot_a_add"] == ["ok", None]
    assert moved["slot_b_add"] == refusal("held", "slot_b_node")
    assert main_moved["slot_b_add"] == ["ok", None]
    assert moved["final"] == ["slot_a", "SelectDataColumns", "held", "slot_a_node"]


def test_project_dup_differs_from_main_as_accepted(main_package: Path) -> None:
    """``as_pipeline()`` refuses two nodes with one node hash; main collapses them."""
    branch, main = both(main_package, "project-dup")
    # The compiled step's setter stays as main (Q-B).
    assert branch["setter"] == main["setter"] == ["ok", None]
    assert branch["one_node_hash"] is main["one_node_hash"] is True
    # PROJECT-DUP: main keeps both labels but one DAG node; refused here.
    assert main["project"][0] == "ok"
    assert {"first", "second"} <= set(main["project"][1]["nodes"])
    assert "first" not in main["project"][1]["dag"]
    assert branch["project"] == [
        "InconsistentSourceError",
        "Nodes 'first' and 'second' are two distinct nodes with one node hash. A node "
        "hash is unique within a pipeline (ITL-1559): give the slots different names, "
        "or build the pipeline again with this version of Orcapod.",
    ]


def test_load_dup_refuses_a_file_main_writes_with_two_nodes_of_one_hash(
    main_package: Path, tmp_path: Path
) -> None:
    """A file main writes with two nodes of one node hash is refused on load."""
    path = tmp_path / "dup.json"
    written = probe(main_package, "save-dup", str(path))
    assert written["saved"][0] == "ok"
    main = probe(main_package, "load", str(path))
    # Main writes no ephemeral flag, which this branch requires (ITL-2184); add it so
    # the load reaches the node-hash check this test is about.
    document = json.loads(path.read_text())
    blueprint = document["pipeline"] if "nodes" not in document else document
    for descriptor in blueprint["nodes"].values():
        if descriptor.get("node_type") == "function":
            descriptor["ephemeral"] = False
    path.write_text(json.dumps(document, indent=2))
    branch = probe(ROOT / "src", "load", str(path))
    assert main["pipeline"][0] == "ok"
    assert branch["pipeline"] == [  # LOAD-DUP
        "InconsistentSourceError",
        "Nodes 'a_1' and 'a_2' are two distinct nodes with one node hash. A node "
        "hash is unique within a pipeline (ITL-1559): give the slots different names, "
        "or build the pipeline again with this version of Orcapod.",
    ]


class _Logged(logging.Handler):
    """Collect the warnings and errors Orcapod logs while a case runs."""

    def emit(self, record: logging.LogRecord) -> None:
        """Keep the record's message."""
        LOGGED.append(f"{record.levelname}: {record.getMessage()}")


if __name__ == "__main__":
    import warnings

    warnings.simplefilter("ignore")
    orcapod_logger = logging.getLogger("orcapod")
    orcapod_logger.addHandler(_Logged(level=logging.WARNING))
    outcome = dispatch(sys.argv[1:])
    if isinstance(outcome, dict):
        outcome["logged"] = LOGGED
    print(json.dumps(outcome, default=str))


@pytest.mark.parametrize("mode", MODES)
def test_ids_by_mains_rule_checks_an_operator_cache_row_as_its_writer_hashed_it(
    tmp_path: Path, mode: str
) -> None:
    """The writer hashes an operator-cache row before it appends ``__data_context``.

    The helper's preimage leaves that column out too, and finds the row key under
    the name a Delta table stores it by (``__record_id``; review items on PR 762),
    so every stored key of a logging operator's ``odb_v4`` table checks.
    """
    from .test_node_hash_stored_itl_2237 import _job, _run

    database = DeltaTableDatabase(tmp_path / "store")
    _run(_job(database, "units"), mode)
    (log,) = [
        found
        for found in (tmp_path / "store").rglob("_delta_log")
        if found.parent.name == "odb_v4"
    ]
    table = DeltaTable(str(log.parent)).to_pyarrow_table()
    assert "__data_context" in table.column_names
    assert table.num_rows == 3
    mains = ids_by_mains_rule(table)
    # Main's rule gives every row another key: the preimage without the node hash.
    assert set(mains["__record_id"].to_pylist()).isdisjoint(
        table["__record_id"].to_pylist()
    )
