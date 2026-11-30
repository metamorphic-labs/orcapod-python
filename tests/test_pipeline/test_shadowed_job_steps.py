"""Job graph collisions measured on main (ec762d6a), in sync and async.

| Steps | Shared live DAG key | Main: live / stored row counts per step | Main: reload |
| --- | --- | --- | --- |
| Direct + two-slot Join, either capture order | Slots, joins and functions | 2/2, 0/2 on both levels | Existing error |
| Same function pod on two slots of one source | Slots and functions | 2/2, 0/2 | Existing error |
| Different function pods on those slots | Slots only | 2/2, 2/2 | Both readable |
| Two aliased slots joined with a third source | Slots only | 2/2, 2/2 | Both readable |
| Two-slot Join alone | Slots only | 2/2, 2/2 | Both readable |
| Direct self-Join alone | None | 2/2, 2/2 | Both readable |
| Same pipeline repeated with different labels | No second exposed step | 2/2, 2/2 on the retained branch | Both readable |
| Direct + two-slot MergeJoin, either order | Slots, joins and functions | 2/2, 0/2 on both levels | Existing error |
| Direct + two-slot SemiJoin, either order | Slots, joins and functions | 2/2, 0/2 on both levels | Existing error |
| Pending job with equal operators on aliased slots | Slots and operators | No run | Both slots and steps restored |
| Temporarily aliased slots during recovery from a rejected capture | Slots and functions until restored | Correct rows after restoration | — |

The pending read-only case is covered by
`test_password_removal_preserves_source_object_consistency` in `test_saved_credentials.py`.
Slot restoration is covered by `test_swapping_or_rotating_slots_blocks_capture_but_preserves_rows`
in `test_source_object_registration.py`.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, cast

import pyarrow as pa
import pytest

from orcapod import Pipeline, PipelineJob, SourceNode, function_pod
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.databases import DeltaTableDatabase
from orcapod.operators import Join, MergeJoin, SemiJoin
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.sources import ArrowTableSource
from orcapod.types import CacheMode

if TYPE_CHECKING:
    from pathlib import Path

    from orcapod.protocols.core_protocols import StreamProtocol


@function_pod(output_keys="result")
def double(value: int) -> int:
    return 2 * value


@function_pod(output_keys="result")
def triple(value: int) -> int:
    return 3 * value


def _source(name: str) -> ArrowTableSource:
    # Keep two data-tags so the function can read a scalar after any join.
    return ArrowTableSource(
        pa.table({"key": [1, 2], "value": [10, 20], "other": [30, 40]}),
        tag_columns=["key", "value", "other"],
        tag_only_columns=["key"],
        source_id=name,
        infer_nullable=True,
    )


def _capture(
    pipeline: Pipeline | PipelineJob, case: str, *, reverse: bool = False
) -> dict[str, StreamProtocol]:
    a, b = _source("a"), _source("b")
    bindings: dict[str, StreamProtocol] = {"a": a}
    with pipeline:
        left = SourceNode.from_stream(a, name="a")
        other = SourceNode.from_stream(a, name="a2")
        if case in ("unary", "distinct"):
            double.pod(left, label="first")
            pod = double if case == "unary" else triple
            pod.pod(other, label="second")
            bindings["a2"] = a
        elif case == "third":
            third = SourceNode.from_stream(b, name="b")
            double.pod(Join()(left, other, third, label="join"), label="result")
            bindings.update(a2=a, b=b)
        elif case == "identical":
            for suffix in ("2", "1"):
                double.pod(Join()(a, a, label=f"join{suffix}"), label=f"result{suffix}")
        else:
            operator = {"merge": MergeJoin, "semi": SemiJoin}.get(case, Join)
            branches: list[tuple[str, tuple[StreamProtocol, StreamProtocol]]] = [
                ("direct", (a, a)),
                ("slots", (left, other)),
            ]
            if reverse:
                branches.reverse()
            for label, inputs in branches:
                if case in ("direct", "slots") and case != label:
                    continue
                double.pod(operator()(*inputs, label=label), label=f"{label}_result")
                if label == "slots":
                    bindings["a2"] = a
    return bindings


_REFUSALS = [
    pytest.param(
        case, reverse, id=f"{case}-{'slots-first' if reverse else 'direct-first'}"
    )
    for case in ("mixed", "merge", "semi")
    for reverse in (False, True)
] + [pytest.param("unary", False, id="unary")]


@pytest.mark.parametrize(("case", "reverse"), _REFUSALS)
@pytest.mark.parametrize("direct_capture", [False, True], ids=["blueprint", "capture"])
def test_refuses_shadowed_steps_at_compile(
    case: str, reverse: bool, direct_capture: bool, tmp_path: Path
) -> None:
    database_path = tmp_path / "db"
    database = DeltaTableDatabase(database_path)
    labels = ("first", "second") if case == "unary" else ("direct", "slots")
    message = rf"Steps '{labels[0]}' and '{labels[1]}' have the same identity.*ITL-1767"
    if direct_capture:
        job = PipelineJob("matrix", database=database)
        bindings = _capture(job, case, reverse=reverse)
        job.bind(sources=bindings)
        with pytest.raises(ValueError, match=message):
            job.compile()
    else:
        pipeline = Pipeline("matrix")
        bindings = _capture(pipeline, case, reverse=reverse)
        with pytest.raises(ValueError, match=message):
            PipelineJob.from_pipeline(pipeline, database=database, sources=bindings)
    assert not list(database_path.rglob("_delta_log"))


def _run(job: PipelineJob, asynchronous: bool) -> None:
    if asynchronous:
        asyncio.run(
            job.run_async(orchestrator=AsyncPipelineOrchestrator(buffer_size=1))
        )
    else:
        job.run(orchestrator=SyncPipelineOrchestrator())


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("case", "expected_results", "expected_operators"),
    [
        ("distinct", {"first": [20, 40], "second": [30, 60]}, set()),
        ("third", {"result": [20, 40]}, {"join"}),
        ("slots", {"slots_result": [20, 40]}, {"slots"}),
        ("direct", {"direct_result": [20, 40]}, {"direct"}),
        ("identical", {"result1": [20, 40]}, {"join1"}),
    ],
)
def test_working_cases_run_and_reload(
    case: str,
    expected_results: dict[str, list[int]],
    expected_operators: set[str],
    asynchronous: bool,
    tmp_path: Path,
) -> None:
    database = DeltaTableDatabase(tmp_path / "db")
    pipeline = Pipeline("matrix")
    bindings = _capture(pipeline, case)
    job = PipelineJob.from_pipeline(pipeline, database=database, sources=bindings)
    assert {
        label for label, node in job.nodes.items() if node.node_type != "source"
    } == (expected_results.keys() | expected_operators)
    for label in expected_operators:
        node = cast("OperatorJobNode", job.nodes[label])
        node.attach_databases(
            pipeline_database=database.at("matrix"), cache_mode=CacheMode.LOG
        )

    _run(job, asynchronous)
    path = tmp_path / "job.json"
    job.save(path)
    loaded = PipelineJob.load(path)

    for label, expected in expected_results.items():
        assert sorted(job.nodes[label].as_table()["result"].to_pylist()) == expected
        assert job.nodes[label].get_all_records().num_rows == len(expected)
        assert loaded.nodes[label].get_all_records().num_rows == len(expected)
    for label in expected_operators:
        assert job.nodes[label].as_table().num_rows == 2
        assert job.nodes[label].get_all_records().num_rows == 2
        assert loaded.nodes[label].get_all_records().num_rows == 2


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_rechecks_when_later_bindings_make_steps_equal(
    asynchronous: bool, tmp_path: Path
) -> None:
    pipeline = Pipeline("matrix")
    bindings = _capture(pipeline, "unary")
    job = cast(
        "PipelineJob",
        PipelineJob.from_invocations(pipeline.to_invocations(), name="matrix"),
    )
    database_path = tmp_path / "db"
    job.bind(database=DeltaTableDatabase(database_path), sources=bindings)

    with pytest.raises(
        ValueError, match="Steps 'first' and 'second' have the same identity"
    ):
        _run(job, asynchronous)
    assert not list(database_path.rglob("_delta_log"))


def test_load_keeps_existing_refusal_of_colliding_stubs(tmp_path: Path) -> None:
    pipeline = Pipeline("matrix")
    bindings = _capture(pipeline, "unary")
    job = PipelineJob.from_pipeline(pipeline)
    job.bind(sources=bindings)
    path = tmp_path / "job.json"
    job.save(path)
    with pytest.raises(NotImplementedError, match=r"StreamBase\.identity_structure"):
        PipelineJob.load(path)
