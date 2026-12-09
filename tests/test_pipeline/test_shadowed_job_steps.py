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

Slot restoration is covered by `test_swapping_or_rotating_slots_blocks_capture_but_preserves_rows`
in `test_source_object_registration.py`.
"""

from __future__ import annotations

import asyncio
import re
from typing import TYPE_CHECKING, cast

import pyarrow as pa
import pytest

from orcapod import Pipeline, PipelineJob, SourceNode, function_pod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.operators.column_selection import SelectDataColumns
from orcapod.databases import DeltaTableDatabase
from orcapod.errors import InconsistentSourceError
from orcapod.operators import Join, MergeJoin, SemiJoin
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.sources import ArrowTableSource, CSVSource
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


def _source(name: str, *, null_keys: bool = False) -> ArrowTableSource:
    # Keep two data-tags so the function can read a scalar after any join.
    return ArrowTableSource(
        pa.table(
            {
                "key": pa.array([None, None] if null_keys else [1, 2], type=pa.int64()),
                "value": [10, 20],
                "other": [30, 40],
            }
        ),
        tag_columns=["key", "value", "other"],
        tag_only_columns=["key"],
        source_id=name,
        infer_nullable=True,
    )


def _capture(
    pipeline: Pipeline | PipelineJob,
    case: str,
    *,
    reverse: bool = False,
    null_keys: bool = False,
) -> dict[str, StreamProtocol]:
    a, b = _source("a", null_keys=null_keys), _source("b")
    bindings: dict[str, StreamProtocol] = {"a": a}
    with pipeline:
        left = SourceNode.from_stream(a, name="a")
        other = SourceNode.from_stream(a, name="a2")
        if case in ("unary", "distinct"):
            second = double if case == "unary" else triple
            function_branches = [("first", left, double), ("second", other, second)]
            if reverse:
                function_branches.reverse()
            for label, source, pod in function_branches:
                _ = pod.pod(source, label=label)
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
] + [pytest.param("unary", reverse, id=f"unary-{reverse}") for reverse in (False, True)]


# Accepted differences from main (ITL-1848): the cases that read one source object
# through the explicit slot ``a`` and directly (as source ``a``) are refused at the
# capture that brings the second form, R-53/54 (one name) or R-MIX (``a2``), before
# their steps could shadow each other. ``unary`` keeps main's compile refusal.
_CAPTURE_REFUSAL = "One source object on two slots|captured directly and through a slot declared from it"


def _refused_at_capture(case: str) -> bool:
    return case != "unary"


def _refusal_message(case: str) -> str:
    first, second = ("first", "second") if case == "unary" else ("direct", "slots")
    labels = rf"(?:'{first}' and '{second}'|'{second}' and '{first}')"
    return (
        rf"Steps {labels} have the same identity in this job \(ITL-1767\)\. "
        + re.escape("Put them in separate jobs or use only one of the two forms.")
    )


@pytest.mark.parametrize(("case", "reverse"), _REFUSALS)
@pytest.mark.parametrize("direct_capture", [False, True], ids=["blueprint", "capture"])
def test_refuses_shadowed_steps_at_compile(
    case: str, reverse: bool, direct_capture: bool, tmp_path: Path
) -> None:
    database_path = tmp_path / "db"
    database = DeltaTableDatabase(database_path)
    message = _refusal_message(case)
    if _refused_at_capture(case):
        graph = PipelineJob("matrix", database=database) if direct_capture else None
        with pytest.raises(InconsistentSourceError, match=_CAPTURE_REFUSAL):
            _ = _capture(graph or Pipeline("matrix"), case, reverse=reverse)
    elif direct_capture:
        job = PipelineJob("matrix", database=database)
        bindings = _capture(job, case, reverse=reverse)
        job.bind(sources=bindings)
        with pytest.raises(ValueError, match=message):
            job.compile()
    else:
        pipeline = Pipeline("matrix")
        bindings = _capture(pipeline, case, reverse=reverse)
        with pytest.raises(ValueError, match=message):
            _ = PipelineJob.from_pipeline(pipeline, database=database, sources=bindings)
    assert not list(database_path.rglob("_delta_log"))


def _run(job: PipelineJob, asynchronous: bool, *, load_only: bool = False) -> None:
    if asynchronous:
        _ = asyncio.run(
            job.run_async(
                orchestrator=AsyncPipelineOrchestrator(buffer_size=1),
                load_only=load_only,
            )
        )
    else:
        _ = job.run(orchestrator=SyncPipelineOrchestrator(), load_only=load_only)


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
@pytest.mark.parametrize(("case", "reverse"), _REFUSALS)
def test_rechecks_when_later_bindings_make_steps_equal(
    case: str, reverse: bool, asynchronous: bool, tmp_path: Path
) -> None:
    pipeline = Pipeline("matrix")
    if _refused_at_capture(case):
        with pytest.raises(InconsistentSourceError, match=_CAPTURE_REFUSAL):
            _ = _capture(pipeline, case, reverse=reverse)
        return
    bindings = _capture(pipeline, case, reverse=reverse)
    job = cast(
        "PipelineJob",
        PipelineJob.from_invocations(pipeline.to_invocations(), name="matrix"),
    )
    database_path = tmp_path / "db"
    job.bind(database=DeltaTableDatabase(database_path), sources=bindings)

    with pytest.raises(ValueError, match=_refusal_message(case)):
        _run(job, asynchronous)
    assert not list(database_path.rglob("_delta_log"))


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("reverse", [False, True], ids=["direct-first", "slots-first"])
@pytest.mark.parametrize("scenario", ["null-keys", "both-current"])
def test_step_collision_is_independent_of_rows_and_run_state(
    scenario: str, reverse: bool, asynchronous: bool, tmp_path: Path
) -> None:
    # The ``unary`` steps: ``mixed`` is refused at capture since ITL-1848 (R-53/54).
    pipeline = Pipeline("matrix")
    bindings = _capture(
        pipeline, "unary", reverse=reverse, null_keys=scenario == "null-keys"
    )
    database = DeltaTableDatabase(tmp_path / "db")
    if scenario == "null-keys":
        with pytest.raises(ValueError, match=_refusal_message("unary")):
            _ = PipelineJob.from_pipeline(pipeline, database=database, sources=bindings)
    job = PipelineJob.from_pipeline(pipeline, database=database)
    job.bind(sources=bindings)
    # A function step keeps its rows whatever the keys hold; the refusal does not
    # depend on them.
    expected = 2
    for label in ("first", "second"):
        node = cast("FunctionJobNode", job.nodes[label])
        _ = node.run()
        assert node.as_table().num_rows == expected
        assert node.holds_current_run()

    with pytest.raises(ValueError, match=_refusal_message("unary")):
        _run(job, asynchronous)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_pending_operator_steps_on_aliased_slots_can_be_saved_and_loaded(
    asynchronous: bool, tmp_path: Path
) -> None:
    data_path = tmp_path / "rows.csv"
    _ = data_path.write_text("key,value\n1,10\n2,20\n")
    source = CSVSource(
        str(data_path), source_id="shared", tag_columns=["key"], tag_only_columns=True
    )
    database = DeltaTableDatabase(tmp_path / "db")
    with PipelineJob("matrix", database=database) as job:
        for slot, label in (("a", "first"), ("b", "second")):
            _ = SelectDataColumns(["value"])(
                SourceNode.from_stream(source, name=slot), label=label
            )
    job.bind(sources={"a": source, "b": source})
    path = tmp_path / "job.json"
    job.save(path)

    loaded = PipelineJob.load(path)
    assert loaded.sources["a"] is loaded.sources["b"]
    assert set(loaded.nodes) == {"a", "b", "first", "second"}
    with pytest.raises(ValueError, match=_refusal_message("unary")):
        _run(loaded, asynchronous, load_only=True)


@pytest.mark.parametrize(("case", "reverse"), _REFUSALS)
def test_loaded_job_refuses_steps_with_colliding_bindings(
    case: str, reverse: bool, tmp_path: Path
) -> None:
    pipeline = Pipeline("matrix")
    if _refused_at_capture(case):
        with pytest.raises(InconsistentSourceError, match=_CAPTURE_REFUSAL):
            _ = _capture(pipeline, case, reverse=reverse)
        return
    bindings = _capture(pipeline, case, reverse=reverse)
    job = PipelineJob.from_pipeline(pipeline)
    job.bind(sources=bindings)
    path = tmp_path / "job.json"
    job.save(path)
    loaded = PipelineJob.load(path)
    loaded.bind(sources=bindings, database=DeltaTableDatabase(tmp_path / "db"))
    with pytest.raises(ValueError, match=_refusal_message(case)):
        _run(loaded, False)
