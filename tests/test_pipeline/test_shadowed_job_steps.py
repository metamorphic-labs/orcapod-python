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
    independent: bool = False,
) -> dict[str, StreamProtocol]:
    a, b = _source("a", null_keys=null_keys), _source("b")
    bindings: dict[str, StreamProtocol] = {"a": a}
    with pipeline:
        left = SourceNode.from_stream(a, name="a")
        alternate = _source("a2", null_keys=null_keys) if independent else a
        other = SourceNode.from_stream(alternate, name="a2")
        if case in ("unary", "distinct"):
            second = double if case == "unary" else triple
            function_branches = [("first", left, double), ("second", other, second)]
            if reverse:
                function_branches.reverse()
            for label, source, pod in function_branches:
                _ = pod.pod(source, label=label)
            bindings["a2"] = alternate
        elif case == "third":
            third = SourceNode.from_stream(b, name="b")
            double.pod(Join()(left, other, third, label="join"), label="result")
            bindings.update(a2=alternate, b=b)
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
                    bindings["a2"] = alternate
    return bindings


_REFUSALS = [
    pytest.param(
        case, reverse, id=f"{case}-{'slots-first' if reverse else 'direct-first'}"
    )
    for case in ("mixed", "merge", "semi")
    for reverse in (False, True)
] + [pytest.param("unary", reverse, id=f"unary-{reverse}") for reverse in (False, True)]


_SHARED_SOURCE = "One source object on two slots"
_MIXED_CAPTURE = _SHARED_SOURCE + "|already declared under slot"


@pytest.mark.parametrize(("case", "reverse"), _REFUSALS)
@pytest.mark.parametrize("direct_capture", [False, True], ids=["blueprint", "capture"])
def test_refuses_the_source_alias_before_it_can_shadow_steps(
    case: str, reverse: bool, direct_capture: bool, tmp_path: Path
) -> None:
    database_path = tmp_path / "db"
    database = DeltaTableDatabase(database_path)
    if direct_capture:
        graph = PipelineJob("matrix", database=database)
        with pytest.raises(InconsistentSourceError, match=_MIXED_CAPTURE):
            _ = _capture(graph, case, reverse=reverse)
    else:
        pipeline = Pipeline("matrix")
        if case == "unary":
            bindings = _capture(pipeline, case, reverse=reverse)
            with pytest.raises(InconsistentSourceError, match=_SHARED_SOURCE):
                _ = PipelineJob.from_pipeline(
                    pipeline, database=database, sources=bindings
                )
        else:
            with pytest.raises(InconsistentSourceError, match=_MIXED_CAPTURE):
                _ = _capture(pipeline, case, reverse=reverse)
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
    bindings = _capture(pipeline, case, independent=True)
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
@pytest.mark.parametrize("scenario", ["null-keys", "both-current"])
def test_refuses_a_rewire_that_would_shadow_a_distinct_step(
    scenario: str, asynchronous: bool, tmp_path: Path
) -> None:
    database = DeltaTableDatabase(tmp_path / "db")
    with PipelineJob("matrix", database=database) as job:
        for name, label in (("a", "first"), ("b", "second")):
            _ = double.pod(
                _source(name, null_keys=scenario == "null-keys"), label=label
            )
    first = cast("FunctionJobNode", job.nodes["first"])
    second = cast("FunctionJobNode", job.nodes["second"])
    if scenario == "both-current":
        _run(job, asynchronous)
        assert first.holds_current_run() and second.holds_current_run()
    held = second.upstreams[0]
    message = re.escape(
        "Steps 'first' and 'second' have the same identity in this job (ITL-1767). "
        "Put them in separate jobs or use only one of the two forms."
    )
    with pytest.raises(ValueError, match=f"^{message}$"):
        second.upstreams = first.upstreams
    assert second.upstreams[0] is held
    _run(job, asynchronous)
    for node in (first, second):
        assert node.as_table(columns={"sort_by_tags": True})["result"].to_pylist() == [
            20,
            40,
        ]


def test_later_bindings_refuse_aliased_operator_slots(tmp_path: Path) -> None:
    data_path = tmp_path / "rows.csv"
    _ = data_path.write_text("key,value\n1,10\n2,20\n")
    source = CSVSource(
        str(data_path), source_id="shared", tag_columns=["key"], tag_only_columns=True
    )
    database_path = tmp_path / "db"
    with Pipeline("matrix") as pipeline:
        for slot, label in (("a", "first"), ("b", "second")):
            _ = SelectDataColumns(["value"])(
                SourceNode.from_stream(source, name=slot), label=label
            )
    job = PipelineJob.from_pipeline(
        pipeline, database=DeltaTableDatabase(database_path)
    )
    with pytest.raises(InconsistentSourceError, match=_SHARED_SOURCE):
        job.bind(sources={"a": source, "b": source})
    assert not job.sources
    assert not list(database_path.rglob("_delta_log"))
