"""The observer's ordered events of a two-node function chain equal those of the
release before ITL-1789 (review B4 of PR 680 at fd64224).

A function node routes its input rows one by one, as before, when no input column's
values fetch when hashed: draining rows ahead (which batches SpiralDB entry fetches)
would change the order in which nodes' events interleave on the async orchestrator.
The expected traces were recorded on ``main`` before ITL-1789 (merge base
``2075e85e2``), for both orchestrators, a passing and a failing second function, the
``continue`` and ``fail_fast`` policies, and a load-only run after. On the async
orchestrator main's trace is fixed only up to the end of the routing stage; the rest
follows the concurrent computing stage.
"""

from __future__ import annotations

import warnings
from typing import Any, cast

import pytest

from orcapod import PipelineJob, function_pod
from orcapod.databases import InMemoryArrowDatabase
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.sources import DictSource


@function_pod(output_keys=("x", "y"))
def first(n: int, s: str) -> tuple[int, str]:
    return n + 1, s + s


@function_pod(output_keys=("a", "b"))
def second(x: int, y: str) -> tuple[int, str]:
    return x + 1, y + y


@function_pod(output_keys=("a", "b"))
def failing(x: int, y: str) -> tuple[int, str]:
    if x == 2:
        raise ValueError("synthetic row failure")
    return x + 1, y + y


class _Recorder:
    """Records node and row events as short strings: event, node, row id, cached."""

    def __init__(self) -> None:
        self.events: list[str] = []

    def contextualize(self, *args: Any) -> _Recorder:
        return self

    def create_data_logger(self, *args: Any) -> None:
        return None

    def __getattr__(self, name: str) -> Any:
        if name in {"on_node_start", "on_node_end"}:
            return lambda node, *args, **kwargs: self.events.append(
                f"{name.removeprefix('on_')} {node}"
            )
        if name in {"on_data_start", "on_data_end", "on_data_crash"}:

            def record(node: str, tag: Any, *args: Any, **kwargs: Any) -> None:
                parts = [name.removeprefix("on_"), node, str(tag.as_dict().get("id"))]
                if kwargs.get("cached") is not None:
                    parts.append(str(kwargs["cached"]))
                self.events.append(" ".join(parts))

            return record
        if name.startswith("on_"):
            return lambda *args, **kwargs: None
        raise AttributeError(name)


_ASYNC_FIXED = 21
"""How many first events of an async run every run on main gave in one order: the
nodes' starts, the routing of every input row and the operator's end, interleaved."""


def _job(failing_second: bool) -> PipelineJob:
    source = DictSource(
        [{"id": i, "group": "g", "n": i, "s": str(i)} for i in (3, 1, 4, 0, 2)],
        tag_columns=["id", "group"],
        tag_only_columns=True,
        source_id="chain-plain",
    )
    job = PipelineJob(name="chain", database=InMemoryArrowDatabase())
    with job:
        upstream = first.pod(source.select_data_columns(["s", "n"]), label="first")
        (failing if failing_second else second).pod(upstream, label="second")
    return job


_MAIN_TRACES: dict[str, list[str]] = {
    "sync/continue/passing/run": [
        "node_start chain-plain",
        "node_end chain-plain",
        "node_start SelectDataColumns",
        "node_end SelectDataColumns",
        "node_start first",
        "data_start first 3",
        "data_end first 3",
        "data_start first 1",
        "data_end first 1",
        "data_start first 4",
        "data_end first 4",
        "data_start first 0",
        "data_end first 0",
        "data_start first 2",
        "data_end first 2",
        "node_end first",
        "node_start second",
        "data_start second 3",
        "data_end second 3",
        "data_start second 1",
        "data_end second 1",
        "data_start second 4",
        "data_end second 4",
        "data_start second 0",
        "data_end second 0",
        "data_start second 2",
        "data_end second 2",
        "node_end second",
    ],
    "sync/continue/passing/load_only": [],
    "sync/continue/failing/run": [
        "node_start chain-plain",
        "node_end chain-plain",
        "node_start SelectDataColumns",
        "node_end SelectDataColumns",
        "node_start first",
        "data_start first 3",
        "data_end first 3",
        "data_start first 1",
        "data_end first 1",
        "data_start first 4",
        "data_end first 4",
        "data_start first 0",
        "data_end first 0",
        "data_start first 2",
        "data_end first 2",
        "node_end first",
        "node_start second",
        "data_start second 3",
        "data_end second 3",
        "data_start second 1",
        "data_crash second 1",
        "data_start second 4",
        "data_end second 4",
        "data_start second 0",
        "data_end second 0",
        "data_start second 2",
        "data_end second 2",
        "node_end second",
    ],
    "sync/continue/failing/load_only": [
        "node_start second",
        "data_start second 3",
        "data_end second 3",
        "data_start second 4",
        "data_end second 4",
        "data_start second 0",
        "data_end second 0",
        "data_start second 2",
        "data_end second 2",
        "node_end second",
    ],
    "sync/fail_fast/failing/run": [
        "node_start chain-plain",
        "node_end chain-plain",
        "node_start SelectDataColumns",
        "node_end SelectDataColumns",
        "node_start first",
        "data_start first 3",
        "data_end first 3",
        "data_start first 1",
        "data_end first 1",
        "data_start first 4",
        "data_end first 4",
        "data_start first 0",
        "data_end first 0",
        "data_start first 2",
        "data_end first 2",
        "node_end first",
        "node_start second",
        "data_start second 3",
        "data_end second 3",
        "data_start second 1",
        "data_crash second 1",
        "node_end second",
    ],
    "async/continue/passing/run": [
        "node_start chain-plain",
        "node_end chain-plain",
        "node_start SelectDataColumns",
        "node_start first",
        "node_start second",
        "data_start first 3",
        "data_start first 1",
        "data_start first 4",
        "data_start first 0",
        "data_start first 2",
        "node_end SelectDataColumns",
        "data_end first 3",
        "data_end first 1",
        "data_end first 4",
        "data_end first 0",
        "data_end first 2",
        "data_start second 3",
        "data_start second 1",
        "data_start second 4",
        "data_start second 0",
        "data_start second 2",
        "node_end first",
        "data_end second 3",
        "data_end second 1",
        "data_end second 4",
        "data_end second 0",
        "data_end second 2",
        "node_end second",
    ],
    "async/continue/passing/load_only": [],
    "async/continue/failing/run": [
        "node_start chain-plain",
        "node_end chain-plain",
        "node_start SelectDataColumns",
        "node_start first",
        "node_start second",
        "data_start first 3",
        "data_start first 1",
        "data_start first 4",
        "data_start first 0",
        "data_start first 2",
        "node_end SelectDataColumns",
        "data_end first 3",
        "data_end first 1",
        "data_end first 4",
        "data_end first 0",
        "data_end first 2",
        "data_start second 3",
        "data_start second 1",
        "data_start second 4",
        "data_start second 0",
        "data_start second 2",
        "node_end first",
        "data_end second 3",
        "data_crash second 1",
        "data_end second 4",
        "data_end second 0",
        "data_end second 2",
        "node_end second",
    ],
    "async/continue/failing/load_only": [
        "node_start second",
        "data_start second 3",
        "data_end second 3",
        "data_start second 4",
        "data_end second 4",
        "data_start second 0",
        "data_end second 0",
        "data_start second 2",
        "data_end second 2",
        "node_end second",
    ],
    "async/fail_fast/failing/run": [
        "node_start chain-plain",
        "node_end chain-plain",
        "node_start SelectDataColumns",
        "node_start first",
        "node_start second",
        "data_start first 3",
        "data_start first 1",
        "data_start first 4",
        "data_start first 0",
        "data_start first 2",
        "node_end SelectDataColumns",
        "data_end first 3",
        "data_end first 1",
        "data_end first 4",
        "data_end first 0",
        "data_end first 2",
        "data_start second 3",
        "data_start second 1",
        "data_start second 4",
        "data_start second 0",
        "data_start second 2",
        "node_end first",
        "data_end second 3",
        "data_crash second 1",
        "data_end second 4",
        "data_end second 0",
        "data_end second 2",
        "node_end second",
    ],
}
"""Main's ordered events, by orchestrator, policy, second function and run."""

_MAIN_ROWS: dict[str, Any] = {
    "sync/continue/passing/run": [[[3, 5], [1, 3], [4, 6], [0, 2], [2, 4]], 0],
    "sync/continue/passing/load_only": [[[3, 5], [1, 3], [4, 6], [0, 2], [2, 4]], 0],
    "sync/continue/failing/run": [[[3, 5], [4, 6], [0, 2], [2, 4]], 1],
    "sync/continue/failing/load_only": [[[3, 5], [4, 6], [0, 2], [2, 4]], 0],
    "sync/fail_fast/failing/run": ["ValueError", None],
    "async/continue/passing/run": [[[3, 5], [1, 3], [4, 6], [0, 2], [2, 4]], 0],
    "async/continue/passing/load_only": [[[3, 5], [1, 3], [4, 6], [0, 2], [2, 4]], 0],
    "async/continue/failing/run": [[[3, 5], [4, 6], [0, 2], [2, 4]], 1],
    "async/continue/failing/load_only": [[[3, 5], [4, 6], [0, 2], [2, 4]], 0],
    "async/fail_fast/failing/run": ["ValueError", None],
}
"""Main's rows of the second node (id, a) and failed count, or the error raised."""


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("policy", "failing_second"),
    [("continue", False), ("continue", True), ("fail_fast", True)],
)
def test_observer_events_of_a_chain_follow_main(
    mode: str, policy: str, failing_second: bool
):
    """Review B4 of fd64224: the full ordered event trace across the source, an
    operator and two function nodes equals main's, on both orchestrators, with a
    passing and a failing second function under both policies, and so do the rows,
    the failed count and a load-only run after."""
    job = _job(failing_second)
    orchestrator_class = (
        AsyncPipelineOrchestrator if mode == "async" else SyncPipelineOrchestrator
    )
    orchestrator = orchestrator_class(error_policy=policy)  # pyright: ignore[reportArgumentType]
    case = f"{mode}/{policy}/{'failing' if failing_second else 'passing'}"
    for load_only in (False, True):
        if load_only and policy == "fail_fast":
            continue
        key = f"{case}/{'load_only' if load_only else 'run'}"
        recorder = _Recorder()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            try:
                summary = job.run(
                    orchestrator=orchestrator,
                    observer=cast(Any, recorder),
                    load_only=load_only,
                )
            except ValueError:
                assert _MAIN_ROWS[key] == ["ValueError", None]
            else:
                table = job.nodes["second"].as_table()
                rows = [
                    list(pair)
                    for pair in zip(
                        table.column("id").to_pylist(), table.column("a").to_pylist()
                    )
                ]
                assert [rows, summary.nodes["second"].failed] == _MAIN_ROWS[key]
        expected = _MAIN_TRACES[key]
        if mode == "sync" or load_only:
            assert recorder.events == expected
            continue
        # On the async orchestrator the computing stage runs rows concurrently, so
        # main's trace varies after the routing stage (over 24 runs on main, every
        # variant shares its first _ASYNC_FIXED events): those must be main's, and a
        # run that finishes has main's events.
        assert recorder.events[:_ASYNC_FIXED] == expected[:_ASYNC_FIXED]
        if policy == "continue":
            assert sorted(recorder.events) == sorted(expected)
