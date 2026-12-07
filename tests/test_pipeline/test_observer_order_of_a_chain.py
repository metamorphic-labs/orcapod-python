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
    """The chain's first function node: always succeeds."""
    return n + 1, s + s


@function_pod(output_keys=("a", "b"))
def second(x: int, y: str) -> tuple[int, str]:
    """The chain's second function node, in the passing cases."""
    return x + 1, y + y


@function_pod(output_keys=("a", "b"))
def failing(x: int, y: str) -> tuple[int, str]:
    """The chain's second function node in the failing cases: it raises for the row
    whose ``x`` is 2 (row id 1), the one deliberate failure."""
    if x == 2:
        raise ValueError("synthetic row failure")
    return x + 1, y + y


class _Recorder:
    """Records node and row events as short strings: event, node, row id, cached."""

    def __init__(self) -> None:
        self.events: list[str] = []

    def contextualize(self, *args: Any) -> _Recorder:
        """Return this recorder: every node's events go to one list, so their
        interleaving across nodes is recorded."""
        return self

    def create_data_logger(self, *args: Any) -> None:
        """No per-row logger: logs are not part of the trace."""
        return None

    def __getattr__(self, name: str) -> Any:
        """Record the node and row events; ignore every other hook (run start and
        end, which carry no node or row)."""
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


def _per_node(events: list[str], kind: str) -> dict[str, list[str]]:
    """The events of one kind (``data_start``, ``node_start``...), node by node, in
    the order they came."""
    out: dict[str, list[str]] = {}
    for event in events:
        name, node, *rest = event.split(" ")
        if name == kind:
            out.setdefault(node, []).append(" ".join(rest))
    return out


def _assert_async_follows_main(events: list[str], expected: list[str], policy: str):
    """What an async run fixes in its trace equals main's: the nodes' starts, the
    first node's routing order of the source's rows (``data_start``), the second
    node's routing in the order the first delivered (its ``data_end`` order in this
    run), and every row starting before it ends. With ``continue`` every event is
    main's; under ``fail_fast`` a node may stop earlier or later, so a routing is a
    prefix of what it is compared with, or the reverse. (How events interleave across
    nodes varies on main itself, with load; that the rows are routed one by one is
    checked on the route taken.)"""

    def agree(got: list[str], want: list[str], what: str) -> None:
        if policy == "continue":
            assert got == want, what
        else:
            shorter, longer = sorted((got, want), key=len)
            assert longer[: len(shorter)] == shorter, what

    assert _per_node(events, "node_start") == _per_node(expected, "node_start")
    starts = _per_node(events, "data_start")
    agree(starts.get("first", []), _per_node(expected, "data_start")["first"], "first")
    agree(
        starts.get("second", []),
        _per_node(events, "data_end").get("first", []),
        "second",
    )
    if policy == "continue":
        assert sorted(events) == sorted(expected)
    for index, event in enumerate(events):
        if event.startswith(("data_end ", "data_crash ")):
            _, node, row, *_ = event.split(" ")
            assert f"data_start {node} {row}" in events[:index], event


def _in_delivered_order(expected: list[str], delivered: list[str]) -> list[str]:
    """Return ``expected`` with its rows (by id) placed in the order ``delivered``
    gives them: the i-th row of ``expected`` becomes the i-th of ``delivered`` that
    ``expected`` holds, and every other event stays where it is."""
    rows = [event.split(" ")[2] for event in expected if event.startswith("data_start")]
    ordered = [row for row in delivered if row in rows]
    assert sorted(ordered) == sorted(rows), (delivered, rows)
    moved = dict(zip(rows, ordered))
    out: list[str] = []
    for event in expected:
        parts = event.split(" ")
        if len(parts) > 2:
            parts[2] = moved[parts[2]]
        out.append(" ".join(parts))
    return out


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
    mode: str, policy: str, failing_second: bool, monkeypatch: pytest.MonkeyPatch
):
    """Review B4 of fd64224: the full ordered event trace across the source, an
    operator and two function nodes equals main's, on both orchestrators, with a
    passing and a failing second function under both policies, and so do the rows,
    the failed count and a load-only run after. No node of this chain (no column
    whose hash fetches) takes its rows as a drained batch: each row is routed as it
    arrives, as on main."""
    from orcapod.core.nodes import function_node

    drained: list[int] = []
    real_drain = function_node._with_waiting_rows  # pyright: ignore[reportPrivateUsage]

    async def recording_drain(*args: Any, **kwargs: Any) -> Any:
        drained.append(1)
        return await real_drain(*args, **kwargs)

    monkeypatch.setattr(function_node, "_with_waiting_rows", recording_drain)
    job = _job(failing_second)
    # The first node's rows in the order it delivered them in the async run.
    delivered: list[str] = []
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
            except ValueError as error:
                # The run stopped at the synthetic failure, reported at its row.
                assert _MAIN_ROWS[key] == ["ValueError", None]
                assert str(error) == "synthetic row failure"
                assert "data_crash second 1" in recorder.events
            else:
                table = job.nodes["second"].as_table()
                rows = [
                    list(pair)
                    for pair in zip(
                        table.column("id").to_pylist(), table.column("a").to_pylist()
                    )
                ]
                want_rows, want_failed = _MAIN_ROWS[key]
                if mode == "async":
                    # The async orchestrator stores rows as they finish.
                    rows, want_rows = sorted(rows), sorted(cast(list[Any], want_rows))
                assert [rows, summary.nodes["second"].failed] == [
                    want_rows,
                    want_failed,
                ]
        expected = _MAIN_TRACES[key]
        if mode == "async" and load_only:
            # The load-only run reads the second node's input from the first node's
            # held rows, kept in the order the async run finished them, which varies
            # from run to run on main too. Every event is main's, with the rows in
            # the order the first node delivered them in the run before.
            expected = _in_delivered_order(expected, delivered)
        if mode == "sync" or load_only:
            assert recorder.events == expected
            continue
        delivered = [
            end.split(" ")[0]
            for end in _per_node(recorder.events, "data_end").get("first", [])
        ]
        # On the async orchestrator rows are computed concurrently, so main's own
        # trace interleaves differently from run to run (more so under load); what
        # it fixes must be main's.
        _assert_async_follows_main(recorder.events, expected, policy)
    assert drained == []
