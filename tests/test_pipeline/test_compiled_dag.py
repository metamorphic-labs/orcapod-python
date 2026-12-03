"""``CompiledDAG`` keeps node hashes unique (ITL-1848, rule iii).

The vertices here stand in for pipeline nodes: they compare equal by their node hash,
as two nodes built from one pod and one input do, and their node hash can move after
insertion, as the compiled step's ``upstreams`` setter moves one.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from orcapod.errors import InconsistentSourceError
from orcapod.pipeline.dag import CompiledDAG


@dataclass(frozen=True)
class _Hash:
    text: str

    def to_string(self) -> str:
        return self.text


class _Vertex:
    """A vertex equal to every other vertex with its node hash."""

    def __init__(self, label: str, node_hash: str) -> None:
        self.label = label
        self.current = node_hash

    def node_hash(self) -> _Hash:
        return _Hash(self.current)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _Vertex) and other.current == self.current

    def __hash__(self) -> int:
        return hash(self.current)


def _refusal(held: str, other: str) -> str:
    return f"Nodes {held!r} and {other!r} are two distinct nodes with one node hash"


def _labels(dag: CompiledDAG[_Vertex]) -> list[str]:
    return [vertex.label for vertex in dag.nodes()]


def test_an_equal_but_distinct_vertex_is_refused() -> None:
    # CodeRabbit on PR 695: equality must not let a second node merge into the first.
    dag: CompiledDAG[_Vertex] = CompiledDAG()
    held = _Vertex("held", "h1")
    dag.add_node(held)
    twin = _Vertex("twin", "h1")
    assert twin == held and twin is not held
    with pytest.raises(InconsistentSourceError, match=_refusal("held", "twin")):
        dag.add_node(twin)
    with pytest.raises(InconsistentSourceError, match=_refusal("held", "twin")):
        dag.add_edge(held, twin)
    assert _labels(dag) == ["held"]
    assert list(dag.edges()) == []


def test_the_dags_own_vertex_is_added_again_without_refusal() -> None:
    dag: CompiledDAG[_Vertex] = CompiledDAG()
    held, other = _Vertex("held", "h1"), _Vertex("other", "h2")
    dag.add_node(held)
    dag.add_node(held)
    dag.add_edge(held, other)
    dag.add_edge(held, other)
    assert _labels(dag) == ["held", "other"]
    assert [(up.label, down.label) for up, down in dag.edges()] == [("held", "other")]


@pytest.mark.parametrize("order", ["new-first", "new-second"])
def test_a_refused_edge_inserts_nothing_and_reserves_nothing(order: str) -> None:
    # D1: every end is checked before either is inserted.
    dag: CompiledDAG[_Vertex] = CompiledDAG()
    held = _Vertex("held", "h1")
    dag.add_node(held)
    candidate, target = _Vertex("candidate", "h2"), _Vertex("target", "h1")
    ends = (candidate, target) if order == "new-first" else (target, candidate)
    with pytest.raises(InconsistentSourceError, match=_refusal("held", "target")):
        dag.add_edge(*ends)
    assert _labels(dag) == ["held"]
    assert list(dag.edges()) == []
    retry = _Vertex("retry", "h2")
    dag.add_node(retry)
    assert _labels(dag) == ["held", "retry"]


def test_two_new_ends_with_one_node_hash_are_refused() -> None:
    dag: CompiledDAG[_Vertex] = CompiledDAG()
    first, second = _Vertex("first", "h1"), _Vertex("second", "h1")
    with pytest.raises(InconsistentSourceError, match=_refusal("first", "second")):
        dag.add_edge(first, second)
    assert _labels(dag) == []


def test_a_moved_vertex_is_checked_by_its_node_hash_now() -> None:
    # D2: the node hashes are read at the call, never remembered.
    dag: CompiledDAG[_Vertex] = CompiledDAG()
    held = _Vertex("held", "slot_a")
    dag.add_node(held)
    held.current = "slot_b"  # as the compiled step's setter moves a vertex
    dag.add_node(_Vertex("slot_a_node", "slot_a"))
    with pytest.raises(InconsistentSourceError, match=_refusal("held", "slot_b_node")):
        dag.add_node(_Vertex("slot_b_node", "slot_b"))
    assert _labels(dag) == ["held", "slot_a_node"]


def test_a_vertex_without_a_node_hash_is_not_checked() -> None:
    class _Undefined(_Vertex):
        def node_hash(self) -> _Hash:
            raise ValueError("Pipeline identity is undefined for a custom operator.")

    dag: CompiledDAG[_Vertex] = CompiledDAG()
    dag.add_node(_Undefined("first", "x"))
    dag.add_node(_Undefined("second", "y"))
    assert _labels(dag) == ["first", "second"]


def test_the_checked_builder_reads_no_node_hash() -> None:
    # A compile or load has checked its node hashes before it builds the DAG.
    class _Counted(_Vertex):
        reads = 0

        def node_hash(self) -> _Hash:
            _Counted.reads += 1
            return super().node_hash()

    up, down = _Counted("up", "h1"), _Counted("down", "h2")
    dag = CompiledDAG._from_checked([up, down], [(up, down)])  # pyright: ignore[reportPrivateUsage]  # the builder under test
    assert _Counted.reads == 0
    assert _labels(dag) == ["up", "down"]
    assert [(u.label, d.label) for u, d in dag.edges()] == [("up", "down")]
    # Afterwards, a manual add is checked again.
    with pytest.raises(InconsistentSourceError, match=_refusal("up", "copy")):
        dag.add_node(_Counted("copy", "h1"))


def test_the_checked_builder_takes_no_endpoint_outside_its_nodes() -> None:
    # E1: an edge cannot bring in a vertex the caller did not check.
    first, second = _Vertex("first", "h1"), _Vertex("second", "h2")
    with pytest.raises(ValueError, match="names a vertex it lacks"):
        CompiledDAG._from_checked([first], [(first, second)])  # pyright: ignore[reportPrivateUsage]  # the builder under test


def test_the_checked_builder_is_not_public() -> None:
    assert not hasattr(CompiledDAG, "of_checked")
    assert not hasattr(CompiledDAG, "from_checked")


class _Reentrant(_Vertex):
    """A vertex whose first Python hash runs a callback (E2 reproduction)."""

    def __init__(self, label: str, node_hash: str) -> None:
        super().__init__(label, node_hash)
        self.on_hash: Callable[[], None] | None = None

    def __eq__(self, other: object) -> bool:
        return other is self

    def __hash__(self) -> int:
        callback, self.on_hash = self.on_hash, None
        if callback is not None:
            callback()
        return object.__hash__(self)


_REENTRANT = "was called while another change of this DAG was in progress"


@pytest.mark.parametrize("outer", ["add_node", "add_edge"])
@pytest.mark.parametrize("nested", ["add_node", "add_edge"])
@pytest.mark.parametrize("twin_of", ["held", "pending"])
def test_a_reentrant_change_is_refused_and_the_outer_one_completes(
    outer: str, nested: str, twin_of: str
) -> None:
    """F1: a change made from a vertex's hash while the DAG changes is refused.

    ``pending`` is the reviewer's reentrant_pending_endpoint case: the twin shares the
    node hash of the endpoint being added, which no check can see yet.
    """
    dag: CompiledDAG[_Vertex] = CompiledDAG()
    dag.add_node(_Reentrant("held", "shared"))
    start, end = _Reentrant("start", "x"), _Reentrant("end", "y")
    twin = _Reentrant("twin", "shared" if twin_of == "held" else "x")
    inner: list[BaseException] = []

    def nested_change() -> None:
        try:
            if nested == "add_node":
                dag.add_node(twin)
            else:
                dag.add_edge(twin, _Reentrant("other", "z"))
        except RuntimeError as error:
            inner.append(error)

    start.on_hash = nested_change
    if outer == "add_node":
        dag.add_node(start)
    else:
        dag.add_edge(start, end)
    assert len(inner) == 1 and _REENTRANT in str(inner[0])
    assert f"CompiledDAG.{nested}" in str(inner[0])
    expected = ["held", "start"] + (["end"] if outer == "add_edge" else [])
    assert _labels(dag) == expected
    # The guard is cleared: the next change is checked as usual.
    with pytest.raises(InconsistentSourceError, match=_refusal("start", "twin2")):
        dag.add_node(_Reentrant("twin2", "x"))


@pytest.mark.parametrize("outer", ["add_node", "add_edge"])
def test_a_reentrant_change_that_propagates_leaves_the_dag_unchanged(
    outer: str,
) -> None:
    dag: CompiledDAG[_Vertex] = CompiledDAG()
    dag.add_node(_Reentrant("held", "shared"))
    start, end = _Reentrant("start", "x"), _Reentrant("end", "y")

    def nested_change() -> None:
        dag.add_node(_Reentrant("twin", "x"))

    start.on_hash = nested_change
    with pytest.raises(RuntimeError, match=_REENTRANT):
        if outer == "add_node":
            dag.add_node(start)
        else:
            dag.add_edge(start, end)
    assert _labels(dag) == ["held"]
    assert list(dag.edges()) == []
    dag.add_edge(start, end)  # the guard is cleared
    assert _labels(dag) == ["held", "start", "end"]


@pytest.mark.parametrize("route", ["compile", "load"])
def test_node_hashes_are_checked_before_the_dag_is_built(
    route: str, tmp_path: Path
) -> None:
    """E1: the builder's precondition holds at both of its call sites."""
    from orcapod import Pipeline, function_pod
    from orcapod.pipeline.base import AbstractPipelineBase
    from orcapod.sources import DictSource

    @function_pod(output_keys="doubled")
    def double(x: int) -> int:
        return 2 * x

    pipeline = Pipeline("order")
    with pipeline:
        double.pod(
            DictSource(
                [{"id": 1, "x": 1}, {"id": 2, "x": 2}],
                source_id="a",
                tag_columns=["id"],
                tag_only_columns=True,
            )
        )
    path = tmp_path / "pipeline.json"
    pipeline.save(path)
    calls: list[str] = []
    check = AbstractPipelineBase._require_one_node_per_graph_key  # pyright: ignore[reportPrivateUsage]  # the order under test
    build = CompiledDAG._from_checked  # pyright: ignore[reportPrivateUsage]  # the order under test

    def checked(nodes: Any, keys: Any) -> None:
        calls.append("check")
        check(nodes, keys)

    def built(nodes: Any, edges: Any) -> Any:
        calls.append("build")
        return build(nodes, edges)

    with (
        patch.object(
            AbstractPipelineBase,
            "_require_one_node_per_graph_key",
            staticmethod(checked),
        ),
        patch.object(CompiledDAG, "_from_checked", staticmethod(built)),
    ):
        if route == "compile":
            pipeline.compile()
        else:
            Pipeline.load(path)
    assert calls and calls[-1] == "build"
    assert "check" in calls[: calls.index("build")]


def test_job_dags_are_built_in_bulk(tmp_path: Path) -> None:
    """A job's blueprint and a loaded job build their DAGs with one check.

    CodeRabbit on PR 695: inserting vertex by vertex reads every held vertex's node
    hash at each insertion, which is quadratic in the number of nodes.
    """
    from orcapod import PipelineJob, function_pod
    from orcapod.databases import InMemoryArrowDatabase
    from orcapod.pipeline.job import PipelineJob as JobClass
    from orcapod.sources import DictSource

    @function_pod(output_keys="doubled")
    def double(x: int) -> int:
        return 2 * x

    @function_pod(output_keys="tripled")
    def triple(x: int) -> int:
        return 3 * x

    database = InMemoryArrowDatabase()
    job = PipelineJob("bulk", database=database)
    with job:
        for name in ("a", "b"):
            data = DictSource(
                [{"id": 1, "x": 1}, {"id": 2, "x": 2}],
                source_id=name,
                tag_columns=["id"],
                tag_only_columns=True,
            )
            double.pod(data, label=f"double_{name}")
            triple.pod(data, label=f"triple_{name}")
    path = tmp_path / "job.json"
    checks: list[int] = []
    check = JobClass._require_one_node_per_graph_key  # pyright: ignore[reportPrivateUsage]  # counted below

    def counted(nodes: Any, keys: Any) -> None:
        checks.append(len(nodes))
        check(nodes, keys)

    refuse = AssertionError("a job DAG was built vertex by vertex")
    with (
        patch.object(CompiledDAG, "add_node", side_effect=refuse),
        patch.object(CompiledDAG, "add_edge", side_effect=refuse),
        patch.object(
            JobClass, "_require_one_node_per_graph_key", staticmethod(counted)
        ),
    ):
        blueprint = job.pipeline
        job.save(path)
        loaded = PipelineJob.load(path, database=database)
    assert sorted(node.label for node in blueprint.dag.nodes()) == sorted(
        blueprint.nodes
    )
    assert sorted(node.label for node in loaded.dag.nodes()) == sorted(loaded.nodes)
    assert len(list(loaded.dag.edges())) == len(list(job.dag.edges()))
    # Every DAG built was checked as a whole, once per build.
    assert checks and all(count == len(job.nodes) for count in checks)
