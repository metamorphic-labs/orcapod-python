"""Extend saved operator jobs and name slots fed by stored results."""

from __future__ import annotations

import asyncio
import subprocess
import sys
from pathlib import Path

import pytest

from orcapod import PipelineJob, PipelineRepository, function_pod
from orcapod.core.nodes.source_node import SourceNode
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.errors import (
    InconsistentSourceError,
    SourceSlotNameCollisionError,
    SourceSpecMismatchError,
)
from orcapod.operators import MapData
from orcapod.sources import CSVSource


@function_pod(output_keys=("value", "weight"))
def measures(x: int, y: int) -> tuple[int, int]:
    """Produce two measures."""
    return 2 * x, 3 * y


@function_pod(output_keys=("quantity", "cost"))
def totals(x: int, y: int) -> tuple[int, int]:
    """Produce two other measures."""
    return x + y, x * y


def _publish(root: Path, reverse: bool) -> None:
    """Publish two function outputs and an operator-only view that uses both."""
    database = DeltaTableDatabase(root / "delta")
    repository = PipelineRepository(database)
    csv_path = root / "input.csv"
    if reverse:
        csv_path.write_text("y,group,x,id\n4,a,2,1\n6,b,3,2\n")
        tags = ["group", "id"]
    else:
        csv_path.write_text("id,x,group,y\n1,2,a,4\n2,3,b,6\n")
        tags = ["id", "group"]
    source = CSVSource(csv_path, tag_columns=tags, tag_only_columns=True)
    with PipelineJob("producer", database) as producer:
        _ = measures.pod(source, label="measures")
        _ = totals.pod(source, label="totals")
    _ = producer.run()
    _ = repository.publish(producer)
    producer.save(root / "producer.json")

    first = producer.measures.as_source()
    second = producer.totals.as_source()
    with PipelineJob("view", database) as view:
        left = first.map_data(value="reading", weight="mass", label="left")
        right = second.map_data(quantity="count", cost="price", label="right")
        upstreams = (right, left) if reverse else (left, right)
        _ = upstreams[0].join(upstreams[1], label="combined")
    _ = view.run()
    _ = repository.publish(view)
    view.save(root / "view.json")


def _extend(
    root: Path, through_repository: bool, asynchronous: bool, reverse: bool
) -> None:
    """Restore both input bindings, extend twice, and run and save the new graph."""
    database = DeltaTableDatabase(root / "delta")
    repository = PipelineRepository(database)

    def load(name: str) -> PipelineJob:
        if through_repository:
            return repository.load(name)
        return PipelineJob.load(root / f"{name}.json")

    producer, view = load("producer"), load("view")
    labels = ("right", "left") if reverse else ("left", "right")
    assert tuple(node.label for node in view.combined.upstreams) == labels
    slots = {
        "measures": producer.measures.as_source(),
        "totals": producer.totals.as_source(),
    }
    if reverse:
        slots = dict(reversed(tuple(slots.items())))
    assert set(view.unbound_sources) == slots.keys()
    with pytest.raises(RuntimeError, match="cannot execute a loaded job"):
        view.run()
    with view:
        with pytest.raises(InconsistentSourceError, match="saved source bindings"):
            _ = view.left.map_data(reading="missing", label="missing")
    wrong_source = producer.measures.as_source(source_id="alternate")
    view.bind(sources={"measures": wrong_source})
    with view:
        with pytest.raises(
            InconsistentSourceError, match="not as captured: 'measures'"
        ):
            _ = view.left.map_data(reading="wrong", label="wrong")
    view.bind(sources=slots)

    with PipelineJob("foreign", database):
        with pytest.raises(InconsistentSourceError, match="outside this job"):
            _ = view.right.map_data(price="borrowed", label="borrowed")
    with pytest.raises(SourceSpecMismatchError, match="node 'left' of the same job"):
        view.bind(sources={"measures": view.left.as_source()})
    with PipelineJob("dependent", database) as dependent:
        _ = view.left.as_source().map_data(reading="value", mass="weight", label="back")
    with pytest.raises(SourceSpecMismatchError, match="cycle.*ITL-1559"):
        view.bind(sources={"measures": dependent.back.as_source()})

    # A second object with the saved identity is still a replacement binding.
    twin = producer.measures.as_source()
    assert twin.content_hash() == slots["measures"].content_hash()
    view.bind(sources={"measures": twin})
    with view:
        with pytest.raises(
            InconsistentSourceError, match="not as captured: 'measures'"
        ):
            _ = view.left.map_data(reading="rebound", label="rebound")
    view.bind(sources={"measures": slots["measures"]})

    original = {}
    for label in ("left", "right", "combined"):
        node = view.nodes[label]
        original[label] = (
            node.node_hash(),
            node.pipeline_hash(),
            node.content_hash(),
            node.node_identity_path,
        )
    with view:
        _ = view.left.map_data(reading="signal", mass="load", label="signals")
        _ = view.nodes["right"].map_data(count="units", price="amount", label="orders")
    with view:
        _ = view.combined.map_data(
            {"reading": "result", "price": "cost"}, label="report"
        )
    assert tuple(node.label for node in view.combined.upstreams) == labels
    for label, identity in original.items():
        node = view.nodes[label]
        assert identity == (
            node.node_hash(),
            node.pipeline_hash(),
            node.content_hash(),
            node.node_identity_path,
        )
    if asynchronous:
        _ = asyncio.run(view.run_async())
    else:
        _ = view.run()
    assert view.signals.as_table().sort_by("id")["signal"].to_pylist() == [4, 6]
    assert view.orders.as_table().sort_by("id")["amount"].to_pylist() == [8, 18]
    assert view.report.as_table().sort_by("id")["result"].to_pylist() == [4, 6]
    assert view.report.as_table().sort_by("id")["cost"].to_pylist() == [8, 18]
    _ = repository.publish(view, name="extended")
    view.save(root / "extended.json")


def _reload(root: Path, through_repository: bool) -> None:
    """Open the extended graph in a third process and load its rows again."""
    database = DeltaTableDatabase(root / "delta")
    repository = PipelineRepository(database)
    producer = repository.load("producer", read_only=True)
    job = (
        repository.load("extended")
        if through_repository
        else PipelineJob.load(root / "extended.json")
    )
    job.bind(sources={name: producer.nodes[name] for name in ("measures", "totals")})
    _ = job.run(load_only=True)
    assert job.signals.as_table().sort_by("id")["load"].to_pylist() == [12, 18]
    assert job.orders.as_table().sort_by("id")["units"].to_pylist() == [6, 9]
    assert job.report.as_table().sort_by("id")["cost"].to_pylist() == [8, 18]


@pytest.mark.parametrize("loader", ["file", "repository"])
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("layout", ["forward", "reverse"])
def test_extend_loaded_operator_graph_in_fresh_processes(
    tmp_path: Path, loader: str, mode: str, layout: str
) -> None:
    """Saved and published views extend using their actual graph and binding identities."""
    for phase in ("publish", "extend", "reload"):
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                __name__,
                phase,
                str(tmp_path),
                loader,
                mode,
                layout,
            ],
            check=False,
            capture_output=True,
            text=True,
            cwd=Path(__file__).resolve().parents[2],
        )
        assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("read_only", [False, True])
def test_stored_result_label_changes_only_the_consumer_node_hash(
    tmp_path: Path, read_only: bool
) -> None:
    """The default slot uses the origin label and leaves result identity intact."""
    path = tmp_path / "input.csv"
    path.write_text("id,group,x,y\n1,a,2,4\n2,b,3,6\n")
    database = InMemoryArrowDatabase()
    with PipelineJob("producer", database) as producer:
        _ = measures.pod(
            CSVSource(path, ["id", "group"], tag_only_columns=True),
            label="measurements",
        )
    _ = producer.run()
    original = producer.measurements.as_source()
    if read_only:
        repository = PipelineRepository(InMemoryArrowDatabase())
        _ = repository.publish(producer)
        source = repository.load("producer", database=database, read_only=True).nodes[
            "measurements"
        ]
    else:
        source = original

    assert (
        source.source_name
        == f"producer:{producer.measurements.content_hash().to_string()}"
    )
    assert source.source_id == original.source_id
    assert source.content_hash() == original.content_hash()
    assert source.as_table(all_info=True).equals(original.as_table(all_info=True))
    legacy_slot = SourceNode.from_stream(source, name=source.source_name)
    with PipelineJob("legacy", database) as legacy:
        _ = MapData({"value": "signal", "weight": "mass"})(legacy_slot, label="view")
    legacy.bind(sources={legacy_slot.name: source})
    with PipelineJob("named", database) as named:
        _ = source.map_data(value="signal", weight="mass", label="view")
    assert tuple(named.sources) == ("measurements",)
    assert named.view.pipeline_hash() == legacy.view.pipeline_hash()
    assert named.view.content_hash() == legacy.view.content_hash()
    assert named.view.node_identity_path == legacy.view.node_identity_path
    assert named.view.node_hash() != legacy.view.node_hash()
    _ = legacy.run()
    _ = named.run()
    assert (
        named.view.as_table(all_info=True)
        .sort_by("id")
        .equals(legacy.view.as_table(all_info=True).sort_by("id"))
    )
    assert (
        named.measurements.node_hash()
        == SourceNode.from_stream(source, name="measurements").node_hash()
    )
    legacy.save(tmp_path / "legacy.json")
    reloaded = PipelineJob.load(tmp_path / "legacy.json", database=database)
    assert set(reloaded.unbound_sources) == {legacy_slot.name}
    reloaded.bind(sources={legacy_slot.name: source})
    with reloaded:
        _ = reloaded.view.map_data(signal="result", mass="load", label="extended")
    assert set(reloaded.sources) == {legacy_slot.name}
    assert reloaded.view.node_hash() == legacy.view.node_hash()


@pytest.mark.parametrize("different_schemas", [False, True])
@pytest.mark.parametrize("declared", [False, True])
def test_stored_result_slot_collision_offers_explicit_source_id(
    tmp_path: Path, different_schemas: bool, declared: bool
) -> None:
    """Two jobs can publish the same label but cannot share a consumer slot."""
    path = tmp_path / "input.csv"
    path.write_text("id,group,x,y\n1,a,2,4\n2,b,3,6\n")
    source = CSVSource(path, ["id", "group"], tag_only_columns=True)
    database = InMemoryArrowDatabase()
    with PipelineJob("left", database) as left:
        _ = measures.pod(source, label="measurements")
    with PipelineJob("right", database) as right:
        pod = totals.pod if different_schemas else measures.pod
        _ = pod(source, label="measurements")
    _ = left.run()
    _ = right.run()
    a = left.measurements.as_source()
    b = right.measurements.as_source()
    mapping = (
        {"quantity": "right_value", "cost": "right_weight"}
        if different_schemas
        else {"value": "right_value", "weight": "right_weight"}
    )
    first_input = SourceNode.from_stream(a) if declared else a
    second_input = SourceNode.from_stream(b) if declared else b
    with PipelineJob("consumer", database) as consumer:
        _ = MapData({"value": "left_value", "weight": "left_weight"})(
            first_input, label="left_view"
        )
        with pytest.raises(
            SourceSlotNameCollisionError, match="'measurements'.*source_id="
        ):
            _ = MapData(mapping)(second_input, label="right_view")
        b = right.measurements.as_source(source_id="right_measurements")
        second_input = SourceNode.from_stream(b) if declared else b
        _ = MapData(mapping)(second_input, label="right_view")
    assert set(consumer.nodes) == {
        "measurements",
        "right_measurements",
        "left_view",
        "right_view",
    }


if __name__ == "__main__":
    phase, directory, route, execution, layout = sys.argv[1:]
    root = Path(directory)
    if phase == "publish":
        _publish(root, layout == "reverse")
    elif phase == "extend":
        _extend(root, route == "repository", execution == "async", layout == "reverse")
    else:
        _reload(root, route == "repository")
