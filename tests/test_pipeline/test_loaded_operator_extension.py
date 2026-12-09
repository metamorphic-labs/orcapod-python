"""Extend saved operator jobs and name slots fed by stored results."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pytest

from orcapod import PipelineJob, PipelineRepository, function_pod
from orcapod.core.nodes import FunctionJobNode
from orcapod.core.nodes.source_node import SourceNode
from orcapod.core.sources.base import RootSource
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.errors import (
    InconsistentSourceError,
    SourceSlotNameCollisionError,
    SourceSpecMismatchError,
)
from orcapod.operators import MapData
from orcapod.sources import ArrowTableSource, CSVSource, DerivedSource


@function_pod(output_keys=("value", "weight"))
def measures(x: int, y: int) -> tuple[int, int]:
    """Produce two measures."""
    return 2 * x, 3 * y


@function_pod(output_keys=("quantity", "cost"))
def totals(x: int, y: int) -> tuple[int, int]:
    """Produce two other measures."""
    return x + y, x * y


@pytest.mark.parametrize("arity", ["unary", "binary"])
@pytest.mark.parametrize("saved_label", ["step", None])
def test_repeated_loaded_operator_coalesces(
    tmp_path: Path, arity: str, saved_label: str | None
) -> None:
    """A repeated invocation on compiled inputs follows the live label rule."""
    path = tmp_path / "input.csv"
    path.write_text("id,group,x,y\n1,a,2,4\n2,b,3,6\n")
    source = CSVSource(path, ["id", "group"], tag_only_columns=True)
    database = InMemoryArrowDatabase()
    with PipelineJob("view", database) as original:
        _ = source.map_data(x="reading", y="mass", label="left")
        if arity == "binary":
            _ = source.map_data(x="count", y="price", label="right")

    def add(job: PipelineJob, label: str | None) -> None:
        with job:
            if arity == "binary":
                _ = job.left.join(job.right, label=label)
            else:
                _ = job.left.map_data(reading="value", mass="weight", label=label)

    initial = set(original.nodes)
    add(original, saved_label)
    path = tmp_path / "view.json"
    original.save(path)
    restored = PipelineJob.load(path, database)
    for job in (original, restored):
        add(job, "z_repeat")
        assert set(job.nodes) == initial | {saved_label or "z_repeat"}
        add(job, "a_repeat")
        assert set(job.nodes) == initial | {"a_repeat"}
    assert _identities(original, ["a_repeat"]) == _identities(restored, ["a_repeat"])


@pytest.mark.parametrize("source_type", ["arrow", "csv"])
def test_reuse_restored_direct_source(tmp_path: Path, source_type: str) -> None:
    """The restored concrete input can start another branch of its own job."""
    csv = tmp_path / "input.csv"
    csv.write_text("id,group,x,y\n1,a,2,4\n2,b,3,6\n")
    source = (
        ArrowTableSource(
            pa.table({"id": [1, 2], "group": ["a", "b"], "x": [2, 3], "y": [4, 6]}),
            tag_columns=["id", "group"],
            tag_only_columns=True,
            source_id="input",
        )
        if source_type == "arrow"
        else CSVSource(csv, ["id", "group"], tag_only_columns=True, source_id="input")
    )
    database = InMemoryArrowDatabase()
    with PipelineJob("view", database) as original:
        _ = source.map_data(x="reading", y="mass", label="first")
    path = tmp_path / "view.json"
    original.save(path)
    restored = PipelineJob.load(path, database)
    restored.save(path)
    assert json.loads(path.read_text())["recording"] == {
        "direct_source_slots": ["input"]
    }
    restored = PipelineJob.load(path, database)
    if source_type == "arrow":
        restored.bind(sources={"input": source})
    for job in (original, restored):
        with job:
            _ = MapData({"x": "signal", "y": "load"})(
                job.sources["input"], label="branch"
            )
        assert set(job.sources) == {"input"}
    assert _identities(original, ["first", "branch"]) == _identities(
        restored, ["first", "branch"]
    )


def test_restored_declared_slot_still_refuses_direct_capture(tmp_path: Path) -> None:
    """A declaration with the source's default name still has declared provenance."""
    path = tmp_path / "input.csv"
    path.write_text("id,group,x,y\n1,a,2,4\n2,b,3,6\n")
    source = CSVSource(path, ["id", "group"], tag_only_columns=True, source_id="input")
    database = InMemoryArrowDatabase()
    rename = MapData({"x": "reading", "y": "mass"})
    slot = SourceNode.from_stream(source)
    with PipelineJob("view", database) as original:
        _ = rename(slot, label="first")
    original.bind(sources={"input": source})
    saved = tmp_path / "view.json"
    original.save(saved)
    declared_payload = json.loads(saved.read_text())
    assert "recording" not in declared_payload

    with PipelineJob("view", database) as direct:
        _ = rename(source, label="first")
    direct_path = tmp_path / "direct.json"
    direct.save(direct_path)
    direct_payload = json.loads(direct_path.read_text())
    assert direct_payload.pop("recording") == {"direct_source_slots": ["input"]}
    assert direct_payload == declared_payload

    restored = PipelineJob.load(saved, database)
    restored.save(saved)
    assert "recording" not in json.loads(saved.read_text())
    with restored, pytest.raises(InconsistentSourceError, match="declared from"):
        _ = MapData({"x": "value", "y": "weight"})(restored.sources["input"])
    with restored:
        _ = restored.first.map_data(reading="value", mass="weight", label="next")
    assert set(restored.nodes) == {"input", "first", "next"}


def test_unavailable_source_restore_requires_source_protocol(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A partial source interface cannot establish a saved binding."""
    csv = tmp_path / "input.csv"
    csv.write_text("id,group,x,y\n1,a,2,4\n2,b,3,6\n")
    source = CSVSource(csv, ["id", "group"], tag_only_columns=True, source_id="input")

    class WriteOnlyCSVSource(CSVSource):
        """A source that can export a config without supporting reconstruction."""

    partial = WriteOnlyCSVSource(
        csv, ["id", "group"], tag_only_columns=True, source_id="input"
    )
    monkeypatch.setattr(WriteOnlyCSVSource, "from_config", None)
    assert partial.to_config() == source.to_config()
    assert partial.content_hash() == source.content_hash()
    database = InMemoryArrowDatabase()
    with PipelineJob("view", database) as original:
        _ = source.map_data(x="reading", y="mass", label="first")
    path = tmp_path / "view.json"
    original.save(path)
    monkeypatch.setattr(
        "orcapod.pipeline.serialization.resolve_source_from_config", lambda _: None
    )
    restored = PipelineJob.load(path, database)
    restored.bind(sources={"input": partial})
    with (
        restored,
        pytest.raises(InconsistentSourceError, match="not as captured.*input"),
    ):
        _ = restored.first.map_data(reading="value", mass="weight", label="next")

    restored.bind(sources={"input": source})
    with restored:
        _ = restored.first.map_data(reading="value", mass="weight", label="next")
    assert set(restored.nodes) == {"input", "first", "next"}


@pytest.mark.parametrize(
    ("saved_depth", "replacement_depth"),
    [(1, 0), (0, 1), (2, 1)],
    ids=["bare-for-cached", "cached-for-bare", "missing-inner-cache"],
)
def test_unavailable_cached_source_can_restore_saved_binding(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    saved_depth: int,
    replacement_depth: int,
) -> None:
    """Restoring recording requires the saved wrapper structure and identity."""
    cache_database = InMemoryArrowDatabase()

    def arrow_source(name: str) -> ArrowTableSource:
        return ArrowTableSource(
            pa.table({"id": [1, 2], "group": ["a", "b"], "x": [2, 3], "y": [4, 6]}),
            tag_columns=["id", "group"],
            tag_only_columns=True,
            source_id=name,
        )

    def wrap(source: RootSource, depth: int) -> RootSource:
        for _ in range(depth):
            source = source.cached(cache_database)
        return source

    bare = arrow_source("input")
    source = wrap(bare, saved_depth)
    replacement = wrap(bare, replacement_depth)
    different = wrap(arrow_source("alternate"), saved_depth)
    assert replacement.source_id == source.source_id
    assert replacement.content_hash() == source.content_hash()
    database = DeltaTableDatabase(tmp_path / "results")
    with PipelineJob("view", database) as original:
        _ = source.map_data(x="reading", y="mass", label="first")
    path = tmp_path / "view.json"
    original.save(path)

    def unavailable_cache(_: object) -> InMemoryArrowDatabase:
        raise NotImplementedError("The cache database must be supplied live.")

    monkeypatch.setattr(InMemoryArrowDatabase, "from_config", unavailable_cache)
    restored = PipelineJob.load(path, database)
    assert set(restored.unbound_sources) == {"input"}
    for rejected in (replacement, different):
        restored.bind(sources={"input": rejected})
        with (
            restored,
            pytest.raises(InconsistentSourceError, match="not as captured.*input"),
        ):
            _ = restored.first.map_data(reading="value", mass="weight", label="next")

    restored.bind(sources={"input": source})
    with restored:
        _ = restored.first.map_data(reading="value", mass="weight", label="next")
    assert set(restored.nodes) == {"input", "first", "next"}


def _identities(job: PipelineJob, labels: list[str]) -> dict[str, tuple[object, ...]]:
    result = {}
    for label in labels:
        node = job.nodes[label]
        result[label] = (
            node.node_hash(),
            node.pipeline_hash(),
            node.content_hash(),
            node.node_identity_path,
        )
    return result


def _rename(pairs: list[tuple[str, str]], reverse: bool) -> dict[str, str]:
    return dict(reversed(pairs) if reverse else pairs)


def _record_view(view: PipelineJob, producer: PipelineJob, reverse: bool) -> None:
    with view:
        left = producer.measures.as_source().map_data(
            _rename([("value", "reading"), ("weight", "mass")], reverse), label="left"
        )
        right = producer.totals.as_source().map_data(
            _rename([("quantity", "count"), ("cost", "price")], reverse), label="right"
        )
        first, second = (right, left) if reverse else (left, right)
        _ = first.join(second, label="combined")


def _record_extension(view: PipelineJob, reverse: bool) -> None:
    with view:
        _ = view.left.map_data(
            _rename([("reading", "signal"), ("mass", "load")], reverse), label="signals"
        )
        _ = view.nodes["right"].map_data(
            _rename([("count", "units"), ("price", "amount")], reverse), label="orders"
        )
        _ = MapData(_rename([("value", "level"), ("weight", "capacity")], reverse))(
            view.sources["measures"], label="direct"
        )
    with view:
        _ = view.combined.map_data(
            _rename([("reading", "result"), ("price", "cost")], reverse), label="report"
        )


def _run(job: PipelineJob, asynchronous: bool) -> None:
    if asynchronous:
        _ = asyncio.run(job.run_async())
    else:
        _ = job.run()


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

    view = PipelineJob("view", database)
    _record_view(view, producer, reverse)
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
    expected = {
        "measures": producer.measures.as_source(),
        "totals": producer.totals.as_source(),
    }
    # Saved job-backed bindings over Delta storage reconnect on load (ITL-2072).
    assert view.unbound_sources == []
    slots = {name: view.sources[name] for name in expected}
    if reverse:
        slots = dict(reversed(tuple(slots.items())))
    for name, source in slots.items():
        assert source.content_hash() == expected[name].content_hash()
    assert view.is_runnable("combined")
    wrong_source = producer.measures.as_source(source_id="alternate")
    view.bind(sources={"measures": wrong_source})
    with view:
        with pytest.raises(
            InconsistentSourceError, match="not as captured: 'measures'"
        ):
            _ = view.left.map_data(reading="wrong", label="wrong")
    view.bind(sources=slots)
    assert view.is_runnable("combined")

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

    baseline = PipelineJob("view", database)
    _record_view(baseline, producer, reverse)
    _record_extension(baseline, not reverse)
    _record_extension(view, reverse)
    assert tuple(node.label for node in view.combined.upstreams) == labels
    steps = ["left", "right", "combined", "signals", "orders", "direct", "report"]
    assert _identities(view, steps) == _identities(baseline, steps)
    _run(view, asynchronous)
    _run(baseline, asynchronous)
    for label in steps:
        assert (
            view.nodes[label]
            .as_table(all_info=True)
            .sort_by("id")
            .equals(baseline.nodes[label].as_table(all_info=True).sort_by("id"))
        )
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
    producer = repository.load("producer")
    job = (
        repository.load("extended")
        if through_repository
        else PipelineJob.load(root / "extended.json")
    )
    # The saved bindings reconnect to the producer's stored results (ITL-2072).
    assert job.unbound_sources == []
    job.bind(
        sources={
            name: producer.nodes[name].as_source() for name in ("measures", "totals")
        }
    )
    _ = job.run(load_only=True)
    assert job.signals.as_table().sort_by("id")["load"].to_pylist() == [12, 18]
    assert job.orders.as_table().sort_by("id")["units"].to_pylist() == [6, 9]
    assert job.direct.as_table().sort_by("id")["capacity"].to_pylist() == [12, 18]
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


@pytest.mark.parametrize(
    "plain_tags",
    [True, ("id",), ("group",), ()],
    ids=["plain", "group_data_tag", "id_data_tag", "both_data_tags"],
)
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("asynchronous", [False, True])
def test_extend_loaded_operator_matches_live_for_tag_arrangements(
    tmp_path: Path,
    plain_tags: bool | tuple[str, ...],
    reverse: bool,
    asynchronous: bool,
) -> None:
    """Changing mapping order preserves coalescing and new-node identities in each role."""
    columns = {
        "id": pa.array([1, 2]),
        "group": pa.array(["a", "b"]),
        "x": pa.array([None, 3]),
        "y": pa.array([4, 6]),
    }
    tags = ["id", "group"]
    if reverse:
        columns = dict(reversed(tuple(columns.items())))
        tags.reverse()
    source = ArrowTableSource(
        pa.Table.from_arrays(list(columns.values()), names=list(columns)),
        tag_columns=tags,
        tag_only_columns=plain_tags,
        source_id="input",
    )
    database = InMemoryArrowDatabase()
    first = [("x", "reading"), ("y", "mass")]
    second = [("reading", "signal"), ("mass", "load")]
    report = [("signal", "value"), ("load", "weight")]
    if isinstance(plain_tags, tuple):
        report.extend((tag, f"reported_{tag}") for tag in tags if tag not in plain_tags)
    with PipelineJob("view", database) as original:
        _ = source.map_data(_rename(first, reverse), label="first")
    with original:
        _ = original.first.map_data(_rename(second, reverse), label="second")
    path = tmp_path / "view.json"
    original.save(path)
    restored = PipelineJob.load(path, database)
    restored.bind(sources={"input": source})

    for job in (original, restored):
        with job:
            _ = job.first.map_data(_rename(second, not reverse), label="z_repeat")
            _ = job.second.map_data(
                _rename(report, job is restored),
                label="report",
            )
        assert set(job.nodes) == {"input", "first", "second", "report"}
        _run(job, asynchronous)
    labels = ["first", "second", "report"]
    assert _identities(restored, labels) == _identities(original, labels)
    for label in labels:
        live = original.nodes[label].as_table(all_info=True).sort_by("id")
        loaded = restored.nodes[label].as_table(all_info=True).sort_by("id")
        assert loaded.equals(live)


@pytest.mark.parametrize("loaded", [False, True])
def test_stored_result_label_changes_only_the_consumer_node_hash(
    tmp_path: Path, loaded: bool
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
    if loaded:
        repository = PipelineRepository(InMemoryArrowDatabase())
        _ = repository.publish(producer)
        loaded_node = repository.load("producer", database=database).nodes[
            "measurements"
        ]
        assert isinstance(loaded_node, FunctionJobNode)
        source = loaded_node.as_source()
    else:
        source = original

    assert isinstance(source, DerivedSource)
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


def test_saving_a_read_only_view_binding_is_refused_with_the_remedy(
    tmp_path: Path,
) -> None:
    """A read-only view's stored source cannot be saved as a job's binding."""
    path = tmp_path / "input.csv"
    path.write_text("id,group,x,y\n1,a,2,4\n2,b,3,6\n")
    database = InMemoryArrowDatabase()
    with PipelineJob("producer", database) as producer:
        _ = measures.pod(
            CSVSource(path, ["id", "group"], tag_only_columns=True),
            label="measurements",
        )
    _ = producer.run()
    repository = PipelineRepository(InMemoryArrowDatabase())
    _ = repository.publish(producer)
    source = repository.load("producer", database=database, read_only=True).nodes[
        "measurements"
    ]
    assert isinstance(source, DerivedSource)
    with PipelineJob("named", database) as named:
        _ = source.map_data(value="signal", weight="mass", label="view")
    with pytest.raises(ValueError, match=r"load the job normally.*node\.as_source\(\)"):
        named.save(tmp_path / "named.json")
