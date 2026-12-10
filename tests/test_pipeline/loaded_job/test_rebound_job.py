"""Live execution and stored readback of rebound jobs."""

import json
from pathlib import Path
from unittest.mock import patch
from typing import Any

import pytest

from orcapod import PipelineJob, function_pod
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.database_writes import DatabaseWrites
from orcapod.core.nodes import FunctionJobNode
from orcapod.databases import DeltaTableDatabase
from orcapod.errors import OrcapodDatabaseWriteError
from orcapod.operators import SelectDataColumns
from orcapod.pipeline.node_run import RunPublication
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.sources import CSVSource, DerivedSource
from orcapod.types import CacheMode, ContentHash


@function_pod(output_keys="result")
def increment(value: int, step: int, offset: int = 0) -> int:
    """Increment the source value."""
    return value + step + offset


@function_pod(output_keys="doubled")
def double_value(value: int) -> int:
    """Double the selected value."""
    return 2 * value


@function_pod(output_keys="doubled")
def double_result(result: int) -> int:
    """Double the incremented result."""
    return 2 * result


def _source(root: Path, name: str, value: int, *, reverse: bool = False) -> CSVSource:
    path = root / f"{name}.csv"
    columns = {"id": "0", "group": "0", "value": str(value), "step": "1", "offset": "0"}
    if reverse:
        columns = dict(reversed(columns.items()))
    path.write_text(",".join(columns) + "\n" + ",".join(columns.values()) + "\n")
    return CSVSource(
        path, source_id=name, tag_columns=["id", "group"], tag_only_columns=True
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("origin_kind", ["function", "operator"])
async def test_committed_run_invalidates_downstream_stored_source_identity(
    tmp_path: Path, asynchronous: bool, origin_kind: str
) -> None:
    database = DeltaTableDatabase(tmp_path / "store")
    initial = _source(tmp_path, "input", 1)
    replacement = _source(tmp_path, "replacement", 5, reverse=True)
    path = tmp_path / "saved.json"
    with PipelineJob("parent", database=database) as original:
        if origin_kind == "function":
            increment.pod(initial, label="origin")
        else:
            SelectDataColumns(["value", "step"])(initial, label="origin")
    cache = database.at("parent")
    if origin_kind == "operator":
        operator_node = original.nodes["origin"]
        assert isinstance(operator_node, OperatorJobNode)
        operator_node._table_scope = "content_hash"  # pyright: ignore[reportPrivateUsage]  # distinct paths for the saved and live runs
        operator_node.attach_databases(cache, cache_mode=CacheMode.LOG)
    original.run()
    original.save(path)

    parent = PipelineJob.load(path, database=database)
    origin = parent.nodes["origin"]
    if origin_kind == "operator":
        origin.attach_databases(cache, cache_mode=CacheMode.LOG)
    source = origin.stored_source()
    double = double_result if origin_kind == "function" else double_value
    with PipelineJob("child", database=database) as child:
        double.pod(source, label="double")

    node = child.nodes["double"]
    parent.bind(sources={"input": replacement})
    previous_hash = node.content_hash()
    previous_source_id = source.source_id
    if origin_kind == "operator":
        (stored_path,) = cache.list_table_paths(
            original.nodes["origin"].node_identity_path
        )
        with patch.object(cache, "refresh_table", wraps=cache.refresh_table) as refresh:
            assert source.as_table()["value"].to_pylist() == [1]
        refresh.assert_called_once_with(stored_path)
    if asynchronous:
        await child.run_async()
    else:
        child.run()
    assert node.stored_source().as_table()["doubled"].to_pylist() == [
        4 if origin_kind == "function" else 2
    ]
    child_path = tmp_path / "child.json"
    child.save(child_path)
    restored_source = next(iter(PipelineJob.load(child_path).sources.values()))
    assert isinstance(restored_source, DerivedSource)
    origin_column = "result" if origin_kind == "function" else "value"
    assert restored_source.source_id == previous_source_id
    assert restored_source.as_table()[origin_column].to_pylist() == [
        2 if origin_kind == "function" else 1
    ]

    if asynchronous:
        await parent.run_async()
        await child.run_async()
    else:
        parent.run()
        child.run()
    with PipelineJob("child", database=database) as fresh:
        double.pod(source, label="double")

    assert source.source_id != previous_source_id
    expected = [12 if origin_kind == "function" else 10]
    assert node.as_table()["doubled"].to_pylist() == expected
    assert node.content_hash() == fresh.nodes["double"].content_hash() != previous_hash
    assert node.stored_source().as_table()["doubled"].to_pylist() == expected
    assert (
        fresh.nodes["double"].stored_source().as_table()["doubled"].to_pylist()
        == expected
    )
    child.save(child_path)
    restored_source = next(iter(PipelineJob.load(child_path).sources.values()))
    assert isinstance(restored_source, DerivedSource)
    assert restored_source.source_id == source.source_id
    assert restored_source.as_table()[origin_column].to_pylist() == [
        6 if origin_kind == "function" else 5
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_rebound_function_load_only_uses_current_binding(
    tmp_path: Path, asynchronous: bool
) -> None:
    database = DeltaTableDatabase(tmp_path / "store")
    path = tmp_path / "saved.json"
    initial = _source(tmp_path, "a", 1)
    intermediate = _source(tmp_path, "b", 2)
    current = _source(tmp_path, "c", 3)
    with PipelineJob("load_only", database=database) as live:
        increment.pod(initial, label="increment")
    live.run()
    live.save(path)
    live.bind(sources={"a": current})
    live.run()

    restored = PipelineJob.load(path, database=database)
    restored.bind(sources={"a": intermediate})
    restored.run()

    for job in (live, restored):
        job.bind(sources={"a": current})
        node = job.nodes["increment"]
        node.clear_cache()
        if asynchronous:
            summary = await job.run_async(load_only=True)
        else:
            summary = job.run(load_only=True)
        assert node.as_table()["result"].to_pylist() == [4]
        assert summary.nodes["increment"].not_stored == 0

    assert restored.nodes["increment"].stored_source().as_table()[
        "result"
    ].to_pylist() == [3]


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("mode", [CacheMode.REPLAY, CacheMode.LOG, CacheMode.OFF])
async def test_rebound_operator_matches_fresh_job(
    tmp_path: Path, asynchronous: bool, mode: CacheMode
) -> None:
    database = DeltaTableDatabase(tmp_path / "store")
    initial = _source(tmp_path, "input", 1)
    replacement = _source(tmp_path, "replacement", 5, reverse=True)
    path = tmp_path / "saved.json"
    with PipelineJob("chain", database=database) as original:
        selected = SelectDataColumns(["value", "step"])(initial, label="selected")
        increment.pod(selected, label="increment")

    cache = database.at("chain")
    original.nodes["selected"].attach_databases(cache, cache_mode=CacheMode.LOG)
    original.run()
    old_hash = original.nodes["selected"].content_hash()
    original.save(path)
    original.bind(sources={"input": replacement})
    original.run()

    bindings: dict[str, StreamProtocol] = {"input": replacement}
    fresh = PipelineJob.from_pipeline(
        original.compiled_pipeline, sources=bindings, database=database
    )
    loaded = PipelineJob.load(path, database=database)
    loaded.bind(sources=bindings)
    selected = loaded.nodes["selected"]
    selected.attach_databases(cache, cache_mode=mode)
    stored_selection = selected.stored_source()
    assert stored_selection.as_table()["value"].to_pylist() == [1]
    if mode == CacheMode.LOG:
        assert selected.content_hash() == fresh.nodes["selected"].content_hash()
    stored_increment = loaded.nodes["increment"].stored_source()
    assert stored_increment.as_table()["result"].to_pylist() == [2]
    if mode == CacheMode.REPLAY:
        cached = selected.get_cached_output()
        assert cached is not None
        assert cached.as_table()["value"].to_pylist() == [1]

    fresh.nodes["selected"].attach_databases(cache, cache_mode=mode)
    for job in (fresh, loaded):
        if asynchronous:
            await job.run_async()
        else:
            job.run()
        assert job.nodes["selected"].as_table()["value"].to_pylist() == [5]
        assert job.nodes["increment"].as_table()["result"].to_pylist() == [6]
        assert job.nodes["increment"].stored_source().as_table()[
            "result"
        ].to_pylist() == [6]

    for label in ("selected", "increment"):
        restored = loaded.nodes[label]
        live = fresh.nodes[label]
        assert restored.content_hash() == live.content_hash()
        assert restored.pipeline_hash() == live.pipeline_hash()
        assert restored.node_hash() == live.node_hash()
        assert restored.node_identity_path == live.node_identity_path
    assert selected.content_hash() != old_hash
    assert (
        stored_selection.source_id == fresh.nodes["selected"].stored_source().source_id
    )
    assert (
        stored_increment.source_id == fresh.nodes["increment"].stored_source().source_id
    )
    assert stored_selection.as_table()["value"].to_pylist() == [5]
    assert stored_increment.as_table()["result"].to_pylist() == [6]
    selected.clear_cache()
    assert selected.stored_source().as_table()["value"].to_pylist() == [5]


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("check", ["clear_cache", "partial_resave"])
async def test_rebound_function_stored_view(
    tmp_path: Path, asynchronous: bool, check: str
) -> None:
    database = DeltaTableDatabase(tmp_path / "store")
    path = tmp_path / "saved.json"
    with PipelineJob("branches", database=database) as original:
        increment.pod(_source(tmp_path, "a", 1), label="first")
        increment.pod(_source(tmp_path, "b", 2), label="second")
    original.run()
    original.save(path)

    loaded = PipelineJob.load(path, database=database)
    loaded.bind(
        sources={
            "a": _source(tmp_path, "a2", 11),
            "b": _source(tmp_path, "b2", 12),
        }
    )
    if asynchronous:
        await loaded.run_async()
    else:
        loaded.run()
    first = loaded.nodes["first"]
    if check == "clear_cache":
        first.clear_cache()
        assert first.stored_source().as_table()["result"].to_pylist() == [12]
        return

    loaded.bind(
        sources={
            "a": _source(tmp_path, "a3", 21),
            "b": _source(tmp_path, "b3", 22),
        }
    )
    assert first.run().as_table()["result"].to_pylist() == [22]
    loaded.save(path)

    readback = PipelineJob.load(path, database=database, read_only=True)
    assert readback.nodes["first"].as_table()["result"].to_pylist() == [22]
    assert readback.nodes["second"].as_table()["result"].to_pylist() == [13]


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_failed_operator_flush_preserves_last_stored_run(
    tmp_path: Path, asynchronous: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    database = DeltaTableDatabase(tmp_path / "job")
    cache = DeltaTableDatabase(tmp_path / "cache")
    path = tmp_path / "saved.json"
    with PipelineJob("chain", database=database) as original:
        SelectDataColumns(["value", "step"])(
            _source(tmp_path, "input", 1), label="selected"
        )
    original.nodes["selected"].attach_databases(cache, cache_mode=CacheMode.LOG)
    original.run()
    original.save(path)

    loaded = PipelineJob.load(path, database=database)
    loaded.bind(sources={"input": _source(tmp_path, "replacement", 5)})
    selected = loaded.nodes["selected"]
    selected.attach_databases(cache, cache_mode=CacheMode.LOG)

    def fail() -> None:
        raise OSError("cache flush failed")

    with monkeypatch.context() as patch:
        patch.setattr(cache, "flush", fail)
        with pytest.raises(OrcapodDatabaseWriteError):
            if asynchronous:
                await loaded.run_async()
            else:
                loaded.run()

    assert selected.stored_source().as_table()["value"].to_pylist() == [1]
    if asynchronous:
        await loaded.run_async()
    else:
        loaded.run()
    assert selected.stored_source().as_table()["value"].to_pylist() == [5]


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("failure", [KeyboardInterrupt, RuntimeError])
async def test_failed_selector_advance_preserves_saved_run_and_retries(
    tmp_path: Path,
    asynchronous: bool,
    failure: type[BaseException],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    database = DeltaTableDatabase(tmp_path / "store")
    path = tmp_path / "saved.json"
    with PipelineJob("chain", database=database) as original:
        selected = SelectDataColumns(["value", "step"])(
            _source(tmp_path, "input", 1), label="selected"
        )
        increment.pod(selected, label="increment")
    cache = database.at("chain")
    original.nodes["selected"].attach_databases(cache, cache_mode=CacheMode.LOG)
    original.run()
    original.save(path)
    saved_run = json.loads(path.read_text())["run"]

    loaded = PipelineJob.load(path, database=database)
    loaded.bind(sources={"input": _source(tmp_path, "replacement", 5)})
    loaded.nodes["selected"].attach_databases(cache, cache_mode=CacheMode.LOG)

    node = loaded.nodes["increment"]
    assert isinstance(node, FunctionJobNode)
    content_hash = node.content_hash
    flush_owned = loaded._flush_owned  # pyright: ignore[reportPrivateUsage]  # inject after flush
    flushed = False

    def mark_flushed(database: ArrowDatabaseProtocol, writes: DatabaseWrites) -> None:
        nonlocal flushed
        flush_owned(database, writes)
        flushed = node.holds_current_run()

    def interrupt_selector() -> ContentHash:
        if flushed:
            raise failure("selector advance failed")
        return content_hash()

    with monkeypatch.context() as patch:
        patch.setattr(loaded, "_flush_owned", mark_flushed)
        patch.setattr(node, "content_hash", interrupt_selector)
        with pytest.raises(failure, match="selector advance failed"):
            if asynchronous:
                await loaded.run_async()
            else:
                loaded.run()

    assert loaded.last_run is None
    loaded.save(path)
    assert json.loads(path.read_text())["run"] == saved_run
    readback = PipelineJob.load(path, database=database, read_only=True)
    assert readback.nodes["selected"].as_table()["value"].to_pylist() == [1]
    assert readback.nodes["increment"].as_table()["result"].to_pylist() == [2]

    summary = await loaded.run_async() if asynchronous else loaded.run()
    assert not summary.ran_nothing
    loaded.save(path)
    retried_run = json.loads(path.read_text())["run"]
    assert retried_run["run_id"] != saved_run["run_id"]
    for label in ("selected", "increment"):
        assert (
            retried_run["node_job_content_hashes"][label]
            != saved_run["node_job_content_hashes"][label]
        )
    readback = PipelineJob.load(path, database=database, read_only=True)
    assert readback.nodes["selected"].as_table()["value"].to_pylist() == [5]
    assert readback.nodes["increment"].as_table()["result"].to_pylist() == [6]


class _InterruptedInstall(dict[str, object]):
    """An attribute dictionary whose next update installs, then fails once."""

    failure: BaseException | None = None

    def update(self, *args: Any, **kwargs: Any) -> None:
        super().update(*args, **kwargs)
        failure, self.failure = self.failure, None
        if failure is not None:
            raise failure


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("failure", [KeyboardInterrupt, RuntimeError])
async def test_interrupted_publication_rolls_back_installed_updates(
    tmp_path: Path,
    asynchronous: bool,
    failure: type[BaseException],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    database = DeltaTableDatabase(tmp_path / "store")
    path = tmp_path / "saved.json"
    with PipelineJob("chain", database=database) as original:
        selected = SelectDataColumns(["value", "step"])(
            _source(tmp_path, "input", 1), label="selected"
        )
        increment.pod(selected, label="increment")
    cache = database.at("chain")
    original.nodes["selected"].attach_databases(cache, cache_mode=CacheMode.LOG)
    original.run()
    original.save(path)
    saved_run = json.loads(path.read_text())["run"]

    loaded = PipelineJob.load(path, database=database)
    loaded.bind(sources={"input": _source(tmp_path, "replacement", 5)})
    loaded.nodes["selected"].attach_databases(cache, cache_mode=CacheMode.LOG)
    job_state = _InterruptedInstall(vars(loaded))
    # Replace the job's attribute dictionary with one that fails mid-install.
    object.__setattr__(loaded, "__dict__", job_state)
    function_node = loaded.nodes["increment"]
    assert isinstance(function_node, FunctionJobNode)
    assert "_committed_run" not in vars(function_node)

    publish = RunPublication.publish
    snapshots: list[tuple[dict[str, object], dict[str, object], set[str]]] = []

    def interrupted_publish(publication: RunPublication) -> None:
        changes = publication._changes  # pyright: ignore[reportPrivateUsage]  # the staged installation
        states = [state for state, _, _ in changes]
        snapshots[:] = [
            (state, {key: state[key] for key in updates if key in state}, set(updates))
            for state, updates, _ in changes
        ]
        # The job's own change is staged after its nodes' changes: the nodes'
        # updates are installed when the job's update fails.
        assert states[-1] is job_state
        assert len(states) >= 3
        job_state.failure = failure("publication interrupted")
        publish(publication)

    with monkeypatch.context() as patch:
        patch.setattr(RunPublication, "publish", interrupted_publish)
        with pytest.raises(failure, match="publication interrupted"):
            if asynchronous:
                await loaded.run_async()
            else:
                loaded.run()

    # Every staged attribute holds its earlier value again, and one the run
    # would have introduced is removed again.
    for state, before, staged in snapshots:
        assert {key for key in staged if key in state} == before.keys()
        assert all(state[key] is value for key, value in before.items())
    assert "_committed_run" not in vars(function_node)
    assert loaded.last_run is None
    loaded.save(path)
    assert json.loads(path.read_text())["run"] == saved_run

    summary = await loaded.run_async() if asynchronous else loaded.run()
    assert not summary.ran_nothing
    assert "_committed_run" in vars(function_node)
    loaded.save(path)
    retried_run = json.loads(path.read_text())["run"]
    assert retried_run["run_id"] != saved_run["run_id"]
    readback = PipelineJob.load(path, database=database, read_only=True)
    assert readback.nodes["selected"].as_table()["value"].to_pylist() == [5]
    assert readback.nodes["increment"].as_table()["result"].to_pylist() == [6]
