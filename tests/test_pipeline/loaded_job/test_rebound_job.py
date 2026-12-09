"""Live execution and stored readback of rebound jobs."""

from pathlib import Path

import pytest

from orcapod import PipelineJob, function_pod
from orcapod.databases import DeltaTableDatabase
from orcapod.errors import OrcapodDatabaseWriteError
from orcapod.operators import SelectDataColumns
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.sources import CSVSource
from orcapod.types import CacheMode


@function_pod(output_keys="result")
def increment(value: int, step: int, offset: int = 0) -> int:
    """Increment the source value."""
    return value + step + offset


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
    stored_selection = selected.as_source()
    assert stored_selection.as_table()["value"].to_pylist() == [1]
    if mode == CacheMode.LOG:
        assert selected.content_hash() == fresh.nodes["selected"].content_hash()
    stored_increment = loaded.nodes["increment"].as_source()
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
        assert job.nodes["increment"].as_source().as_table()["result"].to_pylist() == [
            6
        ]

    for label in ("selected", "increment"):
        restored = loaded.nodes[label]
        live = fresh.nodes[label]
        assert restored.content_hash() == live.content_hash()
        assert restored.pipeline_hash() == live.pipeline_hash()
        assert restored.node_hash() == live.node_hash()
        assert restored.node_identity_path == live.node_identity_path
    assert selected.content_hash() != old_hash
    assert stored_selection.source_id == fresh.nodes["selected"].as_source().source_id
    assert stored_increment.source_id == fresh.nodes["increment"].as_source().source_id
    assert stored_selection.as_table()["value"].to_pylist() == [5]
    assert stored_increment.as_table()["result"].to_pylist() == [6]
    selected.clear_cache()
    assert selected.as_source().as_table()["value"].to_pylist() == [5]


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
        assert first.as_source().as_table()["result"].to_pylist() == [12]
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

    assert selected.as_source().as_table()["value"].to_pylist() == [1]
    if asynchronous:
        await loaded.run_async()
    else:
        loaded.run()
    assert selected.as_source().as_table()["value"].to_pylist() == [5]
