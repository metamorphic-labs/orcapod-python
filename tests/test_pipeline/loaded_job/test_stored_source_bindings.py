"""Saved derived bindings reconnect to another job's stored rows across processes."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
import traceback
from collections.abc import AsyncGenerator, Mapping
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

from orcapod import (
    PipelineJob,
    PipelineRepository,
    SourceNode,
    discover_function_results,
    function_pod,
)
from orcapod.contexts.stored import reading_restored_source, restored_read_label
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.databases import DeltaTableDatabase
from orcapod.errors import SourceCheckFailedWarning, SourceSpecMismatchError
from orcapod.pipeline.source_only_job import SourceOnlyPipelineJob
from orcapod.pipeline.stored_source import JobScope, StoredSourceUnavailableError
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.sources import CachedSource, CSVSource, DerivedSource, DictSource
from orcapod.system_constants import constants
from orcapod.types import CacheMode


@function_pod(output_keys="doubled")
def double(value: int) -> int:
    """Double the input."""
    return value * 2


@function_pod(output_keys="tripled")
def triple(value: int) -> int:
    """Triple the input."""
    return value * 3


@function_pod(output_keys="left_result")
def left(doubled: int) -> int:
    """Process the left slot's data."""
    return doubled + 1


@function_pod(output_keys="right_result")
def right(tripled: int) -> int:
    """Process the right slot's data."""
    return tripled + 10


@function_pod(output_keys="value")
def increment(value: int) -> int:
    """Keep the output compatible with the input slot."""
    return value + 1


@function_pod(output_keys="value")
def add_two(value: int) -> int:
    """Add two to the input."""
    return value + 2


def _write_upstream(
    root: Path,
    reverse: bool,
    *,
    add_row: bool = False,
    storage_options: dict[str, str] | None = None,
) -> PipelineJob:
    path = root / "input.csv"
    path.write_text("id,value\n1,2\n2,4\n" + ("3,8\n" if add_row else ""))
    source = CSVSource(
        path, source_id="measurements", tag_columns=["id"], tag_only_columns=True
    )
    job = PipelineJob(
        name=("measurements", "upstream"),
        database=DeltaTableDatabase(
            root / "upstream", storage_options=storage_options
        ).at("experiments"),
        result_database=DeltaTableDatabase(
            root / "results", storage_options=storage_options
        ).at("shared")
        if reverse
        else None,
    )
    with job:
        _ = double.pod(source, label="double")
        _ = triple.pod(source, label="triple")
    job.run()
    job.save(root / "upstream.json")
    return job


def _build_downstream(
    root: Path, sources: Mapping[str, StreamProtocol], reverse: bool
) -> PipelineJob:
    job = PipelineJob(name="downstream", database=DeltaTableDatabase(root / "local"))
    calls = [(left, "left_slot", "left"), (right, "right_slot", "right")]
    with job:
        for function, slot, label in reversed(calls) if reverse else calls:
            tags, data = sources[slot].output_schema()
            _ = function.pod(
                SourceNode(name=slot, tag_schema=tags, data_schema=data), label=label
            )
    job.bind(sources=dict(sources))
    return job


def _node_hashes(job: PipelineJob) -> dict[str, list[str]]:
    return {
        name: [
            node.node_hash().to_string(),
            node.pipeline_hash().to_string(),
            node.content_hash().to_string(),
        ]
        for name, node in job.nodes.items()
    }


def _source_hashes(job: PipelineJob) -> dict[str, list[str]]:
    result: dict[str, list[str]] = {}
    for name, source in job.sources.items():
        assert isinstance(source, DerivedSource)
        result[name] = [
            source.source_id,
            source.pipeline_hash().to_string(),
            source.content_hash().to_string(),
        ]
    return result


def _values(stream: StreamProtocol, column: str) -> list[int]:
    return cast("list[int]", stream.as_table().sort_by("id")[column].to_pylist())


def _write_downstream(root: Path, reverse: bool) -> None:
    upstream = PipelineJob.load(root / "upstream.json")
    sources = {
        "left_slot": upstream.double.stored_source(),
        "right_slot": upstream.triple.stored_source(),
    }
    if reverse:
        sources = dict(reversed(tuple(sources.items())))
    job = _build_downstream(root, sources, reverse)
    job.run()
    (root / "hashes.json").write_text(
        json.dumps({"nodes": _node_hashes(job), "sources": _source_hashes(job)})
    )
    job.save(root / "downstream.json")
    _ = PipelineRepository(DeltaTableDatabase(root / "repository")).publish(job)


def _read_downstream(root: Path, reverse: bool) -> None:
    hashes = json.loads((root / "hashes.json").read_text())
    repository = PipelineRepository(
        DeltaTableDatabase(root / "repository", create_base_path=False)
    )
    file_job = PipelineJob.load(root / "downstream.json")
    for job in (file_job, repository.load("downstream")):
        assert not job.unbound_sources
        assert _source_hashes(job) == hashes["sources"]
        assert _node_hashes(job) == hashes["nodes"]
        assert _values(job.sources["left_slot"], "doubled") == [4, 8, 16]
        assert _values(job.sources["right_slot"], "tripled") == [6, 12, 24]
        _ = job.run(load_only=True)
        assert _values(job.left, "left_result") == [5, 9]
        assert _values(job.right, "right_result") == [16, 22]
    # Use the restored bindings to run a fresh job with executable function pods.
    fresh = _build_downstream(root, file_job.sources, reverse)
    _ = fresh.run()
    assert _values(fresh.left, "left_result") == [5, 9, 17]
    assert _values(fresh.right, "right_result") == [16, 22, 34]


def _process(root: Path, stage: str, reverse: bool = False) -> None:
    _ = subprocess.run(
        [sys.executable, __file__, str(root), stage, str(int(reverse))],
        check=True,
        timeout=60,
    )


@pytest.mark.parametrize("reverse", [False, True], ids=["forward", "reverse"])
def test_reconnect_two_derived_bindings_in_fresh_processes(
    tmp_path: Path, reverse: bool
) -> None:
    """Both loaders recover equal bindings and see rows written after the save."""
    _process(tmp_path, "upstream", reverse)
    _process(tmp_path, "downstream", reverse)
    _process(tmp_path, "additional_rows", reverse)
    (tmp_path / "upstream.json").unlink()
    (tmp_path / "input.csv").unlink()
    if reverse:
        path = tmp_path / "downstream.json"
        saved = json.loads(path.read_text())
        bindings = saved["bindings"]
        bindings["sources"] = dict(reversed(tuple(bindings["sources"].items())))
        path.write_text(json.dumps(saved))
    _process(tmp_path, "reader", reverse)


@pytest.mark.parametrize("missing", ["database", "tables", "locator"])
def test_unavailable_derived_bindings_stay_unbound(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, missing: str
) -> None:
    """Unavailable storage or a legacy config leaves the saved slots unbound."""
    _process(tmp_path, "upstream")
    _process(tmp_path, "downstream")
    path = tmp_path / "downstream.json"
    if missing == "database":
        shutil.move(tmp_path / "upstream", tmp_path / "moved")
    elif missing == "tables":
        shutil.move(tmp_path / "upstream" / "experiments", tmp_path / "moved")
    else:
        saved = json.loads(path.read_text())
        for config in saved["bindings"]["sources"].values():
            del config["stored_node"]
        path.write_text(json.dumps(saved))
    job = PipelineJob.load(path)
    assert sorted(job.unbound_sources) == ["left_slot", "right_slot"]
    if missing != "locator":
        reason = (
            "could not open the upstream database"
            if missing == "database"
            else "table is missing"
        )
        # Default-named slots are shown by position, with the exact names on the job.
        for position in range(1, len(job.unbound_sources) + 1):
            assert f"Could not reconstruct source #{position} (derived)" in caplog.text
        assert "Exact slot names are available in job.unbound_sources" in caplog.text
        assert reason in caplog.text
    if missing == "database":
        assert not (tmp_path / "upstream").exists()


def test_cached_operator_source_reconnects_and_checks_storage(tmp_path: Path) -> None:
    """A tagged copy from a cached operator keeps its identity and sees new rows."""

    def produce(*values: int) -> DerivedSource:
        database = DeltaTableDatabase(tmp_path / "cached")
        upstream = PipelineJob(name="cached", database=database)
        source = DictSource(
            [{"id": index, "doubled": value} for index, value in enumerate(values)],
            tag_columns=["id"],
            tag_only_columns=True,
            source_id="inputs",
        )
        with upstream:
            _ = source.select_data_columns("doubled", label="selected")
        node = upstream.selected
        node.attach_databases(database.at(*upstream.name), cache_mode=CacheMode.LOG)
        upstream.run()
        return node.stored_source(tags_as_data={"id": "copied"}, source_id="selected")

    source = produce(4, 8)
    saved = tmp_path / "operator.json"
    downstream = PipelineJob(name="consumer")
    with downstream:
        _ = left.pod(source)
    downstream.save(saved)
    with patch(
        "orcapod.core.sources.derived_source.warn_provisional_tags_as_data"
    ) as warn:
        loaded = PipelineJob.load(saved)
    warn.assert_called_once_with("node.stored_source()")
    (restored,) = loaded.sources.values()
    assert isinstance(restored, DerivedSource)
    assert restored.source_id == source.source_id
    assert restored.content_hash() == source.content_hash()
    assert restored.pipeline_hash() == source.pipeline_hash()
    assert _values(restored, "copied") == [0, 1]
    updated = produce(4, 10, 16)
    assert updated.content_hash() == source.content_hash()
    assert restored.check_for_new_data()
    assert _values(restored, "doubled") == [4, 10, 16]
    assert restored.as_table().sort_by("id").equals(updated.as_table().sort_by("id"))
    assert not restored.check_for_new_data()
    resaved = tmp_path / "resaved.json"
    loaded.save(resaved)
    original = json.loads(saved.read_text())["bindings"]["sources"]
    assert json.loads(resaved.read_text())["bindings"]["sources"] == original


@pytest.mark.parametrize(
    "uri", ["s3://user:example@bucket/path", "https://example.invalid/path?sig=example"]
)
def test_resaving_a_stored_source_omits_credential_bearing_uri(uri: str) -> None:
    """A retained locator with embedded credentials is omitted on save."""
    config = {"stored_node": {"database": {"type": "delta_table", "root_uri": uri}}}
    assert "stored_node" not in DerivedSource.config_for_resave(config)
    assert config["stored_node"]["database"]["root_uri"] == uri


def test_stored_source_locators_omit_all_connection_options(tmp_path: Path) -> None:
    secret = "synthetic-endpoint-password"
    options = {"AWS_ENDPOINT_URL": f"https://user:{secret}@example.invalid"}
    upstream = _write_upstream(tmp_path, True, storage_options=options)
    sources = {
        "left_slot": upstream.double.stored_source(),
        "right_slot": upstream.triple.stored_source(),
    }
    job = _build_downstream(tmp_path, sources, True)
    saved = tmp_path / "saved.json"
    job.save(saved)
    assert secret not in saved.read_text()
    reopened = PipelineJob.load(saved).sources
    assert sorted(reopened) == ["left_slot", "right_slot"]
    for source in reopened.values():
        assert isinstance(source, DerivedSource)
        config = source.to_config()
        locator = config["stored_node"]
        for key in ("database", "result_database"):
            assert "storage_options" not in locator[key]
            locator[key]["storage_options"] = options
        sanitized = DerivedSource.config_for_resave(config)["stored_node"]
        assert all(
            "storage_options" not in sanitized[key]
            for key in ("database", "result_database")
        )
        assert secret not in json.dumps(sanitized)


def _load_consumer(root: Path, route: str) -> PipelineJob:
    if route == "file":
        return PipelineJob.load(root / "downstream.json")
    return PipelineRepository(DeltaTableDatabase(root / "repository")).load(
        "downstream"
    )


@pytest.mark.parametrize("route", ["file", "repository"])
@pytest.mark.parametrize(
    "directory", ["upstream", "results"], ids=["pipeline", "result"]
)
def test_missing_delta_data_files_leave_slots_unbound(
    tmp_path: Path, route: str, directory: str, caplog: pytest.LogCaptureFixture
) -> None:
    _ = _write_upstream(tmp_path, True)
    _write_downstream(tmp_path, True)
    files = list((tmp_path / directory).rglob("*.parquet"))
    assert files
    for path in files:
        if "_delta_log" not in path.parts:
            path.unlink()

    with patch(
        "orcapod.core.nodes.function_node.FunctionJobNode.get_all_records",
        side_effect=AssertionError("loading a source cannot read its rows"),
    ) as read:
        job = _load_consumer(tmp_path, route)
    read.assert_not_called()
    assert sorted(job.unbound_sources) == ["left_slot", "right_slot"]
    # Default-named slots are shown by position, with the exact names on the job.
    for position in range(1, len(job.unbound_sources) + 1):
        assert f"Could not reconstruct source #{position} (derived)" in caplog.text
    assert "job.bind(sources={slot_name: source})" in caplog.text
    assert "Exact slot names are available in job.unbound_sources" in caplog.text
    assert "references missing data files" in caplog.text
    assert str(tmp_path) not in caplog.text


@pytest.mark.parametrize("route", ["file", "repository"])
@pytest.mark.parametrize("async_run", [False, True], ids=["sync", "async"])
@pytest.mark.asyncio
async def test_read_failure_after_restore_hides_the_storage_path(
    tmp_path: Path, route: str, async_run: bool, caplog: pytest.LogCaptureFixture
) -> None:
    _ = _write_upstream(tmp_path, False)
    _write_downstream(tmp_path, False)
    loaded = _load_consumer(tmp_path, route)
    assert not loaded.unbound_sources
    fresh = _build_downstream(tmp_path, loaded.sources, False)

    for path in (tmp_path / "upstream").rglob("*.parquet"):
        if "_delta_log" not in path.parts:
            path.unlink()

    with pytest.raises(
        StoredSourceUnavailableError, match="Rebind the source slot"
    ) as direct:
        _values(loaded.sources["left_slot"], "doubled")
    assert str(tmp_path / "upstream") not in "".join(
        traceback.format_exception(direct.value)
    )
    with pytest.raises(StoredSourceUnavailableError) as slot:
        _values(loaded.nodes["left_slot"], "doubled")
    assert "source slot 'left_slot'" in "".join(traceback.format_exception(slot.value))

    with pytest.raises(StoredSourceUnavailableError) as run:
        if async_run:
            _ = await fresh.run_async()
        else:
            _ = fresh.run()
    rendered = "".join(traceback.format_exception(run.value))
    assert "source slot 'left_slot'" in rendered
    assert str(tmp_path / "upstream") not in rendered
    assert str(tmp_path / "upstream") not in caplog.text


def _feedback_job(root: Path, name: str, kind: str = "function") -> PipelineJob:
    source = DictSource(
        [{"id": 1, "value": 2}],
        tag_columns=["id"],
        tag_only_columns=True,
        source_id=name,
    )
    database = DeltaTableDatabase(root)
    with PipelineJob(name=name, database=database) as job:
        if kind == "function":
            _ = increment.pod(source, label="result")
        else:
            _ = source.select_data_columns("value", label="result")
    if kind == "operator":
        job.result.attach_databases(database.at(name), cache_mode=CacheMode.LOG)
    job.run()
    return job


@pytest.mark.parametrize("kind", ["function", "operator"])
@pytest.mark.parametrize("rebound", [False, True], ids=["live", "rebound"])
def test_reopened_stored_result_cannot_feed_its_own_job(
    tmp_path: Path, kind: str, rebound: bool
) -> None:
    producer = _feedback_job(tmp_path / "store", "producer", kind)
    saved = producer.result.stored_source().to_config()
    restored = DerivedSource.from_config(saved)
    if rebound:
        path = tmp_path / "producer.json"
        producer.save(path)
        producer = PipelineJob.load(path)
        replacement = DictSource(
            [{"id": 1, "value": 8}],
            tag_columns=["id"],
            tag_only_columns=True,
            source_id="replacement",
        )
        producer.bind(sources={"producer": replacement})
    original = producer.sources["producer"]
    with pytest.raises(
        SourceSpecMismatchError, match=r"slot 'producer'.*node 'result'.*ITL-1559"
    ):
        producer.bind(sources={"producer": restored})
    assert producer.sources["producer"] is original

    # The same job name in another database does not identify the producer.
    independent = _feedback_job(tmp_path / "other", "producer", kind)
    independent.bind(sources={"producer": restored})
    assert independent.sources["producer"] is restored


def test_reopened_stored_result_cannot_close_cross_job_feedback(tmp_path: Path) -> None:
    a = _feedback_job(tmp_path, "first")
    b = _feedback_job(tmp_path, "second")
    a.bind(sources={"first": b.result.stored_source()})
    a.run()
    config = json.loads(json.dumps(a.result.stored_source().to_config()))
    del a
    restored = DerivedSource.from_config(config)
    restored = DerivedSource.from_config(restored.to_config())
    original = b.sources["second"]
    with pytest.raises(
        SourceSpecMismatchError, match=r"cycle.*'second'.*'first'.*ITL-1559"
    ):
        b.bind(sources={"second": restored})
    assert b.sources["second"] is original


def test_reopened_stored_result_uses_attached_node_database(tmp_path: Path) -> None:
    producer = _feedback_job(tmp_path / "default", "producer", "operator")
    alternate = DeltaTableDatabase(tmp_path / "alternate").at("attached", "producer")
    producer.result.attach_databases(alternate, cache_mode=CacheMode.LOG)
    producer.run()
    original = producer.sources["producer"]
    live = producer.result.stored_source()
    restored = DerivedSource.from_config(live.to_config())
    for source in (live, restored):
        with pytest.raises(SourceSpecMismatchError, match=r"slot 'producer'.*ITL-1559"):
            producer.bind(sources={"producer": source})
        assert producer.sources["producer"] is original


@pytest.mark.parametrize("reverse", [False, True])
def test_reopened_stored_results_can_cross_a_shared_database_view(
    tmp_path: Path, reverse: bool
) -> None:
    view = DeltaTableDatabase(tmp_path / "shared").at("attached")
    jobs = []
    for name, function in (("first", increment), ("second", add_two)):
        source = DictSource(
            [{"id": 1, "value": 2}],
            tag_columns=["id"],
            tag_only_columns=True,
            source_id=name,
        )
        with PipelineJob(
            name=name, database=DeltaTableDatabase(tmp_path / name)
        ) as job:
            _ = function.pod(source, label="result")
        job.result.attach_databases(pipeline_database=view)
        job.run()
        jobs.append(job)

    producer, receiver = reversed(jobs) if reverse else jobs
    assert producer.result.node_identity_path != receiver.result.node_identity_path
    live = producer.result.stored_source()
    restored = DerivedSource.from_config(live.to_config())
    slot = receiver.name[-1]
    for source in (live, restored):
        receiver.bind(sources={slot: source})
        receiver.run()
        assert _values(receiver.result, "value") == [5]


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    "shared_slot", [False, True], ids=["separate-slots", "shared-slot"]
)
def test_reopened_stored_results_can_cross_a_shared_pipeline_table(
    tmp_path: Path, reverse: bool, shared_slot: bool
) -> None:
    view = DeltaTableDatabase(tmp_path / "shared").at("attached")
    jobs: list[tuple[PipelineJob, FunctionJobNode]] = []
    for name, source_name, value in (("first", "data_a", 2), ("second", "data_b", 10)):
        source = DictSource(
            [{"id": 1, "value": value}],
            tag_columns=["id"],
            tag_only_columns=True,
            source_id=None if shared_slot else source_name,
        )
        with PipelineJob(
            name=name, database=DeltaTableDatabase(tmp_path / name)
        ) as job:
            if shared_slot:
                _ = increment.pod(
                    SourceNode.from_stream(source, name="input"), label="result"
                )
            else:
                _ = increment.pod(source, label="result")
        if shared_slot:
            job.bind(sources={"input": source})
        result = job.nodes["result"]
        assert isinstance(result, FunctionJobNode)
        result.attach_databases(pipeline_database=view)
        _ = job.run()
        jobs.append((job, result))

    (_, produced), (receiver, result) = reversed(jobs) if reverse else jobs
    assert produced.pipeline_hash() == result.pipeline_hash()
    identity_path = produced.node_identity_path
    assert identity_path == result.node_identity_path
    (table_path,) = view.list_table_paths(identity_path)
    records = view.get_all_records(table_path)
    assert records is not None
    content_hashes = {
        produced.content_hash().to_prefixed_digest(),
        result.content_hash().to_prefixed_digest(),
    }
    assert len(content_hashes) == 2
    stored_content_hashes = cast(
        "list[bytes]", records.column(constants.NODE_CONTENT_HASH_COL).to_pylist()
    )
    assert set(stored_content_hashes) == content_hashes
    live = produced.stored_source()
    restored = DerivedSource.from_config(live.to_config())
    ((slot, original),) = receiver.sources.items()
    expected = [12] if reverse else [4]

    own_output = DerivedSource.from_config(result.stored_source().to_config())
    with pytest.raises(SourceSpecMismatchError, match=r"node 'result'.*ITL-1559"):
        receiver.bind(sources={slot: own_output})
    assert receiver.sources[slot] is original

    receiver.bind(sources={slot: live})
    _ = receiver.run()
    assert _values(result, "value") == expected
    receiver.bind(sources={slot: original})

    receiver.bind(sources={slot: restored})
    _ = receiver.run()
    assert _values(result, "value") == expected


@pytest.mark.parametrize("route", ["from_pipeline", "capture"])
def test_construction_refuses_own_restored_result(tmp_path: Path, route: str) -> None:
    producer = _feedback_job(tmp_path, "producer")
    restored = DerivedSource.from_config(producer.result.stored_source().to_config())
    with pytest.raises(SourceSpecMismatchError, match=r"node 'result'.*ITL-1559"):
        if route == "from_pipeline":
            PipelineJob.from_pipeline(
                producer.pipeline,
                database=producer.database,
                sources={"producer": restored},
            )
        else:
            with PipelineJob(name="producer", database=producer.database):
                _ = increment.pod(restored, label="result")


def test_bind_checks_restored_source_against_candidate_database(tmp_path: Path) -> None:
    producer = _feedback_job(tmp_path / "original", "producer")
    original_source = producer.sources["producer"]
    original_database = producer.database
    restored = DerivedSource.from_config(producer.result.stored_source().to_config())
    alternate = DeltaTableDatabase(tmp_path / "alternate")
    producer.bind(database=alternate)
    with pytest.raises(SourceSpecMismatchError, match=r"slot 'producer'.*ITL-1559"):
        producer.bind(database=original_database, sources={"producer": restored})
    assert producer.database is alternate
    assert producer.sources["producer"] is original_source

    producer.bind(database=original_database)
    producer.bind(database=alternate, sources={"producer": restored})
    assert producer.database is alternate
    assert producer.sources["producer"] is restored
    producer.run()
    assert _values(producer.result, "value") == [4]


@pytest.mark.parametrize("change_database", [False, True])
def test_bind_checks_restored_source_against_candidate_slots(
    tmp_path: Path, change_database: bool
) -> None:
    def source(value: int, name: str) -> DictSource:
        return DictSource(
            [{"id": 1, "value": value}],
            tag_columns=["id"],
            tag_only_columns=True,
            source_id=name,
        )

    shared = DeltaTableDatabase(tmp_path / "shared")
    original_database = (
        DeltaTableDatabase(tmp_path / "original") if change_database else shared
    )
    x, y, spare = source(2, "x"), source(10, "y"), source(20, "spare")
    with PipelineJob(name="producer", database=shared) as producer:
        _ = increment.pod(SourceNode.from_stream(x, name="input"), label="result")
    producer.bind(sources={"input": x})
    produced = producer.nodes["result"]
    assert isinstance(produced, FunctionJobNode)
    produced.attach_databases(pipeline_database=shared.at("receiver"))
    producer.run()
    restored = DerivedSource.from_config(produced.stored_source().to_config())

    with PipelineJob(name="receiver", database=original_database) as receiver:
        _ = increment.pod(SourceNode.from_stream(y, name="input"), label="result")
        _ = add_two.pod(SourceNode.from_stream(spare, name="feed"), label="fed")
    receiver.bind(sources={"input": y, "feed": spare})
    receiver.run()
    result = receiver.nodes["result"]
    assert result.pipeline_hash() == produced.pipeline_hash()
    original_hash = result.content_hash()
    assert original_hash != produced.content_hash()

    with pytest.raises(
        SourceSpecMismatchError, match=r"slot 'feed'.*node 'result'.*ITL-1559"
    ):
        receiver.bind(database=shared, sources={"input": x, "feed": restored})
    assert receiver.database is original_database
    assert receiver.sources["input"] is y
    assert receiver.sources["feed"] is spare
    assert result.content_hash() == original_hash

    receiver.bind(database=shared, sources={"feed": restored})
    receiver.run()
    assert _values(result, "value") == [11]
    assert _values(receiver.nodes["fed"], "value") == [5]


def _feedback_pair(tmp_path: Path) -> tuple[PipelineJob, PipelineJob, Path]:
    """Save job ``first`` with its slot bound to job ``second``'s stored result."""
    a = _feedback_job(tmp_path / "store", "first")
    b = _feedback_job(tmp_path / "store", "second")
    a.bind(sources={"first": b.result.stored_source()})
    a.run()
    saved = tmp_path / "first.json"
    a.save(saved)
    return a, b, saved


def _identity(source: StreamProtocol) -> tuple[object, ...]:
    assert isinstance(source, DerivedSource)
    return (
        source.content_hash(),
        source.pipeline_hash(),
        source.source_id,
        source.output_schema(),
        source.arrow_schemas,
    )


@pytest.mark.parametrize("loader", ["file", "repository"])
def test_read_only_view_result_saves_as_its_loaded_node_source(
    tmp_path: Path, loader: str
) -> None:
    """A read-only view's stored source is the loaded node's stored_source(), saved too."""
    _, _, saved = _feedback_pair(tmp_path)
    database = DeltaTableDatabase(tmp_path / "store")
    repository = PipelineRepository(DeltaTableDatabase(tmp_path / "repository"))
    _ = repository.publish(PipelineJob.load(saved))

    def load(read_only: bool) -> PipelineJob | SourceOnlyPipelineJob:
        if loader == "file":
            return PipelineJob.load(saved, read_only=read_only)
        return repository.load("first", database=database, read_only=read_only)

    view_source = load(True).nodes["result"]
    assert isinstance(view_source, DerivedSource)
    loaded = load(False)
    assert isinstance(loaded, PipelineJob)
    node_source = loaded.result.stored_source()
    assert _identity(view_source) == _identity(node_source)
    assert view_source.to_config() == node_source.to_config()

    jobs: list[PipelineJob] = []
    for name, source in (("from_view", view_source), ("from_node", node_source)):
        with PipelineJob(name=name, database=database) as job:
            _ = increment.pod(source, label="again")
        job.run()
        job.save(tmp_path / f"{name}.json")
        _ = repository.publish(job)
        jobs.append(job)
    view_job, node_job = jobs
    assert view_job.again.content_hash() == node_job.again.content_hash()
    assert view_job.again.pipeline_hash() == node_job.again.pipeline_hash()
    view_saved = json.loads((tmp_path / "from_view.json").read_text())
    node_saved = json.loads((tmp_path / "from_node.json").read_text())
    assert view_saved["bindings"]["sources"] == node_saved["bindings"]["sources"]

    for name in ("from_view", "from_node"):
        for reloaded in (
            PipelineJob.load(tmp_path / f"{name}.json"),
            repository.load(name, database=database),
        ):
            assert reloaded.unbound_sources == []
            assert _values(reloaded.sources["result"], "value") == [4]
            assert _identity(reloaded.sources["result"]) == _identity(node_source)


def test_read_only_view_result_records_and_checks_saved_dependencies(
    tmp_path: Path,
) -> None:
    """The saved graph's dependency record is saved and still refuses a cycle."""
    _, b, saved = _feedback_pair(tmp_path)
    source_only = PipelineJob.load(saved, read_only=True).nodes["result"]
    assert isinstance(source_only, DerivedSource)
    assert _values(source_only, "value") == [4]
    record = source_only.to_config()["stored_node"]["binding_dependencies"]
    assert {(entry["node"], entry["slot"]) for entry in record} >= {("result", None)}
    control = PipelineJob.load(saved).result.stored_source().to_config()
    assert record == control["stored_node"]["binding_dependencies"]

    restored = DerivedSource.from_config(source_only.to_config())
    for candidate in (source_only, restored):
        with pytest.raises(SourceSpecMismatchError, match="ITL-1559"):
            b.bind(sources={"second": candidate})


def test_read_only_view_result_saves_without_a_missing_record(tmp_path: Path) -> None:
    """Without a record in the saved graph the binding saves without one (ITL-2086)."""
    _, _, saved = _feedback_pair(tmp_path)
    data = json.loads(saved.read_text())
    del data["bindings"]["sources"]["first"]["stored_node"]
    legacy = tmp_path / "legacy.json"
    legacy.write_text(json.dumps(data))
    source_only = PipelineJob.load(legacy, read_only=True).nodes["result"]
    assert isinstance(source_only, DerivedSource)
    config = source_only.to_config()
    assert "binding_dependencies" not in config["stored_node"]
    restored = DerivedSource.from_config(config)
    assert _values(restored, "value") == [4]


def _records(source: StreamProtocol) -> list[dict[str, object]]:
    assert isinstance(source, DerivedSource)
    return source.to_config()["stored_node"].get("binding_dependencies", [])


@pytest.mark.parametrize("from_view", [False, True], ids=["loaded", "view"])
def test_result_over_a_read_only_view_keeps_its_saved_record(
    tmp_path: Path, from_view: bool
) -> None:
    """A job over a view's result records what the view's saved graph recorded."""
    _, b, saved = _feedback_pair(tmp_path)
    database = DeltaTableDatabase(tmp_path / "store")
    if from_view:
        upstream = PipelineJob.load(saved, read_only=True).nodes["result"]
    else:
        upstream = PipelineJob.load(saved).result.stored_source()
    with PipelineJob(name="consumer", database=database) as consumer:
        _ = increment.pod(upstream, label="again")
    consumer.run()
    restored = DerivedSource.from_config(
        json.loads(json.dumps(consumer.again.stored_source().to_config()))
    )
    assert {entry["scope"] for entry in _records(restored)} >= {
        entry["scope"] for entry in _records(upstream)
    }
    original = b.sources["second"]
    with pytest.raises(SourceSpecMismatchError, match=r"'second'.*ITL-1559"):
        b.bind(sources={"second": restored})
    assert b.sources["second"] is original


@pytest.mark.parametrize("kind", ["function", "operator"])
def test_read_only_view_result_cannot_feed_its_own_job(
    tmp_path: Path, kind: str
) -> None:
    """A view's result is the job's own result, as the loaded node's stored_source() is."""
    producer = _feedback_job(tmp_path / "store", "producer", kind)
    saved = tmp_path / "producer.json"
    producer.save(saved)
    view_source = PipelineJob.load(saved, read_only=True).nodes["result"]
    assert isinstance(view_source, DerivedSource)
    original = producer.sources["producer"]
    with pytest.raises(
        SourceSpecMismatchError, match=r"slot 'producer'.*node 'result'.*ITL-1559"
    ):
        producer.bind(sources={"producer": view_source})
    assert producer.sources["producer"] is original

    # The same reader still feeds an independent job.
    independent = _feedback_job(tmp_path / "other", "producer", kind)
    independent.bind(sources={"producer": view_source})
    assert independent.sources["producer"] is view_source


@pytest.mark.parametrize("kind", ["function", "operator"])
def test_result_over_a_read_only_view_cannot_feed_the_views_producer(
    tmp_path: Path, kind: str
) -> None:
    """A result computed over a view records the view's producer itself.

    The producer has no stored-source inputs, so its saved graph records nothing;
    the consumer's result must still name the producer, or binding it back into
    the producer's own input closes an undetected loop.
    """
    producer = _feedback_job(tmp_path / "store", "producer", kind)
    saved = tmp_path / "producer.json"
    producer.save(saved)
    view_source = PipelineJob.load(saved, read_only=True).nodes["result"]
    assert isinstance(view_source, DerivedSource)
    with PipelineJob(
        name="consumer", database=DeltaTableDatabase(tmp_path / "consumer")
    ) as consumer:
        _ = increment.pod(view_source, label="again")
    consumer.run()
    restored = DerivedSource.from_config(
        json.loads(json.dumps(consumer.again.stored_source().to_config()))
    )
    assert ("result", None) in {
        (entry["node"], entry["slot"]) for entry in _records(restored)
    }
    original = producer.sources["producer"]
    with pytest.raises(SourceSpecMismatchError, match=r"'producer'.*ITL-1559"):
        producer.bind(sources={"producer": restored})
    assert producer.sources["producer"] is original


def test_read_only_view_records_a_binding_inside_a_cache_wrapper(
    tmp_path: Path,
) -> None:
    """A saved binding nested in a cache wrapper keeps its record in the view."""
    a = _feedback_job(tmp_path / "store", "first")
    b = _feedback_job(tmp_path / "store", "second")
    cached = CachedSource(
        b.result.stored_source(), cache_database=DeltaTableDatabase(tmp_path / "cache")
    )
    a.bind(sources={"first": cached})
    a.run()
    saved = tmp_path / "first.json"
    a.save(saved)
    assert (
        "stored_node"
        not in json.loads(saved.read_text())["bindings"]["sources"]["first"]
    )

    view_source = PipelineJob.load(saved, read_only=True).nodes["result"]
    control = PipelineJob.load(saved).result.stored_source()
    assert _records(view_source)
    assert _records(view_source) == _records(control)
    with pytest.raises(SourceSpecMismatchError, match="ITL-1559"):
        b.bind(sources={"second": view_source})


def test_read_only_view_keeps_records_of_an_unavailable_producer(
    tmp_path: Path,
) -> None:
    """An offline producer keeps what its locator records about its own inputs."""
    c = _feedback_job(tmp_path / "third-store", "third")
    b = _feedback_job(tmp_path / "second-store", "second")
    b.bind(sources={"second": c.result.stored_source()})
    b.run()
    a = _feedback_job(tmp_path / "first-store", "first")
    a.bind(sources={"first": b.result.stored_source()})
    a.run()
    saved = tmp_path / "first.json"
    a.save(saved)
    available = _records(PipelineJob.load(saved, read_only=True).nodes["result"])
    third_scope = str(tmp_path / "third-store" / "third")
    assert third_scope in {entry["scope"] for entry in available}

    shutil.move(tmp_path / "second-store", tmp_path / "moved")
    offline = PipelineJob.load(saved, read_only=True).nodes["result"]
    # The producer's own entry is derived from its locator, without its storage.
    assert _records(offline) == available


def test_restored_missing_result_warning_formats_percent_in_slot(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    producer = _feedback_job(tmp_path / "producer", "producer")
    restored = DerivedSource.from_config(producer.result.stored_source().to_config())
    with PipelineJob(name="receiver") as receiver:
        _ = increment.pod(
            SourceNode.from_stream(restored, name="input%d"), label="result"
        )
    receiver.bind(sources={"input%d": restored})
    (result_log,) = (tmp_path / "producer").glob("**/_result/**/_delta_log")
    _ = DeltaTable(str(result_log.parent)).delete()

    _ = receiver.nodes["input%d"].as_table()
    assert (
        "source slot 'input%d': 1 inputs have persistent pipeline records"
        in caplog.text
    )


def test_lazy_stream_over_restored_source_reads_in_its_slot(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A function pod's stream over a restored source reads when first advanced."""
    producer = _feedback_job(tmp_path / "producer", "producer")
    restored = DerivedSource.from_config(producer.result.stored_source().to_config())
    stream = add_two.pod(restored)
    with PipelineJob(name="receiver") as receiver:
        _ = increment.pod(SourceNode.from_stream(stream, name="lazy"), label="result")
    receiver.bind(sources={"lazy": stream})
    (result_log,) = (tmp_path / "producer").glob("**/_result/**/_delta_log")
    _ = DeltaTable(str(result_log.parent)).delete()

    slot = receiver.nodes["lazy"]
    assert isinstance(slot, SourceJobNode)
    rows = slot.iter_data()
    caplog.clear()
    _ = list(rows)
    assert "source slot 'lazy': 1 inputs have persistent pipeline records" in (
        caplog.text
    )
    with reading_restored_source("outside"):
        assert restored_read_label.get() == "node 'outside'"


@pytest.mark.parametrize("reverse_close", [False, True])
@pytest.mark.asyncio
async def test_interleaved_async_restored_slot_readers_do_not_leak_context(
    tmp_path: Path, reverse_close: bool
) -> None:
    _ = _write_upstream(tmp_path, False)
    _write_downstream(tmp_path, False)
    loaded = _load_consumer(tmp_path, "file")
    left_slot, right_slot = loaded.nodes["left_slot"], loaded.nodes["right_slot"]
    assert isinstance(left_slot, SourceJobNode)
    assert isinstance(right_slot, SourceJobNode)
    first = left_slot.async_iter_data()
    second = right_slot.async_iter_data()
    assert isinstance(first, AsyncGenerator)
    assert isinstance(second, AsyncGenerator)

    observed = []
    for reader in (first, second):
        _ = await anext(reader)
        with reading_restored_source("outside"):
            observed.append(restored_read_label.get())
    for reader in (second, first) if reverse_close else (first, second):
        await reader.aclose()
        with reading_restored_source("outside"):
            observed.append(restored_read_label.get())
    assert observed == ["node 'outside'"] * 4


def test_restored_source_check_warning_names_slot_and_summary_keeps_source_id(
    tmp_path: Path,
) -> None:
    _ = _write_upstream(tmp_path, False)
    _write_downstream(tmp_path, False)
    loaded = _load_consumer(tmp_path, "file")
    restored = loaded.sources["left_slot"]
    assert isinstance(restored, DerivedSource)
    fresh = _build_downstream(tmp_path, loaded.sources, False)
    fresh.run()

    with (
        patch.object(
            restored,
            "check_for_new_data",
            side_effect=StoredSourceUnavailableError("Could not read stored results."),
        ),
        pytest.warns(SourceCheckFailedWarning, match=r"receiving slot 'left_slot'"),
    ):
        summary = fresh.run()
    assert summary.unchecked_sources == (restored.source_id,)


@pytest.mark.parametrize("async_run", [False, True], ids=["sync", "async"])
@pytest.mark.asyncio
async def test_moved_upstream_table_keeps_held_rows_and_warns(
    tmp_path: Path, async_run: bool
) -> None:
    """A table that disappeared is not read as a table with no matching rows."""
    _ = _write_upstream(tmp_path, False)
    _write_downstream(tmp_path, False)
    loaded = _load_consumer(tmp_path, "file")
    restored = loaded.sources["left_slot"]
    assert isinstance(restored, DerivedSource)
    fresh = _build_downstream(tmp_path, loaded.sources, False)
    _ = fresh.run()
    assert _values(restored, "doubled") == [4, 8]

    # Move the whole store, its Delta logs included: the tables are now absent.
    shutil.move(tmp_path / "upstream", tmp_path / "moved")
    with pytest.warns(SourceCheckFailedWarning, match=r"receiving slot 'left_slot'"):
        summary = await fresh.run_async() if async_run else fresh.run()
    assert restored.source_id in summary.unchecked_sources
    assert _values(restored, "doubled") == [4, 8]
    assert _values(fresh.left, "left_result") == [5, 9]


@pytest.mark.parametrize("route", ["file", "repository"])
@pytest.mark.parametrize("async_run", [False, True], ids=["sync", "async"])
@pytest.mark.asyncio
async def test_restored_other_context_warning_names_slot(
    tmp_path: Path, route: str, async_run: bool, caplog: pytest.LogCaptureFixture
) -> None:
    upstream = _write_upstream(tmp_path, False)
    _write_downstream(tmp_path, False)
    locator = upstream.double.stored_source().to_config()["stored_node"]
    database = locator["database"]
    descriptor = locator["node"]
    # The restored node's own pipeline table, matched by its whole node uri: the
    # uri's last component (the function type) is shared by every function
    # node's table, and the filesystem lists them in no set order.
    base = Path(database["root_uri"]).joinpath(*database["base_path"])
    node_uri = tuple(descriptor["node_uri"])
    (table_path,) = (
        path.parent
        for path in base.rglob("_delta_log")
        if path.parent.relative_to(base).parts[: len(node_uri)] == node_uri
        and "_result" not in path.parts
    )
    records = DeltaTable(str(table_path)).to_pyarrow_table().slice(0, 1)
    index = records.schema.get_field_index(constants.DATA_CONTEXT_COL)
    field = records.schema.field(index)
    other = records.set_column(
        index, field, pa.array(["synthetic:other"], type=field.type)
    )
    write_deltalake(str(table_path), other, mode="append")
    obsolete_table = table_path.with_name("pdb_obsolete")
    shutil.copytree(table_path, obsolete_table)
    fresh = _build_downstream(tmp_path, _load_consumer(tmp_path, route).sources, False)
    caplog.clear()

    if async_run:
        _ = await fresh.run_async()
    else:
        _ = fresh.run()
    assert _values(fresh.left, "left_result") == [5, 9]
    warnings = [
        record.getMessage()
        for record in caplog.records
        if "written under another data context" in record.getMessage()
        or "older table layout" in record.getMessage()
    ]
    assert len(warnings) == 2
    for warning in warnings:
        assert "source slot 'left_slot'" in warning
        assert table_path.name not in warning
        assert obsolete_table.name not in warning
        assert "/".join(database["base_path"]) not in warning


@pytest.mark.parametrize("role", ["database", "result_database"])
def test_resaving_unavailable_locator_discards_legacy_fields(
    tmp_path: Path, role: str
) -> None:
    _ = _write_upstream(tmp_path, True)
    _write_downstream(tmp_path, True)
    saved = tmp_path / "downstream.json"
    config = json.loads(saved.read_text())
    locator = config["bindings"]["sources"]["left_slot"]["stored_node"]
    locator[role]["root_uri"] = str(tmp_path / "missing")
    secret = "synthetic-legacy-password"
    locator[role]["base_path"] = f"s3://user:{secret}@example.invalid/store"
    locator["unknown"] = secret
    locator["node"]["unknown"] = secret
    locator["node"]["output_schema"]["unknown"] = secret
    saved.write_text(json.dumps(config))

    job = PipelineJob.load(saved)
    assert "left_slot" in job.unbound_sources
    resaved = tmp_path / "resaved.json"
    job.save(resaved)
    text = resaved.read_text()
    assert secret not in text
    assert json.loads(text)["bindings"]["sources"]["left_slot"]["stored_node"][
        role
    ] == {"type": "delta_table", "root_uri": str(tmp_path / "missing"), "base_path": []}


def _symlink_directory(alias: Path, target: Path) -> None:
    try:
        alias.symlink_to(target, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"Directory symlinks unavailable: {exc}")


def test_directory_alias_setup_skips_when_symlinks_are_denied(tmp_path: Path) -> None:
    with (
        patch.object(Path, "symlink_to", side_effect=OSError("permission denied")),
        pytest.raises(pytest.skip.Exception, match="Directory symlinks unavailable"),
    ):
        _symlink_directory(tmp_path / "alias", tmp_path)


def test_saved_binding_scope_preserves_alias_and_refuses_feedback(
    tmp_path: Path,
) -> None:
    target = tmp_path / "physical"
    target.mkdir()
    alias = tmp_path / "alias"
    _symlink_directory(alias, target)
    b = _feedback_job(alias, "second")
    a = _feedback_job(tmp_path / "first-store", "first")
    a.bind(sources={"first": b.result.stored_source()})
    a.run()

    consumer = _feedback_job(tmp_path / "consumer-store", "consumer")
    consumer.bind(sources={"consumer": a.result.stored_source()})
    saved = tmp_path / "consumer.json"
    consumer.save(saved)
    config = json.loads(saved.read_text())
    locator = config["bindings"]["sources"]["consumer"]["stored_node"]
    scopes = {Path(entry["scope"]) for entry in locator["binding_dependencies"]}
    assert alias / "second" in scopes

    def texts(value: object) -> list[str]:
        if isinstance(value, str):
            return [value]
        if isinstance(value, dict):
            value = list(cast("dict[str, object]", value).values())
        if isinstance(value, list):
            return [
                text for item in cast("list[object]", value) for text in texts(item)
            ]
        return []

    physical = target.resolve()
    assert not any(
        Path(text) == physical or physical in Path(text).parents
        for text in texts(config)
    )

    restored = PipelineJob.load(saved).sources["consumer"]
    b.bind(database=DeltaTableDatabase(target))
    with pytest.raises(
        SourceSpecMismatchError, match=r"cycle.*'second'.*'first'.*ITL-1559"
    ):
        b.bind(sources={"second": restored})


def test_a_relative_producer_root_refuses_feedback_from_another_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A dependency on a producer whose Delta root is relative is recorded at its
    absolute location, so a binding that closes the loop is refused from any
    working directory; the saved locator keeps the root as given (CodeRabbit on
    PR 733)."""
    monkeypatch.chdir(tmp_path)
    b = _feedback_job(Path("store"), "second")
    a = _feedback_job(Path("first-store"), "first")
    a.bind(sources={"first": b.result.stored_source()})
    a.run()
    consumer = _feedback_job(Path("consumer-store"), "consumer")
    consumer.bind(sources={"consumer": a.result.stored_source()})
    saved = tmp_path / "consumer.json"
    consumer.save(saved)
    locator = json.loads(saved.read_text())["bindings"]["sources"]["consumer"][
        "stored_node"
    ]
    assert locator["database"]["root_uri"] == "first-store"
    assert all(
        Path(entry["scope"]).is_absolute() for entry in locator["binding_dependencies"]
    )

    restored = PipelineJob.load(saved).sources["consumer"]
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    b.bind(database=DeltaTableDatabase(tmp_path / "store"))
    with pytest.raises(
        SourceSpecMismatchError, match=r"cycle.*'second'.*'first'.*ITL-1559"
    ):
        b.bind(sources={"second": restored})


def test_looping_saved_dependency_alias_allows_independent_binding(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    target = tmp_path / "physical"
    target.mkdir()
    alias = tmp_path / "dependency-alias"
    _symlink_directory(alias, target)
    dependency = _feedback_job(alias, "dependency")
    producer = _feedback_job(tmp_path / "producer", "producer")
    producer.bind(sources={"producer": dependency.result.stored_source()})
    producer.run()
    config = producer.result.stored_source().to_config()
    alias.unlink()
    _symlink_directory(alias, alias)
    restored = DerivedSource.from_config(config)
    assert _values(restored, "value") == [4]

    receiver = _feedback_job(tmp_path / "receiver", "receiver")
    receiver.bind(sources={"receiver": restored})
    receiver.run()
    assert _values(receiver.result, "value") == [5]
    assert str(alias) not in caplog.text


@pytest.mark.parametrize(
    "defect",
    [
        "database",
        "result_database",
        "nullable",
        "content_hash",
        "malformed_content_hash",
        "malformed_pipeline_hash",
        "table_scope",
        "node_type",
    ],
)
def test_load_refuses_invalid_retained_stored_locator(
    tmp_path: Path, defect: str
) -> None:
    _ = _write_upstream(tmp_path, True)
    _write_downstream(tmp_path, True)
    saved = tmp_path / "downstream.json"
    config = json.loads(saved.read_text())
    locator = config["bindings"]["sources"]["left_slot"]["stored_node"]
    unavailable = str(tmp_path / "missing")
    secret = "synthetic-prefix-password"
    if defect == "nullable":
        locator["database"]["root_uri"] = unavailable
        del locator["node"]["output_schema"]["nullable"]
    elif defect == "content_hash":
        # Storage is available: the locator is refused before it is opened.
        del locator["node"]["content_hash"]
    elif defect.startswith("malformed_"):
        # A hash that does not parse is refused before storage is opened, never
        # kept as an unavailable slot and saved back.
        locator["node"][defect.removeprefix("malformed_")] = "not-a-hash"
    elif defect in ("table_scope", "node_type"):
        # Storage is available: an unknown value is refused before it is opened.
        locator["node"][defect] = "unknown"
    else:
        locator[defect]["root_uri"] = unavailable
        locator[defect]["base_path"].append(f"s3://user:{secret}@example.invalid/store")
    saved.write_text(json.dumps(config))

    with pytest.raises(ValueError, match=r"source 'left_slot'.*stored node") as error:
        _ = PipelineJob.load(saved)
    assert str(tmp_path) not in str(error.value)
    assert secret not in str(error.value)


@pytest.mark.parametrize("route", ["file", "repository"])
def test_discovered_bindings_reopen_their_physical_tables(
    tmp_path: Path, route: str
) -> None:
    _ = _write_upstream(tmp_path, False)
    entries = discover_function_results(DeltaTableDatabase(tmp_path / "upstream"))
    slots = {"double": "left_slot", "triple": "right_slot"}
    sources = {slots[entry.function_name]: entry.stored_source() for entry in entries}
    job = _build_downstream(tmp_path, sources, False)
    job.save(tmp_path / "downstream.json")
    _ = PipelineRepository(DeltaTableDatabase(tmp_path / "repository")).publish(job)

    loaded = _load_consumer(tmp_path, route)
    assert not loaded.unbound_sources
    assert _source_hashes(loaded) == _source_hashes(job)
    assert _values(loaded.sources["left_slot"], "doubled") == [4, 8]
    assert _values(loaded.sources["right_slot"], "tripled") == [6, 12]


@pytest.mark.parametrize("route", ["file", "repository"])
@pytest.mark.parametrize("async_run", [False, True], ids=["sync", "async"])
@pytest.mark.asyncio
async def test_downstream_run_refreshes_live_and_reopened_sources(
    tmp_path: Path, route: str, async_run: bool
) -> None:
    upstream = _write_upstream(tmp_path, False)
    _write_downstream(tmp_path, False)
    live = {
        "left_slot": upstream.double.stored_source(),
        "right_slot": upstream.triple.stored_source(),
    }
    restored = _load_consumer(tmp_path, route).sources
    for sources in (live, restored):
        assert _values(sources["left_slot"], "doubled") == [4, 8]
        assert _values(sources["right_slot"], "tripled") == [6, 12]
    (tmp_path / "input.csv").write_text("id,value\n1,2\n2,4\n3,8\n")
    upstream.run()

    for sources in (live, restored):
        assert _values(sources["left_slot"], "doubled") == [4, 8]
        assert _values(sources["right_slot"], "tripled") == [6, 12]
        fresh = _build_downstream(tmp_path, sources, False)
        if async_run:
            _ = await fresh.run_async()
        else:
            _ = fresh.run()
        assert _values(fresh.left, "left_result") == [5, 9, 17]
        assert _values(fresh.right, "right_result") == [16, 22, 34]


@pytest.mark.parametrize(
    "path", ["text", "empty", "empty_part"], ids=["text", "empty", "empty-part"]
)
def test_load_refuses_a_malformed_discovered_table_path(
    tmp_path: Path, path: str
) -> None:
    """A discovered locator's table path must be a nonempty list of nonempty
    strings; anything else is refused before storage is opened (CodeRabbit on
    PR 735)."""
    _ = _write_upstream(tmp_path, False)
    entries = discover_function_results(DeltaTableDatabase(tmp_path / "upstream"))
    slots = {"double": "left_slot", "triple": "right_slot"}
    sources = {slots[entry.function_name]: entry.stored_source() for entry in entries}
    _build_downstream(tmp_path, sources, False).save(tmp_path / "downstream.json")
    saved = tmp_path / "downstream.json"
    config = json.loads(saved.read_text())
    tables = config["bindings"]["sources"]["left_slot"]["stored_node"]["node"][
        "stored_tables"
    ]
    original = tables["pipeline_path"]
    tables["pipeline_path"] = {
        "text": "/".join(original),
        "empty": [],
        "empty_part": [*original[:-1], ""],
    }[path]
    saved.write_text(json.dumps(config))

    with pytest.raises(ValueError, match=r"source 'left_slot'.*stored node"):
        _ = PipelineJob.load(saved)


def test_read_only_view_opens_a_relative_stored_root_from_the_load_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A relative stored-result root is resolved from the directory the view was
    loaded in, as a relative source path is (CodeRabbit on PR 735)."""
    _ = _write_upstream(tmp_path, False)
    _write_downstream(tmp_path, False)
    saved = tmp_path / "downstream.json"
    config = json.loads(saved.read_text())
    database = config["bindings"]["sources"]["left_slot"]["stored_node"]["database"]
    assert Path(database["root_uri"]) == tmp_path / "upstream"
    database["root_uri"] = "upstream"
    saved.write_text(json.dumps(config))
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()

    monkeypatch.chdir(tmp_path)
    view = PipelineJob.load(saved, read_only=True)
    monkeypatch.chdir(elsewhere)
    assert _values(view.nodes["left_slot"], "doubled") == [4, 8]


def _relative_root_downstream(tmp_path: Path) -> Path:
    """A saved downstream job whose left slot's stored root is ``upstream``."""
    _ = _write_upstream(tmp_path, False)
    _write_downstream(tmp_path, False)
    saved = tmp_path / "downstream.json"
    config = json.loads(saved.read_text())
    config["bindings"]["sources"]["left_slot"]["stored_node"]["database"][
        "root_uri"
    ] = "upstream"
    saved.write_text(json.dumps(config))
    (tmp_path / "elsewhere").mkdir()
    return saved


@pytest.mark.parametrize("read_only", [True, False], ids=["view", "job"])
def test_a_relative_stored_root_opened_in_the_load_directory_survives_a_chdir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, read_only: bool
) -> None:
    """A slot opened while the working directory is the load directory keeps
    reading the load directory's tables after the caller changes directory
    (CodeRabbit on PRs 735 and 733)."""
    saved = _relative_root_downstream(tmp_path)

    monkeypatch.chdir(tmp_path)
    job = PipelineJob.load(saved, read_only=read_only)
    slot = job.nodes["left_slot"]
    monkeypatch.chdir(tmp_path / "elsewhere")
    assert _values(slot, "doubled") == [4, 8]


def test_a_relative_stored_root_is_saved_again_as_given(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Anchoring a relative root for reading never changes the text saved again."""
    saved = _relative_root_downstream(tmp_path)

    monkeypatch.chdir(tmp_path)
    job = PipelineJob.load(saved)
    _ = _values(job.nodes["left_slot"], "doubled")
    resaved = tmp_path / "resaved.json"
    job.save(resaved)
    locator = json.loads(resaved.read_text())["bindings"]["sources"]["left_slot"][
        "stored_node"
    ]
    assert locator["database"]["root_uri"] == "upstream"


_S3_LOCATOR = {"type": "delta_table", "root_uri": "s3://bucket/root", "base_path": []}


@pytest.mark.parametrize(
    ("saved", "reader", "refused"),
    [
        ("http://store-a.invalid", "http://store-b.invalid", True),
        ("http://store-a.invalid", None, True),
        (None, "http://store-b.invalid", True),
        ("http://store-a.invalid", "http://store-a.invalid/", False),
        (None, None, False),
    ],
    ids=["other", "reader-default", "saved-default", "same", "both-default"],
)
def test_stored_result_is_opened_only_on_the_saved_s3_endpoint(
    monkeypatch: pytest.MonkeyPatch,
    saved: str | None,
    reader: str | None,
    refused: bool,
) -> None:
    """A stored-result locator keeps its store's S3 endpoint, and a reader whose
    settings select another endpoint is refused before any table is read: the same
    bucket and path on another store is never read as the saved one (CodeRabbit on
    PR 736). Nothing here connects."""
    from orcapod.pipeline.stored_source import _open_database

    for name in _ENDPOINT_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    if reader is not None:
        monkeypatch.setenv("AWS_ENDPOINT_URL", reader)
    locator = dict(_S3_LOCATOR)
    if saved is not None:
        locator["endpoint"] = saved
    if refused:
        with pytest.raises(StoredSourceUnavailableError, match="S3 endpoint"):
            _ = _open_database(locator, None)
    else:
        assert _open_database(locator, None).s3_endpoint == saved


_ENDPOINT_VARIABLES = ("AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL", "AWS_ENDPOINT")


@pytest.mark.parametrize(
    ("options", "variables", "expected"),
    [
        ({}, {"AWS_ENDPOINT_URL_S3": "http://s3-var"}, "http://s3-var"),
        (
            {},
            {"AWS_ENDPOINT_URL_S3": "http://s3-var", "AWS_ENDPOINT_URL": "http://var"},
            "http://s3-var",
        ),
        (
            {"AWS_ENDPOINT_URL": "http://option"},
            {"AWS_ENDPOINT_URL_S3": "http://s3-var"},
            "http://s3-var",
        ),
        (
            {"aws_endpoint_url_s3": "http://s3-option"},
            {"AWS_ENDPOINT_URL_S3": "http://s3-var"},
            "http://s3-option",
        ),
        (
            {"aws_endpoint_url_s3": "http://s3-option", "endpoint": "http://option"},
            {},
            "http://s3-option",
        ),
        (
            {"endpoint": "http://option/"},
            {"AWS_ENDPOINT_URL": "http://var"},
            "http://option",
        ),
        ({"endpoint_url": "http://option"}, {}, "http://option"),
        ({}, {"AWS_ENDPOINT_URL": "http://var"}, "http://var"),
    ],
    ids=[
        "s3-variable",
        "s3-variable-over-variable",
        "s3-variable-over-option",
        "s3-option-over-s3-variable",
        "s3-option-over-option",
        "endpoint-option",
        "endpoint-url-option",
        "variable",
    ],
)
def test_s3_endpoint_follows_deltalakes_precedence(
    monkeypatch: pytest.MonkeyPatch,
    options: dict[str, str],
    variables: dict[str, str],
    expected: str,
) -> None:
    """The endpoint a database reports is the one deltalake reads: the
    S3-specific setting before the generic ones, and every option key deltalake
    accepts (CodeRabbit on PR 735). Nothing here connects."""
    for name in _ENDPOINT_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    for name, value in variables.items():
        monkeypatch.setenv(name, value)
    database = DeltaTableDatabase("s3://bucket/root", storage_options=options)
    assert database.s3_endpoint == expected


def test_a_view_keeps_the_safe_reason_of_an_s3_endpoint_mismatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A read-only view whose slot reads stored results on another S3 endpoint than
    the reader's reports the library's reason, which says to rebind the slot,
    not the generic rebuild failure; nothing is read and no setting is shown
    (CodeRabbit on PR 735)."""
    for name in _ENDPOINT_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    _ = _write_upstream(tmp_path, False)
    _write_downstream(tmp_path, False)
    saved = json.loads((tmp_path / "downstream.json").read_text())
    slot = saved["bindings"]["sources"]["left_slot"]
    slot["stored_node"]["database"] = {
        **_S3_LOCATOR,
        "endpoint": "http://store-a.invalid",
    }
    (tmp_path / "downstream.json").write_text(json.dumps(saved))
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://store-b.invalid")
    view = PipelineJob.load(tmp_path / "downstream.json", read_only=True)
    reason = view.unavailable["left_slot"]
    assert "another S3 endpoint" in reason and "rebind the slot" in reason
    assert "store-a" not in reason and "store-b" not in reason
    assert "bucket" not in reason


def test_stored_job_scope_names_the_s3_endpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A job scope keeps the S3 endpoint it was opened through, the same for an
    opened database and for a saved locator (CodeRabbit on PR 733); the feedback
    checks then compare the location alone (CodeRabbit on PR 735)."""
    from orcapod.pipeline.stored_source import (
        _database_job_scope,
        _located,
        _saved_job_scope,
    )

    for name in _ENDPOINT_VARIABLES:
        monkeypatch.delenv(name, raising=False)

    def scopes(endpoint: str | None) -> tuple[JobScope, JobScope | None]:
        options = {} if endpoint is None else {"AWS_ENDPOINT_URL": endpoint}
        database = DeltaTableDatabase("s3://bucket/root", storage_options=options)
        opened = _database_job_scope(database, ("job",)).resolved()
        saved = _saved_job_scope(_located(database), ("job",))
        return opened, None if saved is None else saved.resolved()

    store_a, store_b, default = (
        scopes("http://store-a.invalid"),
        scopes("http://store-b.invalid"),
        scopes(None),
    )
    for opened, saved in (store_a, store_b, default):
        assert opened == saved
    assert len({store_a[0], store_b[0], default[0]}) == 3


@pytest.mark.parametrize(
    "options",
    [
        {
            "endpoint": "http://store-a.invalid",
            "AWS_ENDPOINT_URL": "http://store-b.invalid",
        },
        {
            "endpoint_url": "http://store-a.invalid",
            "aws_endpoint": "http://store-b.invalid",
        },
        {
            "aws_endpoint_url_s3": "http://store-a.invalid",
            "AWS_ENDPOINT_URL_S3": "http://store-b.invalid",
        },
    ],
    ids=["endpoint-vs-url", "endpoint-url-vs-endpoint", "s3-key-cases"],
)
def test_conflicting_s3_endpoint_options_are_refused(
    options: dict[str, str],
) -> None:
    """Two spellings of one endpoint setting with different values are refused when
    the database is built, before any read: deltalake keeps one of them in no
    fixed order (CodeRabbit on PR 735). Nothing here connects."""
    with pytest.raises(ValueError, match="S3 endpoint") as error:
        _ = DeltaTableDatabase("s3://bucket/root", storage_options=options)
    assert "store-a" not in str(error.value)
    assert "store-b" not in str(error.value)


def test_equal_s3_endpoint_aliases_and_the_s3_setting_are_accepted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Aliases with one value are one setting; the S3-specific setting still wins
    over a different generic one."""
    for name in _ENDPOINT_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    same = DeltaTableDatabase(
        "s3://bucket/root",
        storage_options={
            "endpoint": "http://store-a.invalid/",
            "AWS_ENDPOINT_URL": "http://store-a.invalid",
        },
    )
    assert same.s3_endpoint == "http://store-a.invalid"
    s3 = DeltaTableDatabase(
        "s3://bucket/root",
        storage_options={
            "aws_endpoint_url_s3": "http://store-s3.invalid",
            "endpoint": "http://store-a.invalid",
        },
    )
    assert s3.s3_endpoint == "http://store-s3.invalid"


_SECRET = "synthetic-endpoint-secret"
_SECRET_URL = f"https://user:{_SECRET}@store.invalid"


def _dependency(scope: JobScope) -> dict[str, object]:
    return {
        "scope": scope.location,
        "endpoint": scope.endpoint,
        "node": "double",
        "via": [],
        "slot": None,
    }


def _locator_with(*scopes: JobScope) -> dict[str, Any]:
    return {
        "database": {"type": "delta_table", "root_uri": "/data/root", "base_path": []},
        "job_name": ["job"],
        "node": {},
        "binding_dependencies": [_dependency(scope) for scope in scopes],
    }


def _resave(locator: dict[str, Any]) -> dict[str, Any] | None:
    from orcapod.pipeline.stored_source import stored_node_config_for_resave

    with patch(
        "orcapod.pipeline.stored_source._require_descriptor_fields", lambda _: None
    ):
        return stored_node_config_for_resave(locator)


@pytest.mark.parametrize(
    "endpoint",
    [_SECRET_URL, f"https://store.invalid/?token={_SECRET}"],
    ids=["userinfo", "query"],
)
def test_ancestry_on_a_credential_bearing_endpoint_refuses_the_save(
    monkeypatch: pytest.MonkeyPatch, endpoint: str
) -> None:
    """An ancestor whose S3 endpoint carries a login or a query still gives its
    scope (in memory, so the feedback check keeps it), and saving that record is
    refused with a message that never repeats the secret, never saved without it
    (CodeRabbit on PRs 735 and 733). The node's own locator on such a store is
    still omitted, as one on a credential-bearing root is."""
    from orcapod.pipeline.stored_source import (
        InvalidStoredNodeError,
        _located,
        stored_node_job_scope,
    )

    for name in _ENDPOINT_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    database = DeltaTableDatabase(
        "s3://bucket/root", storage_options={"AWS_ENDPOINT_URL": endpoint}
    )
    node = cast("FunctionJobNode", object())
    scope = stored_node_job_scope(node, database)
    assert scope is not None
    assert scope == JobScope("s3://bucket/root/", endpoint.rstrip("/"))
    with pytest.raises(InvalidStoredNodeError, match="cannot be saved") as error:
        _ = _resave(_locator_with(scope))
    assert _SECRET not in str(error.value)
    own = {"database": _located(database), "job_name": [], "node": {}}
    assert _resave(own) is None
    clean = DeltaTableDatabase(
        "s3://bucket/root",
        storage_options={"AWS_ENDPOINT_URL": "https://store.invalid"},
    )
    assert stored_node_job_scope(node, clean) == JobScope(
        "s3://bucket/root/", "https://store.invalid"
    )


@pytest.mark.parametrize(
    "scope",
    [
        JobScope("s3://bucket/root/job", _SECRET_URL),
        JobScope("s3://bucket/root/job", f"https://store.invalid/?token={_SECRET}"),
        JobScope(f"s3://user:{_SECRET}@bucket/root/job"),
        JobScope(f"s3://bucket/root/job?token={_SECRET}", "https://store.invalid"),
        JobScope("/data/root/job", _SECRET_URL),
    ],
    ids=[
        "endpoint-login",
        "endpoint-query",
        "root-login",
        "root-query",
        "local-with-login-endpoint",
    ],
)
def test_a_saved_scope_that_cannot_be_shared_is_refused_never_dropped(
    scope: JobScope,
) -> None:
    """A saved dependency whose location or endpoint carries a login or a query
    refuses the load and the save that hold it, never dropped silently: it is
    ancestry the feedback check needs (CodeRabbit on PRs 735 and 733)."""
    from orcapod.pipeline.stored_source import (
        InvalidStoredNodeError,
        _binding_dependencies,
    )

    config = _locator_with(JobScope("/data/root/job"), scope)
    with pytest.raises(InvalidStoredNodeError, match="cannot be saved") as read:
        _ = _binding_dependencies(config)
    with pytest.raises(InvalidStoredNodeError, match="cannot be saved") as saved:
        _ = _resave(config)
    for error in (read, saved):
        assert _SECRET not in str(error.value)


def test_a_saved_scope_keeps_its_location_and_endpoint_apart(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A location and its S3 endpoint are two fields of the saved record, so no
    text in either is read as the other: an S3 root or a local path holding any
    text (here the words " at ", which once separated them) round-trips with or
    without an endpoint (CodeRabbit on PRs 733 and 735)."""
    from orcapod.pipeline.stored_source import (
        _binding_dependencies,
        stored_node_job_scope,
    )

    for name in _ENDPOINT_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    database = DeltaTableDatabase(
        "s3://bucket/work at home",
        storage_options={"AWS_ENDPOINT_URL": "https://store.invalid"},
    )
    opened = stored_node_job_scope(cast("FunctionJobNode", object()), database)
    assert opened is not None
    assert opened == JobScope("s3://bucket/work at home/", "https://store.invalid")
    kept = [
        opened,
        JobScope("s3://bucket/a at https://b.invalid/job", "https://store.invalid"),
        JobScope("s3://bucket/root/job"),
        JobScope("/tmp/work at home/results at noon/job"),
        JobScope("/data/root/job at https://store.invalid"),
    ]
    config = _locator_with(*kept)
    assert [dependency.scope for dependency in _binding_dependencies(config)] == kept
    resaved = _resave(config)
    assert resaved is not None
    assert [
        JobScope(entry["scope"], entry["endpoint"])
        for entry in resaved["binding_dependencies"]
    ] == kept


def test_the_feedback_check_matches_a_location_on_any_endpoint() -> None:
    """The feedback check compares locations only: endpoint names alone cannot
    prove two stores apart (two names can serve one bucket), so a recorded scope
    at the receiving job's location is its ancestry whatever endpoint either
    names, and the loop is refused (CodeRabbit on PR 735); ``s3a://`` and
    ``s3://`` name one store, in either direction (CodeRabbit on PR 733)."""
    from unittest.mock import MagicMock

    from orcapod.core.sources.derived_source import DerivedSource
    from orcapod.pipeline import source_consistency
    from orcapod.pipeline.stored_source import StoredBindingDependency

    location = "s3://bucket/root/job"
    receiving = JobScope(location, "https://store-a.invalid")

    def matched(recorded: JobScope) -> StoredBindingDependency | None:
        stream = MagicMock(spec=DerivedSource)
        stream.stored_binding_dependencies = (
            StoredBindingDependency(recorded, "double", ()),
        )
        with patch(
            "orcapod.pipeline.stored_source.stored_job_scopes",
            lambda _: {receiving},
        ):
            return source_consistency._saved_dependency(  # pyright: ignore[reportPrivateUsage]
                stream, cast("PipelineJob", object()), None
            )

    assert matched(JobScope(location)) is not None
    assert matched(JobScope(location + "/", "https://store-a.invalid")) is not None
    assert matched(JobScope(location, "https://store-b.invalid")) is not None
    assert matched(JobScope("s3a://bucket/root/job")) is not None
    receiving = JobScope("s3a://bucket/root/job/", "https://store-a.invalid")
    assert matched(JobScope(location)) is not None
    receiving = JobScope(location, "https://store-a.invalid")
    assert matched(JobScope("s3://bucket/other/job", "https://store-a.invalid")) is None


def test_a_restored_node_is_owned_at_its_location_on_any_endpoint() -> None:
    """The ownership check compares locations only, as the feedback check does: a
    stored result read through one endpoint name is the receiving job's own
    computation when the job stores the same node at the same location through
    another name (CodeRabbit on PR 735)."""
    from unittest.mock import MagicMock

    from orcapod.pipeline import stored_source

    location = "s3://bucket/root/job"
    run, pipeline = MagicMock(), MagicMock()
    restored = MagicMock(spec=FunctionJobNode)
    restored.node_uri = ("double",)
    restored.content_hash.return_value = run
    restored.pipeline_hash.return_value = pipeline
    own = MagicMock(spec=FunctionJobNode)
    own.node_uri = ("double",)
    own._stored_run_content_hash = run
    job = cast("PipelineJob", MagicMock(spec=PipelineJob))

    def owned(restored_endpoint: str, own_scope: JobScope) -> bool:
        with (
            patch.object(
                stored_source,
                "stored_node_job_scope",
                lambda _: JobScope(location, restored_endpoint),
            ),
            patch.object(
                stored_source, "_stored_job_nodes", lambda _: [(own, own_scope)]
            ),
            patch.object(
                stored_source,
                "_stored_view_pipeline_hash",
                lambda _: pipeline.to_string(),
            ),
        ):
            return stored_source.job_owns_stored_node(job, restored)

    assert owned(
        "https://store-a.invalid", JobScope(location, "https://store-a.invalid")
    )
    assert owned(
        "https://store-b.invalid", JobScope(location, "https://store-a.invalid")
    )
    assert owned("https://store-a.invalid", JobScope("s3a://bucket/root/job/"))
    assert not owned(
        "https://store-a.invalid",
        JobScope("s3://bucket/other/job", "https://store-a.invalid"),
    )


def test_stored_locator_saves_the_s3_endpoint_but_no_credential(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The saved locator names the producer's endpoint (its store's identity) and
    drops its credentials."""
    from orcapod.pipeline.stored_source import _located, stored_node_config_for_resave

    for name in _ENDPOINT_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    database = DeltaTableDatabase(
        "s3://bucket/root",
        storage_options={
            "AWS_ENDPOINT_URL": "http://store-a.invalid/",
            "AWS_SECRET_ACCESS_KEY": "synthetic-secret",
        },
        create_base_path=False,
    )
    config = _located(database)
    assert config["endpoint"] == "http://store-a.invalid"

    upstream = _write_upstream(tmp_path, False)
    locator = upstream.double.stored_source().to_config()["stored_node"]
    locator["database"] = config
    clean = stored_node_config_for_resave(locator)
    assert clean is not None
    assert clean["database"] == {**_S3_LOCATOR, "endpoint": "http://store-a.invalid"}
    assert "synthetic-secret" not in json.dumps(clean)
    locator["database"]["endpoint"] = "http://user:pw@store-a.invalid"
    assert stored_node_config_for_resave(locator) is None


if __name__ == "__main__":
    root = Path(sys.argv[1])
    reverse = bool(int(sys.argv[3]))
    if sys.argv[2] == "reader":
        _read_downstream(root, reverse)
    elif sys.argv[2] == "downstream":
        _write_downstream(root, reverse)
    else:
        _write_upstream(root, reverse, add_row=sys.argv[2] == "additional_rows")
