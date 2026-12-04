"""Publish saved jobs and retrieve their stored results through a fresh repository."""

from __future__ import annotations

import importlib
import subprocess
import sys
from collections.abc import Callable, Iterator
from contextlib import ExitStack
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import patch

import pytest

from orcapod import PipelineJob, PipelineRepository, function_pod
from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    InMemoryArrowDatabase,
    SpiralDBConnector,
    SQLiteConnector,
)
from orcapod.pipeline.repository import PIPELINE_SIG_HASH_LABEL
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.sources import DictSource
from tests.test_databases import fake_spiral_sdk


@function_pod(output_keys="total")
def add(x: int, y: int) -> int:
    return x + y


def _run_job(
    name: str | tuple[str, ...],
    database: ArrowDatabaseProtocol,
    value: int,
    *,
    label: str = "total",
    source_id: str | None = None,
) -> PipelineJob:
    source = DictSource(
        data=[
            {"group": "a", "trial": 1, "x": value, "y": 1},
            {"group": "a", "trial": 2, "x": value, "y": 2},
        ],
        tag_columns=["group", "trial"],
        tag_only_columns=True,
        source_id=source_id or f"measurements_{value}",
    )
    job = PipelineJob(name=name, database=database)
    with job:
        _ = add.pod(source, label=label)
    job.run()
    return job


def _totals(job: PipelineJob) -> list[int]:
    table = job.nodes["total"].as_source().as_table().sort_by("trial")
    return cast(list[int], table["total"].to_pylist())


@pytest.fixture(params=("memory", "delta", "sqlite", "spiral"))
def open_repository_database(
    request: pytest.FixtureRequest, tmp_path: Path
) -> Iterator[Callable[[], ArrowDatabaseProtocol]]:
    with ExitStack() as cleanup:
        if request.param == "memory":
            memory = InMemoryArrowDatabase()
            yield lambda: memory.at()
        elif request.param == "delta":
            yield lambda: DeltaTableDatabase(str(tmp_path / "delta"))
        elif request.param == "sqlite":

            def open_sqlite() -> ConnectorArrowDatabase:
                connector = SQLiteConnector(str(tmp_path / "pipelines.sqlite"))
                cleanup.callback(connector.close)
                return ConnectorArrowDatabase(connector)

            yield open_sqlite
        else:
            cleanup.enter_context(fake_spiral_sdk.install(tmp_path / "spiral"))

            def open_spiral() -> ConnectorArrowDatabase:
                connector = SpiralDBConnector("p", "pipelines", writable=True)
                cleanup.callback(connector.close)
                return ConnectorArrowDatabase(connector)

            yield open_spiral


@pytest.mark.parametrize("reverse", [False, True], ids=["forward", "reverse"])
def test_publish_list_and_load_from_a_fresh_repository(
    open_repository_database: Callable[[], ArrowDatabaseProtocol],
    tmp_path: Path,
    reverse: bool,
) -> None:
    results = InMemoryArrowDatabase()
    first = _run_job("sales.daily", results, 10)
    second = _run_job(("sales", "daily"), results, 20)
    update = _run_job(first.name, results, 30)
    saved_path = tmp_path / "saved.json"
    update.save(saved_path)
    expected_text = saved_path.read_bytes()
    store = open_repository_database()
    repository = PipelineRepository(store)
    assert repository.list_pipelines() == []

    initial_jobs = (second, first) if reverse else (first, second)
    published = {job.name: repository.publish(job) for job in initial_jobs}
    newest = repository.publish(update, description="Revised measurements")
    assert all(entry.version == 1 for entry in published.values())
    assert newest.version == 2
    assert newest.published_at.utcoffset() == timedelta(0)
    assert newest.job_hash.startswith(f"{PIPELINE_SIG_HASH_LABEL}:")
    assert newest.function_nodes == ("total",)
    assert newest.publisher is None
    assert newest.description == "Revised measurements"

    reader_store = open_repository_database()
    reader = PipelineRepository(reader_store)
    assert reader.list_pipelines() == [published[second.name], newest]
    assert reader.list_pipelines(prefix="sales") == [published[second.name]]
    assert reader.list_pipelines(prefix=("sales", "daily")) == [published[second.name]]
    assert reader.list_pipelines(prefix="sale") == []
    assert reader.list_pipelines(prefix="sales.daily") == [newest]
    assert reader.list_versions("sales.daily") == [published[first.name], newest]
    assert reader.list_versions(second.name) == [published[second.name]]
    assert _totals(reader.load(first.name, results)) == [31, 32]
    assert _totals(reader.load("sales.daily", results, version=1)) == [11, 12]
    assert _totals(reader.load(second.name, results)) == [21, 22]

    update.save(saved_path)
    stored = reader_store.get_all_records(("_pipeline_repository", "prdb_v1"))
    assert stored is not None
    latest_text = stored.filter(stored["version"].to_numpy() == 2)["saved_job"][0]
    assert (
        latest_text.as_py().encode("utf-8") == saved_path.read_bytes() == expected_text
    )
    assert _totals(PipelineJob.load(saved_path, results)) == [31, 32]

    assert reader.list_versions("missing") == []
    with pytest.raises(KeyError, match="missing"):
        reader.load("missing")
    with pytest.raises(KeyError, match="version 3"):
        reader.load(first.name, version=3)
    with pytest.raises(ValueError, match="positive integer"):
        reader.load(first.name, version=0)
    loaded = reader.load(first.name, results)
    with pytest.raises(RuntimeError, match="load_only=True"):
        loaded.run()
    loaded.bind(sources=update.sources)
    loaded.run(load_only=True)
    assert loaded.nodes["total"].as_table().sort_by("trial")["total"].to_pylist() == [
        31,
        32,
    ]


def test_identical_latest_job_keeps_publication_and_reverting_appends() -> None:
    results = InMemoryArrowDatabase()
    store = InMemoryArrowDatabase()
    repository = PipelineRepository(store)
    original = _run_job("daily", results, 10, source_id="input")
    equivalent = _run_job(original.name, results, 10, source_id="input")
    first = repository.publish(original, description="First publication")
    with (
        patch.object(store, "add_records", wraps=store.add_records) as add_records,
        patch.object(store, "flush_batch", wraps=store.flush_batch) as flush_batch,
        patch.object(store, "flush", wraps=store.flush) as flush,
    ):
        assert repository.publish(equivalent, description="New description") == first
        add_records.assert_not_called()
        flush_batch.assert_not_called()
        flush.assert_not_called()

    changed_input = _run_job(original.name, results, 20, source_id="other_input")
    changed_label = _run_job(
        original.name, results, 10, label="renamed", source_id="input"
    )
    changed_database = _run_job(
        original.name, results.at("other"), 10, source_id="input"
    )
    changes = tuple(
        repository.publish(job)
        for job in (changed_input, changed_label, changed_database)
    )
    assert changes[1].function_nodes == ("renamed",)
    assert len({entry.job_hash for entry in (first, *changes)}) == 4
    reverted = repository.publish(original)
    assert reverted.job_hash == first.job_hash
    assert reverted.version == 5
    assert repository.list_versions("daily") == [first, *changes, reverted]


def test_retry_publication_after_a_failed_commit() -> None:
    store = InMemoryArrowDatabase()
    repository = PipelineRepository(store)
    job = _run_job("daily", InMemoryArrowDatabase(), 10)
    with (
        patch.object(store, "flush_batch", side_effect=OSError("commit failed")),
        pytest.raises(OSError, match="commit failed"),
    ):
        repository.publish(job)
    with patch.object(store, "flush_batch", wraps=store.flush_batch) as flush_batch:
        publication = PipelineRepository(store).publish(job)
        flush_batch.assert_called_once()
    assert publication.version == 1
    assert repository.list_versions(job.name) == [publication]


@pytest.mark.parametrize("name", ["", (), ("sales", "")])
def test_refuse_unnamed_jobs(name: str | tuple[str, ...]) -> None:
    repository = PipelineRepository(InMemoryArrowDatabase())
    with pytest.raises(ValueError, match="non-empty"):
        repository.publish(PipelineJob(name=name))
    assert repository.list_pipelines() == []


def test_spiral_repository_reads_do_not_write(tmp_path: Path) -> None:
    with fake_spiral_sdk.install(tmp_path):
        results = InMemoryArrowDatabase()
        writer = SpiralDBConnector("p", "published", writable=True)
        job = _run_job("daily", results, 10)
        publication = PipelineRepository(ConnectorArrowDatabase(writer)).publish(job)
        writer.close()

        mutators = (
            (ConnectorArrowDatabase, "flush"),
            (ConnectorArrowDatabase, "flush_batch"),
            (fake_spiral_sdk.FakeProject, "create_keyed_table"),
            (fake_spiral_sdk.FakeKeyedTable, "set_metadata"),
            (fake_spiral_sdk.FakeKeyedTable, "append"),
            (fake_spiral_sdk.FakeKeyedTable, "writer"),
            (fake_spiral_sdk.FakeWriter, "append"),
            (fake_spiral_sdk.FakeWriter, "finish"),
            (fake_spiral_sdk.FakeWriter, "abort"),
        )
        with ExitStack() as cleanup:
            spies = [
                cleanup.enter_context(patch.object(owner, method, autospec=True))
                for owner, method in mutators
            ]
            connector = SpiralDBConnector("p", "published", writable=True)
            cleanup.callback(connector.close)
            database = ConnectorArrowDatabase(connector)
            repository = PipelineRepository(database)
            empty = PipelineRepository(database.at("empty"))
            assert empty.list_pipelines() == empty.list_versions(job.name) == []
            with pytest.raises(KeyError, match="daily"):
                empty.load(job.name, version=1)
            fake_spiral_sdk.scan_log.clear()
            fake_spiral_sdk.count_log.clear()
            assert repository.list_pipelines() == [publication]
            assert repository.list_versions(job.name) == [publication]
            assert not fake_spiral_sdk.scan_log
            assert len(fake_spiral_sdk.count_log) == 2
            assert all(
                scan.columns is not None
                and len(scan.columns) == 9
                and "saved_job" not in scan.columns
                for scan in fake_spiral_sdk.count_log
            )
            assert _totals(repository.load(job.name, results)) == [11, 12]
            for spy in spies:
                spy.assert_not_called()


def test_spiral_repository_records_authenticated_publisher(tmp_path: Path) -> None:
    principal = SimpleNamespace(
        type="workload", workload=SimpleNamespace(workload_id="work_example")
    )
    with (
        fake_spiral_sdk.install(tmp_path),
        patch.object(
            fake_spiral_sdk.FakeClient, "authorization", create=True
        ) as authorization,
        SpiralDBConnector("p", "pipelines", writable=True) as connector,
    ):
        authorization.read_caller.return_value = SimpleNamespace(principal=principal)
        repository = PipelineRepository(ConnectorArrowDatabase(connector))
        job = _run_job("daily", InMemoryArrowDatabase(), 10)
        entry = repository.publish(job)
        assert entry.publisher == "workload:work_example"
        assert repository.publish(job) == entry
        assert repository.list_pipelines() == [entry]
        authorization.read_caller.assert_called_once_with()


def test_read_published_results_without_function_module(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module_path = tmp_path / "repository_example_pods.py"
    module_path.write_text(
        """\
from orcapod import function_pod

@function_pod(output_keys="total")
def add(x: int, y: int) -> int:
    return x + y

@function_pod(output_keys="double")
def double(total: int) -> int:
    return 2 * total
""",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    pods = importlib.import_module(module_path.stem)
    path = tmp_path / "database"
    database = DeltaTableDatabase(path)
    job = PipelineJob(name=("measurements", "daily"), database=database)
    with job:
        source = DictSource(
            data=[
                {"group": "a", "trial": 1, "x": 3, "y": 5},
                {"group": "a", "trial": 2, "x": 2, "y": 4},
            ],
            tag_columns=["group", "trial"],
            tag_only_columns=True,
            source_id="measurements",
        )
        added = pods.add.pod(source, label="total")
        _ = pods.double.pod(added, label="double")
    job.run()
    PipelineRepository(database).publish(job)
    module_path.unlink()

    _ = subprocess.run(
        [
            sys.executable,
            "-c",
            """\
import importlib.util
import sys

from orcapod import PipelineRepository
from orcapod.databases import DeltaTableDatabase

assert importlib.util.find_spec(sys.argv[2]) is None
repository = PipelineRepository(DeltaTableDatabase(sys.argv[1], create_base_path=False))
job = repository.load(("measurements", "daily"))
for label, expected in {"total": [8, 6], "double": [16, 12]}.items():
    rows = job.nodes[label].as_source().as_table().sort_by("trial")
    assert rows[label].to_pylist() == expected
""",
            str(path),
            module_path.stem,
        ],
        check=True,
    )
