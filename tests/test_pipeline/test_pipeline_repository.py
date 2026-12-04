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

from orcapod import (
    PipelineJob,
    PipelinePublication,
    PipelinePublicationConflictError,
    PipelineRepository,
    function_pod,
)
from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    InMemoryArrowDatabase,
    SpiralDBConnector,
    SQLiteConnector,
)
from orcapod.pipeline.repository import PIPELINE_JSON_HASH_LABEL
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
    assert newest.job_hash.startswith(f"{PIPELINE_JSON_HASH_LABEL}:")
    assert newest.function_nodes == ("total",)
    assert newest.author is None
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
    assert _totals(reader.load(first.name, database=results)) == [31, 32]
    assert _totals(reader.load("sales.daily", ver=1, database=results)) == [11, 12]
    assert _totals(reader.load(second.name, database=results)) == [21, 22]

    update.save(saved_path)
    stored = reader_store.get_all_records(("_pipeline_repository", "prdb_v1"))
    assert stored is not None
    latest_text = stored.filter(stored["version"].to_numpy() == 2)["saved_job"][0]
    assert (
        latest_text.as_py().encode("utf-8") == saved_path.read_bytes() == expected_text
    )
    assert _totals(PipelineJob.load(saved_path, database=results)) == [31, 32]

    assert reader.list_versions("missing") == []
    with pytest.raises(KeyError, match="missing"):
        reader.load("missing")
    with pytest.raises(KeyError, match="version 3"):
        reader.load(first.name, ver=3)
    with pytest.raises(ValueError, match="positive integer"):
        reader.load(first.name, ver=0)
    loaded = reader.load(first.name, database=results)
    with pytest.raises(RuntimeError, match="load_only=True"):
        loaded.run()
    loaded.bind(sources=update.sources)
    loaded.run(load_only=True)
    assert loaded.nodes["total"].as_table().sort_by("trial")["total"].to_pylist() == [
        31,
        32,
    ]


def test_publish_under_multiple_names_preserves_job_name_and_saved_text(
    open_repository_database: Callable[[], ArrowDatabaseProtocol], tmp_path: Path
) -> None:
    results = InMemoryArrowDatabase()
    job = _run_job("original", results, 10)
    path = tmp_path / "job.json"
    job.save(path)
    store = open_repository_database()
    repository = PipelineRepository(store)
    default = repository.publish(job)
    flat = repository.publish(job, "reports", "Example author", "An alias")
    weekly = repository.publish(job, ("reports", "weekly"))
    daily = repository.publish(job, ("reports", "daily"))
    assert default.name == ("original",)
    assert flat.author == "Example author"
    assert flat.description == "An alias"
    assert default.author is None
    assert repository.publish(job, ("reports",), author="Ignored on repeat") == flat
    assert {entry.version for entry in (default, flat, weekly, daily)} == {1}
    assert {entry.job_hash for entry in (default, flat, weekly, daily)} == {
        default.job_hash
    }
    reader = PipelineRepository(open_repository_database())
    assert reader.list_pipelines(prefix="reports") == [flat, daily, weekly]
    assert reader.list_pipelines(prefix=("reports", "weekly")) == [weekly]
    for name in ("reports", ("reports", "daily"), ("reports", "weekly")):
        loaded = reader.load(name, database=results)
        assert isinstance(loaded, PipelineJob)
        assert loaded.name == job.name
        assert _totals(loaded) == [11, 12]
    stored = store.get_all_records(("_pipeline_repository", "prdb_v1"))
    assert stored is not None
    assert stored["saved_job"].to_pylist() == [path.read_text()] * 4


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


@pytest.mark.parametrize("overlap_at_flush", [False, True], ids=["add", "flush"])
def test_overlapping_publications_of_one_name(
    open_repository_database: Callable[[], ArrowDatabaseProtocol],
    overlap_at_flush: bool,
) -> None:
    _check_overlapping_publications(
        open_repository_database, overlap_at_flush=overlap_at_flush
    )


def _check_overlapping_publications(
    open_repository_database: Callable[[], ArrowDatabaseProtocol],
    *,
    overlap_at_flush: bool,
) -> None:
    results = InMemoryArrowDatabase()
    first = PipelineRepository(open_repository_database())
    second_database = open_repository_database()
    second = PipelineRepository(second_database)
    original = first.publish(_run_job("daily", results, 10))
    unrelated = first.publish(_run_job("weekly", results, 20))
    first_update = _run_job("daily", results, 30)
    second_update = _run_job("daily", results, 40)
    read_latest = second._latest
    flush_batch = second_database.flush_batch
    shared_queue = isinstance(second_database, InMemoryArrowDatabase)
    winner: PipelinePublication | None = None

    def read_before_first_write(
        name: tuple[str, ...], *, committed_only: bool
    ) -> PipelinePublication | None:
        nonlocal winner
        latest = read_latest(name, committed_only=committed_only)
        assert latest == original
        if not overlap_at_flush:
            winner = first.publish(first_update)
        return latest

    def flush_after_first_write(path: tuple[str, ...]) -> None:
        nonlocal winner
        if overlap_at_flush:
            with patch.object(first, "_latest", return_value=original):
                if shared_queue:
                    with pytest.raises(
                        ValueError, match="already exist in the pending"
                    ):
                        _ = first.publish(first_update)
                else:
                    winner = first.publish(first_update)
        flush_batch(path)

    with (
        patch.object(second, "_latest", side_effect=read_before_first_write),
        patch.object(
            second_database, "flush_batch", side_effect=flush_after_first_write
        ),
    ):
        if not overlap_at_flush:
            with pytest.raises(ValueError, match="already exist in the stored"):
                _ = second.publish(second_update)
        elif shared_queue:
            winner = second.publish(second_update)
        else:
            with pytest.raises(
                PipelinePublicationConflictError,
                match=r"daily.*version 2.*another publisher",
            ):
                _ = second.publish(second_update)

    assert winner is not None and winner.version == 2
    reader = PipelineRepository(open_repository_database())
    assert reader.list_versions("daily") == [original, winner]
    assert reader.list_versions("weekly") == [unrelated]
    assert _totals(reader.load("daily", 1, database=results)) == [11, 12]
    assert _totals(reader.load("daily", database=results)) == (
        [41, 42] if overlap_at_flush and shared_queue else [31, 32]
    )
    assert _totals(reader.load("weekly", database=results)) == [21, 22]


@pytest.mark.parametrize("same_text", [True, False], ids=["same-text", "changed-text"])
def test_overlapping_publications_with_matching_job_hash(
    tmp_path: Path, same_text: bool
) -> None:
    path = str(tmp_path / "pipelines.sqlite")
    with (
        SQLiteConnector(path) as first_connector,
        SQLiteConnector(path) as second_connector,
    ):
        results = InMemoryArrowDatabase()
        first = PipelineRepository(ConnectorArrowDatabase(first_connector))
        second_database = ConnectorArrowDatabase(second_connector)
        second = PipelineRepository(second_database)
        job = _run_job("daily", results, 10)
        original = first.publish(job)
        update = _run_job("daily", results, 20)
        flush_batch = second_database.flush_batch
        committed: list[PipelinePublication] = []

        def flush_after_first_write(path: tuple[str, ...]) -> None:
            committed.append(first.publish(update, author="first"))
            flush_batch(path)

        saved = update._saved_text()
        # JSON whitespace changes the saved bytes without affecting the canonical hash.
        candidate = saved if same_text else saved + "\n"
        with (
            patch.object(
                second_database, "flush_batch", side_effect=flush_after_first_write
            ),
            patch.object(update, "_saved_text", side_effect=[candidate, saved]),
        ):
            if same_text:
                assert second.publish(update, author="second") == committed[0]
            else:
                with pytest.raises(PipelinePublicationConflictError, match="version 2"):
                    _ = second.publish(update, author="second")
        assert committed[0].author == "first"
        assert first.list_versions("daily") == [original, *committed]


@pytest.mark.parametrize("has_version", [False, True], ids=["first", "update"])
def test_failed_flush_does_not_publish_pending_row(
    open_repository_database: Callable[[], ArrowDatabaseProtocol], has_version: bool
) -> None:
    store = open_repository_database()
    writer = PipelineRepository(store)
    results = InMemoryArrowDatabase()
    job = _run_job("daily", results, 20)
    previous = [writer.publish(_run_job("daily", results, 10))] if has_version else []
    version = len(previous) + 1
    with (
        patch.object(store, "flush_batch", side_effect=OSError("commit failed")),
        pytest.raises(OSError, match="commit failed"),
    ):
        _ = writer.publish(job, author="Original author")

    reader = PipelineRepository(open_repository_database())
    for repository in (writer, reader):
        assert repository.list_pipelines() == previous
        assert repository.list_versions(job.name) == previous
        with pytest.raises(KeyError, match=f"version {version}"):
            _ = repository.load(job.name, ver=version)
        if has_version:
            assert _totals(repository.load(job.name, database=results)) == [11, 12]
        else:
            with pytest.raises(KeyError, match="no publications"):
                _ = repository.load(job.name)

    with patch.object(store, "flush_batch", wraps=store.flush_batch) as flush_batch:
        publication = writer.publish(job, author="Retry author")
        flush_batch.assert_called_once()
    assert publication.version == version
    assert publication.author == "Original author"
    assert reader.list_pipelines() == [publication]
    assert reader.list_versions(job.name) == [*previous, publication]
    assert _totals(reader.load(job.name, ver=version, database=results)) == [21, 22]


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
                empty.load(job.name, ver=1)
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
            assert _totals(repository.load(job.name, database=results)) == [11, 12]
            for spy in spies:
                spy.assert_not_called()


def test_spiral_repository_records_authenticated_author(tmp_path: Path) -> None:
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
        assert entry.author == "workload:work_example"
        assert repository.publish(job) == entry
        explicit = repository.publish(job, name="other", author="Example author")
        assert explicit.author == "Example author"
        assert repository.list_pipelines() == [entry, explicit]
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
