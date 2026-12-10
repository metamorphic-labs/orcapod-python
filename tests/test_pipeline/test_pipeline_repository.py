"""Publish saved jobs and retrieve their stored results through a fresh repository."""

from __future__ import annotations

import importlib
import json
import logging
import sqlite3
import subprocess
import sys
from collections.abc import Callable, Iterator
from contextlib import ExitStack, closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest

from orcapod import (
    PipelineJob,
    PipelinePublication,
    PipelinePublicationConflictError,
    PipelineRepository,
    SourceNode,
    SourceOnlyPipelineJob,
    function_pod,
)
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    InMemoryArrowDatabase,
    SpiralDBKeyedConnector,
    SQLiteConnector,
)
from orcapod.databases.spiraldb_keyed import identity as spiral_identity
from orcapod.databases.spiraldb_keyed.identity import SpiralTableCollisionError
from orcapod.errors import SpiralDBWritePermissionError
from orcapod.operators import Join, SelectDataColumns
from orcapod.pipeline.repository import PIPELINE_IDENTITY_HASH_LABEL, _publication_hash
from orcapod.pipeline.serialization import LoadStatus, reuse_repository_database
from orcapod.protocols.core_protocols import StreamProtocol
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.sources import CSVSource, DictSource, SQLiteTableSource
from orcapod.types import CacheMode, Schema
from orcapod.utils.schema_utils import ReservedColumnNameError
from tests.test_databases import fake_spiral_sdk


@function_pod(output_keys="total")
def add(x: int, y: int) -> int:
    return x + y


@function_pod(output_keys="total")
def add_nullable(x: int | None, y: int | None) -> int:
    return (x or 0) + (y or 0)


def _run_job(
    name: str | tuple[str, ...],
    database: ArrowDatabaseProtocol,
    value: int,
    *,
    label: str = "total",
    source_id: str | None = None,
    reverse_layout: bool = False,
    run: bool = True,
    result_database: ArrowDatabaseProtocol | None = None,
) -> PipelineJob:
    rows = [
        {"group": "a", "trial": 1, "x": value, "y": 1},
        {"group": "a", "trial": 2, "x": value, "y": 2},
    ]
    tags = ["group", "trial"]
    if reverse_layout:
        rows = [dict(reversed(tuple(row.items()))) for row in rows]
        tags.reverse()
    source = DictSource(
        data=rows,
        tag_columns=tags,
        tag_only_columns=True,
        source_id=source_id or f"measurements_{value}",
    )
    job = PipelineJob(name=name, database=database, result_database=result_database)
    with job:
        _ = add.pod(source, label=label)
    if run:
        job.run()
    return job


def _totals(job: PipelineJob) -> list[int]:
    table = job.nodes["total"].stored_source().as_table().sort_by("trial")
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
                connector = SpiralDBKeyedConnector("p", "pipelines", writable=True)
                cleanup.callback(connector.close)
                return ConnectorArrowDatabase(connector)

            yield open_spiral


@pytest.mark.parametrize("reverse", [False, True], ids=["forward", "reverse"])
@pytest.mark.parametrize(
    "reverse_layout", [False, True], ids=["layout", "reversed-layout"]
)
def test_publish_list_and_load_from_a_fresh_repository(
    open_repository_database: Callable[[], ArrowDatabaseProtocol],
    tmp_path: Path,
    reverse: bool,
    reverse_layout: bool,
) -> None:
    results = InMemoryArrowDatabase()
    first = _run_job("sales.daily", results, 10, reverse_layout=reverse_layout)
    second = _run_job(("sales", "daily"), results, 20, reverse_layout=reverse_layout)
    update = _run_job(first.name, results, 30, reverse_layout=reverse_layout)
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
    assert newest.job_hash.startswith(f"{PIPELINE_IDENTITY_HASH_LABEL}:")
    assert newest.function_nodes == ("total",)
    assert newest.source_slots == ("measurements_30",)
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
    stored = reader_store.get_all_records(("_pipeline_repository", "prdb_v2"))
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
    assert not loaded.is_runnable("total")
    assert loaded.run().ran_nothing
    loaded.bind(sources=update.sources)
    assert loaded.is_runnable("total")
    assert loaded.run().nodes["total"].reused == 2
    assert loaded.nodes["total"].as_table().sort_by("trial")["total"].to_pylist() == [
        31,
        32,
    ]


def test_load_source_only_matches_file_loader_for_latest_and_pinned_versions(
    tmp_path: Path,
) -> None:
    database = InMemoryArrowDatabase()
    results = InMemoryArrowDatabase()
    first = _run_job("daily", database, 10, result_database=results)
    latest = _run_job("daily", database, 20, result_database=results)
    repository = PipelineRepository(InMemoryArrowDatabase())
    version_one = repository.publish(first, name=("reports", "daily"))
    version_two = repository.publish(latest, name=version_one.name)
    assert (version_one.version, version_two.version) == (1, 2)

    for version, job in ((None, latest), (version_one.version, first)):
        saved = tmp_path / "job.json"
        job.save(saved)
        file_view = PipelineJob.load(
            saved, database, result_database=results, read_only=True
        )
        view = repository.load(
            version_one.name,
            ver=version,
            read_only=True,
            database=database,
            result_database=results,
        )
        assert isinstance(view, SourceOnlyPipelineJob)
        assert view.name == file_view.name == job.name
        assert view.labels == file_view.labels
        assert view.unavailable == file_view.unavailable
        assert set(view.unavailable) == set(job.nodes) - {"total"}
        assert list(view.nodes) == list(file_view.nodes) == ["total"]
        for label, source in view.nodes.items():
            actual = source.as_table(all_info=True).sort_by("trial")
            expected = job.nodes[label].stored_source().as_table(all_info=True)
            assert actual.num_rows == expected.num_rows > 0
            assert actual.equals(expected.sort_by("trial"), check_metadata=True)


@pytest.mark.parametrize("read_only", [False, True])
@pytest.mark.parametrize(
    ("binding", "missing"),
    [
        ("same_dataset", None),
        ("same_result_dataset", None),
        ("other_dataset", "database"),
        ("other_result_dataset", "result_database"),
        ("other_table_root", "database"),
        ("missing_dataset", "database"),
    ],
)
def test_load_reuses_only_matching_connector_bindings(
    tmp_path: Path, read_only: bool, binding: str, missing: str | None
) -> None:
    with (
        fake_spiral_sdk.install(tmp_path),
        SpiralDBKeyedConnector("p", "pipelines", writable=True) as writer,
        SpiralDBKeyedConnector("p", "pipelines", writable=True) as reader,
        SpiralDBKeyedConnector("p", "other", writable=True) as other,
    ):
        common_database = ConnectorArrowDatabase(writer)
        other_database = ConnectorArrowDatabase(other)
        database = {
            "other_dataset": other_database,
            "other_table_root": common_database.at("other"),
        }.get(binding, common_database)
        result_database = {
            "same_result_dataset": common_database,
            "other_result_dataset": other_database,
        }.get(binding)
        job = _run_job("daily", database, 10, result_database=result_database)
        publisher = PipelineRepository(common_database)
        if binding == "missing_dataset":
            config = common_database.to_config()
            del config["connector"]["dataset"]
            with patch.object(common_database, "to_config", return_value=config):
                _ = publisher.publish(job)
        else:
            _ = publisher.publish(job)

        repository = PipelineRepository(ConnectorArrowDatabase(reader))
        if missing:
            with pytest.raises(
                ValueError, match="a database connector is not rebuilt from a saved job"
            ) as error:
                repository.load("daily", read_only=read_only)
            assert f"pass {missing}=" in str(error.value)
            if missing == "result_database":
                assert "pass database=" not in str(error.value)

        loaded = repository.load(
            "daily",
            read_only=read_only,
            database=database if missing == "database" else None,
            result_database=result_database if missing == "result_database" else None,
        )
        if isinstance(loaded, SourceOnlyPipelineJob):
            assert read_only
            table = loaded.nodes["total"].as_table().sort_by("trial")
            assert table["total"].to_pylist() == [11, 12]
        else:
            assert not read_only
            assert _totals(loaded) == [11, 12]

        if binding == "same_dataset":
            saved = tmp_path / "job.json"
            job.save(saved)
            with pytest.raises(ValueError, match="pass database="):
                PipelineJob.load(saved, read_only=read_only)


@pytest.mark.parametrize("difference", ["depth", "empty_overrides"])
def test_same_spiral_scope_loads_with_equivalent_settings(
    tmp_path: Path, difference: str
) -> None:
    with (
        fake_spiral_sdk.install(tmp_path),
        SpiralDBKeyedConnector("p", "d", writable=True) as writer,
        SpiralDBKeyedConnector(
            "p",
            "d",
            overrides={} if difference == "empty_overrides" else None,
            writable=True,
        ) as reader,
    ):
        write_db = ConnectorArrowDatabase(writer)
        _ = PipelineRepository(write_db).publish(_run_job("daily", write_db, 10))
        read_db = ConnectorArrowDatabase(
            reader,
            max_hierarchy_depth=20 if difference == "depth" else 10,
        )
        assert _totals(PipelineRepository(read_db).load("daily")) == [11, 12]


def test_spiral_identity_changes_are_refused(tmp_path: Path) -> None:
    with (
        fake_spiral_sdk.install(tmp_path),
        SpiralDBKeyedConnector("p", "d", writable=True) as reference,
        SpiralDBKeyedConnector("q", "d", writable=True) as other_project,
        SpiralDBKeyedConnector("p", "e", writable=True) as other_dataset,
        SpiralDBKeyedConnector("p", "d", writable=False) as other_layout,
        SpiralDBKeyedConnector(
            "p",
            "d",
            overrides={"server.url": "https://different.invalid"},
            writable=True,
        ) as other_endpoint,
    ):
        database = ConnectorArrowDatabase(reference)
        saved = database.to_config()
        for different in (
            ConnectorArrowDatabase(other_project),
            ConnectorArrowDatabase(other_dataset),
            ConnectorArrowDatabase(other_layout),
            ConnectorArrowDatabase(other_endpoint),
            database.at("different"),
        ):
            assert reuse_repository_database(saved, different) is None


def test_read_only_rejects_non_object_result_database(tmp_path: Path) -> None:
    database = InMemoryArrowDatabase()
    job = _run_job(
        "daily", database, 10, result_database=InMemoryArrowDatabase(), run=False
    )
    saved = tmp_path / "job.json"
    job.save(saved)
    document = json.loads(saved.read_text())
    document["bindings"]["result_database"] = ["malformed"]
    saved.write_text(json.dumps(document))

    with pytest.raises(ValueError, match=r"bindings\.result_database"):
        PipelineJob.load(saved, database, read_only=True)

    assert isinstance(
        PipelineJob.load(saved, database, result_database=database, read_only=True),
        SourceOnlyPipelineJob,
    )


@pytest.mark.parametrize("loader", ["file", "repository"])
@pytest.mark.parametrize("binding", ["database", "result_database"])
@pytest.mark.parametrize("read_only", [False, True])
def test_load_saved_delta_binding(
    tmp_path: Path,
    loader: str,
    binding: str,
    read_only: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    root = tmp_path / "results"
    delta = DeltaTableDatabase(root)
    separate = binding == "result_database"
    database = InMemoryArrowDatabase() if separate else delta
    job = _run_job(
        "daily",
        database,
        10,
        reverse_layout=separate,
        result_database=delta if separate else None,
    )
    saved = tmp_path / "job.json"
    job.save(saved)
    repository = PipelineRepository(InMemoryArrowDatabase())
    publication = repository.publish(job)

    def load(
        *,
        database_override: ArrowDatabaseProtocol | None = None,
        result_database: ArrowDatabaseProtocol | None = None,
    ) -> PipelineJob | SourceOnlyPipelineJob:
        given = database if separate else database_override
        if loader == "file":
            return PipelineJob.load(
                saved, given, result_database=result_database, read_only=read_only
            )
        return repository.load(
            publication.name,
            ver=publication.version,
            database=given,
            result_database=result_database,
            read_only=read_only,
        )

    if read_only and separate:
        with patch.object(
            DeltaTableDatabase, "from_config", wraps=DeltaTableDatabase.from_config
        ) as rebuild:
            loaded = load()
        rebuild.assert_not_called()
    else:
        loaded = load()
    if read_only:
        assert isinstance(loaded, SourceOnlyPipelineJob)
        if separate:
            assert "total" in loaded.unavailable
            loaded = load(result_database=delta)
            assert isinstance(loaded, SourceOnlyPipelineJob)
        assert loaded.nodes["total"].as_table().sort_by("trial")[
            "total"
        ].to_pylist() == [11, 12]
    else:
        assert isinstance(loaded, PipelineJob)
        assert _totals(loaded) == [11, 12]

    root.rename(tmp_path / "moved")
    caplog.clear()
    loaded = load()
    assert not root.exists()
    if read_only:
        assert isinstance(loaded, SourceOnlyPipelineJob)
        assert "total" in loaded.unavailable
        if separate:
            assert "bindings.result_database" not in caplog.text
    else:
        assert isinstance(loaded, PipelineJob)
        assert f"bindings.{binding}" in caplog.text
        assert "ValueError" in caplog.text
        assert loaded.nodes["total"].load_status is LoadStatus.UNAVAILABLE

    if not separate:
        # An explicit database can still be scoped after its directory is moved.
        load(database_override=delta)
        assert not root.exists()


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
    stored = store.get_all_records(("_pipeline_repository", "prdb_v2"))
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
    assert [entry.version for entry in changes] == [2, 3, 4]
    # A relabel or another database is a new version of the same identity.
    assert changes[0].job_hash != first.job_hash
    assert changes[1].job_hash == changes[2].job_hash == first.job_hash
    reverted = repository.publish(original)
    assert reverted.job_hash == first.job_hash
    assert reverted.version == 5
    assert repository.list_versions("daily") == [first, *changes, reverted]


def test_publishing_a_completed_job_keeps_its_pending_publication() -> None:
    store = InMemoryArrowDatabase()
    repository = PipelineRepository(store)
    job = _run_job("daily", InMemoryArrowDatabase(), 10, run=False)
    assert job._run_record()["status"] == "pending"
    pending = repository.publish(job)

    job.run()
    assert job._run_record()["status"] == "complete"
    with patch.object(store, "add_records", wraps=store.add_records) as add_records:
        assert repository.publish(job) == pending
        add_records.assert_not_called()
    assert repository.list_versions(job.name) == [pending]


def test_publication_ignores_saved_unbound_source_list() -> None:
    repository = PipelineRepository(InMemoryArrowDatabase())
    job = _run_job("daily", InMemoryArrowDatabase(), 10, run=False)
    original = repository.publish(job)
    document = json.loads(job._saved_text())
    document["run"]["unbound_sources"] = [next(iter(document["bindings"]["sources"]))]
    with patch.object(job, "_saved_text", return_value=json.dumps(document)):
        assert repository.publish(job) == original
    assert repository.list_versions(job.name) == [original]


@pytest.mark.parametrize("field", ["node_name", "label"])
def test_publication_listing_reads_a_slot_name_as_the_loader_does(field: str) -> None:
    """A saved source node that names its slot by ``node_name`` (or only by its
    label) is listed under the name a load gives it, never refused with a
    ``KeyError`` (CodeRabbit on PR 733)."""
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    job = PipelineJob("daily", database=database)
    with job:
        slot = SourceNode(
            name="measurements",
            tag_schema=Schema({}),
            data_schema=Schema({"x": int, "y": int}),
        )
        _ = add.pod(slot, label="total")
    document = json.loads(job._saved_text())
    for node in document["pipeline"]["nodes"].values():
        if node["node_type"] == "source":
            name = node["source_config"].pop("name")
            if field == "node_name":
                node["source_config"]["node_name"] = name
            else:
                node["label"] = name
    with patch.object(job, "_saved_text", return_value=json.dumps(document)):
        entry = repository.publish(job)

    assert entry.source_slots == ("measurements",)
    assert [listed.source_slots for listed in repository.list_pipelines()] == [
        ("measurements",)
    ]
    view = repository.load(entry.name, database=database, read_only=True)
    assert view.unavailable["measurements"] == "no source binding was saved"


@pytest.mark.parametrize("listing", ["pipelines", "versions"])
def test_a_listing_refusal_names_the_publication_whose_saved_job_fails(
    listing: str,
) -> None:
    """A saved job that fails source-slot decoding refuses the whole listing with
    the publication's name and version, never a partial list (CodeRabbit on PR
    733)."""
    from orcapod.pipeline import repository as repository_module

    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    for name in ("alpha", "beta"):
        _ = repository.publish(_run_job(name, InMemoryArrowDatabase(), 10, run=False))
    decode = repository_module._source_slots  # pyright: ignore[reportPrivateUsage]

    def failing(document: dict[str, Any]) -> tuple[str, ...]:
        if '"beta"' in json.dumps(document):
            raise KeyError("name")
        return decode(document)

    with (
        patch.object(repository_module, "_source_slots", failing),
        pytest.raises(RuntimeError, match=r"\('beta',\) at version 1") as error,
    ):
        if listing == "pipelines":
            _ = repository.list_pipelines()
        else:
            _ = repository.list_versions("beta")
    assert isinstance(error.value.__cause__, KeyError)


def test_a_listing_refusal_names_the_publication_whose_payload_read_fails() -> None:
    """A backend failure while reading a selected publication's payload refuses the
    listing with the publication's name and version, chaining the backend's error,
    never a partial list (CodeRabbit on PR 735)."""
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    for name in ("alpha", "beta"):
        _ = repository.publish(_run_job(name, InMemoryArrowDatabase(), 10, run=False))
    read = database.get_record_by_id
    backend = OSError("synthetic backend failure")

    def failing(path: Any, record_id: str, **kwargs: Any) -> Any:
        if record_id == repository._record_id(("beta",), 1):  # pyright: ignore[reportPrivateUsage]
            raise backend
        return read(path, record_id, **kwargs)

    with (
        patch.object(database, "get_record_by_id", failing),
        pytest.raises(RuntimeError, match=r"\('beta',\) at version 1") as error,
    ):
        _ = repository.list_pipelines()
    assert error.value.__cause__ is backend


def test_publication_lists_an_unbound_source_slot() -> None:
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    job = PipelineJob("daily", database=database)
    with job:
        slot = SourceNode(
            name="measurements",
            tag_schema=Schema({}),
            data_schema=Schema({"x": int, "y": int}),
        )
        _ = add.pod(slot, label="total")

    entry = repository.publish(job)
    assert entry.source_slots == ("measurements",)
    view = repository.load(entry.name, database=database, read_only=True)
    assert "measurements" not in view.nodes
    assert view.unavailable["measurements"] == "no source binding was saved"


@pytest.mark.parametrize("binding", ["database", "result_database"])
def test_publication_versions_track_database_locations(binding: str) -> None:
    repository = PipelineRepository(InMemoryArrowDatabase())
    database = InMemoryArrowDatabase()
    results = InMemoryArrowDatabase()
    original = _run_job("daily", database, 10, result_database=results)
    first = repository.publish(original)
    changed = _run_job(
        original.name,
        database.at("other") if binding == "database" else database,
        10,
        result_database=results.at("other")
        if binding == "result_database"
        else results,
    )
    assert (
        original._run_record()["node_job_content_hashes"]
        == changed._run_record()["node_job_content_hashes"]
    )
    second = repository.publish(changed)
    assert second.version == 2
    assert second.job_hash == first.job_hash


def test_publication_versions_track_saved_node_job_content_hashes() -> None:
    repository = PipelineRepository(InMemoryArrowDatabase())
    job = _run_job("daily", InMemoryArrowDatabase(), 10)
    first = repository.publish(job)
    document = json.loads(job._saved_text())
    assert document["run"]["node_job_content_hashes"]["total"] is not None
    document["run"]["node_job_content_hashes"]["total"] = None
    with patch.object(job, "_saved_text", return_value=json.dumps(document)):
        second = repository.publish(job)
    assert second.version == 2
    assert second.job_hash == first.job_hash


@pytest.mark.parametrize("reverse", [False, True], ids=["forward", "reverse"])
def test_publication_names_and_prefixes_preserve_component_order(reverse: bool) -> None:
    repository = PipelineRepository(InMemoryArrowDatabase())
    results = InMemoryArrowDatabase()
    job = _run_job("original", results, 10)
    names = [("reports", "daily", "counts"), ("daily", "reports", "counts")]
    for name in reversed(names) if reverse else names:
        assert repository.publish(job, name=name).version == 1
    for name in names:
        assert [entry.name for entry in repository.list_pipelines(prefix=name[:2])] == [
            name
        ]
        assert _totals(repository.load(name, 1, database=results)) == [11, 12]


@pytest.mark.parametrize("overlap_at_flush", [False, True], ids=["add", "flush"])
@pytest.mark.parametrize("same_job", [False, True], ids=["different-job", "same-job"])
def test_overlapping_publications_of_one_name(
    open_repository_database: Callable[[], ArrowDatabaseProtocol],
    overlap_at_flush: bool,
    same_job: bool,
) -> None:
    _check_overlapping_publications(
        open_repository_database, overlap_at_flush=overlap_at_flush, same_job=same_job
    )


def _check_overlapping_publications(
    open_repository_database: Callable[[], ArrowDatabaseProtocol],
    *,
    overlap_at_flush: bool,
    same_job: bool = False,
) -> None:
    results = InMemoryArrowDatabase()
    first = PipelineRepository(open_repository_database())
    second_database = open_repository_database()
    second = PipelineRepository(second_database)
    original = first.publish(_run_job("daily", results, 10))
    unrelated = first.publish(_run_job("weekly", results, 20))
    first_update = _run_job("daily", results, 30)
    second_update = first_update if same_job else _run_job("daily", results, 40)
    read_latest = second._latest
    original_row = read_latest(original.name)
    flush_batch = second_database.flush_batch
    shared_queue = isinstance(second_database, InMemoryArrowDatabase)
    winner: PipelinePublication | None = None

    def read_before_first_write(
        name: tuple[str, ...], *, for_publish: bool
    ) -> dict[str, object] | None:
        nonlocal winner
        latest = read_latest(name, for_publish=for_publish)
        assert latest == original_row
        if not overlap_at_flush:
            winner = first.publish(first_update, author="first")
        return latest

    def flush_after_first_write(path: tuple[str, ...]) -> None:
        nonlocal winner
        if overlap_at_flush:
            with patch.object(first, "_latest", return_value=original_row):
                if shared_queue:
                    with pytest.raises(
                        ValueError, match="already exist in the pending"
                    ):
                        _ = first.publish(first_update)
                else:
                    winner = first.publish(first_update, author="first")
        flush_batch(path)

    with (
        patch.object(
            first_update, "_saved_text", return_value=first_update._saved_text()
        ),
        patch.object(second, "_latest", side_effect=read_before_first_write),
        patch.object(
            second_database, "flush_batch", side_effect=flush_after_first_write
        ),
    ):
        if overlap_at_flush and shared_queue:
            winner = second.publish(second_update, author="second")
        elif same_job:
            published = second.publish(second_update, author="second")
            assert published == winner
        else:
            with pytest.raises(
                PipelinePublicationConflictError,
                match=r"daily.*version 2.*another publisher",
            ):
                _ = second.publish(second_update, author="second")

    assert winner is not None and winner.version == 2
    assert winner.author == ("second" if overlap_at_flush and shared_queue else "first")
    reader = PipelineRepository(open_repository_database())
    assert reader.list_versions("daily") == [original, winner]
    assert reader.list_versions("weekly") == [unrelated]
    assert _totals(reader.load("daily", 1, database=results)) == [11, 12]
    assert _totals(reader.load("daily", database=results)) == (
        [41, 42] if overlap_at_flush and shared_queue and not same_job else [31, 32]
    )
    assert _totals(reader.load("weekly", database=results)) == [21, 22]


@pytest.mark.parametrize("overlap_at_flush", [False, True], ids=["add", "flush"])
def test_overlapping_publications_ignore_run_identity(
    tmp_path: Path, overlap_at_flush: bool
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
        original = first.publish(_run_job("daily", results, 10))
        completed = _run_job("daily", results, 20)
        pending = _run_job("daily", results, 20, run=False)
        assert completed._run_record()["run_id"] is not None
        assert pending._run_record()["run_id"] is None
        read_latest = second._latest
        flush_batch = second_database.flush_batch
        committed: list[PipelinePublication] = []

        def read_before_first_write(
            name: tuple[str, ...], *, for_publish: bool
        ) -> dict[str, object] | None:
            latest = read_latest(name, for_publish=for_publish)
            assert latest is not None and latest["job_hash"] == original.job_hash
            committed.append(first.publish(completed, author="first"))
            return latest

        def flush_after_first_write(path: tuple[str, ...]) -> None:
            committed.append(first.publish(completed, author="first"))
            flush_batch(path)

        hook = (
            patch.object(
                second_database, "flush_batch", side_effect=flush_after_first_write
            )
            if overlap_at_flush
            else patch.object(second, "_latest", side_effect=read_before_first_write)
        )
        with hook:
            publication = second.publish(pending, author="second")

        assert committed == [publication]
        assert publication.version == 2
        assert publication.author == "first"
        assert second.publish(pending) == publication
        assert first.list_versions("daily") == [original, publication]


def test_publication_preserves_add_error_without_committed_record() -> None:
    store = InMemoryArrowDatabase()
    repository = PipelineRepository(store)
    results = InMemoryArrowDatabase()
    original = repository.publish(_run_job("daily", results, 10))
    candidate = _run_job("daily", results, 20)
    refusal = ValueError("invalid publication batch")

    with (
        patch.object(store, "add_records", side_effect=refusal),
        pytest.raises(ValueError) as caught,
    ):
        _ = repository.publish(candidate, author="first attempt")

    assert caught.value is refusal
    published = repository.publish(candidate, author="second attempt")
    assert published.author == "second attempt"
    assert repository.list_versions("daily") == [original, published]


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


def test_unrelated_publish_does_not_commit_failed_publication(
    open_repository_database: Callable[[], ArrowDatabaseProtocol],
) -> None:
    store = open_repository_database()
    repository = PipelineRepository(store)
    results = InMemoryArrowDatabase()
    alpha = _run_job(("reports", "alpha"), results, 10)
    beta = _run_job(("reports", "beta"), results, 20)
    original_time = datetime(2026, 1, 1, tzinfo=timezone.utc)
    original_text = alpha._saved_text()
    with (
        patch.object(store, "flush_batch", side_effect=OSError("commit failed")),
        patch("orcapod.pipeline.repository.datetime", wraps=datetime) as clock,
        patch.object(alpha, "_saved_text", return_value=original_text),
        pytest.raises(OSError, match="commit failed"),
    ):
        clock.now.return_value = original_time
        repository.publish(
            alpha, author="Original author", description="Original description"
        )

    assert repository.list_versions(alpha.name) == []
    published = repository.publish(beta)
    reader = PipelineRepository(open_repository_database())
    assert reader.list_versions(beta.name) == [published]
    assert _totals(reader.load(beta.name, 1, database=results)) == [21, 22]
    assert reader.list_versions(alpha.name) == []
    with pytest.raises(KeyError, match="version 1"):
        reader.load(alpha.name, 1, database=results)

    with patch.object(alpha, "_saved_text", return_value=original_text + "\n"):
        retried = repository.publish(alpha, author="Retry author")
    assert retried.version == 1
    assert retried.published_at == original_time
    assert retried.author == "Original author"
    assert retried.description == "Original description"
    assert reader.list_versions(alpha.name) == [retried]
    stored = reader._publication_rows(alpha.name, 1)
    assert stored is not None
    assert stored["saved_job"].to_pylist() == [original_text]


def test_publication_checks_committed_row_after_flush_raises() -> None:
    store = InMemoryArrowDatabase()
    repository = PipelineRepository(store)
    job = _run_job("daily", InMemoryArrowDatabase(), 10)
    flush = store.flush_batch

    def commit_then_raise(path: tuple[str, ...]) -> None:
        flush(path)
        raise OSError("commit acknowledgement lost")

    with patch.object(store, "flush_batch", side_effect=commit_then_raise):
        publication = repository.publish(job)
    assert repository.list_versions(job.name) == [publication]


@pytest.mark.parametrize(
    "retry_at_new_version", [False, True], ids=["original-version", "new-version"]
)
def test_retry_returns_committed_publication_after_a_newer_version(
    retry_at_new_version: bool,
) -> None:
    store = InMemoryArrowDatabase()
    writer = PipelineRepository(store)
    reader = PipelineRepository(store.at())
    results = InMemoryArrowDatabase()
    job = _run_job("daily", results, 10)
    if retry_at_new_version:
        with (
            patch.object(store, "flush_batch", side_effect=OSError("commit failed")),
            pytest.raises(OSError, match="commit failed"),
        ):
            _ = writer.publish(job, author="First author")
        _ = reader.publish(_run_job(job.name, results, 20))

    flush = store.flush_batch
    with ExitStack() as patches:

        def commit_then_fail_readback(path: tuple[str, ...]) -> None:
            flush(path)
            _ = patches.enter_context(
                patch.object(
                    store, "get_record_by_id", side_effect=OSError("readback failed")
                )
            )

        _ = patches.enter_context(
            patch.object(store, "flush_batch", side_effect=commit_then_fail_readback)
        )
        with pytest.raises(OSError, match="readback failed"):
            _ = writer.publish(job, author="First author")

    original = reader.list_versions(job.name)[-1]
    assert original.version == (2 if retry_at_new_version else 1)
    newer = reader.publish(_run_job(job.name, results, 30))
    original_text = job._saved_text()
    with patch.object(job, "_saved_text", return_value=original_text + "\n"):
        assert writer.publish(job, author="Retry author") == original
    assert original.author == "First author"
    assert reader.list_versions(job.name)[-2:] == [original, newer]
    assert _totals(reader.load(job.name, database=results)) == [31, 32]

    republished = writer.publish(job)
    assert republished.version == newer.version + 1
    assert _totals(reader.load(job.name, database=results)) == [11, 12]


def test_retry_recognizes_identical_race_winner_with_different_saved_run(
    tmp_path: Path,
) -> None:
    path = str(tmp_path / "pipelines.sqlite")
    with SQLiteConnector(path) as first, SQLiteConnector(path) as second:
        winner = PipelineRepository(ConnectorArrowDatabase(first))
        store = ConnectorArrowDatabase(second)
        loser = PipelineRepository(store)
        results = InMemoryArrowDatabase()
        initial = winner.publish(_run_job("daily", results, 10))
        completed = _run_job("daily", results, 20)
        pending = _run_job("daily", results, 20, run=False)
        flush = store.flush_batch
        saved: list[PipelinePublication] = []

        with ExitStack() as patches:

            def win_during_flush(key: tuple[str, ...]) -> None:
                saved.append(winner.publish(completed, author="winner"))
                flush(key)
                _ = patches.enter_context(
                    patch.object(
                        store,
                        "get_record_by_id",
                        side_effect=OSError("readback failed"),
                    )
                )

            _ = patches.enter_context(
                patch.object(store, "flush_batch", side_effect=win_during_flush)
            )
            with pytest.raises(OSError, match="readback failed"):
                _ = loser.publish(pending, author="loser")

        committed = saved[0]
        assert len(loser._retries) == 1
        pending_text = pending._saved_text()
        assert pending_text != completed._saved_text()
        assert _publication_hash(pending).to_string() == committed.job_hash
        newer = winner.publish(_run_job("daily", results, 30))

        assert loser.publish(pending) == committed
        assert loser._retries == {}
        assert winner.list_versions("daily") == [initial, committed, newer]

        republished = loser.publish(pending, author="new publisher")
        assert (republished.version, republished.author) == (4, "new publisher")
        assert winner.list_versions("daily") == [initial, committed, newer, republished]


def test_retry_recovers_winner_after_add_refusal_and_failed_readback(
    tmp_path: Path,
) -> None:
    path = str(tmp_path / "pipelines.sqlite")
    with SQLiteConnector(path) as first, SQLiteConnector(path) as second:
        winner = PipelineRepository(ConnectorArrowDatabase(first))
        store = ConnectorArrowDatabase(second)
        loser = PipelineRepository(store)
        results = InMemoryArrowDatabase()
        initial = winner.publish(_run_job("daily", results, 10))
        completed = _run_job("daily", results, 20)
        pending = _run_job("daily", results, 20, run=False)
        read_latest = loser._latest
        saved: list[PipelinePublication] = []

        def read_before_winner_commits(
            name: tuple[str, ...], *, for_publish: bool
        ) -> dict[str, object] | None:
            latest = read_latest(name, for_publish=for_publish)
            assert latest is not None and latest["job_hash"] == initial.job_hash
            saved.append(winner.publish(completed, author="winner"))
            return latest

        read_error = OSError("readback failed")
        with (
            patch.object(loser, "_latest", side_effect=read_before_winner_commits),
            patch.object(store, "get_record_by_id", side_effect=read_error),
            pytest.raises(ValueError) as refusal,
        ):
            _ = loser.publish(pending, author="loser")

        assert refusal.value.__cause__ is read_error
        committed = saved[0]
        newer = loser.publish(_run_job("daily", results, 30))
        assert loser.publish(pending) == committed
        assert not loser._refused_versions
        assert winner.list_versions("daily") == [initial, committed, newer]


@pytest.mark.parametrize("other_commits", [False, True], ids=["missing", "different"])
def test_retry_uses_fresh_inputs_after_refused_add(other_commits: bool) -> None:
    """Use fresh inputs when a refused version has no matching committed job."""
    store = InMemoryArrowDatabase()
    repository = PipelineRepository(store)
    results = InMemoryArrowDatabase()
    job = _run_job("daily", results, 20, run=False)
    refused_time = datetime(2026, 1, 1, tzinfo=timezone.utc)
    published_time = refused_time + timedelta(days=1)
    read_error = OSError("readback failed")
    with (
        patch("orcapod.pipeline.repository.datetime", wraps=datetime) as clock,
        patch.object(store, "add_records", side_effect=ValueError("add refused")),
        patch.object(store, "get_record_by_id", side_effect=read_error),
        pytest.raises(ValueError, match="add refused") as refusal,
    ):
        clock.now.return_value = refused_time
        _ = repository.publish(
            job, author="Refused author", description="Refused description"
        )
    assert refusal.value.__cause__ is read_error

    if other_commits:
        other = PipelineRepository(store.at())
        _ = other.publish(_run_job("daily", results, 30))
    job.run()
    with (
        patch("orcapod.pipeline.repository.datetime", wraps=datetime) as clock,
        patch.object(
            store,
            "get_publisher_identity",
            create=True,
            return_value="Current identity",
        ) as identity,
    ):
        clock.now.return_value = published_time
        publication = repository.publish(job, description="Current description")

    identity.assert_called_once_with()
    assert publication.version == (2 if other_commits else 1)
    assert publication.author == "Current identity"
    assert publication.description == "Current description"
    assert publication.published_at == published_time
    rows = repository._publication_rows(job.name, publication.version)
    assert rows is not None
    saved_run = json.loads(rows["saved_job"][0].as_py())["run"]
    assert saved_run["run_id"] == job._run_record()["run_id"]
    assert saved_run["status"] == "complete"


def test_other_job_clears_refused_retry_at_resolved_version(
    open_repository_database: Callable[[], ArrowDatabaseProtocol],
) -> None:
    """Retire verification when a different job commits at the attempted version."""
    store = open_repository_database()
    repository = PipelineRepository(store)
    results = InMemoryArrowDatabase()
    refused = _run_job("daily", results, 20)
    other = _run_job("daily", results, 30)

    with (
        patch.object(store, "add_records", side_effect=ValueError("refused")),
        patch.object(store, "get_record_by_id", side_effect=OSError("readback failed")),
        pytest.raises(ValueError, match="refused"),
    ):
        _ = repository.publish(
            refused, author="refused", description="refused description"
        )

    assert len(repository._refused_versions) == 1
    saved = repository.publish(
        other, author="different", description="different description"
    )
    assert (saved.version, saved.author, saved.description) == (
        1,
        "different",
        "different description",
    )
    assert repository.list_versions("daily") == [saved]
    assert not repository._refused_versions


@pytest.mark.parametrize("append", [False, True], ids=["no-op", "append"])
def test_latest_read_retires_obsolete_verification(
    open_repository_database: Callable[[], ArrowDatabaseProtocol], append: bool
) -> None:
    """Retire verification when publish reads a different job as latest."""
    store = open_repository_database()
    repository = PipelineRepository(store)
    other = PipelineRepository(open_repository_database())
    results = InMemoryArrowDatabase()
    refused = _run_job("daily", results, 20)
    different = _run_job("daily", results, 30)

    with (
        patch.object(store, "add_records", side_effect=ValueError("refused")),
        patch.object(store, "get_record_by_id", side_effect=OSError("readback failed")),
        pytest.raises(ValueError, match="refused"),
    ):
        _ = repository.publish(refused)
    assert len(repository._refused_versions) == 1

    committed = other.publish(different, author="winner")
    assert committed.version == 1
    if append:
        after = repository.publish(_run_job("daily", results, 40), author="later")
        assert (after.version, after.author) == (2, "later")
        assert repository.list_versions("daily") == [committed, after]
    else:
        assert repository.publish(different) == committed
    assert not repository._refused_versions


def test_publish_history_retires_obsolete_verification(
    open_repository_database: Callable[[], ArrowDatabaseProtocol],
) -> None:
    """Retire obsolete verification for an older version only during publish."""
    store = open_repository_database()
    repository = PipelineRepository(store)
    other = PipelineRepository(open_repository_database())
    results = InMemoryArrowDatabase()
    refused = _run_job("daily", results, 20)

    with (
        patch.object(store, "add_records", side_effect=ValueError("refused")),
        patch.object(store, "get_record_by_id", side_effect=OSError("readback failed")),
        pytest.raises(ValueError, match="refused"),
    ):
        _ = repository.publish(refused)
    assert len(repository._refused_versions) == 1

    first = other.publish(_run_job("daily", results, 30))
    job = _run_job("daily", results, 40)
    latest = other.publish(job)
    assert (first.version, latest.version) == (1, 2)
    assert repository.list_versions("daily") == [first, latest]
    assert _totals(repository.load("daily", database=results)) == [41, 42]
    assert len(repository._refused_versions) == 1

    with patch.object(
        repository, "_publications", wraps=repository._publications
    ) as reads:
        assert repository.publish(job) == latest
        reads.assert_called_once_with(("daily",))
    assert not repository._refused_versions


@pytest.mark.parametrize("remove_obsolete", [False, True], ids=["insert", "remove"])
def test_retry_retirement_tolerates_map_changes_during_sweep(
    remove_obsolete: bool,
) -> None:
    """Mutate retry state after the sweep starts comparing committed hashes."""
    repository = PipelineRepository(InMemoryArrowDatabase())
    name = ("daily",)
    obsolete = (name, "refused", "refused document")
    unrelated = (("weekly",), "other", "other document")
    repository._refused_versions[obsolete] = 1

    def read_committed_hash(version: int) -> tuple[str, str]:
        assert version == 1
        if remove_obsolete:
            del repository._refused_versions[obsolete]
        else:
            repository._refused_versions[unrelated] = 1
        return ("winner", "winner document")

    committed_hashes = MagicMock(spec=dict)
    committed_hashes.__contains__.return_value = True
    committed_hashes.__getitem__.side_effect = read_committed_hash
    repository._retire_refused_retries(name, committed_hashes)

    assert repository._refused_versions == ({} if remove_obsolete else {unrelated: 1})


@pytest.mark.parametrize(
    "scenario", ["same-version", "next-version", "matched-restage"]
)
def test_accepted_retry_survives_refused_restage_with_failed_readback(
    open_repository_database: Callable[[], ArrowDatabaseProtocol],
    scenario: str,
) -> None:
    """Keep accepted metadata while checking a refused restage for a winner."""
    store = open_repository_database()
    repository = PipelineRepository(store)
    results = InMemoryArrowDatabase()
    candidate = _run_job("daily", results, 20, run=False)
    original_text = candidate._saved_text()
    original_time = datetime(2026, 1, 1, tzinfo=timezone.utc)
    with (
        patch.object(store, "flush_batch", side_effect=OSError("initial flush failed")),
        patch("orcapod.pipeline.repository.datetime", wraps=datetime) as clock,
        patch.object(candidate, "_saved_text", return_value=original_text),
        pytest.raises(OSError, match="initial flush failed"),
    ):
        clock.now.return_value = original_time
        _ = repository.publish(
            candidate, author="original", description="first description"
        )
    assert repository.list_versions("daily") == []

    other = PipelineRepository(open_repository_database())
    history: list[PipelinePublication] = []
    restage_version = 1
    if scenario != "same-version":
        history.append(other.publish(_run_job("daily", results, 30)))
        restage_version = 2

    committed_original = repository._publication_rows(candidate.name, 1)
    read_error = OSError("restage readback failed")
    with (
        patch.object(store, "add_records", side_effect=ValueError("restage refused")),
        patch.object(
            repository,
            "_publication_rows",
            side_effect=[committed_original, read_error],
        ),
        pytest.raises(ValueError, match="restage refused") as refusal,
    ):
        _ = repository.publish(
            candidate, author="second", description="second description"
        )
    assert refusal.value.__cause__ is read_error
    assert repository.list_versions("daily") == history

    candidate.run()
    if scenario == "matched-restage":
        winner = other.publish(candidate, author="winner")
        newer = other.publish(_run_job("daily", results, 40))
        assert winner.version == restage_version
        assert repository.publish(candidate, author="third") == winner
        assert repository.list_versions("daily") == [*history, winner, newer]
    else:
        with patch("orcapod.pipeline.repository.datetime", wraps=datetime) as clock:
            clock.now.return_value = original_time + timedelta(days=1)
            saved = repository.publish(
                candidate, author="third", description="third description"
            )
        assert saved.version == restage_version
        assert (saved.author, saved.description, saved.published_at) == (
            "original",
            "first description",
            original_time,
        )
        found = repository._publication_rows(candidate.name, restage_version)
        assert found is not None
        assert found["saved_job"][0].as_py() == original_text
        assert repository.list_versions("daily") == [*history, saved]
    assert not repository._retries
    assert not repository._refused_versions


@pytest.mark.parametrize("committed", [False, True], ids=["failed", "committed"])
def test_delta_auto_flush_error_preserves_publication_candidate(
    tmp_path: Path, committed: bool
) -> None:
    path = str(tmp_path / "repository")
    store = DeltaTableDatabase(path, batch_size=1)
    writer = PipelineRepository(store)
    reader = PipelineRepository(DeltaTableDatabase(path))
    job = _run_job("daily", InMemoryArrowDatabase(), 10)
    original_text = job._saved_text()
    original_time = datetime(2026, 1, 1, tzinfo=timezone.utc)
    flush = store.flush_batch

    def fail_auto_flush(record_path: tuple[str, ...]) -> None:
        if committed:
            flush(record_path)
        raise OSError("auto-flush failed")

    publication = None
    with (
        patch.object(store, "flush_batch", side_effect=fail_auto_flush) as auto_flush,
        patch("orcapod.pipeline.repository.datetime", wraps=datetime) as clock,
        patch.object(job, "_saved_text", return_value=original_text),
    ):
        clock.now.return_value = original_time
        if committed:
            publication = writer.publish(job, author="Original author")
        else:
            with pytest.raises(OSError, match="auto-flush failed"):
                _ = writer.publish(job, author="Original author")
        auto_flush.assert_called_once()

    if not committed:
        assert reader.list_versions(job.name) == []
        with (
            patch("orcapod.pipeline.repository.datetime", wraps=datetime) as clock,
            patch.object(job, "_saved_text", return_value=original_text + "\n"),
        ):
            clock.now.return_value = original_time + timedelta(days=1)
            publication = writer.publish(job, author="Retry author")

    assert publication is not None
    assert publication.version == 1
    assert publication.published_at == original_time
    assert publication.author == "Original author"
    assert reader.list_versions(job.name) == [publication]
    stored = reader._publication_rows(job.name, 1)
    assert stored is not None
    assert stored["saved_job"].to_pylist() == [original_text]


@pytest.mark.xfail(
    strict=True, raises=AssertionError, reason="ITL-1968: keyed payload reads"
)
def test_exact_spiral_load_filters_by_record_key(tmp_path: Path) -> None:
    results = InMemoryArrowDatabase()
    with (
        fake_spiral_sdk.install(tmp_path),
        SpiralDBKeyedConnector("p", "snapshots", writable=True) as connector,
    ):
        repository = PipelineRepository(ConnectorArrowDatabase(connector))
        first = _run_job(("sample", "daily"), results, 10)
        repository.publish(first)
        repository.publish(_run_job(first.name, results, 20))
        fake_spiral_sdk.scan_log.clear()
        fake_spiral_sdk.count_log.clear()

        assert _totals(repository.load(first.name, 1, database=results)) == [11, 12]
        payload_reads = [
            scan
            for scan in fake_spiral_sdk.scan_log + fake_spiral_sdk.count_log
            if scan.columns is None or "saved_job" in scan.columns
        ]
        assert payload_reads
        assert all(scan.filter is not None for scan in payload_reads)


@pytest.mark.parametrize(
    "operation",
    [
        pytest.param(
            operation,
            marks=pytest.mark.xfail(
                strict=True,
                raises=AssertionError,
                reason="ITL-1968: SQL payload predicates",
            ),
        )
        for operation in ("load", "publish")
    ]
    + ["repeat"],
)
def test_sql_saved_text_reads_use_record_key(tmp_path: Path, operation: str) -> None:
    results = InMemoryArrowDatabase()
    with SQLiteConnector(str(tmp_path / "repository.sqlite")) as connector:
        repository = PipelineRepository(ConnectorArrowDatabase(connector))
        first = _run_job(("reports", "daily"), results, 10)
        repository.publish(first)
        second = _run_job(first.name, results, 20)
        repository.publish(second)
        third = _run_job(first.name, results, 30)
        with patch.object(
            connector, "iter_batches", wraps=connector.iter_batches
        ) as read:
            if operation == "load":
                assert _totals(repository.load(first.name, 1, database=results)) == [
                    11,
                    12,
                ]
            elif operation == "repeat":
                assert repository.publish(second).version == 2
            else:
                assert repository.publish(third).version == 3
        payload_reads = [
            (
                query,
                call.kwargs.get("params", call.args[1] if len(call.args) > 1 else None),
            )
            for call in read.call_args_list
            for query in (call.args[0],)
            if query.startswith("SELECT")
            and ("SELECT *" in query or '"saved_job"' in query)
        ]
        if operation == "repeat":
            # The document hash is stored with the metadata (ITL-2168).
            assert not payload_reads
        else:
            assert payload_reads
            assert all(" WHERE " in query and params for query, params in payload_reads)


@pytest.mark.xfail(
    strict=True, raises=AssertionError, reason="ITL-1968: cold Delta key filter"
)
def test_cold_delta_exact_load_does_not_materialize_history(tmp_path: Path) -> None:
    path = tmp_path / "repository"
    writer = PipelineRepository(DeltaTableDatabase(path))
    results = InMemoryArrowDatabase()
    job = _run_job(("reports", "daily"), results, 10)
    writer.publish(job)
    writer.publish(_run_job(job.name, results, 20))
    cold = DeltaTableDatabase(path)
    with patch.object(cold, "_scan_rows", wraps=cold._scan_rows) as unfiltered:
        assert _totals(
            PipelineRepository(cold).load(job.name, 1, database=results)
        ) == [11, 12]
        unfiltered.assert_not_called()


@pytest.mark.parametrize("name", ["", (), ("sales", "")])
def test_refuse_unnamed_jobs(name: str | tuple[str, ...]) -> None:
    repository = PipelineRepository(InMemoryArrowDatabase())
    with pytest.raises(ValueError, match="non-empty"):
        repository.publish(PipelineJob(name=name))
    assert repository.list_pipelines() == []


def test_spiral_repository_reads_do_not_write(tmp_path: Path) -> None:
    with fake_spiral_sdk.install(tmp_path):
        results = InMemoryArrowDatabase()
        writer = SpiralDBKeyedConnector("p", "published", writable=True)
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
            connector = SpiralDBKeyedConnector("p", "published", writable=True)
            cleanup.callback(connector.close)
            database = ConnectorArrowDatabase(connector)
            repository = PipelineRepository(database)
            empty = PipelineRepository(database.at("empty"))
            assert empty.list_pipelines() == empty.list_versions(job.name) == []
            with pytest.raises(KeyError, match="daily"):
                empty.load(job.name, ver=1)
            fake_spiral_sdk.scan_log.clear()
            assert repository.list_pipelines() == [publication]
            assert repository.list_versions(job.name) == [publication]
            assert fake_spiral_sdk.scan_log
            assert _totals(repository.load(job.name, database=results)) == [11, 12]
            for spy in spies:
                spy.assert_not_called()


@pytest.mark.parametrize("seeded", [False, True], ids=["create", "append"])
def test_spiral_publish_refusal_leaves_repository_unchanged(
    tmp_path: Path, seeded: bool
) -> None:
    with (
        fake_spiral_sdk.install(tmp_path),
        SpiralDBKeyedConnector("p", "pipelines", writable=True) as connector,
    ):
        database = ConnectorArrowDatabase(connector)
        repository = PipelineRepository(database)
        results = InMemoryArrowDatabase()
        if seeded:
            original = repository.publish(_run_job("daily", results, 10))
            expected = [original]
            owner, method = fake_spiral_sdk.FakeKeyedTable, "append"
            message = (
                "Scandal:Internal (message: remote service returned an unknown error "
                "(status 404))"
            )
        else:
            expected = []
            owner, method = fake_spiral_sdk.FakeProject, "create_keyed_table"
            message = "remote service returned an unknown error (status 404)"

        job = _run_job("daily", results, 20)
        refusal = fake_spiral_sdk.SpiralError(message)
        with (
            patch.object(owner, method, side_effect=refusal) as write,
            pytest.raises(PermissionError, match="likely no write access") as raised,
        ):
            repository.publish(job)
        write.assert_called_once()
        assert isinstance(raised.value, SpiralDBWritePermissionError)
        assert raised.value.__cause__ is refusal
        database.flush()
        assert repository.list_versions(job.name) == expected


@pytest.mark.parametrize("seeded", [False, True], ids=["first", "existing"])
def test_reconcile_publication_committed_before_opaque_append_reply(
    tmp_path: Path, seeded: bool
) -> None:
    append = fake_spiral_sdk.FakeKeyedTable.append

    def append_then_fail(
        table: fake_spiral_sdk.FakeKeyedTable, batch: pa.Table
    ) -> None:
        _ = append(table, batch)
        raise fake_spiral_sdk.SpiralError(
            "Scandal:Internal (message: remote service returned an unknown error "
            "(status 404))"
        )

    with (
        fake_spiral_sdk.install(tmp_path),
        SpiralDBKeyedConnector("p", "pipelines", writable=True) as connector,
    ):
        repository = PipelineRepository(ConnectorArrowDatabase(connector))
        results = InMemoryArrowDatabase()
        if seeded:
            _ = repository.publish(_run_job("daily", results, 10, run=False))
        job = _run_job("daily", results, 20, run=False)
        with patch.object(fake_spiral_sdk.FakeKeyedTable, "append", append_then_fail):
            entry = repository.publish(job)
        assert entry.version == (2 if seeded else 1)
        assert repository.list_versions(job.name)[-1] == entry


def test_publication_readback_failure_preserves_sdk_cause() -> None:
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    job = _run_job("daily", database, 10, run=False)
    sdk_error = fake_spiral_sdk.SpiralError("opaque 404")
    refusal = SpiralDBWritePermissionError("keyed write refused")
    refusal.__cause__ = sdk_error
    read_error = OSError("readback failed")
    with (
        patch.object(database, "flush_batch", side_effect=refusal),
        patch.object(database, "get_record_by_id", side_effect=read_error) as readback,
        pytest.raises(SpiralDBWritePermissionError) as raised,
    ):
        repository.publish(job)
    readback.assert_called_once()
    assert raised.value.__cause__ is sdk_error
    assert raised.value.__context__ is read_error


def test_spiral_repository_records_authenticated_author(tmp_path: Path) -> None:
    principal = SimpleNamespace(
        type="workload", workload=SimpleNamespace(workload_id="work_example")
    )
    with (
        fake_spiral_sdk.install(tmp_path),
        patch.object(
            fake_spiral_sdk.FakeClient, "authorization", create=True
        ) as authorization,
        SpiralDBKeyedConnector("p", "pipelines", writable=True) as connector,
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
    rows = job.nodes[label].stored_source().as_table().sort_by("trial")
    assert rows[label].to_pylist() == expected
""",
            str(path),
            module_path.stem,
        ],
        check=True,
    )


def test_publication_reads_configured_sources_in_a_fresh_process(
    tmp_path: Path,
) -> None:
    csv_path = tmp_path / "input.csv"
    csv_path.write_text("trial,x,y\n1,3,5\n2,2,4\n", encoding="utf-8")
    writer = """\
from orcapod import PipelineJob, PipelineRepository, SourceNode, function_pod
from orcapod.databases import DeltaTableDatabase
from orcapod.operators import SelectDataColumns
from orcapod.sources import CSVSource, DictSource
from orcapod.types import CacheMode, Schema
from orcapod.utils.schema_utils import ReservedColumnNameError

@function_pod(output_keys="total")
def add(x: int | None, y: int | None) -> int:
    return (x or 0) + (y or 0)

database = DeltaTableDatabase("data")
source = CSVSource("input.csv", tag_columns="trial", tag_only_columns=True,
                   record_id_columns="trial", source_id="original")
job = PipelineJob("daily", database=database)
with job:
    slot = SourceNode(name="measurements", label="input display",
                      tag_schema=Schema({"trial": int | None}),
                      data_schema=Schema({"x": int | None, "y": int | None}))
    SelectDataColumns(("x", "y"))(slot, label="projection")
    add.pod(slot, label="total")
    memory = DictSource([{"x": 1, "y": 2}], source_id="scratch")
    add.pod(memory, label="scratch_total")
job.bind(sources={"measurements": source.cached(cache_database=database)})
job.nodes["projection"].attach_databases(
    pipeline_database=database.at(*job.name), cache_mode=CacheMode.LOG
)
assert job.run().ok
job.save("job.json")
entry = PipelineRepository(database).publish(job)
assert entry.source_slots == ("measurements", "scratch")
assert entry.function_nodes == ("scratch_total", "total")
"""
    _ = subprocess.run(
        [sys.executable, "-c", writer], cwd=tmp_path, check=True, timeout=60
    )

    csv_path.write_text("trial,x,y\n1,30,5\n2,20,4\n", encoding="utf-8")
    reader = """\
from orcapod import PipelineJob, PipelineRepository
from orcapod.databases import DeltaTableDatabase
from orcapod.sources import CachedSource, CSVSource

def check_source(source):
    assert isinstance(source, CSVSource)
    assert source.as_table().sort_by("trial").to_pylist() == [
        {"trial": 1, "x": 30, "y": 5}, {"trial": 2, "x": 20, "y": 4}
    ]
    assert source.to_config()["record_id_columns"] == ["trial"]

def check_results(source):
    assert source.as_table().sort_by("trial")["total"].to_pylist() == [8, 6]

repository = PipelineRepository(DeltaTableDatabase("data", create_base_path=False))
entry, = repository.list_pipelines()
assert repository.list_versions("daily") == [entry]
assert entry.source_slots == ("measurements", "scratch")
assert entry.function_nodes == ("scratch_total", "total")
job = repository.load("daily")
# A full repository load keeps the saved cache wrapper, as a file load does.
loaded_source = job.sources["measurements"]
assert isinstance(loaded_source, CachedSource)
check_source(loaded_source.cached_source)
check_results(job.nodes["total"].stored_source())
assert repository.publish(job) == entry
saved = PipelineJob.load("job.json", read_only=True)
published = repository.load("daily", ver=entry.version, read_only=True)
for view in (saved, published):
    check_source(view.nodes["measurements"])
    check_results(view.nodes["total"])
    assert "scratch" not in view.nodes
    assert "in-memory" in view.unavailable["scratch"]
    assert "input display" in view.labels
assert "projection" in saved.nodes
assert "projection" not in published.nodes
assert "operator results" in published.unavailable["projection"]
"""
    _ = subprocess.run(
        [sys.executable, "-c", reader], cwd=tmp_path, check=True, timeout=60
    )


def test_repository_load_keeps_operator_lineage_without_exposing_operator_rows() -> (
    None
):
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    job = PipelineJob("daily", database=database)
    with job:
        source = DictSource([{"x": 3, "y": 5}], source_id="input")
        projection = SelectDataColumns(("x", "y"))(source, label="projection")
        _ = add.pod(projection, label="total")
    job.nodes["projection"].attach_databases(
        database.at(*job.name), cache_mode=CacheMode.LOG
    )
    assert job.run().ok
    assert job.nodes["projection"].stored_source().as_table().num_rows == 1
    _ = repository.publish(job)

    loaded = repository.load(job.name, database=database)
    operator = loaded.nodes["projection"]
    assert not loaded.is_runnable("projection")
    assert not loaded.is_runnable("total")
    assert operator in loaded.nodes["total"].upstreams
    assert any(
        line.startswith("  total (") and line.endswith(" <- projection")
        for line in loaded.diagram().to_text().splitlines()
    )
    assert loaded.nodes["total"].stored_source().as_table()["total"].to_pylist() == [8]
    # A full repository load restores operator results as a file load does; only
    # a read-only view of a publication leaves them out.
    records = operator.get_all_records()
    assert records is not None and records.num_rows == 1

    reason = "publications do not include operator results"
    view = repository.load(job.name, database=database, read_only=True)
    assert "projection" in view.labels
    assert view.unavailable["projection"] == reason
    with pytest.raises(KeyError, match=reason):
        _ = view.nodes["projection"]
    assert view.nodes["total"].as_table()["total"].to_pylist() == [8]


@pytest.mark.parametrize("cached", [False, True], ids=["plain", "cached"])
def test_republishing_a_loaded_job_retains_its_saved_source_binding(
    tmp_path: Path, cached: bool
) -> None:
    path = tmp_path / "input.csv"
    path.write_text("id,x,y\n1,3,5\n", encoding="utf-8")
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    source = CSVSource(path, tag_columns="id", tag_only_columns=True, source_id="input")
    job = PipelineJob("daily", database=database)
    with job:
        _ = add_nullable.pod(
            source.cached(cache_database=database) if cached else source
        )
    entry = repository.publish(job)

    path.write_text("id,x,y\n1,30,5\n", encoding="utf-8")
    loaded = repository.load(entry.name, database=database)
    assert loaded.sources["input"].as_table()["x"].to_pylist() == [30]
    assert repository.publish(loaded) == entry
    assert repository.list_versions(entry.name) == [entry]

    original = json.loads(job._saved_text())["bindings"]["sources"]
    assert json.loads(loaded._saved_text())["bindings"]["sources"] == original
    replacement = CSVSource(
        path, tag_columns="id", tag_only_columns=True, source_id="replacement"
    )
    loaded.bind(sources={"input": replacement})
    assert repository.publish(loaded).version == 2


SYNTHETIC_SECRET = "SYNTHETIC-SECRET-2077"
_IDENTITY_FIELDS = ("full_source_id", "content_hash", "pipeline_hash", "source_name")


def _publish_saved_document(
    repository: PipelineRepository,
    job: PipelineJob,
    edit: Callable[[dict[str, object]], None],
) -> PipelinePublication:
    """Publish the job's document after an edit, as an earlier writer saved it."""
    document = json.loads(job._saved_text())
    edit(document["bindings"]["sources"])
    with patch.object(PipelineJob, "_saved_text", return_value=json.dumps(document)):
        return repository.publish(job)


def _identity(config: dict[str, object]) -> dict[str, object]:
    """Read the identity fields of a saved source, through a cache wrapper."""
    inner = config.get("inner_source", config)
    assert isinstance(inner, dict)
    return {key: cast("dict[str, object]", inner).get(key) for key in _IDENTITY_FIELDS}


@pytest.mark.parametrize("rebuilt", [False, True], ids=["unresolved", "rebuilt"])
def test_republishing_a_loaded_job_applies_the_cache_storage_save_policy(
    tmp_path: Path, rebuilt: bool
) -> None:
    """A credential in a retained cached-source descriptor is never saved again."""
    path = tmp_path / "input.csv"
    path.write_text("id,x,y\n1,3,5\n", encoding="utf-8")
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    cache = DeltaTableDatabase(
        tmp_path / "cache", storage_options={"AWS_REGION": "us-east-1"}
    )
    source = CSVSource(path, tag_columns="id", tag_only_columns=True, source_id="input")
    job = PipelineJob("daily", database=database)
    with job:
        _ = add_nullable.pod(source.cached(cache_database=cache))
    clean = json.loads(job._saved_text())["bindings"]["sources"]

    def add_credential(sources: dict[str, object]) -> None:
        options = cast("dict[str, Any]", sources["input"])["cache_database"]
        options["storage_options"]["AWS_SECRET_ACCESS_KEY"] = SYNTHETIC_SECRET

    first = _publish_saved_document(repository, job, add_credential)
    if not rebuilt:
        path.unlink()
    loaded = repository.load(first.name, database=database)
    # The saved credential is refused before the slot is rebuilt, whether or
    # not its file is present; its descriptor is retained for the save.
    assert "input" not in loaded.sources

    saved = json.loads(loaded._saved_text())["bindings"]["sources"]
    assert SYNTHETIC_SECRET not in json.dumps(saved)
    assert saved == clean
    assert _identity(saved["input"]) == _identity(clean["input"])

    loaded.save(tmp_path / "job.json")
    assert SYNTHETIC_SECRET not in (tmp_path / "job.json").read_text()

    second = repository.publish(loaded)
    assert second.version == 2
    republished = repository.load(second.name, database=database)
    assert SYNTHETIC_SECRET not in republished._saved_text()
    # The redacted publication is stable: publishing it again keeps its version.
    assert repository.publish(republished) == second
    assert repository.list_versions(second.name) == [first, second]


def test_republishing_a_loaded_job_applies_the_postgresql_dsn_save_policy(
    tmp_path: Path,
) -> None:
    """A legacy PostgreSQL descriptor with a password is saved without it."""
    from orcapod.databases import PostgreSQLConnector
    from orcapod.sources import PostgreSQLTableSource

    pytest.importorskip("psycopg")
    clean_dsn = "postgresql://user@localhost:5432/mydb"
    batches = pa.table({"id": [1], "x": [3], "y": [5]}).to_batches()
    with (
        patch("psycopg.connect"),
        patch.object(PostgreSQLConnector, "get_table_names", return_value=["records"]),
        patch.object(PostgreSQLConnector, "get_pk_columns", return_value=["id"]),
        patch.object(PostgreSQLConnector, "get_column_info", return_value=[]),
        patch.object(
            PostgreSQLConnector, "iter_batches", side_effect=lambda _: iter(batches)
        ),
        patch.object(
            PostgreSQLConnector,
            "current_location",
            return_value=("localhost", 5432, "mydb", "public"),
        ),
    ):
        source = PostgreSQLTableSource(
            clean_dsn, "records", tag_only_columns=True, source_id="input"
        )
        database = InMemoryArrowDatabase()
        repository = PipelineRepository(database)
        job = PipelineJob("daily", database=database)
        with job:
            _ = add_nullable.pod(source)
        clean = json.loads(job._saved_text())["bindings"]["sources"]

        def add_password(sources: dict[str, object]) -> None:
            config = cast("dict[str, Any]", sources["input"])
            config["dsn"] = f"postgresql://user:{SYNTHETIC_SECRET}@localhost:5432/mydb"

        first = _publish_saved_document(repository, job, add_password)

    # No server is reachable: the slot cannot be rebuilt and is retained as saved.
    with patch("psycopg.connect", side_effect=OSError("no server")):
        loaded = repository.load(first.name, database=database)
    assert "input" not in loaded.sources

    saved = json.loads(loaded._saved_text())["bindings"]["sources"]
    assert SYNTHETIC_SECRET not in json.dumps(saved)
    assert _identity(saved["input"]) == _identity(clean["input"])

    second = repository.publish(loaded)
    assert second.version == 2
    assert (
        SYNTHETIC_SECRET
        not in repository.load(second.name, database=database)._saved_text()
    )
    assert repository.publish(loaded) == second


def test_published_join_preserves_identity_of_downstream_job(tmp_path: Path) -> None:
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    job = PipelineJob("daily", database=database)
    with job:
        sources: list[CSVSource] = []
        for name, columns in (("left", "x,extra_left"), ("right", "y,extra_right")):
            path = tmp_path / f"{name}.csv"
            _ = path.write_text(f"group,trial,{columns}\na,1,3,5\n", encoding="utf-8")
            sources.append(
                CSVSource(
                    path,
                    tag_columns=("group", "trial"),
                    tag_only_columns=True,
                    source_id=name,
                )
            )
        joined = Join()(*sources, label="joined")
        _ = add_nullable.pod(joined, label="total")
    assert job.run().ok
    entry = repository.publish(job)
    loaded = repository.load(entry.name, database=database)

    def downstream_output(upstream: PipelineJob) -> OperatorJobNode:
        total = cast(FunctionJobNode, upstream.nodes["total"])
        job = PipelineJob("weekly")
        with job:
            _ = SelectDataColumns(("total",))(total.stored_source(), label="projection")
        return cast(OperatorJobNode, job.nodes["projection"])

    live_output = downstream_output(job)
    loaded_output = downstream_output(loaded)
    assert loaded_output.node_hash() == live_output.node_hash()
    assert loaded_output.content_hash() == live_output.content_hash()


def test_read_only_publication_opens_only_the_requested_source(tmp_path: Path) -> None:
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    job = PipelineJob("daily", database=database)
    with job:
        for name, value in (("first", 3), ("second", 4)):
            path = tmp_path / f"{name}.csv"
            _ = path.write_text(f"id,x,y\n1,{value},5\n", encoding="utf-8")
            source = CSVSource(
                path, tag_columns="id", tag_only_columns=True, source_id=name
            )
            _ = add_nullable.pod(source, label=f"{name}_total")
    assert job.run().ok
    entry = repository.publish(job)
    _ = (tmp_path / "first.csv").write_text("id,x,y\n1,3,5\n2,30,5\n", encoding="utf-8")
    (tmp_path / "second.csv").unlink()

    with patch.object(CSVSource, "from_config", wraps=CSVSource.from_config) as reopen:
        view = repository.load(entry.name, database=database, read_only=True)
        assert "configured sources open on access" in repr(view)
        assert "reader configured from the saved source" in repr(view.nodes)
        assert "first_total" in view.diagram().to_text()
        assert view.first_total is view.nodes["first_total"]
        assert view.first_total.as_table()["total"].to_pylist() == [8]
        assert view.nodes["second_total"].as_table()["total"].to_pylist() == [9]
        with pytest.raises(AttributeError, match="Use .nodes for exact-string lookup"):
            _ = view.missing
        reopen.assert_not_called()

        first = view.first
        assert first.as_table()["x"].to_pylist() == [3, 30]
        assert view.nodes["first"] is first
        assert reopen.call_count == 1
        assert view.unavailable["second"] == "the source file is missing"
        assert "second" not in view.nodes
        assert list(view.nodes) == ["first", "first_total", "second_total"]
        assert dict(view.unavailable) == {"second": "the source file is missing"}
        assert reopen.call_count == 2


@pytest.mark.parametrize("enumerate_unavailable", [False, True])
def test_read_only_publication_records_a_conflicting_reopened_slot_once(
    tmp_path: Path, enumerate_unavailable: bool
) -> None:
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    job = PipelineJob("daily", database=database)
    bindings: dict[str, StreamProtocol] = {}
    with job:
        for name, value in (("first", 3), ("second", 4), ("third", 5)):
            path = tmp_path / f"{name}.csv"
            _ = path.write_text(f"group,trial,x,y\na,1,{value},5\n", encoding="utf-8")
            bindings[name] = CSVSource(
                path,
                tag_columns=("group", "trial"),
                tag_only_columns=True,
                source_id=name,
            )
            slot = SourceNode(
                name=name,
                tag_schema=Schema({"group": str | None, "trial": int | None}),
                data_schema=Schema({"x": int | None, "y": int | None}),
            )
            _ = add_nullable.pod(slot, label=f"{name}_total")
    job.bind(sources=bindings)
    assert job.run().ok
    document = json.loads(job._saved_text())
    # The saved bindings rebuild distinct readers with the same source identity.
    document["bindings"]["sources"]["second"]["source_name"] = "first"
    with patch.object(job, "_saved_text", return_value=json.dumps(document)):
        entry = repository.publish(job)

    with patch.object(CSVSource, "from_config", wraps=CSVSource.from_config) as reopen:
        view = repository.load(entry.name, database=database, read_only=True)
        assert view.nodes["second_total"].as_table()["total"].to_pylist() == [9]
        reopen.assert_not_called()
        assert view.nodes["first"].as_table()["x"].to_pylist() == [3]

        reason = "the source conflicts with an already opened source"
        available = {"first", "third", "first_total", "second_total", "third_total"}
        if enumerate_unavailable:
            assert dict(view.unavailable) == {"second": reason}
        else:
            assert set(view.nodes) == available
        assert set(view.nodes) == available
        assert dict(view.unavailable) == {"second": reason}
        for _ in range(2):
            with pytest.raises(KeyError, match=reason):
                _ = view.nodes["second"]
        assert reopen.call_count == 3


def test_publication_isolates_a_source_with_new_reserved_columns(
    tmp_path: Path,
) -> None:
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    broken_path = tmp_path / "broken.csv"
    healthy_path = tmp_path / "healthy.csv"
    broken_path.write_text("id,x,y\n1,3,5\n", encoding="utf-8")
    healthy_path.write_text("id,x,y\n1,4,5\n", encoding="utf-8")
    job = PipelineJob("daily", database=database)
    with job:
        for name, path in (("broken", broken_path), ("healthy", healthy_path)):
            source = CSVSource(
                path, tag_columns="id", tag_only_columns=True, source_id=name
            )
            tags, data = source.keys()
            assert "id" in tags and "id" not in data
            _ = add_nullable.pod(source, label=f"{name}_total")
    assert job.run().ok
    entry = repository.publish(job)
    broken_path.write_text("id,x,y,_content_hash\n1,3,5,unexpected\n", encoding="utf-8")

    # A full repository load refuses the reserved column, as a file load does.
    with pytest.raises(ReservedColumnNameError):
        _ = repository.load(entry.name, database=database)
    view = repository.load(entry.name, database=database, read_only=True)
    assert view.unavailable["broken"] == "the source has a reserved column name"
    assert view.nodes["healthy"].as_table()["x"].to_pylist() == [4]
    assert view.nodes["broken_total"].as_table()["total"].to_pylist() == [8]
    assert view.nodes["healthy_total"].as_table()["total"].to_pylist() == [9]

    document = json.loads(job._saved_text())
    del document["bindings"]["sources"]["healthy"]["tag_only_columns"]
    with patch.object(job, "_saved_text", return_value=json.dumps(document)):
        _ = repository.publish(job, name="malformed")
    with pytest.raises(ValueError, match="source 'healthy'.*no tag_only_columns"):
        _ = repository.load("malformed", database=database, read_only=True)


def test_publication_refuses_a_saved_cache_without_a_wrapped_source() -> None:
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    job = _run_job("daily", database, 10, source_id="input", run=False)
    document = json.loads(job._saved_text())
    document["bindings"]["sources"]["input"] = {"source_type": "cached"}
    with patch.object(job, "_saved_text", return_value=json.dumps(document)):
        entry = repository.publish(job)

    with pytest.raises(ValueError, match="source 'input'.*requires an inner_source"):
        _ = repository.load(entry.name, database=database, read_only=True)


@pytest.mark.parametrize("read_only", [False, True])
def test_publication_missing_sqlite_source_leaves_no_file(
    tmp_path: Path, read_only: bool
) -> None:
    path = tmp_path / "input.sqlite"
    with closing(sqlite3.connect(path)) as connection:
        _ = connection.execute(
            "CREATE TABLE samples (id INTEGER PRIMARY KEY, x INTEGER, y INTEGER)"
        )
        _ = connection.execute("INSERT INTO samples VALUES (1, 3, 5)")
        connection.commit()
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    source = SQLiteTableSource(
        path, "samples", tag_only_columns=True, source_id="input"
    )
    tags, data = source.keys()
    assert "id" in tags and "id" not in data
    job = PipelineJob("daily", database=database)
    with job:
        _ = add_nullable.pod(source, label="total")
    assert job.run().ok
    entry = repository.publish(job)
    path.unlink()

    loaded = repository.load(entry.name, database=database, read_only=read_only)
    assert not path.exists()
    if isinstance(loaded, SourceOnlyPipelineJob):
        assert loaded.unavailable["input"] == "the source file is missing"
        result = loaded.nodes["total"]
    else:
        assert "input" not in loaded.sources
        result = loaded.nodes["total"].stored_source()
    assert result.as_table()["total"].to_pylist() == [8]


def test_publication_reports_unsupported_job_backed_derived_source() -> None:
    database = InMemoryArrowDatabase()
    upstream = _run_job("upstream", database, 10)
    source = upstream.nodes["total"].stored_source(source_id="upstream_results")
    job = PipelineJob("downstream", database=database)
    with job:
        _ = SelectDataColumns(("total",))(source, label="projection")
    repository = PipelineRepository(database)
    entry = repository.publish(job)

    view = repository.load(entry.name, database=database, read_only=True)
    assert view.unavailable["upstream_results"] == (
        "a derived source over a job node cannot be rebuilt from its saved configuration"
    )


@pytest.mark.parametrize(
    "legacy_dsn",
    [
        f"postgresql://user:{SYNTHETIC_SECRET}@localhost:5432/mydb",
        f"host=localhost dbname=mydb user=user sslpassword={SYNTHETIC_SECRET}",
        # Cannot be parsed, so it cannot be shown to be free of a secret.
        f"host=localhost password='{SYNTHETIC_SECRET}",
    ],
)
@pytest.mark.parametrize("read_only", [True, False])
def test_reader_view_never_connects_with_a_saved_credential(
    legacy_dsn: str, read_only: bool
) -> None:
    """A legacy saved DSN with a secret is refused before anything connects."""
    from orcapod.databases import PostgreSQLConnector
    from orcapod.pipeline.serialization import SAVED_CREDENTIAL_REASON
    from orcapod.sources import PostgreSQLTableSource

    pytest.importorskip("psycopg")
    batches = pa.table({"id": [1], "x": [3], "y": [5]}).to_batches()
    with (
        patch("psycopg.connect"),
        patch.object(PostgreSQLConnector, "get_table_names", return_value=["records"]),
        patch.object(PostgreSQLConnector, "get_pk_columns", return_value=["id"]),
        patch.object(PostgreSQLConnector, "get_column_info", return_value=[]),
        patch.object(
            PostgreSQLConnector, "iter_batches", side_effect=lambda _: iter(batches)
        ),
        patch.object(
            PostgreSQLConnector,
            "current_location",
            return_value=("localhost", 5432, "mydb", "public"),
        ),
    ):
        source = PostgreSQLTableSource(
            "postgresql://user@localhost:5432/mydb",
            "records",
            tag_only_columns=True,
            source_id="input",
        )
        database = InMemoryArrowDatabase()
        repository = PipelineRepository(database)
        job = PipelineJob("daily", database=database)
        with job:
            _ = add_nullable.pod(source, label="total")

        def add_password(sources: dict[str, object]) -> None:
            cast("dict[str, Any]", sources["input"])["dsn"] = legacy_dsn

        entry = _publish_saved_document(repository, job, add_password)

    # Every connection attempt would succeed: only the refusal keeps it closed.
    with (
        patch("psycopg.connect") as connect,
        patch.object(PostgreSQLConnector, "__init__", return_value=None) as opened,
    ):
        if read_only:
            view = repository.load(entry.name, database=database, read_only=True)
            assert view.unavailable["input"] == SAVED_CREDENTIAL_REASON
            assert "input" not in view.nodes
        else:
            loaded = repository.load(entry.name, database=database)
            assert "input" not in loaded.sources
        connect.assert_not_called()
        opened.assert_not_called()


def test_listing_reads_saved_jobs_only_for_the_latest_matching_publications() -> None:
    """``list_pipelines`` picks the latest versions from metadata, then reads only
    their saved jobs, by record id (CodeRabbit on PR 735)."""
    from orcapod.pipeline.repository import _SAVED_JOB

    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    results = InMemoryArrowDatabase()
    first = _run_job("original", results, 10)
    second = _run_job("original", results, 20)
    for name in (("reports", "daily"), ("reports", "weekly"), ("sales", "daily")):
        _ = repository.publish(first, name=name)
        _ = repository.publish(second, name=name)
    expected = [
        repository.list_versions(("reports", "daily"))[-1],
        repository.list_versions(("reports", "weekly"))[-1],
    ]
    with (
        patch.object(
            database,
            "get_records_with_column_value",
            wraps=database.get_records_with_column_value,
        ) as scans,
        patch.object(
            database, "get_record_by_id", wraps=database.get_record_by_id
        ) as exact,
    ):
        assert repository.list_pipelines(prefix="reports") == expected
    for call in scans.call_args_list:
        assert _SAVED_JOB not in call.kwargs["columns"]
    assert sorted(json.loads(call.args[1]) for call in exact.call_args_list) == [
        [repository._context_key, ["reports", "daily"], 2],  # pyright: ignore[reportPrivateUsage]
        [repository._context_key, ["reports", "weekly"], 2],  # pyright: ignore[reportPrivateUsage]
    ]
    assert [entry.version for entry in expected] == [2, 2]
    assert all(entry.source_slots for entry in expected)


@pytest.mark.parametrize("read_only", [True, False])
@pytest.mark.parametrize(
    "option", ["AWS_SECRET_ACCESS_KEY", "azure_storage_account_key"]
)
def test_reader_never_opens_a_cache_with_a_saved_storage_credential(
    tmp_path: Path, read_only: bool, option: str
) -> None:
    """A saved Delta cache credential is refused before the cache database is
    built, in a full load as in a reader view (CodeRabbit on PR 735)."""
    path = tmp_path / "input.csv"
    path.write_text("id,x,y\n1,3,5\n", encoding="utf-8")
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    cache = DeltaTableDatabase(
        tmp_path / "cache", storage_options={"AWS_REGION": "us-east-1"}
    )
    source = CSVSource(path, tag_columns="id", tag_only_columns=True, source_id="input")
    job = PipelineJob("daily", database=database)
    with job:
        _ = add_nullable.pod(source.cached(cache_database=cache))

    def add_credential(sources: dict[str, object]) -> None:
        options = cast("dict[str, Any]", sources["input"])["cache_database"]
        options["storage_options"][option] = SYNTHETIC_SECRET

    entry = _publish_saved_document(repository, job, add_credential)
    with patch.object(
        DeltaTableDatabase, "from_config", wraps=DeltaTableDatabase.from_config
    ) as opened:
        if read_only:
            # A reader view reads the wrapped source and never opens the cache.
            view = repository.load(entry.name, database=database, read_only=True)
            assert "input" not in view.unavailable
        else:
            loaded = repository.load(entry.name, database=database)
            assert "input" not in loaded.sources
        assert all(
            SYNTHETIC_SECRET not in json.dumps(call.args)
            for call in opened.call_args_list
        )


def test_full_load_keeps_a_cache_with_credential_free_storage_options(
    tmp_path: Path,
) -> None:
    """Storage options without a credential (a region) still rebuild the cache."""
    path = tmp_path / "input.csv"
    path.write_text("id,x,y\n1,3,5\n", encoding="utf-8")
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    cache = DeltaTableDatabase(
        tmp_path / "cache", storage_options={"AWS_REGION": "us-east-1"}
    )
    source = CSVSource(path, tag_columns="id", tag_only_columns=True, source_id="input")
    job = PipelineJob("daily", database=database)
    with job:
        _ = add_nullable.pod(source.cached(cache_database=cache))
    entry = repository.publish(job)
    loaded = repository.load(entry.name, database=database)
    assert "input" in loaded.sources


@pytest.mark.parametrize(
    "config",
    [
        {"source_type": "csv", "data_schema": {"dsn": "large_string"}},
        {"source_type": "csv", "data_schema": {"dsn": "password=x"}},
        {
            "source_type": "csv",
            "tag_schema": {"storage_options": {"AWS_SECRET_ACCESS_KEY": "x"}},
        },
        {
            "source_type": "derived",
            "tags_as_data": {"connector_type": "postgresql", "dsn": "dsn_copy"},
        },
        {
            "source_type": "derived",
            "tags_as_data": {"source_type": "postgresql_table", "dsn": "dsn_copy"},
        },
        {
            "source_type": "spiraldb_table",
            "where": {"connector_type": "postgresql", "dsn": "password=x"},
        },
    ],
    ids=[
        "dsn-column",
        "dsn-column-like-a-password",
        "storage-options-key",
        "tag-copy-connector-names",
        "tag-copy-source-names",
        "where-on-connector-columns",
    ],
)
def test_saved_credential_check_reads_only_connection_configs(
    config: dict[str, object],
) -> None:
    """A key named like a credential field outside a PostgreSQL or Delta config (a
    saved schema's column) is data, never a refused credential (CodeRabbit on PR
    733)."""
    from orcapod.databases.postgresql_connector import dsn_may_hold_secret
    from orcapod.pipeline.serialization import refuse_saved_credentials

    # Each would be refused if it were read as a connection config.
    pytest.importorskip("psycopg")
    assert dsn_may_hold_secret("dsn_copy")
    refuse_saved_credentials(config)
    refuse_saved_credentials({"source_type": "cached", "inner_source": config})


@pytest.mark.parametrize(
    "config",
    [
        {"source_type": "postgresql_table", "dsn": "postgresql://u:pw@h/db"},
        {
            "source_type": "db_table",
            "connector": {"connector_type": "postgresql", "dsn": "password=pw"},
        },
        {
            "source_type": "cached",
            "cache_database": {
                "type": "delta_table",
                "storage_options": {"AWS_SECRET_ACCESS_KEY": "x"},
            },
        },
    ],
    ids=["postgresql-source", "postgresql-connector", "delta-cache"],
)
def test_saved_credential_check_refuses_connection_credentials(
    config: dict[str, object],
) -> None:
    from orcapod.pipeline.serialization import (
        SavedCredentialError,
        refuse_saved_credentials,
    )

    pytest.importorskip("psycopg")
    with pytest.raises(SavedCredentialError):
        refuse_saved_credentials(config)


def test_template_from_a_repository_never_opens_a_saved_storage_credential(
    tmp_path: Path,
) -> None:
    """A template read from a repository applies the repository credential policy:
    a saved Delta cache credential is never used, and the step is still imported
    beside the unbound slot (CodeRabbit on PR 733)."""
    path = tmp_path / "input.csv"
    path.write_text("id,x,y\n1,3,5\n", encoding="utf-8")
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    cache = DeltaTableDatabase(
        tmp_path / "cache", storage_options={"AWS_REGION": "us-east-1"}
    )
    source = CSVSource(path, tag_columns="id", tag_only_columns=True, source_id="input")
    job = PipelineJob("daily", database=database)
    with job:
        _ = add_nullable.pod(source.cached(cache_database=cache))

    def add_credential(sources: dict[str, object]) -> None:
        options = cast("dict[str, Any]", sources["input"])["cache_database"]
        options["storage_options"]["AWS_SECRET_ACCESS_KEY"] = SYNTHETIC_SECRET

    entry = _publish_saved_document(repository, job, add_credential)
    destination = PipelineJob("weekly", database=InMemoryArrowDatabase())
    with patch.object(
        DeltaTableDatabase, "from_config", wraps=DeltaTableDatabase.from_config
    ) as opened:
        labels = destination.add_from_template(repository, entry.name)
    assert all(
        SYNTHETIC_SECRET not in json.dumps(call.args) for call in opened.call_args_list
    )
    # The step is imported; the slot whose cache holds a credential stays unbound.
    assert labels == {"input": "input", "add_nullable": "add_nullable"}
    assert destination.unbound_sources == ["input"]
    assert sorted(destination.nodes) == ["add_nullable", "input"]


@pytest.mark.parametrize("read_only", [True, False])
@pytest.mark.parametrize("binding", ["database", "result_database"])
def test_reader_never_opens_a_saved_database_binding_with_a_credential(
    tmp_path: Path, read_only: bool, binding: str
) -> None:
    """A saved job database or result database whose Delta storage options hold a
    credential is never opened by a repository reader (CodeRabbit on PR 735)."""
    path = tmp_path / "input.csv"
    path.write_text("id,x,y\n1,3,5\n", encoding="utf-8")
    repository = PipelineRepository(InMemoryArrowDatabase())
    options = {"AWS_REGION": "us-east-1"}
    job = PipelineJob(
        "daily",
        database=DeltaTableDatabase(tmp_path / "store", storage_options=options),
        result_database=DeltaTableDatabase(
            tmp_path / "results", storage_options=options
        ),
    )
    source = CSVSource(path, tag_columns="id", tag_only_columns=True, source_id="input")
    with job:
        _ = add_nullable.pod(source, label="total")
    document = json.loads(job._saved_text())
    document["bindings"][binding]["storage_options"]["AWS_SECRET_ACCESS_KEY"] = (
        SYNTHETIC_SECRET
    )
    with patch.object(PipelineJob, "_saved_text", return_value=json.dumps(document)):
        entry = repository.publish(job)

    with patch.object(
        DeltaTableDatabase, "from_config", wraps=DeltaTableDatabase.from_config
    ) as opened:
        _ = repository.load(entry.name, read_only=read_only)
    assert all(
        SYNTHETIC_SECRET not in json.dumps(call.args) for call in opened.call_args_list
    )


@pytest.mark.parametrize("cached", [False, True], ids=["plain", "cached"])
def test_read_only_publication_never_reads_operator_rows_through_a_slot(
    tmp_path: Path, cached: bool
) -> None:
    """A slot bound to an operator's stored results is unavailable in a read-only
    view of a publication, which never exposes operator rows (CodeRabbit on PR
    735; decision ITL-2077-READER-ONLY-READ-ONLY)."""
    from orcapod.pipeline.stored_source import PUBLISHED_OPERATOR_ROWS_REASON

    upstream = PipelineJob("upstream", database=DeltaTableDatabase(tmp_path / "up"))
    with upstream:
        source = DictSource(
            [{"id": 1, "x": 3, "y": 5}],
            tag_columns=["id"],
            tag_only_columns=True,
            source_id="input",
        )
        _ = SelectDataColumns(("x", "y"))(source, label="projection")
    upstream.nodes["projection"].attach_databases(
        DeltaTableDatabase(tmp_path / "up").at(*upstream.name),
        cache_mode=CacheMode.LOG,
    )
    assert upstream.run().ok
    rows = upstream.nodes["projection"].stored_source()
    if cached:
        rows = rows.cached(cache_database=DeltaTableDatabase(tmp_path / "cache"))

    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    consumer = PipelineJob("consumer", database=database)
    with consumer:
        _ = add.pod(rows, label="total")
    assert consumer.run().ok
    slot = next(iter(consumer.sources))
    entry = repository.publish(consumer)

    view = repository.load(entry.name, database=database, read_only=True)
    assert view.nodes["total"].as_table()["total"].to_pylist() == [8]
    with pytest.raises(KeyError):
        _ = view.nodes[slot]
    assert view.unavailable[slot] == PUBLISHED_OPERATOR_ROWS_REASON


def _spiral_table_with_record(name: str, path: tuple[str, ...]) -> None:
    """Create a keyed SpiralDB table under *name* whose identity record names *path*."""
    key = pa.schema([pa.field("__record_id", pa.large_binary(), nullable=False)])
    table = (
        fake_spiral_sdk.FakeClient()
        .project("p")
        .create_keyed_table("published", name, key)
    )
    table.set_metadata(spiral_identity.table_identity_metadata(path, "std:v1:default"))
    _ = table.append(
        pa.table(
            {
                "__record_id": pa.array([b"x"], pa.large_binary()),
                "v": pa.array([1]),
            }
        )
    )


def test_a_broken_neighbouring_spiral_table_does_not_fail_a_repository_read(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A neighbour whose record names another table's path fails the advisory scan only."""
    with fake_spiral_sdk.install(tmp_path):
        writer = SpiralDBKeyedConnector("p", "published", writable=True)
        publication = PipelineRepository(ConnectorArrowDatabase(writer)).publish(
            _run_job("daily", InMemoryArrowDatabase(), 10)
        )
        writer.close()
        # Under the repository prefix, a table whose name is not its record's path.
        neighbour = spiral_identity.spiral_table_name(
            ("_pipeline_repository", "prdb_v1")
        )
        _spiral_table_with_record(neighbour, ("_pipeline_repository", "other"))

        connector = SpiralDBKeyedConnector("p", "published", writable=True)
        try:
            reader = PipelineRepository(ConnectorArrowDatabase(connector))
            with caplog.at_level(logging.WARNING):
                assert reader.list_versions("daily") == [publication]
        finally:
            connector.close()
    warned = [r for r in caplog.records if "another layout" in r.getMessage()]
    assert len(warned) == 1


def test_a_repository_table_whose_own_spiral_record_is_wrong_is_still_refused(
    tmp_path: Path,
) -> None:
    """The scan is advisory; the requested table's own identity check is not."""
    with fake_spiral_sdk.install(tmp_path):
        own = spiral_identity.spiral_table_name(("_pipeline_repository", "prdb_v2"))
        _spiral_table_with_record(own, ("_pipeline_repository", "other"))
        connector = SpiralDBKeyedConnector("p", "published", writable=True)
        try:
            reader = PipelineRepository(ConnectorArrowDatabase(connector))
            with pytest.raises(SpiralTableCollisionError):
                _ = reader.list_pipelines()
        finally:
            connector.close()
