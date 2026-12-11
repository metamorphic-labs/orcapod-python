"""A job's database properties and its publication record (ITL-2260).

``PipelineJob.publication`` records the publication a job was loaded from or last
published as; ``PipelineRepository.publication`` reads one publication's record.
Both are exercised through the public interface only.
"""

from __future__ import annotations

import logging
from collections.abc import Collection, Mapping
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from orcapod import (
    PipelineJob,
    PipelinePublication,
    PipelineRepository,
    SourceOnlyPipelineJob,
    function_pod,
)
from orcapod.databases import InMemoryArrowDatabase
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.sources import DictSource

NAME = ("reports", "daily")


@function_pod(output_keys="total")
def add_pair(x: int, y: int) -> int:
    """Add the two input columns."""
    return x + y


def _source(value: int) -> DictSource:
    """Build a two-row input for the test job."""
    return DictSource(
        data=[
            {"group": "a", "trial": 1, "x": value, "y": 1},
            {"group": "b", "trial": 2, "x": value, "y": 2},
        ],
        tag_columns=["group", "trial"],
        tag_only_columns=True,
        source_id=f"measurements_{value}",
    )


def _job(
    database: ArrowDatabaseProtocol | None,
    value: int,
    *,
    result_database: ArrowDatabaseProtocol | None = None,
) -> PipelineJob:
    """Compile a job with one function result."""
    source = _source(value)
    job = PipelineJob(name="daily", database=database, result_database=result_database)
    with job:
        _ = add_pair.pod(source, label="total")
    return job


def test_a_new_job_reports_its_databases_and_no_publication() -> None:
    """New jobs expose their supplied bindings and have no publication."""
    database = InMemoryArrowDatabase()
    results = InMemoryArrowDatabase()

    own = _job(database, 1)
    assert own.database is database
    assert own.result_database is None
    assert own.ephemeral_database is None
    assert own.publication is None

    separate = _job(database, 1, result_database=results)
    assert separate.database is database
    assert separate.result_database is results

    without = _job(None, 1)
    assert without.database is None
    assert without.result_database is None
    assert without.publication is None


def test_bind_changes_what_the_database_properties_report() -> None:
    """The database properties reflect the latest binding."""
    first = InMemoryArrowDatabase()
    second = InMemoryArrowDatabase()
    results = InMemoryArrowDatabase()
    job = _job(None, 1)

    job.bind(database=first, result_database=results)
    assert (job.database, job.result_database) == (first, results)
    job.bind(database=second, result_database=None)
    assert job.database is second
    assert job.result_database is None


def test_a_job_saved_to_and_loaded_from_a_file_has_no_publication(
    tmp_path: Path,
) -> None:
    """A file round trip carries database bindings but no publication."""
    database = InMemoryArrowDatabase()
    results = InMemoryArrowDatabase()
    job = _job(database, 1, result_database=results)
    job.run()
    path = tmp_path / "job.json"
    job.save(path)
    assert job.publication is None

    loaded = PipelineJob.load(path, database=database, result_database=results)
    assert loaded.publication is None
    assert loaded.database is database
    assert loaded.result_database is results
    assert loaded.ephemeral_database is None

    view = PipelineJob.load(
        path, database=database, result_database=results, read_only=True
    )
    assert isinstance(view, SourceOnlyPipelineJob)
    assert view.publication is None


def test_publication_label_stays_readable_through_nodes(tmp_path: Path) -> None:
    """A colliding label remains available in compiled jobs and stored views."""
    database = InMemoryArrowDatabase()
    job = PipelineJob(name="daily", database=database)
    with job:
        _ = add_pair.pod(_source(1), label="publication")
    _ = job.run()
    path = tmp_path / "job.json"
    job.save(path)

    repository = PipelineRepository(InMemoryArrowDatabase())
    publication = repository.publish(job, name=NAME)
    assert job.publication == publication
    compiled_rows = job.nodes["publication"].as_table().sort_by("trial")
    assert compiled_rows["total"].to_pylist() == [2, 3]

    view = PipelineJob.load(path, database=database, read_only=True)
    assert view.publication is None
    stored_rows = view.nodes["publication"].as_table().sort_by("trial")
    assert stored_rows["total"].to_pylist() == [2, 3]


def test_publishing_records_the_returned_publication_on_the_job() -> None:
    """The most recent publish call sets the job's publication record."""
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(InMemoryArrowDatabase())
    job = _job(database, 1)
    job.run()

    first = repository.publish(job, name=NAME, description="first")
    assert job.publication == first
    assert first.name == NAME
    assert first.version == 1

    # An identical document returns the stored publication, which the job keeps.
    again = repository.publish(job, name=NAME)
    assert again == first
    assert job.publication == first

    # Publishing under another name replaces the record.
    other = repository.publish(job, name=("reports", "weekly"))
    assert job.publication == other
    assert other.name == ("reports", "weekly")


def test_a_record_is_not_tracked_against_later_edits() -> None:
    """Editing the job preserves its last publication record."""
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(InMemoryArrowDatabase())
    job = _job(database, 1)
    first = repository.publish(job, name=NAME)

    # A change after publishing keeps the record until the job is published again.
    job.bind(sources={"measurements_1": _source(5)})
    assert job.publication == first
    second = repository.publish(job, name=NAME)
    assert second.version == 2
    assert job.publication == second


def test_a_job_published_by_another_job_object_keeps_its_own_record() -> None:
    """Publishing a job updates only the object that was published."""
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(InMemoryArrowDatabase())
    published = _job(database, 1)
    untouched = _job(database, 2)
    _ = repository.publish(published, name=NAME)
    assert untouched.publication is None


@pytest.mark.parametrize("read_only", [False, True], ids=["full", "read-only"])
def test_a_job_loaded_from_a_repository_has_the_loaded_publication(
    read_only: bool,
) -> None:
    """Both loading modes report the exact publication selected by version."""
    database = InMemoryArrowDatabase()
    results = InMemoryArrowDatabase()
    repository_database = InMemoryArrowDatabase()
    writer = PipelineRepository(repository_database)
    first_job = _job(database, 1, result_database=results)
    first_job.run()
    first = writer.publish(first_job, name=NAME)
    second_job = _job(database, 2, result_database=results)
    second_job.run()
    second = writer.publish(second_job, name=NAME)
    assert (first.version, second.version) == (1, 2)

    reader = PipelineRepository(repository_database)
    for ver, expected in ((None, second), (2, second), (1, first)):
        loaded = reader.load(
            NAME,
            ver=ver,
            read_only=read_only,
            database=database,
            result_database=results,
        )
        assert loaded.publication == expected
        assert isinstance(loaded.publication, PipelinePublication)
        if isinstance(loaded, PipelineJob):
            assert not read_only
            assert loaded.database is database
            assert loaded.result_database is results
        else:
            assert read_only


def test_a_repository_load_without_bindings_reports_the_saved_ones() -> None:
    """The publication is available even if the saved binding cannot reopen."""
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(InMemoryArrowDatabase())
    job = _job(database, 1)
    job.run()
    publication = repository.publish(job, name=NAME)

    # An in-memory database cannot be reopened from its saved settings.
    loaded = repository.load(NAME)
    assert loaded.publication == publication
    assert loaded.result_database is None


def test_a_template_import_leaves_the_destination_publication_unchanged() -> None:
    """An imported template does not replace the destination's publication."""
    repository = PipelineRepository(InMemoryArrowDatabase())
    template = _job(InMemoryArrowDatabase(), 1)
    _ = repository.publish(template, name=NAME)

    destination = PipelineJob(name="destination", database=InMemoryArrowDatabase())
    _ = destination.add_from_template(repository, NAME)
    assert destination.publication is None

    own = repository.publish(destination, name=("reports", "destination"))
    other = PipelineJob(name="other", database=InMemoryArrowDatabase())
    _ = other.add_from_template(repository, ("reports", "destination"))
    assert other.publication is None
    _ = destination.add_from_template(repository, NAME)
    assert destination.publication == own


def test_repository_publication_reads_one_record() -> None:
    """Publication lookup accepts pinned versions and defaults to the latest."""
    repository_database = InMemoryArrowDatabase()
    writer = PipelineRepository(repository_database)
    first = writer.publish(_job(InMemoryArrowDatabase(), 1), name=NAME)
    second = writer.publish(_job(InMemoryArrowDatabase(), 2), name=NAME)
    weekly = writer.publish(
        _job(InMemoryArrowDatabase(), 3), name=("reports", "weekly")
    )

    reader = PipelineRepository(repository_database)
    assert reader.publication(NAME) == second
    assert reader.publication(NAME, 2) == second
    assert reader.publication(NAME, ver=1) == first
    assert reader.publication(("reports", "weekly")) == weekly
    assert reader.list_versions(NAME) == [first, second]
    # A one-component name may be given as a string.
    single = writer.publish(_job(InMemoryArrowDatabase(), 4), name="daily")
    assert reader.publication("daily") == single
    assert reader.publication(("daily",)) == single


def test_repository_publication_refuses_a_missing_or_invalid_version() -> None:
    """Publication lookup distinguishes invalid requests from missing records."""
    repository = PipelineRepository(InMemoryArrowDatabase())
    _ = repository.publish(_job(InMemoryArrowDatabase(), 1), name=NAME)

    with pytest.raises(KeyError, match="has no publications"):
        _ = repository.publication(("reports", "missing"))
    with pytest.raises(KeyError, match="no publication at version 2"):
        _ = repository.publication(NAME, 2)
    for bad in (0, -1, True):
        with pytest.raises(ValueError, match="positive integer"):
            _ = repository.publication(NAME, bad)
    with pytest.raises(ValueError, match="non-empty"):
        _ = repository.publication(())


def test_latest_publication_ignores_unreadable_metadata_on_older_rows() -> None:
    """An older row with invalid UTF-8 cannot block the latest publication."""
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(database)
    first = repository.publish(_job(InMemoryArrowDatabase(), 1), name=NAME)
    latest = repository.publish(_job(InMemoryArrowDatabase(), 2), name=NAME)
    read = database.get_records_with_column_value

    def with_corrupt_old_author(
        path: tuple[str, ...],
        filters: Mapping[str, str],
        *,
        columns: Collection[str],
        committed_only: bool,
    ) -> pa.Table | None:
        """Return invalid UTF-8 in the older row when the scan asks for authors."""
        rows = read(path, filters, columns=columns, committed_only=committed_only)
        if rows is None or "author" not in rows.column_names:
            return rows
        author = pc.if_else(
            pc.equal(rows["version"], pa.scalar(first.version)),
            pa.scalar(b"\xff", type=pa.large_binary()),
            pc.cast(rows["author"], pa.large_binary()),
        )
        return rows.set_column(
            rows.column_names.index("author"),
            rows.schema.field("author"),
            pc.cast(author, pa.large_string(), safe=False),
        )

    with patch.object(
        database, "get_records_with_column_value", with_corrupt_old_author
    ):
        assert repository.publication(NAME) == latest


def _with_unconvertible_publication_time(rows: pa.Table) -> pa.Table:
    """Replace the publication time with an Arrow value outside Python's range."""
    index = rows.column_names.index("published_at")
    unreadable = pa.array([2**63 - 1] * rows.num_rows, pa.timestamp("s"))
    return rows.set_column(index, rows.field(index).name, unreadable)


def test_a_pinned_template_import_survives_unconvertible_publication_metadata() -> None:
    """Importing a pinned template needs only the saved job payload."""
    repository_database = InMemoryArrowDatabase()
    repository = PipelineRepository(repository_database)
    template = _job(InMemoryArrowDatabase(), 1)
    first = repository.publish(template, name=NAME)
    second = repository.publish(_job(InMemoryArrowDatabase(), 2), name=NAME)
    assert second.version > first.version
    read = repository_database.get_record_by_id

    def with_unconvertible_time(path: Any, record_id: str, **kwargs: Any) -> Any:
        """Replace a record's time before returning it from the database."""
        rows = read(path, record_id, **kwargs)
        return None if rows is None else _with_unconvertible_publication_time(rows)

    destination = PipelineJob(name="destination", database=InMemoryArrowDatabase())
    with patch.object(repository_database, "get_record_by_id", with_unconvertible_time):
        imported = destination.add_from_template(repository, NAME, ver=first.version)

    assert imported == {label: label for label in template.nodes}
    assert set(destination.nodes) == set(template.nodes)
    assert destination.publication is None


@pytest.mark.parametrize("unconvertible_time", [False, True])
@pytest.mark.parametrize("read_only", [False, True])
def test_a_publication_whose_record_cannot_be_read_still_loads(
    read_only: bool, unconvertible_time: bool, caplog: pytest.LogCaptureFixture
) -> None:
    """Load a readable saved job and warn when its publication time is unreadable."""
    database = InMemoryArrowDatabase()
    repository_database = InMemoryArrowDatabase()
    repository = PipelineRepository(repository_database)
    job = _job(database, 1)
    job.run()
    _ = repository.publish(job, name=NAME)
    read = repository_database.get_record_by_id

    def with_unreadable_time(path: Any, record_id: str, **kwargs: Any) -> Any:
        """Return a publication time that Arrow or the metadata decoder rejects."""
        rows = read(path, record_id, **kwargs)
        if rows is None or "published_at" not in rows.column_names:
            return rows
        if unconvertible_time:
            return _with_unconvertible_publication_time(rows)
        index = rows.column_names.index("published_at")
        unreadable = pa.array(["not a time"] * rows.num_rows, pa.large_string())
        return rows.set_column(index, rows.field(index).name, unreadable)

    with (
        patch.object(repository_database, "get_record_by_id", with_unreadable_time),
        caplog.at_level(logging.WARNING, logger="orcapod.pipeline.repository"),
    ):
        loaded = repository.load(NAME, read_only=read_only, database=database)
        with pytest.raises(RuntimeError, match=r"at version 1"):
            _ = repository.publication(NAME)
    assert loaded.publication is None
    assert isinstance(loaded, SourceOnlyPipelineJob if read_only else PipelineJob)
    assert "loaded without its publication record" in caplog.text
    if isinstance(loaded, PipelineJob):
        assert loaded.database is database
        assert sorted(loaded.nodes) == sorted(job.nodes)


def test_an_unopened_saved_result_database_is_reported_as_none() -> None:
    """Report `None` when the loaded job's separate result database cannot reopen."""
    database = InMemoryArrowDatabase()
    repository = PipelineRepository(InMemoryArrowDatabase())
    job = _job(database, 1, result_database=InMemoryArrowDatabase())
    job.run()
    _ = repository.publish(job, name=NAME)

    # An in-memory database cannot be reopened from its saved settings.
    loaded = repository.load(NAME, database=database)
    assert isinstance(loaded, PipelineJob)
    assert loaded.database is database
    assert loaded.result_database is None
