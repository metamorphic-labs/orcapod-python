"""An ephemeral load-only run serves the newest record the selected database holds.

ITL-2217: a function node in ephemeral mode keeps one pipeline table and writes each
run's results to whichever ephemeral result database is selected. Switching from
database A to database B and back to A, a load-only run serves A's results: a newer
record whose result is only in B no longer hides the older record whose result A
holds. This is what an ephemeral full run and a persistent load-only run (ITL-1525)
already did.

Every case is built through the public interface, with two tag columns and two data
columns in two arrangements, three inputs, and a function with two outputs, on the
sync and the async orchestrator.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, final

import pytest

from orcapod import PipelineJob, function_pod
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.pipeline import RunSummary
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.system_constants import DATA_RECORD_ID
from orcapod.sources import DictSource

# (tag order, data order): two arrangements of the same rows.
ARRANGEMENTS = {
    "as_declared": (("k", "s"), ("x", "w")),
    "reversed": (("s", "k"), ("w", "x")),
}
ROWS: list[dict[str, Any]] = [
    {"k": 1, "s": "a", "x": 0, "w": 5},
    {"k": 2, "s": "b", "x": 1, "w": 6},
    {"k": 3, "s": "c", "x": 2, "w": 7},
]


def _served(added: int) -> list[tuple[Any, ...]]:
    """The rows a run that added *added* to both inputs produced."""
    return sorted(
        (row["k"], row["s"], row["x"] + added, row["w"] + added) for row in ROWS
    )


USE_ASYNC = pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
ARRANGEMENT = pytest.mark.parametrize("arrangement", list(ARRANGEMENTS))
BACKEND = pytest.mark.parametrize("backend", ["memory", "delta"])


@final
class Pipeline:
    """One pipeline database; each job writes its results to an ephemeral database."""

    def __init__(
        self, backend: str, tmp_path: Path, arrangement: str, use_async: bool
    ) -> None:
        self.use_async = use_async
        self.calls: list[int] = []
        self.added = 0
        self._backend = backend
        self._tmp_path = tmp_path
        self._databases = 0
        tags, data = ARRANGEMENTS[arrangement]
        self._tags = list(tags)
        self._rows = [{name: row[name] for name in (*tags, *data)} for row in ROWS]

        pipeline = self

        @function_pod(output_keys=["result", "other"])
        def compute(x: int, w: int) -> tuple[int, int]:
            pipeline.calls.append(x)
            return x + pipeline.added, w + pipeline.added

        self._compute = compute
        self.pipeline_db = self.database()

    def database(self) -> ArrowDatabaseProtocol:
        if self._backend == "memory":
            return InMemoryArrowDatabase()
        self._databases += 1
        return DeltaTableDatabase(self._tmp_path / f"db{self._databases}")

    def job(self, ephemeral: ArrowDatabaseProtocol) -> PipelineJob:
        """A fresh job over the pipeline database, its results in *ephemeral*."""
        job = PipelineJob(
            name="ephemeral_switch_back",
            database=self.pipeline_db,
            result_database=InMemoryArrowDatabase(),
        )
        with job:
            source = DictSource(self._rows, tag_columns=self._tags, source_id="rows")
            self._compute.pod(source, label="compute", ephemeral=True)
        job.set_ephemeral_database(ephemeral)
        return job

    def run(self, job: PipelineJob, *, load_only: bool = False) -> RunSummary:
        if self.use_async:
            return asyncio.run(job.run_async(load_only=load_only))
        return job.run(load_only=load_only)

    def full_run(self, job: PipelineJob, added: int) -> None:
        """A full run that computes every input, adding *added*."""
        self.added = added
        self.calls.clear()
        assert self.run(job).ok
        assert sorted(self.calls) == [0, 1, 2]
        self.calls.clear()
        self.added = 1000


def _rows(job: PipelineJob) -> list[tuple[Any, ...]]:
    return sorted(
        (
            tag.as_dict()["k"],
            tag.as_dict()["s"],
            data.as_dict()["result"],
            data.as_dict()["other"],
        )
        for tag, data in job.nodes["compute"].iter_data()
    )


def _switch(
    pipeline: Pipeline, job: PipelineJob, database: ArrowDatabaseProtocol, how: str
) -> PipelineJob:
    """Select *database* through the job, the node, or a fresh job.

    A setter alone: every change of a node's ephemeral database drops its held run
    and in-memory results (ITL-2184), so no cache is cleared by hand.
    """
    if how == "fresh_job":
        return pipeline.job(database)
    if how == "job":
        job.set_ephemeral_database(database)
    else:
        job.nodes["compute"].set_ephemeral_database(database)
    return job


SWITCH = pytest.mark.parametrize("how", ["job", "node", "fresh_job"])


@BACKEND
@USE_ASYNC
@ARRANGEMENT
@SWITCH
def test_load_only_run_after_switching_back_serves_the_first_database(
    backend: str, use_async: bool, arrangement: str, how: str, tmp_path: Path
) -> None:
    pipeline = Pipeline(backend, tmp_path, arrangement, use_async)
    first = pipeline.database()
    second = pipeline.database()
    job = pipeline.job(first)
    pipeline.full_run(job, 10)
    job = _switch(pipeline, job, second, how)
    pipeline.full_run(job, 20)
    job = _switch(pipeline, job, first, how)

    summary = pipeline.run(job, load_only=True)

    assert summary.ok
    assert _rows(job) == _served(10)
    assert pipeline.calls == []
    node = summary.nodes["compute"]
    assert (node.computed, node.reused, node.not_stored) == (0, 3, 0)


SETTER = pytest.mark.parametrize("how", ["job", "node"])


@BACKEND
@USE_ASYNC
@ARRANGEMENT
@SETTER
def test_a_row_served_from_the_first_database_is_never_returned_after_a_switch(
    backend: str, use_async: bool, arrangement: str, how: str, tmp_path: Path
) -> None:
    """A load-only run on A holds A's rows; a setter-only switch to B drops them.

    B holds the results of a newer run. Right after the switch the node holds no
    row, and a load-only run on B serves B's results, never A's (ITL-2184).
    """
    pipeline = Pipeline(backend, tmp_path, arrangement, use_async)
    first = pipeline.database()
    second = pipeline.database()
    pipeline.full_run(pipeline.job(first), 10)
    pipeline.full_run(pipeline.job(second), 20)
    job = pipeline.job(first)
    assert pipeline.run(job, load_only=True).ok
    assert _rows(job) == _served(10)

    job = _switch(pipeline, job, second, how)

    assert _rows(job) == []
    summary = pipeline.run(job, load_only=True)
    assert summary.ok
    assert _rows(job) == _served(20)
    assert pipeline.calls == []
    node = summary.nodes["compute"]
    assert (node.computed, node.reused, node.not_stored) == (0, 3, 0)


@USE_ASYNC
@ARRANGEMENT
@SWITCH
def test_full_run_after_switching_back_serves_the_first_database(
    use_async: bool, arrangement: str, how: str, tmp_path: Path
) -> None:
    """A full run already served A's results: the two runs now agree."""
    pipeline = Pipeline("memory", tmp_path, arrangement, use_async)
    first = pipeline.database()
    second = pipeline.database()
    job = pipeline.job(first)
    pipeline.full_run(job, 10)
    job = _switch(pipeline, job, second, how)
    pipeline.full_run(job, 20)
    job = _switch(pipeline, job, first, how)

    summary = pipeline.run(job)

    assert summary.ok
    assert _rows(job) == _served(10)
    assert pipeline.calls == []
    node = summary.nodes["compute"]
    assert (node.computed, node.reused, node.not_stored) == (0, 3, 0)


@BACKEND
@USE_ASYNC
@ARRANGEMENT
def test_newest_record_the_selected_database_holds_wins(
    backend: str, use_async: bool, arrangement: str, tmp_path: Path
) -> None:
    """Of several records whose results the database holds, the newest is served.

    Three runs over three databases record three results per input. A database
    holding the results of the first two runs serves the second run's, the newest
    it holds; the third, newer still, is in another database and hides nothing.
    """
    pipeline = Pipeline(backend, tmp_path, arrangement, use_async)
    databases = [pipeline.database() for _ in range(3)]
    for added, database in zip((10, 20, 30), databases, strict=True):
        pipeline.full_run(pipeline.job(database), added)
    both = pipeline.database()
    for database in databases[:2]:
        (path,) = database.list_table_paths()
        records = database.get_all_records(path, record_id_column=DATA_RECORD_ID)
        assert records is not None
        both.add_records(path, records, record_id_column=DATA_RECORD_ID, flush=True)
    reader = pipeline.job(both)

    summary = pipeline.run(reader, load_only=True)

    assert summary.ok
    assert _rows(reader) == _served(20)
    assert pipeline.calls == []
    node = summary.nodes["compute"]
    assert (node.computed, node.reused, node.not_stored) == (0, 3, 0)


def _linked_older_newer_missing_and_unlinked_newest(
    pipeline: Pipeline,
) -> ArrowDatabaseProtocol:
    """Build the case of the PR 754 review: return the database A to read.

    Runs into A (adding 10), then B (adding 20) over the pipeline database, so A's
    records are linked and B's, newer, have their results only in B. A third run
    (adding 30) over another pipeline database writes into C, whose result rows alone
    are then copied into A: A holds C's results, which no record of the pipeline
    database links.
    """
    first = pipeline.database()
    pipeline.full_run(pipeline.job(first), 10)
    pipeline.full_run(pipeline.job(pipeline.database()), 20)
    shared_pipeline_db = pipeline.pipeline_db
    pipeline.pipeline_db = pipeline.database()
    third = pipeline.database()
    pipeline.full_run(pipeline.job(third), 30)
    pipeline.pipeline_db = shared_pipeline_db
    (path,) = third.list_table_paths()
    records = third.get_all_records(path, record_id_column=DATA_RECORD_ID)
    assert records is not None
    first.add_records(path, records, record_id_column=DATA_RECORD_ID, flush=True)
    return first


@USE_ASYNC
@ARRANGEMENT
def test_full_run_selects_as_before_when_a_newer_record_is_missing(
    use_async: bool, arrangement: str, tmp_path: Path
) -> None:
    """A full run is unchanged by ITL-2217 (PR 754 review).

    The newer record, its result missing from A, hides the older linked one, so the
    run looks the input up by its hash and reuses C's results, which A also holds.
    """
    pipeline = Pipeline("memory", tmp_path, arrangement, use_async)
    first = _linked_older_newer_missing_and_unlinked_newest(pipeline)
    job = pipeline.job(first)

    summary = pipeline.run(job)

    assert summary.ok
    assert _rows(job) == _served(30)
    assert pipeline.calls == []
    node = summary.nodes["compute"]
    assert (node.computed, node.reused, node.not_stored) == (0, 3, 0)


@USE_ASYNC
@ARRANGEMENT
def test_load_only_run_serves_the_linked_record_when_a_newer_one_is_missing(
    use_async: bool, arrangement: str, tmp_path: Path
) -> None:
    """A load-only run serves the matched record A links (ITL-2217)."""
    pipeline = Pipeline("memory", tmp_path, arrangement, use_async)
    first = _linked_older_newer_missing_and_unlinked_newest(pipeline)
    job = pipeline.job(first)

    summary = pipeline.run(job, load_only=True)

    assert summary.ok
    assert _rows(job) == _served(10)
    assert pipeline.calls == []
    node = summary.nodes["compute"]
    assert (node.computed, node.reused, node.not_stored) == (0, 3, 0)


@USE_ASYNC
@ARRANGEMENT
def test_full_run_after_a_load_only_run_selects_as_before(
    use_async: bool, arrangement: str, tmp_path: Path
) -> None:
    """A load-only run's choices held in memory never reach a later full run."""
    pipeline = Pipeline("memory", tmp_path, arrangement, use_async)
    first = _linked_older_newer_missing_and_unlinked_newest(pipeline)
    job = pipeline.job(first)
    assert pipeline.run(job, load_only=True).ok
    assert _rows(job) == _served(10)

    summary = pipeline.run(job)

    assert summary.ok
    assert _rows(job) == _served(30)
    assert pipeline.calls == []
    node = summary.nodes["compute"]
    assert (node.computed, node.reused, node.not_stored) == (0, 3, 0)


@USE_ASYNC
@ARRANGEMENT
def test_load_only_run_after_a_full_run_serves_what_a_fresh_job_serves(
    use_async: bool, arrangement: str, tmp_path: Path
) -> None:
    """A load-only run after a full run on one job selects as on a fresh job."""
    pipeline = Pipeline("memory", tmp_path, arrangement, use_async)
    first = _linked_older_newer_missing_and_unlinked_newest(pipeline)
    job = pipeline.job(first)
    assert pipeline.run(job).ok

    summary = pipeline.run(job, load_only=True)
    fresh = pipeline.job(first)
    fresh_summary = pipeline.run(fresh, load_only=True)

    assert summary.ok and fresh_summary.ok
    assert _rows(job) == _rows(fresh)
    assert pipeline.calls == []


LOOKUP = pytest.mark.parametrize("lookup", ["held_id", "absent_id"])
FIRST_RUN = pytest.mark.parametrize("first_run", ["job", "node"])


@USE_ASYNC
@ARRANGEMENT
@LOOKUP
@FIRST_RUN
def test_a_lookup_after_a_load_only_run_changes_no_held_row(
    use_async: bool, arrangement: str, lookup: str, first_run: str, tmp_path: Path
) -> None:
    """A public lookup never changes the rows a load-only run holds (PR 754 review).

    Looking up one held instance id, or one the node holds nothing for, leaves every
    held row as it was; the next load-only run holds the same rows, and a later full
    run still selects as before.
    """
    pipeline = Pipeline("memory", tmp_path, arrangement, use_async)
    first = _linked_older_newer_missing_and_unlinked_newest(pipeline)
    job = pipeline.job(first)
    node = job.nodes["compute"]
    if first_run == "job":
        assert pipeline.run(job, load_only=True).ok
    else:
        _ = node.run(load_only=True)
    assert _rows(job) == _served(10)

    held_ids = node.held_instance_ids()
    requested = held_ids[:1] if lookup == "held_id" else [b"\x00" * 32]
    found = node.get_cached_results(requested)

    if lookup == "held_id":
        ((_, data),) = found.values()
        assert data.as_dict()["result"] in {10, 11, 12}
    else:
        assert found == {}
    assert node.held_instance_ids() == held_ids
    assert _rows(job) == _served(10)

    summary = pipeline.run(job, load_only=True)

    assert summary.ok
    assert summary.nodes["compute"].held == 3
    assert _rows(job) == _served(10)

    summary = pipeline.run(job)

    assert summary.ok
    assert _rows(job) == _served(30)
    assert pipeline.calls == []
