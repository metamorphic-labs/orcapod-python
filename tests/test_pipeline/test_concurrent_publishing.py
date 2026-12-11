"""Concurrent publishing to one pipeline repository (ITL-2257).

Publishers on several threads, or in several processes, each open their own repository
on one store and publish at once; a publisher told of a conflict publishes again. The
guarantee: publishers of one definition get one version; publishers of different
definitions get one version each; no publication is lost and no row is stored twice.

Every case runs on Delta and on SpiralDB (the fake SDK) with a shared ``WriteLock``, and
threads also on SpiralDB without one: publishes in one process are serialized. Each
case repeats a bounded number of rounds to catch races.
"""

from __future__ import annotations

import multiprocessing
import os
import signal
import subprocess
import sys
import threading
import time
import traceback
import warnings
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from multiprocessing.pool import Pool
from pathlib import Path

import pyarrow as pa
import pytest

from orcapod import PipelineRepository
from orcapod.databases import (
    ConnectorArrowDatabase,
    InMemoryArrowDatabase,
    SpiralDBKeyedConnector,
)
from orcapod.databases.write_lock import WriteLockHandle
from orcapod.pipeline import repository as repository_module
from orcapod.pipeline.repository import _TABLE_PATH  # pyright: ignore[reportPrivateUsage]
from tests.test_databases import fake_spiral_sdk
from tests.test_pipeline import concurrent_publishing as cp
from tests.test_pipeline.concurrent_publishing import Backend, Outcome

# Several definitions in several orders: all the same, all different, interleaved.
SCENARIOS = {
    "one-definition": [1, 1, 1, 1],
    "four-definitions": [1, 2, 3, 4],
    "four-definitions-reversed": [4, 3, 2, 1],
    "two-definitions-interleaved": [1, 2, 1, 2],
}
THREAD_ROUNDS = 4
PROCESS_ROUNDS = 2
PUBLISHERS = 4
REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


def _check(
    backend: Backend, root: Path, name: str, values: list[int], outcomes: list[Outcome]
) -> None:
    """Check what the publishers were told against what the store holds."""
    with cp.backend_installed(backend, root):
        database = cp.open_database(backend, root)
        versions = PipelineRepository(database).list_versions(name)
        stored_tables = database.list_table_paths()
        rows = database.get_committed_records(_TABLE_PATH, record_id_column="record_id")
    stored = {v.version: v.job_hash for v in versions}
    # Versions are numbered from 1 without a gap.
    assert sorted(stored) == list(range(1, len(stored) + 1))
    # Every publisher's version holds its own definition: none was lost.
    for outcome in outcomes:
        assert stored[outcome.version] == outcome.job_hash, outcome
    by_value: dict[int, set[str]] = {}
    for outcome in outcomes:
        by_value.setdefault(outcome.value, set()).add(outcome.job_hash)
    # One definition has one hash, and two definitions two.
    assert all(len(hashes) == 1 for hashes in by_value.values())
    assert len({h for hashes in by_value.values() for h in hashes}) == len(by_value)
    # Each definition is published, and a version never repeats the one before it.
    assert set(stored.values()) == {h for hashes in by_value.values() for h in hashes}
    assert all(stored[v] != stored[v + 1] for v in range(1, len(stored)))
    if len(set(values)) == 1:
        assert len(stored) == 1
        assert {o.version for o in outcomes} == {1}
    elif len(set(values)) == len(values):
        # Each publisher published once, in some order.
        assert len(stored) == len(values)
        assert sorted(o.version for o in outcomes) == list(range(1, len(values) + 1))
    # Publishing writes the repository table only.
    assert stored_tables == [_TABLE_PATH]
    # No record id is stored twice on either backend.
    assert rows is not None
    record_ids = rows["record_id"].to_pylist()
    assert len(record_ids) == len(set(record_ids)) == len(stored)


@pytest.mark.parametrize("values", SCENARIOS.values(), ids=SCENARIOS.keys())
@pytest.mark.parametrize("backend", ["delta", "spiral", "spiral-unlocked"])
def test_concurrent_publishers_on_threads(
    tmp_path: Path, backend: Backend, values: list[int]
) -> None:
    for round_number in range(THREAD_ROUNDS):
        root = tmp_path / f"round_{round_number}"
        with cp.backend_installed(backend, root):
            outcomes = cp.publish_on_threads(
                backend, root, [("daily", value) for value in values]
            )
        _check(backend, root, "daily", values, outcomes)


@pytest.fixture(scope="module")
def process_pool() -> Iterator[Pool]:
    context = multiprocessing.get_context("spawn")
    barrier = context.Barrier(PUBLISHERS)
    with context.Pool(
        PUBLISHERS, initializer=cp.init_process, initargs=(barrier,)
    ) as pool:
        yield pool


@pytest.mark.parametrize("values", SCENARIOS.values(), ids=SCENARIOS.keys())
@pytest.mark.parametrize("backend", ["delta", "spiral"])
def test_concurrent_publishers_in_processes(
    tmp_path: Path,
    backend: Backend,
    values: list[int],
    process_pool: Pool,
) -> None:
    assert len(values) == PUBLISHERS
    for round_number in range(PROCESS_ROUNDS):
        root = tmp_path / f"round_{round_number}"
        result = process_pool.map_async(
            cp.publish_in_process,
            [(backend, str(root), "daily", value) for value in values],
            chunksize=1,
        )
        outcomes = result.get(timeout=cp.WAIT_SECONDS * 2)
        _check(backend, root, "daily", values, outcomes)


def test_publishers_of_two_names_on_threads_keep_their_own_versions(
    tmp_path: Path,
) -> None:
    # Two names at once: each name's versions hold only its own definitions.
    publishers = [("daily", 1), ("weekly", 2), ("daily", 2), ("weekly", 1)]
    with cp.backend_installed("spiral", tmp_path):
        outcomes = cp.publish_on_threads("spiral", tmp_path, publishers)
        repository = PipelineRepository(cp.open_database("spiral", tmp_path))
        for name in ("daily", "weekly"):
            versions = repository.list_versions(name)
            assert {(v.version, v.job_hash) for v in versions} == {
                (outcome.version, outcome.job_hash)
                for (published_name, _), outcome in zip(
                    publishers, outcomes, strict=True
                )
                if published_name == name
            }
            assert [v.version for v in versions] == [1, 2]


def test_publication_read_keeps_its_snapshot_during_the_first_append(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    before_append, allow_append = threading.Event(), threading.Event()
    append = fake_spiral_sdk.FakeKeyedTable.append
    get_metadata = fake_spiral_sdk.FakeKeyedTable.get_metadata

    def wait_to_append(
        table: fake_spiral_sdk.FakeKeyedTable, data: pa.Table
    ) -> fake_spiral_sdk.FakeKeyedTable:
        before_append.set()
        assert allow_append.wait(10)
        return append(table, data)

    with fake_spiral_sdk.install(tmp_path), ThreadPoolExecutor(1) as executor:
        writer = PipelineRepository(cp.open_database("spiral-unlocked", tmp_path))
        reader = cp.open_database("spiral-unlocked", tmp_path)
        monkeypatch.setattr(fake_spiral_sdk.FakeKeyedTable, "append", wait_to_append)
        publishing = executor.submit(writer.publish, cp.make_job("daily", 1))

        def read_metadata(table: fake_spiral_sdk.FakeKeyedTable) -> dict[str, bytes]:
            # Let the writer commit and set the metadata marker after the reader
            # pinned version 0, but before it reads the table's latest metadata.
            if (
                table.version_id == "0"
                and threading.current_thread() is threading.main_thread()
            ):
                allow_append.set()
                _ = publishing.result(timeout=10)
            return get_metadata(table)

        def read_publications() -> pa.Table | None:
            return reader.get_records_with_column_value(
                _TABLE_PATH,
                {"pipeline_name": '["daily"]'},
                columns=("pipeline_name",),
                committed_only=True,
            )

        try:
            assert before_append.wait(10)
            monkeypatch.setattr(
                fake_spiral_sdk.FakeKeyedTable, "get_metadata", read_metadata
            )
            assert read_publications() is None
            assert publishing.result(timeout=10).version == 1
            rows = read_publications()
            assert rows is not None and rows.num_rows == 1
        finally:
            allow_append.set()


# ----------------------------------------------------------------- the SpiralDB write lock


@pytest.mark.parametrize("table_exists", [True, False], ids=["append", "first-write"])
def test_a_write_under_a_shared_lock_keeps_a_row_another_process_wrote_meanwhile(
    tmp_path: Path, table_exists: bool
) -> None:
    # Another process writes a key after this write judged it absent and before this
    # write acquired the shared lock: the row it wrote stays (ITL-2257).
    root = tmp_path / "spiral"
    path = ("results", "table")
    lock = cp.FileWriteLock(str(tmp_path / "write.lock"))

    class WriteBeforeAcquiring:
        def acquire(self, project_id: str, dataset: str) -> WriteLockHandle:
            _ = subprocess.run(
                [
                    sys.executable,
                    "-c",
                    "import sys\n"
                    "from tests.test_pipeline.concurrent_publishing import "
                    "write_record_in_this_process\n"
                    "write_record_in_this_process(sys.argv[1], ('results', 'table'), "
                    "b'shared', 'theirs')\n",
                    str(root),
                ],
                cwd=REPOSITORY_ROOT,
                check=True,
                timeout=cp.WAIT_SECONDS,
            )
            return lock.acquire(project_id, dataset)

    with fake_spiral_sdk.install(root):
        if table_exists:
            cp.write_record_in_this_process(str(root), path, b"earlier", "earlier")
        database = ConnectorArrowDatabase(
            SpiralDBKeyedConnector(
                "p", "pipelines", writable=True, write_lock=WriteBeforeAcquiring()
            )
        )
        database.add_records(path, cp.record_table(b"shared", "mine"), "__record_id")
        database.add_records(path, cp.record_table(b"new", "mine"), "__record_id")
        database.flush()

        reader = ConnectorArrowDatabase(
            SpiralDBKeyedConnector("p", "pipelines", writable=True)
        )
        rows = reader.get_all_records(path, record_id_column="__record_id")
        assert rows is not None
        stored = dict(
            zip(rows["__record_id"].to_pylist(), rows["value"].to_pylist(), strict=True)
        )
    expected = {b"shared": "theirs", b"new": "mine"}
    if table_exists:
        expected[b"earlier"] = "earlier"
    assert stored == expected


@pytest.mark.skipif(not hasattr(os, "fork"), reason="os.fork is POSIX")
def test_a_forked_child_publishes_while_a_parent_thread_holds_the_publication_lock() -> (
    None
):
    """Review item on PR 771: a thread of the parent may hold the process's
    publication lock at a fork. That thread does not exist in the child, whose first
    publication must not wait for it for ever."""
    lock = repository_module._publication_write_lock  # pyright: ignore[reportPrivateUsage]  # the inherited lock is the subject
    job = cp.make_job("forked", 1)
    taken, release = threading.Event(), threading.Event()

    def hold() -> None:
        with lock:
            taken.set()
            _ = release.wait(30)

    holder = threading.Thread(target=hold)
    holder.start()
    assert taken.wait(10)
    try:
        with warnings.catch_warnings():
            # Python warns of a fork with threads: that is what is tested.
            warnings.simplefilter("ignore")
            pid = os.fork()
        if pid == 0:  # the child: never returns to pytest
            code = 1
            try:
                # In memory: a store whose runtime the parent started may not
                # survive a fork, and the lock, not the store, is the subject.
                database = InMemoryArrowDatabase()
                published = PipelineRepository(database).publish(job)
                code = 0 if published.version == 1 else 2
            except BaseException:  # noqa: BLE001  # reported by the parent's status
                traceback.print_exc()
            finally:
                os._exit(code)
        status: int | None = None
        for _ in range(3000):
            done, found = os.waitpid(pid, os.WNOHANG)
            if done:
                status = os.waitstatus_to_exitcode(found)
                break
            time.sleep(0.01)
        if status is None:
            os.kill(pid, signal.SIGKILL)
            _ = os.waitpid(pid, 0)
        assert status == 0, "the child waited for the lock" if status is None else ""
    finally:
        release.set()
        holder.join(10)
