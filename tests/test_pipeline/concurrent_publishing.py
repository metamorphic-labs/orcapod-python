"""Publishers that run at the same time, on threads or in processes (ITL-2257).

The functions here are importable by a spawned process: each worker opens its own
repository on a shared store and publishes, retrying after a conflict as a caller does.
"""

from __future__ import annotations

import fcntl
import threading
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from multiprocessing.synchronize import Barrier as ProcessBarrier
from pathlib import Path
from typing import IO, Literal, cast

import pyarrow as pa

from orcapod import (
    PipelineJob,
    PipelinePublicationConflictError,
    PipelineRepository,
    function_pod,
)
from orcapod.contexts import get_default_context_key
from orcapod.contexts.stored import with_data_context
from orcapod.databases import (
    ConnectorArrowDatabase,
    DeltaTableDatabase,
    InMemoryArrowDatabase,
    SpiralDBKeyedConnector,
)
from orcapod.databases.write_lock import WriteLock, WriteLockHandle
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.sources import DictSource
from tests.test_databases import fake_spiral_sdk

Backend = Literal["delta", "spiral", "spiral-unlocked"]

# Bounds every wait: a publisher that never gets its turn fails the test.
WAIT_SECONDS = 60
# A publisher retries after each conflict; with N publishers N - 1 retries suffice.
MAX_ATTEMPTS = 20
_process_barrier: ProcessBarrier | None = None


@function_pod(output_keys="total")
def add(x: int, y: int) -> int:
    return x + y


def make_job(name: str, value: int) -> PipelineJob:
    """A job whose definition is told apart by ``value`` (its source)."""
    source = DictSource(
        data=[
            {"group": "a", "trial": 1, "x": value, "y": 1},
            {"group": "b", "trial": 2, "x": value, "y": 2},
        ],
        tag_columns=["group", "trial"],
        tag_only_columns=True,
        source_id=f"measurements_{value}",
    )
    job = PipelineJob(name=name, database=InMemoryArrowDatabase())
    with job:
        _ = add.pod(source, label="total")
    return job


class _FileLockHandle:
    def __init__(self, handle: IO[bytes]) -> None:
        self._handle = handle

    def release(self) -> None:
        fcntl.flock(self._handle, fcntl.LOCK_UN)
        self._handle.close()


@dataclass(frozen=True)
class FileWriteLock:
    """A ``WriteLock`` every thread and process opening ``path`` shares."""

    path: str

    def acquire(self, project_id: str, dataset: str) -> WriteLockHandle:
        handle = open(self.path, "a+b")  # noqa: SIM115  # closed by the handle's release
        fcntl.flock(handle, fcntl.LOCK_EX)
        return _FileLockHandle(handle)


def open_database(backend: Backend, root: Path) -> ArrowDatabaseProtocol:
    """Open the shared repository store as one publisher does.

    The SpiralDB backends need ``fake_spiral_sdk.install(root / "spiral")``.
    """
    if backend == "delta":
        return DeltaTableDatabase(str(root / "delta"))
    write_lock: WriteLock | None = (
        FileWriteLock(str(root / "write.lock")) if backend == "spiral" else None
    )
    return ConnectorArrowDatabase(
        SpiralDBKeyedConnector("p", "pipelines", writable=True, write_lock=write_lock)
    )


@contextmanager
def backend_installed(backend: Backend, root: Path) -> Iterator[None]:
    """Route SpiralDB calls to the fake store under ``root`` (nothing for Delta)."""
    with (
        nullcontext()
        if backend == "delta"
        else fake_spiral_sdk.install(root / "spiral")
    ):
        yield


@dataclass(frozen=True)
class Outcome:
    """What one publisher was told."""

    value: int
    version: int
    job_hash: str
    conflicts: int


def publish(
    backend: Backend,
    root: Path,
    name: str,
    value: int,
    barrier: threading.Barrier | ProcessBarrier,
    job: PipelineJob | None = None,
) -> Outcome:
    """Open a repository, wait for every publisher, then publish until it succeeds."""
    job = make_job(name, value) if job is None else job
    repository = PipelineRepository(open_database(backend, root))
    _ = barrier.wait(timeout=WAIT_SECONDS)
    for conflicts in range(MAX_ATTEMPTS):
        try:
            published = repository.publish(job)
        except PipelinePublicationConflictError:
            continue
        return Outcome(value, published.version, published.job_hash, conflicts)
    raise AssertionError(f"publisher {value} never published")


def init_process(barrier: ProcessBarrier) -> None:
    """Give a spawned pool worker the barrier it shares with the other workers."""
    global _process_barrier
    _process_barrier = barrier


def publish_in_process(arguments: tuple[Backend, str, str, int]) -> Outcome:
    """``publish`` in a spawned process, which installs the fake itself."""
    backend, root, name, value = arguments
    assert _process_barrier is not None
    with backend_installed(backend, Path(root)):
        return publish(backend, Path(root), name, value, _process_barrier)


def publish_on_threads(
    backend: Backend, root: Path, publishers: list[tuple[str, int]]
) -> list[Outcome]:
    """Publish one job per name and value, each on its own thread, all at once.

    The jobs are built first, on this thread: building is not what is tested.
    """
    jobs = [make_job(name, value) for name, value in publishers]
    barrier = threading.Barrier(len(publishers))
    outcomes: list[Outcome | BaseException | None] = [None] * len(publishers)

    def run(position: int) -> None:
        try:
            name, value = publishers[position]
            outcomes[position] = publish(
                backend, root, name, value, barrier, jobs[position]
            )
        except BaseException as error:  # noqa: BLE001  # reported by the caller
            barrier.abort()
            outcomes[position] = error

    threads = [
        threading.Thread(target=run, args=(position,), daemon=True)
        for position in range(len(publishers))
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=WAIT_SECONDS)
        assert not thread.is_alive(), "a publisher did not finish"
    for outcome in outcomes:
        if isinstance(outcome, BaseException):
            raise outcome
    return cast(list[Outcome], outcomes)


def write_record_in_this_process(
    root: str, path: tuple[str, ...], record_id: bytes, value: str
) -> None:
    """Write one row through a writable SpiralDB database on the fake store, as
    another writer process does."""
    with fake_spiral_sdk.install(root):
        database = ConnectorArrowDatabase(
            SpiralDBKeyedConnector("p", "pipelines", writable=True)
        )
        database.add_records(path, record_table(record_id, value), "__record_id")
        database.flush()


def record_table(record_id: bytes, value: str) -> pa.Table:
    """One row of the default data context: a record id and a value."""
    row = pa.table(
        {
            "__record_id": pa.array([record_id], pa.large_binary()),
            "value": pa.array([value], pa.large_string()),
        }
    )
    return with_data_context(row, get_default_context_key())
