"""The writer leases a job run holds on the writable SpiralDB databases it writes
(ITL-1844, ITL-1900).

A writable SpiralDB database (``SpiralDBConnector(..., writable=True)``) has one writer
at a time. A job run (``job.run()``, ``job.run_async()`` or a job node's ``run()``)
takes the writer lease of a writable dataset it may write (``database_writes``) lazily,
at its first write to the dataset, and releases it when the run ends, also when it
fails. A run that writes nothing takes no lease.

Before it checks a source or reads anything, the run observes the dataset's newest lease
generation (``spiraldb_lease.observe``: one listing, possibly paged, an open of the
newest listed generation and a probe of the next; no state read). The listing is also
the run's catalog of the dataset's tables. At its
first write it claims the lease only if that generation is still the newest, at the same
snapshot version: otherwise another writer took or released a lease while the run read
the dataset, and the run is refused with nothing written
(``spiraldb_lease.LeaseChangedError``). So what a run read of a dataset is what it
would have read holding that dataset's lease from its start. The check is per dataset: a
refused claim does not undo writes the run made to another dataset. A second writer is refused at its
first write (``LeaseBusyError``), before anything is written; it may compute before. A
node that delivers side effects reads its log without the lease and claims it just
before its first delivery (``SpiralDBRunLookupProtocol.spiral_claim_writer_lease``):
the claim's check of the observed generation is what makes that read current, so no
delivery follows a read another writer has made out of date. A database write with no lease held is refused (``SpiralDBLeaseRequiredError``,
raised by ``spiraldb_tables``).

One lease per dataset: several writable connectors on one dataset (a job's database and
its result database, a cached source's database) share the one lease the run takes. The
lease is refuse-only: no waiting, no taking over, no expiry (``spiraldb_lease``).
"""

from __future__ import annotations

import contextlib
import os
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from typing import TYPE_CHECKING, Any

from orcapod.databases import spiraldb_lease
from orcapod.databases.spiraldb_connector import require_same_process
from orcapod.databases.spiraldb_tables import WriterLease

if TYPE_CHECKING:
    from orcapod.databases.spiraldb_connector import SpiralDBConnector


def writable_connectors(databases: Iterable[object]) -> list[SpiralDBConnector]:
    """The distinct writable SpiralDB connectors under ``databases``, in the order met.

    Args:
        databases: Databases a run may write, through ``ExtensionAwareDatabase``
            views too; ``None`` entries are skipped.

    Returns:
        Each writable connector once (by object).
    """
    from orcapod.databases.connector_arrow_database import ConnectorArrowDatabase
    from orcapod.databases.extension_aware_database import unwrap_database_views

    found: list[SpiralDBConnector] = []
    for given in databases:
        database = unwrap_database_views(
            given
        )  # a writable database under a library view is leased too
        if not isinstance(database, ConnectorArrowDatabase):
            continue
        connector = database._spiral_connector  # pyright: ignore[reportPrivateUsage]  # the database's connector, read by the one module that leases it
        if connector is not None and not any(connector is c for c in found):
            found.append(connector)
    return found


RECENTLY_VERIFIED_SECONDS = 60.0
"""A lease verified this many seconds ago or less recently is verified again before the
first write after its acquisition; one verified more recently is not (ITL-1901)."""

_clock: Callable[[], float] = time.monotonic
"""The clock the time since a lease's verification is read from (tests replace it)."""


def _verify_unless_recent(
    client: Any, lease: spiraldb_lease.Lease, verified_at: float
) -> bool:  # pyright: ignore[reportExplicitAny]  # the SDK client
    """Verify ``lease`` before a write, unless its acquisition verified it within
    ``RECENTLY_VERIFIED_SECONDS``.

    Interim (ITL-1901): the acquisition verifies the claim, so a second read of the
    lease state moments later finds what it found, and costs a service call. A longer
    gap verifies again, as every first write did before.

    Returns:
        Whether it verified now: until it has, every later write asks again, so a
        write made 60 seconds or more after the acquisition (after a side-effect
        node's claim and a long delivery) still verifies once.
    """
    if _clock() - verified_at < RECENTLY_VERIFIED_SECONDS:
        return False
    spiraldb_lease.check(client, lease)
    return True


@contextlib.contextmanager
def database_writes(databases: Iterable[object], *, owner: str) -> Iterator[None]:
    """Hold the writer lease of every writable SpiralDB database dataset among
    ``databases`` from the body's first write to each dataset (ITL-1900).

    On entry, each dataset's newest lease generation is observed (one listing, possibly
    paged, an open of the newest listed generation and a probe of the next; nothing is
    read from the lease). A dataset's lease is acquired at the body's
    first write to it (a create or an append; a side-effect node's claim before its
    first delivery), only if the generation and its snapshot version are still those
    observed: otherwise ``LeaseChangedError``, since another writer may have written
    what the body read. A body that writes nothing acquires nothing. Each acquired lease
    is released when the body ends, also when it raises (or is cancelled or
    interrupted). Every release is attempted, also after one fails or is interrupted
    (also while letting go of the lease locally). An interruption of a release
    (``KeyboardInterrupt``, ``CancelledError``, ``SystemExit``) is never swallowed: it
    raises once every release was attempted, ahead of any ordinary release failure,
    after a body that raised or was itself interrupted too (chained from the body's
    error, which is its ``__cause__``). A release that fails with an error after the
    body raised is added as a note to the body's error; after a body that succeeded the
    first failure raises. A body that failed because a claim was refused raises that
    refusal, whichever error wrapped it on the way (a node's commit), with a note
    naming that error.

    Args:
        databases: The databases the run may write. Nothing happens when none is a
            writable SpiralDB database.
        owner: Who holds the leases, shown to a refused second writer.

    Raises:
        LeaseBusyError: If another writer holds a dataset at the body's first write to
            it, or wrote it since the observation (``LeaseChangedError``); nothing was
            written by that write.
        LeaseError: If a lease cannot be verified, or released after the body
            succeeded (the run's writes are committed then; the message says how to
            clear the lease).
        Exception: As ``spiraldb_lease.observe``, if an observation fails; nothing of
            the body ran.
    """
    groups: dict[tuple[str, str, str], list[SpiralDBConnector]] = {}
    for connector in writable_connectors(databases):
        groups.setdefault(connector._writer_lease_key(), []).append(connector)  # pyright: ignore[reportPrivateUsage]  # the lease is taken by this module only
    held: list[tuple[list[Any], WriterLease, Callable[[], None]]] = []  # pyright: ignore[reportExplicitAny]  # SpiralDBTables
    lazies: list[_LazyLease] = []
    try:
        for connectors in groups.values():
            # The database tables holding this lease, each once (every writable
            # connector has its own, ``share_client`` copies too; a repeat is skipped
            # all the same).
            holding: list[Any] = []  # pyright: ignore[reportExplicitAny]  # SpiralDBTables
            lazy = _LazyLease(connectors[0], owner)
            lazies.append(lazy)
            held.append((holding, lazy.writer, lazy.release))
            for connector in connectors:
                tables = _tables(connector)
                if not any(tables is t for t in holding):
                    # Recorded first, so an interruption once the lease is attached
                    # still lets go of it (a let-go clears only this check).
                    holding.append(tables)
                    tables.hold_lease(lazy.writer)
    except BaseException as error:
        _release_all(held, error)
        raise
    try:
        yield
    except BaseException as error:
        refused = _refusal_behind(error, lazies)
        _release_all(held, error if refused is None else refused)
        if refused is None:
            raise
        # The run stopped because a first write was refused its lease; whichever route
        # wrapped the refusal (a node's commit, a flush), the refusal is what the
        # caller sees (ITL-1900).
        refused.add_note(f"The run stopped with: {type(error).__name__}: {error}")
        raise refused from None
    _release_all(held, None)


def _refusal_behind(
    error: BaseException, lazies: list[_LazyLease]
) -> spiraldb_lease.LeaseBusyError | None:
    """The claim refusal of one of ``lazies`` that ``error`` is or was raised from, if
    any; never for an interruption."""
    if not isinstance(error, Exception):
        return None
    refusals = [lazy.refused for lazy in lazies if lazy.refused is not None]
    seen: list[BaseException] = []
    current: BaseException | None = error
    while current is not None and not any(current is s for s in seen):
        if any(current is r for r in refusals):
            assert isinstance(current, spiraldb_lease.LeaseBusyError)
            return current
        seen.append(current)
        current = current.__cause__ or current.__context__
    return None


class _LazyLease:
    """A dataset's writer lease, claimed at the run's first write (ITL-1900).

    Made when the run starts: it observes the dataset's newest lease generation then
    (``spiraldb_lease.observe``). The first call of ``writer`` (the first write, or a
    side-effect node's claim) acquires the lease, only if that generation is unchanged,
    and verifies it; the same call verifies it once more before the first write,
    unless the acquisition verified it within ``RECENTLY_VERIFIED_SECONDS``
    (ITL-1901).

    Args:
        connector: A writable connector of the dataset.
        owner: Who holds the lease, shown to a refused second writer.

    Raises:
        Exception: As ``spiraldb_lease.observe``, if the observation fails.
    """

    def __init__(self, connector: SpiralDBConnector, owner: str) -> None:
        client, project_id, dataset = connector._writer_lease_target()  # pyright: ignore[reportPrivateUsage]  # the lease is taken by this module only
        self._client: Any = client  # pyright: ignore[reportExplicitAny]  # the SDK client
        self._project_id: str = project_id
        self._dataset: str = dataset
        self._owner: str = owner
        self._pid: int = os.getpid()
        self._observed: spiraldb_lease.Observed = spiraldb_lease.observe(
            client, project_id, dataset
        )
        self._lease: spiraldb_lease.Lease | None = None
        self._verified_at: float = 0.0
        self._checked: bool = False
        # The refusal of the claim, if it was refused: nothing was written then.
        self.refused: spiraldb_lease.LeaseBusyError | None = None
        self.writer: WriterLease = WriterLease(self._claim)
        # The observation's listing is the run's first view of the dataset.
        if self._observed.tables is not None:
            self.writer.start_catalog(self._observed.tables)

    def _claim(self) -> None:
        """Acquire the lease on first use, then verify it once."""
        require_same_process(self._pid)
        # The run's lock: a racing first write on another thread waits for this one's
        # claim, so the run takes one lease.
        with self.writer.lock:
            if self._lease is None:

                def claimed(lease: spiraldb_lease.Lease) -> None:
                    # Called once the acquisition verified the claim.
                    self._lease = lease
                    self._verified_at = _clock()

                try:
                    _ = spiraldb_lease.acquire(
                        self._client,
                        self._project_id,
                        self._dataset,
                        owner=self._owner,
                        on_claim=claimed,
                        expected=self._observed,
                    )
                except spiraldb_lease.LeaseBusyError as refusal:
                    self.refused = refusal
                    raise
            if not self._checked:
                assert self._lease is not None
                # Interim (ITL-1901): skipped within RECENTLY_VERIFIED_SECONDS of the
                # acquisition's own verification.
                self._checked = _verify_unless_recent(
                    self._client, self._lease, self._verified_at
                )

    def release(self) -> None:
        """Release the lease if it was claimed."""
        if self._lease is not None:
            spiraldb_lease.release(self._client, self._lease)


def take_lease(
    connector: SpiralDBConnector,
    owner: str,
    *,
    on_taken: Callable[[WriterLease, Callable[[], None]], None] | None = None,
) -> tuple[WriterLease, Callable[[], None]]:
    """Acquire the writer lease of a writable connector's dataset (``spiraldb_lease``).

    Args:
        connector: A writable SpiralDB connector.
        owner: Who holds it, shown to a refused second writer.
        on_taken: Optional: given ``(check, release)`` once the claim is acquired,
            inside the acquisition's guard (``spiraldb_lease.acquire``'s ``on_claim``):
            if it raises or is interrupted, the claim is released before the error
            propagates.

    Returns:
        ``(check, release)``: verifies the lease on first use, unless the acquisition
        verified it within ``RECENTLY_VERIFIED_SECONDS`` (ITL-1901); releases it.

    Raises:
        LeaseBusyError: If another writer holds the dataset.
        LeaseError: If the claim cannot be verified.
    """
    client, project_id, dataset = connector._writer_lease_target()  # pyright: ignore[reportPrivateUsage]  # the lease is taken by this module only
    taken: list[tuple[WriterLease, Callable[[], None]]] = []

    def claimed(lease: spiraldb_lease.Lease) -> None:
        checked = False
        lock = threading.Lock()
        # Called once the acquisition verified the claim.
        verified_at = _clock()

        def check() -> None:
            nonlocal checked
            require_same_process(lease.pid)
            with lock:
                if not checked:
                    # Interim (ITL-1901): skipped within RECENTLY_VERIFIED_SECONDS of
                    # the acquisition's own verification.
                    checked = _verify_unless_recent(client, lease, verified_at)

        def release() -> None:
            spiraldb_lease.release(client, lease)

        writer = WriterLease(check)
        taken.append((writer, release))
        if on_taken is not None:
            on_taken(writer, release)

    _ = spiraldb_lease.acquire(
        client, project_id, dataset, owner=owner, on_claim=claimed
    )
    return taken[0]


def _tables(connector: SpiralDBConnector) -> Any:  # pyright: ignore[reportExplicitAny]  # SpiralDBTables; a writable connector always has them while open
    tables = connector._writable_tables()  # pyright: ignore[reportPrivateUsage]  # the lease is handed to the database by this module only
    if tables is None:
        raise RuntimeError("not a writable SpiralDB connector")
    return tables


def _release_all(
    held: list[tuple[list[Any], WriterLease, Callable[[], None]]],  # pyright: ignore[reportExplicitAny]  # SpiralDBTables
    error: BaseException | None,
) -> None:
    """Let go of and release every lease in ``held``, each attempted whatever failed.

    Args:
        held: The leases taken, with the database tables that hold each.
        error: The body's error, ``None`` when the body succeeded.

    Raises:
        BaseException: The first interruption (``KeyboardInterrupt``,
            ``CancelledError``, ``SystemExit``) of a let-go or release, chained from
            the body's error when the body failed (with an error or itself
            interrupted); otherwise, after a successful body, the first failed
            release. Any other failure is a note on the error raised (on the body's
            error when the body failed and nothing was interrupted).
    """
    failures: list[BaseException] = []
    for holding, check, release in reversed(held):
        for tables in holding:
            try:
                tables.let_go_of_lease(check)
            except BaseException as exc:  # noqa: BLE001  # an interruption too: the remote release is still attempted
                failures.append(exc)
                # Let go again (idempotent), so the next run on these tables is not
                # refused for a lease still attached.
                try:
                    tables.let_go_of_lease(check)
                except BaseException as again:  # noqa: BLE001  # reported with the others
                    failures.append(again)
        # What the run read under the lease ends with it (ITL-1899); an interruption
        # here still lets the remote release be attempted.
        try:
            check.forget_reads()
        except BaseException as exc:  # noqa: BLE001  # reported with the others
            failures.append(exc)
        try:
            release()
        except BaseException as exc:  # noqa: BLE001  # an interrupted release too: every lease is released; failures are reported below
            failures.append(exc)
    if not failures:
        return
    interruptions = [f for f in failures if not isinstance(f, Exception)]
    if error is not None and not interruptions:
        # The body's error is raised by the caller; every failure is a note on it.
        for failure in failures:
            error.add_note(
                f"Releasing the SpiralDB writer lease also failed: {failure}"
            )
        return
    # An interruption outranks an ordinary failure: it stops the program.
    primary = interruptions[0] if interruptions else failures[0]
    for failure in failures:
        if failure is not primary:
            primary.add_note(
                f"Releasing another SpiralDB writer lease failed: {failure}"
            )
    if error is not None:
        # An interruption after a body that failed (an error, or interrupted itself):
        # the body's error is its cause.
        raise primary from error
    raise primary
