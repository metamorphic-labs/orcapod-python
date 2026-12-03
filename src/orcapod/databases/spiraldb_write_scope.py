"""The writer leases a job run holds on the writable SpiralDB databases it writes
(ITL-1844).

A writable SpiralDB database (``SpiralDBConnector(..., writable=True)``) has one writer
at a time. A job run (``job.run()``, ``job.run_async()`` or a job node's ``run()``)
takes the writer lease of every writable dataset it may write (``database_writes``)
before it checks a source, computes or writes anything, and releases each lease when it
ends, also when it fails. A second writer is refused when it asks for the lease
(``LeaseBusyError``), so before it writes. A database write with no lease held is
refused (``SpiralDBLeaseRequiredError``, raised by ``spiraldb_tables``).

One lease per dataset: several writable connectors on one dataset (a job's database and
its result database, a cached source's database) share the one lease the run takes. The
lease is refuse-only: no waiting, no taking over, no expiry (``spiraldb_lease``).
"""

from __future__ import annotations

import contextlib
import threading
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


@contextlib.contextmanager
def database_writes(databases: Iterable[object], *, owner: str) -> Iterator[None]:
    """Hold the writer lease of every writable SpiralDB database dataset among
    ``databases``.

    Every lease is acquired before the body runs; a refused one releases those already
    taken and raises. Each lease is released when the body ends, also when it raises
    (or is cancelled or interrupted). Every release is attempted, also after one fails
    or is interrupted (also while letting go of the lease locally). An interruption of
    a release (``KeyboardInterrupt``, ``CancelledError``, ``SystemExit``) is never
    swallowed: it raises once every release was attempted, ahead of any ordinary
    release failure, after a body that raised or was itself interrupted too (chained
    from the body's error, which is its ``__cause__``). A release that fails with an error after the body raised is
    added as a note to the body's error; after a body that succeeded the first failure
    raises.

    Args:
        databases: The databases the run may write. Nothing happens when none is a
            writable SpiralDB database.
        owner: Who holds the leases, shown to a refused second writer.

    Raises:
        LeaseBusyError: If another writer holds one of the datasets; nothing of the
            body ran.
        LeaseError: If a lease cannot be verified, or released after the body
            succeeded (the run's writes are committed then; the message says how to
            clear the lease).
    """
    groups: dict[tuple[str, str, str], list[SpiralDBConnector]] = {}
    for connector in writable_connectors(databases):
        groups.setdefault(connector._writer_lease_key(), []).append(connector)  # pyright: ignore[reportPrivateUsage]  # the lease is taken by this module only
    held: list[tuple[list[Any], WriterLease, Callable[[], None]]] = []  # pyright: ignore[reportExplicitAny]  # SpiralDBTables
    try:
        for connectors in groups.values():
            # The database tables holding this lease, each once (every writable
            # connector has its own, ``share_client`` copies too; a repeat is skipped
            # all the same).
            holding: list[Any] = []  # pyright: ignore[reportExplicitAny]  # SpiralDBTables

            def register(
                check: WriterLease,
                release: Callable[[], None],
                holding: list[Any] = holding,  # pyright: ignore[reportExplicitAny]  # SpiralDBTables
            ) -> None:
                held.append((holding, check, release))

            # The claim is recorded in ``held`` inside the acquisition's guard: an
            # interruption either finds it there or is reconciled by the acquisition.
            check, _ = take_lease(connectors[0], owner, on_taken=register)
            for connector in connectors:
                tables = _tables(connector)
                if not any(tables is t for t in holding):
                    # Recorded first, so an interruption once the lease is attached
                    # still lets go of it (a let-go clears only this check).
                    holding.append(tables)
                    tables.hold_lease(check)
    except BaseException as error:
        _release_all(held, error)
        raise
    try:
        yield
    except BaseException as error:
        _release_all(held, error)
        raise
    _release_all(held, None)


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
        ``(check, release)``: verifies the lease on first use; releases it.

    Raises:
        LeaseBusyError: If another writer holds the dataset.
        LeaseError: If the claim cannot be verified.
    """
    client, project_id, dataset = connector._writer_lease_target()  # pyright: ignore[reportPrivateUsage]  # the lease is taken by this module only
    taken: list[tuple[WriterLease, Callable[[], None]]] = []

    def claimed(lease: spiraldb_lease.Lease) -> None:
        checked = False
        lock = threading.Lock()

        def check() -> None:
            nonlocal checked
            require_same_process(lease.pid)
            with lock:
                if not checked:
                    spiraldb_lease.check(client, lease)
                    checked = True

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
        # What the run read under the lease ends with it (ITL-1899).
        check.forget_reads()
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
