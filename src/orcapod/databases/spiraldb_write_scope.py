"""The writer leases a job run holds on the SpiralDB stores it writes (ITL-1844).

A SpiralDB store (``SpiralDBConnector(..., store=True)``) has one writer at a time. A
job run (``job.run()``, ``job.run_async()`` or a job node's ``run()``) takes the writer
lease of every store dataset it may write (``store_writes``) before it checks a source,
computes or writes anything, and releases each lease when it ends, also when it fails.
A second writer is refused when it asks for the lease (``LeaseBusyError``), so before it
writes. A store write with no lease held is refused (``SpiralDBStoreLeaseRequiredError``,
raised by ``spiraldb_store_tables``).

One lease per dataset: several store connectors on one dataset (a job's database and its
result database, a cached source's database) share the one lease the run takes. The lease
is refuse-only: no waiting, no taking over, no expiry (``spiraldb_lease``).
"""

from __future__ import annotations

import contextlib
from collections.abc import Callable, Iterable, Iterator
from typing import TYPE_CHECKING, Any

from orcapod.databases import spiraldb_lease

if TYPE_CHECKING:
    from orcapod.databases.spiraldb_connector import SpiralDBConnector


def store_connectors(databases: Iterable[object]) -> list[SpiralDBConnector]:
    """The distinct SpiralDB store connectors under ``databases``, in the order met.

    Args:
        databases: Databases a run may write, through ``ExtensionAwareDatabase``
            views too; ``None`` entries are skipped.

    Returns:
        Each store connector once (by object).
    """
    from orcapod.databases.connector_arrow_database import ConnectorArrowDatabase
    from orcapod.databases.extension_aware_database import unwrap_database_views

    found: list[SpiralDBConnector] = []
    for given in databases:
        database = unwrap_database_views(
            given
        )  # a store under a library view is leased too
        if not isinstance(database, ConnectorArrowDatabase):
            continue
        connector = database._spiral_connector  # pyright: ignore[reportPrivateUsage]  # the store's connector, read by the one module that leases it
        if connector is not None and not any(connector is c for c in found):
            found.append(connector)
    return found


@contextlib.contextmanager
def store_writes(databases: Iterable[object], *, owner: str) -> Iterator[None]:
    """Hold the writer lease of every SpiralDB store dataset among ``databases``.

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
            SpiralDB store.
        owner: Who holds the leases, shown to a refused second writer.

    Raises:
        LeaseBusyError: If another writer holds one of the datasets; nothing of the
            body ran.
        LeaseError: If a lease cannot be verified, or released after the body
            succeeded (the run's writes are committed then; the message says how to
            clear the lease).
    """
    groups: dict[tuple[str, str, str], list[SpiralDBConnector]] = {}
    for connector in store_connectors(databases):
        groups.setdefault(connector._writer_lease_key(), []).append(connector)  # pyright: ignore[reportPrivateUsage]  # the lease is taken by this module only
    held: list[tuple[list[Any], Callable[[], None], Callable[[], None]]] = []  # pyright: ignore[reportExplicitAny]  # StoreTables
    try:
        for connectors in groups.values():
            # The store tables holding this lease, each once (every store connector has
            # its own, ``share_client`` copies too; a repeat is skipped all the same).
            holding: list[Any] = []  # pyright: ignore[reportExplicitAny]  # StoreTables

            def register(
                check: Callable[[], None],
                release: Callable[[], None],
                holding: list[Any] = holding,  # pyright: ignore[reportExplicitAny]  # StoreTables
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
    on_taken: Callable[[Callable[[], None], Callable[[], None]], None] | None = None,
) -> tuple[Callable[[], None], Callable[[], None]]:
    """Acquire the writer lease of a store connector's dataset (``spiraldb_lease``).

    Args:
        connector: A SpiralDB store connector.
        owner: Who holds it, shown to a refused second writer.
        on_taken: Optional: given ``(check, release)`` once the claim is verified,
            inside the acquisition's guard (``spiraldb_lease.acquire``'s ``on_claim``):
            if it raises or is interrupted, the claim is released before the error
            propagates.

    Returns:
        ``(check, release)``: verifies the lease is still held; releases it.

    Raises:
        LeaseBusyError: If another writer holds the dataset.
        LeaseError: If the claim cannot be verified.
    """
    client, project_id, dataset = connector._writer_lease_target()  # pyright: ignore[reportPrivateUsage]  # the lease is taken by this module only
    taken: list[tuple[Callable[[], None], Callable[[], None]]] = []

    def claimed(lease: spiraldb_lease.Lease) -> None:
        def check() -> None:
            spiraldb_lease.check(client, lease)

        def release() -> None:
            spiraldb_lease.release(client, lease)

        taken.append((check, release))
        if on_taken is not None:
            on_taken(check, release)

    _ = spiraldb_lease.acquire(
        client, project_id, dataset, owner=owner, on_claim=claimed
    )
    return taken[0]


def _tables(connector: SpiralDBConnector) -> Any:  # pyright: ignore[reportExplicitAny]  # StoreTables; a store connector always has them while open
    tables = connector._store_tables()  # pyright: ignore[reportPrivateUsage]  # the lease is handed to the store by this module only
    if tables is None:
        raise RuntimeError("not a SpiralDB store connector")
    return tables


def _release_all(
    held: list[tuple[list[Any], Callable[[], None], Callable[[], None]]],  # pyright: ignore[reportExplicitAny]  # StoreTables
    error: BaseException | None,
) -> None:
    """Let go of and release every lease in ``held``, each attempted whatever failed.

    Args:
        held: The leases taken, with the store tables that hold each.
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
