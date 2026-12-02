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
    or is interrupted. An interruption of a release (``KeyboardInterrupt``,
    ``CancelledError``, ``SystemExit``) is never swallowed: it raises once every release
    was attempted, after a body that raised too (chained from the body's error, which
    is its ``__cause__``). A release that fails with an error after the body raised is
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
    groups: dict[tuple[str | None, str, str], list[SpiralDBConnector]] = {}
    for connector in store_connectors(databases):
        groups.setdefault(connector._writer_lease_key(), []).append(connector)  # pyright: ignore[reportPrivateUsage]  # the lease is taken by this module only
    held: list[
        tuple[list[SpiralDBConnector], Callable[[], None], Callable[[], None]]
    ] = []
    try:
        for connectors in groups.values():
            check, release = take_lease(connectors[0], owner)
            held.append((connectors, check, release))
            for connector in connectors:
                _tables(connector).hold_lease(check)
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
    connector: SpiralDBConnector, owner: str
) -> tuple[Callable[[], None], Callable[[], None]]:
    """Acquire the writer lease of a store connector's dataset (``spiraldb_lease``).

    Args:
        connector: A SpiralDB store connector.
        owner: Who holds it, shown to a refused second writer.

    Returns:
        ``(check, release)``: verifies the lease is still held; releases it.

    Raises:
        LeaseBusyError: If another writer holds the dataset.
        LeaseError: If the claim cannot be verified.
    """
    client, project_id, dataset = connector._writer_lease_target()  # pyright: ignore[reportPrivateUsage]  # the lease is taken by this module only
    lease = spiraldb_lease.acquire(client, project_id, dataset, owner=owner)

    def check() -> None:
        spiraldb_lease.check(client, lease)

    def release() -> None:
        spiraldb_lease.release(client, lease)

    return check, release


def _tables(connector: SpiralDBConnector) -> Any:  # pyright: ignore[reportExplicitAny]  # StoreTables; a store connector always has them while open
    tables = connector._store_tables()  # pyright: ignore[reportPrivateUsage]  # the lease is handed to the store by this module only
    if tables is None:
        raise RuntimeError("not a SpiralDB store connector")
    return tables


def _release_all(
    held: list[tuple[list[SpiralDBConnector], Callable[[], None], Callable[[], None]]],
    error: BaseException | None,
) -> None:
    """Let go of and release every lease in ``held``.

    Args:
        held: The leases taken, with their connectors.
        error: The body's error, which a release failing with an error is noted on;
            ``None`` when the body succeeded, and the first failed release then raises.

    Raises:
        BaseException: The first interruption of a release (chained from the body's
            error, if any), or after a successful body the first failed release.
    """
    failure: BaseException | None = None
    for connectors, check, release in reversed(held):
        for connector in connectors:
            with contextlib.suppress(RuntimeError):  # closed: holds nothing any more
                _tables(connector).let_go_of_lease(check)
        try:
            release()
        except BaseException as exc:  # noqa: BLE001  # an interrupted release too: every lease is released; failures are reported below
            interrupted = not isinstance(exc, Exception)
            if error is not None and not (interrupted and isinstance(error, Exception)):
                error.add_note(
                    f"Releasing the SpiralDB writer lease also failed: {exc}"
                )
            elif failure is None:
                failure = exc
            else:
                failure.add_note(
                    f"Releasing another SpiralDB writer lease failed: {exc}"
                )
    if failure is not None:
        if error is not None:
            # An interruption of a release after a body that failed with an error:
            # the interruption stops the program, with the body's error as its cause.
            raise failure from error
        raise failure
