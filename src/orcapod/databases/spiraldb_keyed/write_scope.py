"""The write scopes of writable SpiralDB databases (ITL-1899).

A writable SpiralDB database (``SpiralDBKeyedConnector(..., writable=True)``) is written by
one writer process at a time: Orcapod assumes it and does not check it. Concurrent
writers in several processes are not supported; with two, a run can store results
twice, deliver side effects twice, and overwrite a cached source instead of refusing.

Every write happens in a scope of its dataset. A job run (``job.run()``,
``job.run_async()`` or a job node's ``run()``) opens one scope per writable dataset it
may write (``database_writes``), for the whole run; a write outside a run (a
``CachedSource`` read outside a run, a ``ConnectorArrowDatabase`` flushed directly)
opens one of its own for that call (``one_call_scope``). A scope's state
(``spiraldb_keyed.tables.RunState``) holds what the scope read of the dataset: the key index,
the catalog (one listing of the dataset on first use) and the kept reads. It is
shared by the scope's connectors of the dataset, and forgotten when the scope ends.

At most one scope of a dataset is open in a process. Cache stores used in the same
invocation join its open scope and share its key index and lock. A different execution
opening a scope on the same dataset raises ``SpiralDBScopeOpenError`` before it reads
or writes that dataset.

Each scope calls its dataset's ``WriteLock`` (``write_lock``; ``NoWriteLock`` by
default): ``acquire`` before the scope's first create or append to the dataset, and
before a side-effect node's first delivery or a context-taking function's first call
(``SpiralDBRunLookupProtocol.spiral_acquire_write_lock``); ``release`` when the scope
ends, also when it fails, only after an ``acquire`` that returned. A scope that writes
nothing acquires nothing. An error ``acquire`` raises is what the run raises, unchanged,
whichever error wrapped it on the way (a node's commit).
"""

from __future__ import annotations

import contextlib
import threading
from asyncio import CancelledError
from collections.abc import Iterable, Iterator
from contextvars import ContextVar
from typing import TYPE_CHECKING

from orcapod.databases.spiraldb_keyed.tables import RunState, active_run_states
from orcapod.databases.write_lock import NoWriteLock, WriteLockHandle
from orcapod.errors import OrcapodDatabaseWriteError, SpiralDBScopeOpenError
from orcapod.protocols.spiraldb_run import invocation_boundary

if TYPE_CHECKING:
    from orcapod.databases.spiraldb_keyed.connector import SpiralDBKeyedConnector
    from orcapod.databases.spiraldb_keyed.tables import SpiralDBTables

_open_scopes: dict[tuple[str, str], _DatasetScope] = {}
"""Open scopes by (project, dataset) in this process."""

_open_scopes_lock = threading.Lock()


_invocation_scopes: ContextVar[dict[tuple[str, str, str], _DatasetScope]] = ContextVar(
    "spiraldb_invocation_scopes", default={}
)
"""The dataset scopes that cache writes can join in their current execution."""

_source_streams: ContextVar[frozenset[int]] = ContextVar(
    "spiraldb_source_streams", default=frozenset()
)
"""The source streams delegated by the current execution's job graph."""


def writable_connectors(databases: Iterable[object]) -> list[SpiralDBKeyedConnector]:
    """The distinct writable SpiralDB connectors under ``databases``, in the order met.

    Args:
        databases: Databases a run may write, through ``ExtensionAwareDatabase``
            views too; ``None`` entries are skipped.

    Returns:
        Each writable connector once (by object).
    """
    from orcapod.databases.connector_arrow_database import ConnectorArrowDatabase
    from orcapod.databases.extension_aware_database import unwrap_database_views

    found: list[SpiralDBKeyedConnector] = []
    for given in databases:
        database = unwrap_database_views(given)  # a library view's database too
        if not isinstance(database, ConnectorArrowDatabase):
            continue
        connector = database._spiral_connector  # pyright: ignore[reportPrivateUsage]  # the database's connector, read by the one module that scopes it
        if connector is not None and not any(connector is c for c in found):
            found.append(connector)
    return found


@contextlib.contextmanager
def database_writes(
    databases: Iterable[object], *, source_streams: Iterable[object] = ()
) -> Iterator[None]:
    """Open one write scope per writable SpiralDB dataset among ``databases`` for the
    body, attached to each of its connectors there.

    Each dataset is listed once on first use (the scope's catalog; a listing
    that fails leaves the scope without one, and tables are then found by name). Its
    ``WriteLock`` is acquired at the body's first write to it and released when the
    body ends, also when it raises (or is cancelled or interrupted). Every release is
    attempted, also after one fails or is interrupted. An interruption of a release
    (``KeyboardInterrupt``, ``CancelledError``, ``SystemExit``) is never swallowed: it
    raises once every release was attempted, ahead of any ordinary failure, chained from
    the body's error when the body failed. A release that fails with an error after the
    body raised is a note on the body's error; after a body that succeeded the first
    failure raises. A body that failed because a lock's ``acquire`` raised raises that
    error, whichever error wrapped it on the way.

    Args:
        databases: The databases the run may write. Nothing happens when none is a
            writable SpiralDB database.
        source_streams: Live pod streams the job delegates to for its source rows.

    Raises:
        SpiralDBScopeOpenError: If a scope of one of the datasets is open in this
            process already; nothing of the body ran.
        Exception: Whatever a ``WriteLock`` raises, unchanged; nothing was written to
            that dataset after it.
    """
    token = _source_streams.set(frozenset(map(id, source_streams)))
    try:
        with invocation_boundary(), _connector_scopes(writable_connectors(databases)):
            yield
    finally:
        _source_streams.reset(token)


def stream_writes(
    stream: object, databases: Iterable[object]
) -> contextlib.AbstractContextManager[None]:
    """Join only for streams delegated by the current job's graph."""
    if id(stream) in _source_streams.get():
        return invocation_writes(databases)
    return database_writes(databases)


@contextlib.contextmanager
def one_call_scope(
    connector: SpiralDBKeyedConnector, *, invocation: bool = False
) -> Iterator[None]:
    """Open a scope for one direct call, or join the enclosing invocation's scope.

    Args:
        connector: A writable SpiralDB connector.
        invocation: Whether the call may join its execution's scope.

    Raises:
        SpiralDBScopeOpenError: If a scope of the dataset is open in this process.
        Exception: Whatever its ``WriteLock`` raises, unchanged.
    """
    with _connector_scopes([connector], join=invocation):
        yield


def invocation_writes(
    databases: Iterable[object],
) -> contextlib.AbstractContextManager[None]:
    """Give an invocation one scope per dataset across all of its cache stores."""
    return _connector_scopes(writable_connectors(databases), join=True)


@contextlib.contextmanager
def _connector_scopes(
    writable: list[SpiralDBKeyedConnector], *, join: bool = False
) -> Iterator[None]:
    """``database_writes`` over writable connectors."""
    groups: dict[tuple[str, str, str], list[SpiralDBKeyedConnector]] = {}
    for connector in writable:
        groups.setdefault(connector._write_scope_key(), []).append(connector)  # pyright: ignore[reportPrivateUsage]  # scopes are opened by this module only
    inherited = _invocation_scopes.get() if join else {}
    owned: dict[tuple[str, str, str], _DatasetScope] = {}
    scopes: list[_DatasetScope] = []
    try:
        for key, connectors in groups.items():
            enclosing = inherited.get(key)
            if enclosing is not None and enclosing.join(connectors):
                continue
            scope = _DatasetScope(key, connectors)
            owned[key] = scope
            scopes.append(scope)
            scope.open(connectors)
    except BaseException as error:
        _close_all(scopes, error)
        raise
    if join and not owned:
        yield
        return
    invocation_token = _invocation_scopes.set(inherited | owned)
    states = frozenset(s.state for s in scopes)
    if join:
        states |= active_run_states.get()
    token = active_run_states.set(states)
    try:
        try:
            yield
        except BaseException as error:
            refused = _refusal_behind(error, scopes)
            _close_all(scopes, error if refused is None else refused)
            if refused is None or refused is error:
                raise
            raise refused from None
        _close_all(scopes, None)
    finally:
        active_run_states.reset(token)
        _invocation_scopes.reset(invocation_token)


def _refusal_behind(
    error: BaseException, scopes: list[_DatasetScope]
) -> BaseException | None:
    """Recover a provider error when every exception leads to the same refusal."""
    refusals = [scope.refused for scope in scopes if scope.refused is not None]

    def find(current: BaseException, seen: set[int]) -> BaseException | None:
        """Match every leaf of a group, guarding against cycles in chaining."""
        if id(current) in seen:
            return None
        if any(current is refusal for refusal in refusals):
            return current
        seen = seen | {id(current)}
        if isinstance(current, BaseExceptionGroup):
            first, *rest = current.exceptions
            refusal = find(first, seen)
            if refusal is not None and all(
                find(child, seen) is refusal for child in rest
            ):
                return refusal
            return None
        cause = current.__cause__
        if cause is None and not current.__suppress_context__:
            # Async orchestration can raise out of a task group's handler.
            # A plain implicit context can just be an earlier, handled error.
            context = current.__context__
            if isinstance(context, BaseExceptionGroup):
                cause = context
        return None if cause is None else find(cause, seen)

    if not refusals or not isinstance(error, Exception):
        return None
    return find(error, set())


class _DatasetScope:
    """One open write scope of a dataset in this process."""

    def __init__(
        self, key: tuple[str, str, str], connectors: list[SpiralDBKeyedConnector]
    ) -> None:
        _, self._project_id, self._dataset = key
        providers = [
            connector.write_lock
            for connector in connectors
            if type(connector.write_lock) is not NoWriteLock
        ]
        self._lock = providers[0] if providers else connectors[0].write_lock
        if any(provider is not self._lock for provider in providers):
            raise ValueError(
                f"Conflicting write lock providers for SpiralDB dataset "
                f"{self._project_id}/{self._dataset}"
            )
        self._reservation = (self._project_id, self._dataset)
        self._handle: WriteLockHandle | None = None
        self._holding: list[SpiralDBTables] = []
        self._registered = False
        self._accepting_joins = False
        self.refused: BaseException | None = None
        self.state = RunState(self._acquire)

    def open(self, connectors: list[SpiralDBKeyedConnector]) -> None:
        """Reserve the dataset and attach each tables object."""
        with _open_scopes_lock:
            if self._reservation in _open_scopes:
                raise SpiralDBScopeOpenError(
                    f"A write scope for SpiralDB dataset "
                    f"{self._project_id}/{self._dataset} is already open in this process"
                )
            self._registered = True
            _open_scopes[self._reservation] = self
        for connector in connectors:
            self._attach(_tables(connector))
        self._accepting_joins = True

    def join(self, connectors: list[SpiralDBKeyedConnector]) -> bool:
        """Attach cache stores in the same invocation to this scope."""
        with self.state.lock:
            if not self._accepting_joins:
                return False
            providers = [
                connector.write_lock
                for connector in connectors
                if type(connector.write_lock) is not NoWriteLock
            ]
            provider = self._lock
            if (
                type(provider) is NoWriteLock
                and self._handle is None
                and self.refused is None
                and providers
            ):
                provider = providers[0]
            if any(given is not provider for given in providers):
                raise ValueError(
                    f"Conflicting write lock providers for SpiralDB dataset "
                    f"{self._project_id}/{self._dataset}"
                )
            self._lock = provider
            for connector in connectors:
                self._attach(_tables(connector))
            return True

    def _attach(self, tables: SpiralDBTables) -> None:
        """Write ``tables`` in this scope (each object once)."""
        if not any(tables is t for t in self._holding):
            # Recorded first, so an interruption once attached still detaches it.
            self._holding.append(tables)
            tables.attach_run(self.state)

    def _acquire(self) -> bool:
        """Acquire the write lock on first use (under the state's lock, so racing
        first writes on other threads acquire it once).

        Before a shared ``WriteLock`` is held, another process may have written the
        dataset: on its first acquisition the scope forgets what it read before
        (``RunState.forget_reads``), and the caller judges its write again under the
        lock (ITL-2257).

        Returns:
            Whether this call acquired a ``WriteLock`` other than ``NoWriteLock`` and
            forgot the scope's reads.
        """
        with self.state.lock:
            if self.refused is not None:
                raise OrcapodDatabaseWriteError(()) from self.refused
            if self._handle is not None:
                return False
            try:
                self._handle = self._lock.acquire(self._project_id, self._dataset)
            except (Exception, CancelledError) as refusal:
                self.refused = refusal
                # The orchestrators must treat a lock refusal as a database failure
                # even when acquisition happens in a function's per-row path.
                raise OrcapodDatabaseWriteError(()) from refusal
            if type(self._lock) is NoWriteLock:
                return False
            self.state.forget_reads()
            return True

    def close(self) -> list[BaseException]:
        """Detach every tables object, forget what the scope read, release the lock if
        it was acquired and close the scope; every step attempted.

        Returns:
            The failures, in order.
        """
        failures: list[BaseException] = []
        try:
            with self.state.lock:
                self._accepting_joins = False
        except BaseException as exc:  # noqa: BLE001  # still attempt all cleanup
            failures.append(exc)
            self._accepting_joins = False
        for tables in self._holding:
            try:
                tables.detach_run(self.state)
            except BaseException as exc:  # noqa: BLE001  # an interruption too: every step is attempted
                failures.append(exc)
        self._holding.clear()
        try:
            self.state.forget_reads()
        except BaseException as exc:  # noqa: BLE001  # reported with the others
            failures.append(exc)
        handle, self._handle = self._handle, None
        if handle is not None:
            try:
                handle.release()
            except BaseException as exc:  # noqa: BLE001  # reported with the others
                failures.append(exc)
        while self._registered:
            try:
                with _open_scopes_lock:
                    # A retry can follow an interruption after removal and another
                    # scope may have reserved the dataset in the meantime.
                    if _open_scopes.get(self._reservation) is self:
                        del _open_scopes[self._reservation]
                    self._registered = False
            except (KeyboardInterrupt, InterruptedError) as exc:
                failures.append(exc)
        return failures


def _tables(connector: SpiralDBKeyedConnector) -> SpiralDBTables:
    tables = connector._writable_tables()  # pyright: ignore[reportPrivateUsage]  # scopes are opened by this module only
    if tables is None:
        raise RuntimeError("not a writable SpiralDB connector")
    return tables


def _cleanup_failure_message(failure: BaseException) -> str:
    """Describe a cleanup failure without masking the primary error."""
    try:
        return str(failure)
    except BaseException:  # noqa: BLE001  # formatting must preserve the primary error
        return type(failure).__name__


def _close_all(scopes: list[_DatasetScope], error: BaseException | None) -> None:
    """Close every scope in ``scopes``, each attempted whatever failed.

    Args:
        scopes: The scopes opened.
        error: The body's error, ``None`` when the body succeeded.

    Raises:
        BaseException: The first interruption (``KeyboardInterrupt``,
            ``CancelledError``, ``SystemExit``) while closing, chained from the body's
            error when the body failed; otherwise, after a successful body, the first
            failure. Any other failure is a note on the error raised (on the body's
            error when the body failed and nothing was interrupted).
    """
    failures: list[BaseException] = []
    for scope in reversed(scopes):
        try:
            failures.extend(scope.close())
        except BaseException as exc:  # noqa: BLE001  # close the remaining scopes
            failures.append(exc)
    if not failures:
        return
    interruptions = [f for f in failures if not isinstance(f, Exception)]
    if error is not None and not interruptions:
        # The body's error is raised by the caller; every failure is a note on it.
        for failure in failures:
            error.add_note(
                "Closing a SpiralDB write scope also failed: "
                + _cleanup_failure_message(failure)
            )
        return
    # An interruption outranks an ordinary failure: it stops the program.
    primary = interruptions[0] if interruptions else failures[0]
    for failure in failures:
        if failure is not primary:
            primary.add_note(
                "Closing another SpiralDB write scope failed: "
                + _cleanup_failure_message(failure)
            )
    if error is not None:
        raise primary from error
    raise primary
