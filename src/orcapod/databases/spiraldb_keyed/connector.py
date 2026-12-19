"""SpiralDBKeyedConnector — DBConnectorProtocol implementation backed by SpiralDB (spiral-sdk).

Requires the ``spiraldb`` optional extra: ``pip install orcapod[spiraldb]``.
Authentication is spiral-sdk's: ``SPIRAL_*`` environment variables, or the credentials
``spiral login`` saved.

The connector is dataset-scoped: all tables are read from and written to
a single ``(project_id, dataset)`` pair. They are SpiralDB's keyed tables. The schema each
is read with is in the dataset's schema table (``spiraldb_keyed.schema_table``).

Examples:
    connector = SpiralDBKeyedConnector(project_id="my-project-123456", dataset="default")
    rows = pa.Table.from_batches(connector.scan_batches("units"))
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
import urllib.parse
import urllib.request
import time
import warnings
from collections import deque
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from copy import copy
from datetime import date
from threading import Lock, local
from typing import TYPE_CHECKING, Any, NamedTuple, cast
from weakref import WeakValueDictionary, proxy

import numpy as np
import numpy.typing as npt
import pyarrow as pa
import pyarrow.compute as pc
from typing_extensions import override

import orcapod.databases.spiraldb_keyed.schema_table as schema_table
from orcapod.databases.spiraldb_keyed.key_planned import (
    INITIAL_PIECE_ROWS,
    is_budget_refusal,
    key_planned_piece_rows,
    mark_key_planned,
    piece_bounds,
)
from orcapod.databases.spiraldb_keyed.nullability import (
    cast_changed_columns,
    check_no_nulls,
    schema_paths,
)
from orcapod.databases.spiraldb_keyed.schema_table import (
    SCHEMA_TABLE,
    KeptRows,
    SchemaTable,
    compared_columns,
    describe_difference,
    vortex_encodings,
)
from orcapod.databases.spiraldb_keyed.sign_in import require_sign_in, saved_login_path
from orcapod.databases.spiraldb_keyed.tables import SpiralDBTables
from orcapod.databases.spiraldb_keyed.writable_registry import (
    register_writable_connector,
)
from orcapod.databases.write_lock import NoWriteLock, WriteLock
from orcapod.errors import (
    InputValidationError,
    NullInNonNullableColumnError,
    SpiralDBKeyPlannedReadError,
    SpiralDBScanEstimateWarning,
    SpiralDBUntrustedServiceError,
    SpiralDBWriteNotSupportedError,
    TableSchemaError,
    UnrecordedTableSchemaWarning,
)
from orcapod.types import ColumnInfo
from orcapod.types.condition import (
    EQUALS,
    ColumnOperand,
    Condition,
    Operator,
    RangeClosed,
    RangeMembership,
    Term,
    TupleMembership,
    check_float_equality,
    check_value_for_column,
    is_range_type,
    timestamp_count,
)
from orcapod.utils import arrow_utils, range_windows
from orcapod.utils.warning_utils import outside_orcapod_stacklevel

if TYPE_CHECKING:
    from datetime import datetime

    import spiral as sp
else:
    from orcapod.utils.lazy_module import LazyModule

    sp = LazyModule("spiral")

logger = logging.getLogger(__name__)

# The largest batch a scan hands out. SpiralDB's default is 1,024 rows.
_SCAN_BATCH_ROWS = 8_192
# ScanDAL accepts up to 4,096 expression nodes. One equality leaf and its OR
# consume five nodes. Reserve additional space for regular and fallback predicates.
_MAX_SCAN_COMPARISONS = 512
# How many times a key-planned read reads a piece (or its key scan) again after a
# failure other than SpiralDB's budget refusal, and the wait before the first again
# (ITL-2026); each later wait is longer by as much.
_PIECE_RETRIES = 2
_PIECE_RETRY_DELAY_S = 1.0
_LIST_TIMEOUT_S = 60
_NO_WRITES = (
    "a plain SpiralDBKeyedConnector only reads SpiralDB tables; nothing was written. A job "
    "keeps its tables in SpiralDB through a writable SpiralDB database: "
    "ConnectorArrowDatabase(SpiralDBKeyedConnector(..., writable=True))"
)
# Tables a warning was issued for in this process (``UnrecordedTableSchemaWarning``).
_warned_unrecorded: set[tuple[str, str]] = set()
_warning_here = local()  # ``keys``: what this thread is warning about right now


# ---------------------------------------------------------------------------
# Module-level helpers
# ---------------------------------------------------------------------------


def _parse_table_name(query: str) -> str:
    """Extract the plain table name from a SELECT * FROM ... query string.

    Supports double-quoted identifiers (``"table_name"``) and unquoted bare
    identifiers (``table_name``). Always returns the plain table name — not
    a ``dataset.table`` qualified form.

    Args:
        query: SQL-style query string, e.g. ``'SELECT * FROM "my_table"'``.

    Returns:
        Plain table name string.

    Raises:
        ValueError: If no table name can be parsed from the query.
    """
    m = re.search(r'FROM\s+"([^"]+)"', query, re.IGNORECASE)
    if not m:
        m = re.search(r"FROM\s+(\w+)", query, re.IGNORECASE)
    if not m:
        raise ValueError(f"Cannot parse table name from query: {query!r}")
    return m.group(1)


@contextmanager
def _about_table(table: str) -> Iterator[None]:
    """Re-raise a schema or null error that does not name its table with ``table`` added.

    Args:
        table: The table, as ``"<project>/<dataset>/<table>"``.
    """
    try:
        yield
    except TableSchemaError as exc:
        if exc.table is not None:
            raise
        raise TableSchemaError(exc.reason, table=table) from exc
    except NullInNonNullableColumnError as exc:
        if exc.table is not None:
            raise
        raise NullInNonNullableColumnError(exc.column, table=table) from exc


# ---------------------------------------------------------------------------
# SpiralDBKeyedConnector
# ---------------------------------------------------------------------------


class SpiralDBTableNotFoundError(ValueError):
    """An exact table lookup found no matching table."""


def _add_note_best_effort(exc: BaseException, note: str) -> None:
    """Record error details and preserve the first interrupt."""
    try:
        try:
            BaseException.add_note(exc, note)
        except Exception:
            logger.warning("%s", note)
    except Exception:
        pass
    except BaseException as interrupted:
        if isinstance(exc, Exception):
            _add_note_best_effort(interrupted, note)
            raise


def is_request_budget_refusal(error: BaseException) -> bool:
    """Return whether ``error`` is SpiralDB's refusal of a read above its request memory
    budget, during the read or while it plans the scan (``key_planned.is_budget_refusal``).

    Any other error, whatever its text, is not.

    Args:
        error: The error a read raised.
    """
    return is_budget_refusal(error, sp.SpiralError)


@contextmanager
def _service_call(
    doing: str,
    health: _Health | None = None,
    *,
    error_types: tuple[type[Exception], ...] = (Exception,),
) -> Iterator[None]:
    """Note on a failing SDK call what Orcapod was doing: SpiralDB's errors often hold a
    status only.

    Args:
        doing: What the call does, and to what.
        health: That of the client the call is made through: a failing call keeps the
            client from new connectors (``_client_for``).
        error_types: Exceptions to treat as failed service calls.
    """
    try:
        yield
    except error_types as exc:
        # The SDK's own error class is not named here: it may not be installed.
        if not isinstance(exc, (TableSchemaError, NullInNonNullableColumnError)):
            # A refusal above SpiralDB's request memory budget is a refusal of that
            # read, not a failure of the client: the read goes on in key-planned pieces
            # (ITL-2026), and the client stays shared.
            if health is not None and not is_request_budget_refusal(exc):
                health.failed = True
            _add_note_best_effort(exc, f"SpiralDB: could not {doing}")
        raise


# spiral-sdk 0.16.79 and later warn on every keyed-table open, attributed to the module
# that calls the SDK (``stacklevel=3``): this one, for every open Orcapod makes. Orcapod
# reads and writes keyed tables until it moves to spiral-sdk's Table format (ITL-1846), so
# this one message is ignored for this module's own opens only: a user's own call to the
# SDK, another message, and another category still warn.
_KEYED_TABLE_DEPRECATION = r"Keyed tables are deprecated\.\Z"
_THIS_MODULE = re.escape(__name__) + r"\Z"
# The filter as ``warnings.filterwarnings`` stores it, to find it in ``warnings.filters``.
_KEYED_TABLE_FILTER = (
    "ignore",
    re.compile(_KEYED_TABLE_DEPRECATION, re.IGNORECASE),
    DeprecationWarning,
    re.compile(_THIS_MODULE),
    0,
)


def _ignore_keyed_table_deprecation() -> None:
    """Ignore spiral-sdk's keyed-table deprecation for this module's own opens.

    Called before each open, not once at import: a ``warnings.catch_warnings`` block
    (pytest wraps every test in one) drops a filter added inside it. The first matching
    filter wins, so the filter is kept FIRST, not merely present: a filter added after
    an earlier open (``simplefilter("error")``, ``pytest.warns``, a recording
    ``catch_warnings``) would otherwise rank ahead of it. ``filterwarnings`` removes the
    older copy before inserting at the front, so the list never grows; in steady state
    the filter is already first and the list does not change. No ``catch_warnings``
    here: it swaps the process-wide filter list and is not safe with threads.
    """
    if not warnings.filters or warnings.filters[0] != _KEYED_TABLE_FILTER:
        warnings.filterwarnings(
            "ignore",
            message=_KEYED_TABLE_DEPRECATION,
            category=DeprecationWarning,
            module=_THIS_MODULE,
        )


def _open_keyed_table(
    client: Any,
    project_id: str,
    dataset: str,
    name: str,
    health: _Health | None = None,
) -> Any | None:
    """Return the latest snapshot of a keyed table, or ``None`` if there is none.

    SpiralDB has no error class for a missing table. Only its exact message for this
    name means "no such table"; a missing project, a refused sign-in or a transport
    failure has another and is raised.

    Args:
        client: The SDK client.
        project_id: The project containing the table.
        dataset: The dataset containing the table.
        name: The plain table name.
        health: Optional connector client health to update on failure.
    """
    with _service_call(f"open table {project_id}/{dataset}/{name}", health):
        try:
            _ignore_keyed_table_deprecation()
            return client.keyed_table(project_id, dataset, name)
        except sp.SpiralError as exc:
            if str(exc).strip() != f"resource not found: {project_id}.{dataset}.{name}":
                raise
            return None


def _open_keyed_table_by_id(client: Any, table_id: str, asof: int | None = None) -> Any:
    """Open a keyed table by its id, at version ``asof`` or the latest.

    The one place Orcapod opens a keyed table by id, covered by the same filter as its
    opens by name; the SDK's errors are raised as they are.

    Args:
        client: The spiral-sdk client.
        table_id: The table's immutable id.
        asof: The version to open, or ``None`` for the latest.
    """
    _ignore_keyed_table_deprecation()
    if asof is None:
        return client.keyed_table_by_id(table_id)
    return client.keyed_table_by_id(table_id, asof=asof)


def _create_keyed_table(
    client: Any,
    project_id: str,
    dataset: str,
    name: str,
    key_schema: pa.Schema,
    *,
    exist_ok: bool,
) -> Any:
    """Create a keyed table and return it, with the SDK's errors as they are.

    The one place Orcapod creates a keyed table, so that its creation is attributed to
    this module and covered by the same filter as its opens (ITL-1837).

    Args:
        client: The spiral-sdk client.
        project_id: The project.
        dataset: The dataset.
        name: The table.
        key_schema: Its key columns, in key order.
        exist_ok: Whether a table already there with these key columns is returned.
    """
    _ignore_keyed_table_deprecation()
    return client.project(project_id).create_keyed_table(
        dataset, name, key_schema, exist_ok=exist_ok
    )


def _warn_unrecorded(table: str, table_id: str) -> None:
    """Warn once per table and process that its schema is not recorded.

    Args:
        table: The table, as ``"<project>/<dataset>/<table>"``.
        table_id: SpiralDB's id of it.
    """
    _warn_once(
        (table, table_id),
        f"SpiralDB table {table} has no row in its dataset's {SCHEMA_TABLE}: every column "
        "is read as nullable and without Arrow metadata. If an Orcapod release on "
        "pyspiral wrote it, migrate the dataset with scripts/migrate_spiral_schemas.py "
        "(its schema and hashes differ until then).",
    )


def _warn_once(about: tuple[str, str], message: str) -> None:
    """Issue an ``UnrecordedTableSchemaWarning``, usually once per ``about`` and process.

    Once it has been shown it is not shown again. Threads reading one table at the same
    time may each show it: no lock is held while warning, since a warning hook may wait
    for another thread that reads an unrecorded table. A warning turned into an error is
    not recorded as shown, so every reader raises it. A hook that reads the table itself
    is not warned again about it.

    Args:
        about: What the warning is about.
        message: The warning.
    """
    warning_now: set[tuple[str, str]] | None = getattr(_warning_here, "keys", None)
    if warning_now is None:
        warning_now = _warning_here.keys = set()
    if about in _warned_unrecorded or about in warning_now:
        return
    warning_now.add(about)
    try:
        warnings.warn(
            message,
            UnrecordedTableSchemaWarning,
            stacklevel=outside_orcapod_stacklevel(),
        )
    finally:
        warning_now.discard(about)
    _warned_unrecorded.add(about)


# ---------------------------------------------------------------------------
# The client
# ---------------------------------------------------------------------------


def require_same_process(pid: int) -> None:
    """Refuse a SpiralDB client made in another process: after a fork a call of it hangs,
    and a lock another thread held stays locked.

    Args:
        pid: The process that made the client.

    Raises:
        RuntimeError: If this is another process.
    """
    if pid != os.getpid():
        raise RuntimeError(
            "this SpiralDB client was made in another process, and cannot be used after "
            "a fork. Make a new one in a process started with 'spawn'"
        )


def _api_url(overrides: Mapping[str, str] | None) -> str | None:
    """Return the service address that saved ``overrides`` name, if any.

    Args:
        overrides: ``None``, or a mapping with the one key ``server.url``.

    Raises:
        ValueError: For any other key: spiral-sdk has no such option, and ignoring it
            could read another service than the one named.
    """
    options = dict(overrides or {})
    api_url = options.pop("server.url", None)
    if options:
        raise ValueError(
            f"SpiralDB overrides {sorted(options)} are not options of spiral-sdk; the "
            "only override is 'server.url'"
        )
    return api_url


def _client_class(overrides: Mapping[str, str] | None) -> tuple[str | None, Any]:
    """Return the service address and spiral-sdk's client class, a sign-in being present.

    Raises:
        ValueError: As ``_api_url``.
        SpiralDBSignInError: If spiral-sdk would have to ask a person to sign in.
        ImportError: If spiral-sdk is not installed, or another package provides the
            ``spiral`` module (``pyspiral``, which must not be installed beside it).
    """
    api_url = _api_url(overrides)
    try:
        client_class = sp.Client
    except AttributeError as exc:
        raise ImportError(
            "the installed 'spiral' module is not spiral-sdk (pyspiral has the same "
            "module name and must not be installed beside it): uninstall both, then "
            'install "orcapod[spiraldb]"'
        ) from exc
    require_sign_in()
    return api_url, client_class


class _Health:
    """Whether a call of one SDK client failed (``_SharedClient``)."""

    failed = False


class _SharedClient:
    """One spiral-sdk client, used by every connector of one service address and sign-in
    in a process (ITL-1457).

    Connectors hold it; the registry of clients does not, so it is released when the last
    connector that uses it is closed.

    Attributes:
        sdk: spiral-sdk's client.
        health: Whether a call through it failed: it is then given to no new connector,
            which signs in again.
        counts: The row counts taken through it, by table id and version
            (``SpiralDBTable.count_rows``): a version never changes.
    """

    def __init__(self, sdk: Any) -> None:
        self.sdk = sdk
        self.health = _Health()
        self.counts: dict[tuple[str, str], tuple[int, bool]] = {}


# The clients of this process, and the rows of the schema tables it read. A forked child
# starts with neither (``_forget_in_child``): a client of the parent hangs there, and a
# lock a thread of the parent held stays locked.
_clients: WeakValueDictionary[Any, _SharedClient] = WeakValueDictionary()
_kept_rows: dict[tuple[str | None, str, str], KeptRows] = {}
_source_write_locks: dict[tuple[str, str, str], Lock] = {}
_registry_lock = Lock()  # held for the registries' own operations only


def _forget_in_child() -> None:
    """In a forked child: leave the parent's clients, kept rows and locks.

    The clients held for references' services are left too, with their lock; the
    trusted service addresses are kept (the child runs what its parent built), under a
    new lock (ITL-1789).
    """
    global _clients, _kept_rows, _registry_lock, _source_write_locks
    global _trusted_services_lock, _service_clients_lock
    _clients = WeakValueDictionary()
    _kept_rows = {}
    _source_write_locks = {}
    _registry_lock = Lock()
    _trusted_services_lock = Lock()
    _service_clients_lock = Lock()
    _SERVICE_CLIENTS.clear()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_forget_in_child)


def _sign_in_key() -> Any | None:
    """Return what decides whom a new client signs in as, without keeping a credential.

    It is a digest of the whole environment (spiral-sdk documents ``SPIRAL_*`` and takes
    more: proxies, a home folder) and the state of the saved login's file, whose content
    is not read. ``None`` when it cannot be told: the client is then not shared.
    """
    try:
        environ = dict(os.environ)
        path = saved_login_path(environ)
        digest = hashlib.sha256(repr(sorted(environ.items())).encode()).hexdigest()
    except (KeyError, RuntimeError, UnicodeError):
        return None  # changed while it was read, or no home folder
    try:
        found = path.stat()
        state = (found.st_dev, found.st_ino, found.st_size)
        state = (*state, found.st_mtime_ns, found.st_ctime_ns)
    except OSError:
        state = None
    return digest, str(path), state


def _client_for(overrides: Mapping[str, str] | None) -> _SharedClient:
    """Return this process's client of one service address and sign-in, made on first
    use (ITL-1457).

    Connectors built at the same time may each make one; they all use the first that was
    registered. No lock is held while a client is made.

    Raises:
        ValueError: As ``_api_url``; ``ImportError`` and ``SpiralDBSignInError`` as
            ``_client_class``.
    """
    api_url, client_class = _client_class(overrides)
    sign_in = _sign_in_key()
    key = (os.getpid(), client_class, api_url, sign_in)
    with _registry_lock:
        shared = None if sign_in is None else _clients.get(key)
    if shared is not None and not shared.health.failed:
        return shared
    made = _SharedClient(client_class(api_url=api_url))
    if sign_in is None or sign_in != _sign_in_key():
        return made  # the sign-in changed meanwhile: whose it is is not known
    with _registry_lock:
        other = _clients.get(key)
        if other is not None and not other.health.failed:
            return other
        _clients[key] = made
        return made


def _kept_rows_for(api_url: str | None, project_id: str, dataset: str) -> KeptRows:
    """Return where this process keeps the rows of a dataset's schema table (ITL-1457)."""
    with _registry_lock:
        return _kept_rows.setdefault((api_url, project_id, dataset), KeptRows())


def normalize_service_address(address: str) -> str:
    """Return the form of a service address that two spellings of one address share.

    The scheme and host are lower-cased, a port that is the scheme's default is dropped
    and a trailing ``/`` is removed; the rest is kept as written.

    Args:
        address: A service address (an API URL).
    """
    parts = urllib.parse.urlsplit(address.strip())
    scheme = parts.scheme.lower()
    host = (parts.hostname or "").lower()
    if ":" in host:
        host = f"[{host}]"
    try:
        port = parts.port
    except ValueError:
        port = None
    if port is not None and (scheme, port) not in (("https", 443), ("http", 80)):
        host = f"{host}:{port}"
    netloc = host
    if parts.username is not None or parts.password is not None:
        # An address with credentials in it is never one a connector reached.
        netloc = f"{parts.netloc.rsplit('@', 1)[0]}@{host}"
    return urllib.parse.urlunsplit(
        (scheme, netloc, parts.path.rstrip("/"), parts.query, parts.fragment)
    )


_TRUSTED_SERVICES: set[str] = set()
"""The service addresses (normalized) this process reached through a connector or a
SpiralDB source it built: the only addresses a reference's own address may sign in to
(``client_for_service``)."""

_trusted_services_lock = Lock()


def trust_service(address: str) -> None:
    """Record that this process reached the service at ``address`` through a connector
    or a source it built, so that a reference read from it may sign in to it.

    Args:
        address: The service's address (its API URL).
    """
    with _trusted_services_lock:
        _TRUSTED_SERVICES.add(normalize_service_address(address))


def forget_trusted_services() -> None:
    """Forget every trusted address (``trust_service``) and the clients held for them."""
    with _trusted_services_lock:
        _TRUSTED_SERVICES.clear()
    clear_service_clients()


def require_trusted_service(address: str) -> None:
    """Refuse to sign in to ``address`` unless this process reached it itself.

    A reference names the service it was read from; its address is data and can name
    any host. Only an address this process reached through a ``SpiralDBKeyedConnector`` or a
    SpiralDB source it built is signed in to with the process's own sign-in.

    Args:
        address: The service's address (its API URL).

    Raises:
        SpiralDBUntrustedServiceError: If this process reached no service at
            ``address`` through a connector or source it built.
    """
    with _trusted_services_lock:
        trusted = normalize_service_address(address) in _TRUSTED_SERVICES
    if not trusted:
        raise SpiralDBUntrustedServiceError(address)


def client_for_service(service: str) -> Any:  # pyright: ignore[reportExplicitAny]  # an SDK client, untyped
    """Return this process's spiral-sdk client of the service at ``service``.

    Only an address this process reached through a connector or source it built is
    signed in to (``require_trusted_service``); the check comes before any client or
    credential is taken. The client is the one the connectors of that address and
    sign-in share (``_client_for``), held here, for that sign-in only, so that it
    outlives them; one client per address is held, the latest sign-in's. Signed in as
    spiral-sdk signs in (``SPIRAL_*`` environment variables, or a saved ``spiral
    login``); it never asks a person to sign in.

    Args:
        service: The service's address (its API URL).

    Raises:
        SpiralDBUntrustedServiceError: If ``service`` is not a trusted address.
        SpiralDBSignInError: If spiral-sdk would have to ask a person to sign in.
        ImportError: If spiral-sdk is not installed.
    """
    require_trusted_service(service)
    address = normalize_service_address(service)
    sign_in = _sign_in_key()
    if sign_in is None:
        # Whose sign-in it is cannot be told: nothing is held for a later call. The
        # client is made for the address the trust check matched, not the spelling.
        return _client_for({"server.url": address}).sdk  # pyright: ignore[reportAny]
    with _service_clients_lock:
        held = _SERVICE_CLIENTS.get(address)
    if (
        held is not None
        and held[0] == sign_in
        and held[1] == os.getpid()
        and not held[2].health.failed
    ):
        return held[2].sdk  # pyright: ignore[reportAny]
    shared = _client_for({"server.url": address})
    if _sign_in_key() != sign_in:
        # The sign-in changed meanwhile: whose client it is is not known.
        return shared.sdk  # pyright: ignore[reportAny]
    with _service_clients_lock:
        _SERVICE_CLIENTS[address] = (sign_in, os.getpid(), shared)
    return shared.sdk  # pyright: ignore[reportAny]


def sign_in_scope() -> object | None:
    """Return what tells this process's current sign-in apart, holding no credential.

    Two calls return equal values while the sign-in (the environment and the saved
    login) is unchanged; ``None`` when it cannot be told.
    """
    return _sign_in_key()  # pyright: ignore[reportAny]


_SERVICE_CLIENTS: dict[str, tuple[Any, int, _SharedClient]] = {}  # pyright: ignore[reportExplicitAny]
"""The clients ``client_for_service`` holds: one per trusted address (normalized), with
the sign-in and the process that got it. A changed sign-in never reuses one; it replaces
it."""

_service_clients_lock = Lock()


def clear_service_clients() -> None:
    """Forget the clients ``client_for_service`` made; the next call makes new ones."""
    with _service_clients_lock:
        _SERVICE_CLIENTS.clear()


def service_address(client: Any) -> str:  # pyright: ignore[reportExplicitAny]  # an SDK client, untyped
    """Return the address of the service ``client`` talks to (its API URL).

    spiral-sdk has no public accessor of it; the pinned version holds it on the
    client's native handle, as ``_list_keyed_tables`` reads it.
    """
    return str(client._native.api_url)  # pyright: ignore[reportAny]  # no public accessor


def default_service_address() -> str:
    """Return the address of the SpiralDB service a connection without an override reaches.

    That is the service a ``SpiralDBKeyedConnector`` or ``SpiralDBTableSource`` built
    with no saved ``server.url`` override connects to now, as spiral-sdk configures it
    from the environment and the saved login. The address is normalized as
    ``SpiralDBKeyedConnector.service_address()`` normalizes it (scheme and host
    lower-cased, a default port and a trailing ``/`` dropped), so the two compare
    equal (ITL-2267). Nothing is read from the service.

    Returns:
        The normalized service address (an API URL).

    Raises:
        SpiralDBSignInError: If there is no sign-in (spiral-sdk would have to ask a
            person to sign in), as a connector raises.
        ImportError: If spiral-sdk is not installed, or another package provides the
            ``spiral`` module, as a connector raises.
    """
    return normalize_service_address(service_address(_client_for(None).sdk))


class TableVersionNotFoundError(LookupError):
    """A table version that SpiralDB does not hold: the table is gone, or no snapshot
    of it has exactly that version (ITL-1789)."""


def _reports_not_found(exc: BaseException) -> bool:
    """Whether a spiral-sdk error says the resource does not exist, and nothing else.

    SpiralDB has no error class for it: its message names the missing resource, or,
    when the service hides the body, only the status (404).
    """
    text = str(exc).strip()
    return text.startswith("resource not found:") or text.endswith("(status 404)")


def open_table_version(client: Any, table_id: str, version: int) -> Any:  # pyright: ignore[reportExplicitAny]  # SDK objects, untyped
    """Return spiral-sdk's keyed table ``table_id`` at exactly ``version`` (ITL-1789).

    spiral-sdk's ``asof`` is a cutoff: it opens the newest snapshot not after it. The
    snapshot opened must have ``version`` itself, or the version is not there.

    Args:
        client: A ``spiral.Client``.
        table_id: SpiralDB's id of the table.
        version: The version.

    Raises:
        TableVersionNotFoundError: If the table does not exist, or holds no snapshot of
            exactly ``version``.
    """
    with _service_call(f"open table {table_id} at version {version}"):
        try:
            _ignore_keyed_table_deprecation()
            table = client.keyed_table_by_id(table_id, asof=version)  # pyright: ignore[reportAny]
        except sp.SpiralError as exc:
            if not _reports_not_found(exc):
                raise
            raise TableVersionNotFoundError(
                f"table {table_id} cannot be opened: {exc}"
            ) from exc
    opened = str(table.version_id)  # pyright: ignore[reportAny]
    if opened != str(version):
        raise TableVersionNotFoundError(
            f"table {table_id} has no version {version} (the snapshot at it is "
            f"version {opened})"
        )
    return table  # pyright: ignore[reportAny]


def _physical_key_literal(array: pa.Array[Any]) -> sp.Expression:
    """Build an SDK key literal with the exact Arrow value and storage type."""
    arrow_type = array.type
    if pa.types.is_large_string(arrow_type):
        arrow_type = pa.string()
    elif pa.types.is_large_binary(arrow_type):
        arrow_type = pa.binary()
    elif pa.types.is_timestamp(arrow_type) or pa.types.is_date64(arrow_type):
        # Retain the physical count, even for a date64 key stored off midnight.
        array = array.view(pa.int64())
    return sp.literal(array[0].as_py(), arrow_type)


def _full_key_range(key: Sequence[pa.Array[Any]]) -> sp.KeyRange:
    """Return the key range of the one full key ``key``: both bounds that key, inclusive."""
    bound = sp.KeyBound(tuple(_physical_key_literal(array) for array in key), True)
    return sp.KeyRange(bound, bound)


def _date64_key_ranges(
    keys: Sequence[Sequence[pa.Array[Any]]], date_index: int
) -> list[sp.KeyRange]:
    """Read disjoint days, bounded by equality on the keys before the first date64."""
    ranges = []
    seen: set[tuple[object, ...]] = set()
    for key in keys:
        midnight: int = key[date_index].cast(pa.int64())[0].as_py()
        prefix = tuple(_physical_key_literal(array) for array in key[:date_index])
        identity = (*prefix, midnight)
        if identity in seen:
            continue
        seen.add(identity)
        start = sp.KeyBound((*prefix, sp.literal(midnight, pa.date64())), True)
        end = sp.KeyBound(
            (*prefix, sp.literal(midnight + 86_400_000, pa.date64())), False
        )
        ranges.append(sp.KeyRange(start, end))
    return ranges


def scan_one_key(table: Any, column: str, key: Sequence[pa.Array[Any]]) -> Any:  # pyright: ignore[reportExplicitAny]  # SDK objects, untyped
    """Return spiral-sdk's scan of ``column`` over the key range of the one key ``key``.

    Args:
        table: A keyed table (``open_table_version``).
        column: The column read.
        key: One single-element array per primary-key column, in key order, each of
            its column's type as SpiralDB stores it.
    """
    return table.scan([column], key_ranges=[_full_key_range(key)])  # pyright: ignore[reportAny]


def scan_keys(
    table: Any,  # pyright: ignore[reportExplicitAny]  # an SDK table, untyped
    columns: Sequence[str],
    keys: Sequence[Sequence[pa.Array[Any]]],
) -> pa.Table:
    """Read ``columns`` of the rows with the full keys ``keys``: ONE scan, many ranges.

    spiral-sdk reads several key ranges range after range ("replays ranges in supplied
    order and retains overlaps", ``KeyedTable.scan`` in spiral-sdk 0.16.74), so the
    keys must be distinct. A key the table does not hold reads no row.

    Args:
        table: A keyed table (``open_table_version``).
        columns: The columns read; the caller includes the key columns to tell the
            rows apart.
        keys: The distinct keys, each as in ``scan_one_key``.
    """
    with _service_call(f"read {len(keys)} keys of table {table.resource_id}"):  # pyright: ignore[reportAny]
        scan = table.scan(  # pyright: ignore[reportAny]
            list(columns), key_ranges=[_full_key_range(key) for key in keys]
        )
        return scan.to_table()  # pyright: ignore[reportAny]


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Follows no redirect, so a token is never sent to another address."""

    @override
    def redirect_request(
        self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str
    ) -> None:
        return None


def _http_get_json(url: str, token: str | None) -> dict[str, Any]:
    """Return the JSON object at ``url``.

    Args:
        url: The address.
        token: The bearer token; ``None`` sends none.
    """
    headers = {"Accept": "application/json", "User-Agent": "orcapod"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    opener = urllib.request.build_opener(_NoRedirect)
    request = urllib.request.Request(url, headers=headers)
    with opener.open(request, timeout=_LIST_TIMEOUT_S) as response:
        return json.load(response)


def _http_drop_keyed_table(url: str, token: str) -> None:
    """Drop a legacy keyed table by resource ID, without forwarding its bearer token."""
    request = urllib.request.Request(
        url,
        headers={"Authorization": f"Bearer {token}", "User-Agent": "orcapod"},
        method="DELETE",
    )
    opener = urllib.request.build_opener(_NoRedirect)
    with opener.open(request, timeout=_LIST_TIMEOUT_S):
        pass


def note_source_create_recovery(
    exc: BaseException, address: str, table_id: str
) -> None:
    """Identify the created table and explain how to recover an interrupted create."""
    _add_note_best_effort(
        exc,
        f"SpiralDB created {address} with table ID {table_id}. "
        "An administrator must verify which writes committed and restore a "
        "complete schema registry, including the declaration if the first rows "
        "were committed, before retrying.",
    )


STORE_KEY_REFUSAL = (
    "a SpiralDB connector configuration with a 'store' key is not read: the writable "
    "SpiralDB database is SpiralDBKeyedConnector(..., writable=True), saved as "
    "'writable': true"
)
"""The refusal of a saved SpiralDB connector configuration that names ``store``."""


def _service_address(client: Any) -> str:
    """Return the service address a spiral-sdk client resolved, without a final ``/``.

    The client's address and sign-in are not public API of the SDK: the pinned version
    has them, and a version without them is refused here rather than guessed.

    Args:
        client: A spiral-sdk client.

    Raises:
        RuntimeError: If the client does not expose its resolved address.
    """
    native = getattr(client, "_native", None)  # no public accessor of the address
    address = getattr(native, "api_url", None)
    if not isinstance(address, str) or not address:
        raise RuntimeError(
            "this spiral-sdk client does not expose the service address it resolved "
            "(_native.api_url); Orcapod needs the spiral-sdk version it pins"
        )
    return address.rstrip("/")


def _list_dataset(client: Any, project_id: str, dataset: str) -> dict[str, str]:
    """Return every keyed table name of a dataset by ID.

    spiral-sdk offers no listing of keyed tables, so this is the documented endpoint
    (docs.spiraldb.com, "List Keyed tables"), called with the client's address and
    sign-in. These two are not public API of the SDK: the pinned version has them.

    Args:
        client: A spiral-sdk client.
        project_id: The project.
        dataset: The dataset; matched exactly by the service.
    """
    native = client._native  # no public accessor of the sign-in
    base = (
        f"{_service_address(client)}/api/keyed-tables/projects/"
        f"{urllib.parse.quote(project_id, safe='')}/tables"
    )
    names: dict[str, str] = {}
    token: str | None = None
    seen: set[str] = set()
    while True:
        query = {"dataset": dataset}
        if token is not None:
            query["pageToken"] = token
        page = _http_get_json(
            f"{base}?{urllib.parse.urlencode(query)}", native.access_token()
        )
        # A page can be empty before the last one.
        entries = cast("list[dict[str, str]]", page["items"])
        for entry in entries:
            if entry["dataset"] == dataset:
                names[entry["id"]] = entry["table"]
        following = page.get("nextPageToken")
        if following is None:
            return names
        if not following or following in seen:
            raise RuntimeError("SpiralDB's table listing does not advance")
        seen.add(following)
        token = following


def _literal(value: Any, arrow_type: pa.DataType) -> Any:
    """Return ``value`` as a scan literal of exactly ``arrow_type`` (the service refuses
    another type), or ``None`` when the SDK has no literal that filters as Orcapod does.

    Args:
        value: A condition value checked against the column.
        arrow_type: The column's type as SpiralDB stores it.
    """
    if pa.types.is_large_string(arrow_type):
        arrow_type = pa.string()
    elif pa.types.is_large_binary(arrow_type):
        arrow_type = pa.binary()
    if pa.types.is_float32(arrow_type) or pa.types.is_float64(arrow_type):
        return sp.literal(value, arrow_type)
    if pa.types.is_timestamp(arrow_type):
        # As a count of the unit: the SDK takes no datetime between two of them.
        return sp.literal(timestamp_count(value, arrow_type), arrow_type)
    if (
        pa.types.is_string(arrow_type)
        or pa.types.is_binary(arrow_type)
        or pa.types.is_boolean(arrow_type)
        or pa.types.is_integer(arrow_type)
        or pa.types.is_date(arrow_type)
    ):
        return sp.literal(value, arrow_type)
    return None


_COMPARE = {"<": "lt", "<=": "lte", ">": "gt", ">=": "gte"}
"""The SDK function of each order comparison."""


class _ScanTerm(NamedTuple):
    """A scan requirement with validated values and its available SDK literals."""

    column: str
    operator: Operator
    values: tuple[object, ...]
    literals: tuple[Any, ...]


def _scan_terms(where: Condition | None, schema: pa.Schema) -> list[_ScanTerm]:
    """Validate and encode all scan literals before deciding how to read."""
    terms: list[_ScanTerm] = []
    for node in () if where is None else where.root.children:
        if isinstance(node, (TupleMembership, RangeMembership)):
            continue  # _scan_tuples, _scan_ranges
        if not (
            isinstance(node, Term)
            and not node.path.fields
            and not isinstance(node.value, ColumnOperand)
            and (node.operator in (EQUALS, "is_in") or node.operator in _COMPARE)
        ):
            raise ValueError(
                f"a scan applies equalities, memberships and ranges of a column only; got {where}"
            )
        column = node.path.column
        field = schema.field(column)
        if node.operator in _COMPARE and not is_range_type(field.type):
            raise ValueError(
                f"column {column!r} holds {field.type}, which takes no range in a scan"
            )
        values: tuple[object, ...] = (node.value,)
        if node.operator == "is_in":
            assert isinstance(node.value, tuple) and node.value
            values = node.value

        literals: list[Any] = []
        for value in values:
            if node.operator == "is_in":
                check_float_equality(column, value)
            try:
                check_value_for_column(value, field, require_exact=True)
                literals.append(_literal(value, field.type))
            except (TypeError, ValueError, OverflowError) as exc:
                raise TypeError(f"column {column!r} {exc}") from exc
        terms.append(_ScanTerm(column, node.operator, values, tuple(literals)))
    return terms


class _ScanTuple(NamedTuple):
    """A ``cols(...).is_in`` requirement (ITL-2242): validated rows and their literals.

    Attributes:
        columns: The columns, sorted by name.
        rows: The tuples, each in ``columns`` order.
        literals: Each tuple's SDK literals, ``None`` where the SDK has none.
    """

    columns: tuple[str, ...]
    rows: tuple[tuple[object, ...], ...]
    literals: tuple[tuple[Any, ...], ...]


def _scan_tuples(where: Condition | None, schema: pa.Schema) -> list[_ScanTuple]:
    """Validate and encode the tuple memberships of a scan's top level (ITL-2242)."""
    tuples: list[_ScanTuple] = []
    for node in () if where is None else where.root.children:
        if not isinstance(node, TupleMembership):
            continue
        columns = tuple(path.column for path in node.paths)
        if any(path.fields for path in node.paths):
            raise ValueError(
                f"a scan applies a tuple membership of plain columns only; got {where}"
            )
        fields = [schema.field(column) for column in columns]
        literals: list[tuple[Any, ...]] = []
        for row in node.rows:
            encoded: list[Any] = []
            for column, field, value in zip(columns, fields, row, strict=True):
                check_float_equality(column, value)
                try:
                    check_value_for_column(value, field, require_exact=True)
                    encoded.append(_literal(value, field.type))
                except (TypeError, ValueError, OverflowError) as exc:
                    raise TypeError(f"column {column!r} {exc}") from exc
            literals.append(tuple(encoded))
        tuples.append(_ScanTuple(columns, node.rows, tuple(literals)))
    return tuples


class _ScanRanges(NamedTuple):
    """A ``col(c).in_ranges`` requirement (ITL-2245): validated windows and literals.

    Attributes:
        node: The condition's node (windows merged, sorted by prefix then low end).
        column: The ranged column.
        by: The prefix columns, sorted by name.
        prefixes: Each prefix's ``by`` values, in the node's order.
        prefix_literals: Each prefix's SDK literals, ``None`` where the SDK has none.
        prefix_keys: Each prefix's values in physical key order (``None`` for a column
            of no key equality type), as ``_plan_tuples`` holds a point.
        windows: Per prefix, its windows as ``(low, low literal, high, high literal)``,
            the ends in physical key order, sorted and disjoint.
    """

    node: RangeMembership
    column: str
    by: tuple[str, ...]
    prefixes: tuple[tuple[object, ...], ...]
    prefix_literals: tuple[tuple[Any, ...], ...]
    prefix_keys: tuple[tuple[Any, ...], ...]
    windows: tuple[tuple[tuple[Any, Any, Any, Any], ...], ...]

    @property
    def low_inclusive(self) -> bool:
        """Whether a window includes its low end."""
        return self.node.closed in ("left", "both")

    @property
    def high_inclusive(self) -> bool:
        """Whether a window includes its high end."""
        return self.node.closed in ("both", "right")

    @property
    def window_count(self) -> int:
        """The number of windows, over every prefix."""
        return sum(len(windows) for windows in self.windows)

    @property
    def encodable(self) -> bool:
        """Whether the SDK has a literal for every window end."""
        return all(
            low_literal is not None and high_literal is not None
            for windows in self.windows
            for _, low_literal, _, high_literal in windows
        )


def _scan_ranges(where: Condition | None, schema: pa.Schema) -> list[_ScanRanges]:
    """Validate and encode the range memberships of a scan's top level (ITL-2245)."""
    found: list[_ScanRanges] = []
    for node in () if where is None else where.root.children:
        if not isinstance(node, RangeMembership):
            continue
        if node.path.fields or any(path.fields for path in node.by):
            raise ValueError(
                f"a scan applies a range membership of plain columns only; got {where}"
            )
        column = node.path.column
        field = schema.field(column)
        if not is_range_type(field.type):
            raise ValueError(
                f"column {column!r} holds {field.type}, which takes no range in a scan"
            )
        by = tuple(path.column for path in node.by)
        by_fields = [schema.field(name) for name in by]
        prefixes: list[tuple[object, ...]] = []
        prefix_literals: list[tuple[Any, ...]] = []
        prefix_keys: list[tuple[Any, ...]] = []
        windows: list[tuple[tuple[Any, Any, Any, Any], ...]] = []
        for prefix, lows, highs in range_windows.windows_by_prefix(node):
            encoded: list[Any] = []
            for name, by_field, value in zip(by, by_fields, prefix, strict=True):
                check_float_equality(name, value)
                try:
                    check_value_for_column(value, by_field, require_exact=True)
                    encoded.append(_literal(value, by_field.type))
                except (TypeError, ValueError, OverflowError) as exc:
                    raise TypeError(f"column {name!r} {exc}") from exc
            ends: list[tuple[Any, Any, Any, Any]] = []
            for low, high in zip(lows, highs, strict=True):
                pair: list[Any] = []
                for end in (low, high):
                    try:
                        check_value_for_column(end, field, require_exact=True)
                        pair.extend(
                            (
                                _physical_key_value(end, field.type),
                                _literal(end, field.type),
                            )
                        )
                    except (TypeError, ValueError, OverflowError) as exc:
                        raise TypeError(f"column {column!r} {exc}") from exc
                ends.append((pair[0], pair[1], pair[2], pair[3]))
            prefixes.append(prefix)
            prefix_literals.append(tuple(encoded))
            prefix_keys.append(
                tuple(
                    _physical_key_value(value, by_field.type)
                    if _is_key_equality_type(by_field.type)
                    else None
                    for by_field, value in zip(by_fields, prefix, strict=True)
                )
            )
            windows.append(tuple(ends))
        found.append(
            _ScanRanges(
                node,
                column,
                by,
                tuple(prefixes),
                tuple(prefix_literals),
                tuple(prefix_keys),
                tuple(windows),
            )
        )
    return found


_MAX_KEY_RANGES = 4_096
"""The most key ranges the windows of a range membership send (ITL-2245).

Every window is its own key range up to this many; past it the windows of one prefix
point nearest each other are joined (``_window_ranges``). Measured live up to 4,000
ranges with no cost per range above the noise
(``docs/dev/specs/itl-2245-or-of-ranges.md``, section 4.2.1). One exception: more prefix
points than this send one range per point, as many as there are points."""

_MAX_KEY_POINTS = 4_096
"""The most point ranges a crossing of several conditions may give (ITL-2242).

One condition alone (a membership, a tuple membership) gives one range per value or
distinct prefix, whatever its size; a key column whose points would multiply past both
this and the largest condition's own size ends the prefix instead."""

_MAX_PLANNING_WORK = 1_000_000
"""The fewest values planning a scan's key ranges may examine (ITL-2242, PR 763 review).

Planning may examine this many, or ``_PLANNING_WORK_PER_VALUE`` per value its conditions
hold, whichever is more; past it planning stops, and the ranges it has not narrowed yet
stay bare (``_PlanningWork``)."""

_PLANNING_WORK_PER_VALUE = 4
"""The values planning may examine per value of the scan's conditions (ITL-2242)."""


class _PlanningTooCostly(Exception):
    """Planning has examined more values than its limit (``_PlanningWork``)."""


class _PlanningWork:
    """Counts the values planning a scan's key ranges examines (ITL-2242).

    Every set of values a point allows on a key column, and every bound taken from one,
    is charged by its size when it is computed. Past the limit ``charge`` raises
    ``_PlanningTooCostly``: the prefix stops growing, and the ranges are the bare prefix
    ranges, the tuples then matched exactly after the read, so the rows never change.

    Attributes:
        limit: The most values planning may examine.
        spent: The values examined so far.
    """

    def __init__(self, limit: int) -> None:
        self.limit = limit
        self.spent = 0

    def charge(self, count: int) -> None:
        """Count ``count`` more values examined.

        Raises:
            _PlanningTooCostly: When the values examined pass the limit.
        """
        self.spent += count
        if self.spent > self.limit:
            raise _PlanningTooCostly


class _TupleCheck:
    """The part of a tuple membership compared after the read (ITL-2242), vectorized.

    Each column's values are compared as SpiralDB stores and matches them (a float by
    its 64-bit pattern, a date or timestamp by its count), never as Python values. A
    row's values are coded column by column (its index among the wanted values of
    each column, folded into one integer per column prefix) and the code looked up in
    the wanted codes, so a combination of two tuples' values is never admitted.

    Attributes:
        columns: The columns compared, in the order coded.
    """

    def __init__(
        self,
        columns: Sequence[str],
        values: Sequence[pa.Array[Any]],
        superset: Mapping[str, Sequence[Any]] | None = None,
    ) -> None:
        """Prepare the wanted codes.

        Args:
            columns: The columns compared.
            values: Each column's wanted values in their physical form
                (``_membership_values``), aligned by wanted tuple.
            superset: For a column outside the key prefix, the SDK literals of every
                value the tuples allow there, which a scan may push as a membership
                that admits a superset of the rows (``_TuplePlan.push_superset``).
        """
        compute: Any = pc
        self.columns = tuple(columns)
        self.superset: dict[str, list[Any]] = {
            column: list(literals) for column, literals in (superset or {}).items()
        }
        self._distinct: list[pa.Array[Any]] = []
        self._stages: list[pa.Array[Any]] = []
        code: Any = None
        for array in values:
            distinct = compute.unique(array)
            index = compute.index_in(array, value_set=distinct).cast(pa.int64())
            self._distinct.append(distinct)
            if code is None:
                code = index
                continue
            combined = compute.add(compute.multiply(code, len(distinct)), index)
            stage = compute.unique(combined)
            self._stages.append(stage)
            code = compute.index_in(combined, value_set=stage).cast(pa.int64())
        # Each wanted tuple's code, in the order given (distinct tuples: distinct codes).
        self._codes = code
        self._wanted = compute.unique(code)

    def positions(self, batch: pa.RecordBatch) -> Any:
        """Return, per row, the index of the wanted tuple its columns are (in the order
        the tuples were given), or null for none; a null in any column is none."""
        compute: Any = pc
        code: Any = None
        for i, column in enumerate(self.columns):
            array = batch.column(column)
            distinct = self._distinct[i]
            if pa.types.is_floating(array.type):
                array = array.cast(pa.float64()).view(pa.uint64())
            elif distinct.type != array.type:
                distinct = distinct.cast(array.type)
            index = compute.index_in(array, value_set=distinct).cast(pa.int64())
            if code is None:
                code = index
                continue
            combined = compute.add(compute.multiply(code, len(distinct)), index)
            code = compute.index_in(combined, value_set=self._stages[i - 1]).cast(
                pa.int64()
            )
        return compute.index_in(code, value_set=self._codes)

    def mask(self, batch: pa.RecordBatch) -> Any:
        """Return where the batch's columns together are one of the wanted tuples; a
        null in any of them is no match."""
        compute: Any = pc
        code: Any = None
        for i, column in enumerate(self.columns):
            array = batch.column(column)
            distinct = self._distinct[i]
            if pa.types.is_floating(array.type):
                array = array.cast(pa.float64()).view(pa.uint64())
            elif distinct.type != array.type:
                distinct = distinct.cast(array.type)
            if len(self.columns) == 1:
                return compute.fill_null(
                    compute.is_in(array, value_set=distinct), False
                )
            index = compute.index_in(array, value_set=distinct).cast(pa.int64())
            if code is None:
                code = index
                continue
            combined = compute.add(compute.multiply(code, len(distinct)), index)
            code = compute.index_in(combined, value_set=self._stages[i - 1]).cast(
                pa.int64()
            )
        return compute.fill_null(compute.is_in(code, value_set=self._wanted), False)


class _RangeCheck:
    """A range membership compared after the read (ITL-2245), vectorized.

    A row's prefix is found as a tuple membership finds its tuple (``_TupleCheck``,
    values compared as SpiralDB stores them); its value of the ranged column is
    compared with its prefix's windows by stored order value (an integer as it is, a
    date or timestamp as its count: ``range_windows``), never as a Python value. A
    null fails.

    Attributes:
        columns: The columns compared: the ``by`` columns, then the ranged one.
    """

    def __init__(self, ranges: _ScanRanges, kinds: Mapping[str, pa.DataType]) -> None:
        """Prepare the windows of ``ranges`` for columns of the stored ``kinds``."""
        self.columns = (*ranges.by, ranges.column)
        self._column = ranges.column
        self._closed: RangeClosed = ranges.node.closed
        arrow_type = kinds[ranges.column]
        self._windows = [
            (
                range_windows.bound_values(lows, arrow_type),
                range_windows.bound_values(highs, arrow_type),
            )
            for _, lows, highs in range_windows.windows_by_prefix(ranges.node)
        ]
        self._prefixes = (
            _TupleCheck(
                ranges.by,
                [
                    _membership_values(
                        tuple(prefix[i] for prefix in ranges.prefixes), kinds[name]
                    )
                    for i, name in enumerate(ranges.by)
                ],
            )
            if ranges.by
            else None
        )

    def positions(self, batch: pa.RecordBatch) -> npt.NDArray[np.int64]:
        """Return the window each row is in (numbered prefix after prefix), or -1."""
        values, valid = range_windows.order_values(batch.column(self._column))
        if self._prefixes is None:
            prefix = np.zeros(len(values), dtype=np.int64)
        else:
            compute: Any = pc
            found = compute.fill_null(self._prefixes.positions(batch), -1)
            prefix = np.asarray(found.to_numpy(zero_copy_only=False), dtype=np.int64)
        return range_windows.window_positions(
            prefix, values, valid, self._windows, self._closed
        )

    def mask(self, batch: pa.RecordBatch) -> Any:
        """Return where each row lies in a window of its prefix."""
        return pa.array(self.positions(batch) >= 0, type=pa.bool_())


_RowCheck = _TupleCheck | _RangeCheck
"""What a scan compares after the read: a tuple or a range membership."""


class _TuplePlan(NamedTuple):
    """A scan's key ranges with its tuple memberships (``_plan_tuples``).

    Attributes:
        ranges: The key ranges (empty when no row can match), or ``None`` for none.
        handled: The single-column memberships the ranges enforce exactly.
        checks: What remains of each tuple membership, compared after the read.
        push_superset: Whether the scan's filter takes, beside the ranges, each
            check's ``superset`` (a membership per column outside the prefix):
            when no range on a key column after the prefix narrows the read, so the
            ranges read every row of each prefix. The exact check still follows.
        windowed: The range membership whose windows the ranges carry, if any
            (ITL-2245): the one on the key column right after the prefix whose ``by``
            columns lie in the prefix.
    """

    ranges: list[sp.KeyRange] | None
    handled: set[str]
    checks: list[_TupleCheck]
    push_superset: bool
    windowed: _ScanRanges | None = None


def _tightest(
    bounds: Sequence[tuple[Any, Any, bool]], lower: bool
) -> tuple[Any, Any, bool] | None:
    """Return the tightest of ``(physical, literal, inclusive)`` bounds of one side."""
    best: tuple[Any, Any, bool] | None = None
    for bound in bounds:
        if best is None:
            best = bound
            continue
        if bound[0] != best[0]:
            if (bound[0] > best[0]) == lower:
                best = bound
        elif not bound[2]:
            best = bound
    return best


def _plan_tuples(
    tuples: Sequence[_ScanTuple],
    terms: Sequence[_ScanTerm],
    key_columns: Sequence[str],
    schema: pa.Schema,
    ranges: Sequence[_ScanRanges] = (),
) -> _TuplePlan:
    """Plan the key ranges of a scan with tuple memberships, and what stays to compare
    after the read (ITL-2242).

    Every condition is used together, whatever the order ``where()`` was given it:
    the prefix is the longest run of leading key columns, each of a verified key
    equality type, whose values the equalities, memberships and tuple memberships fix;
    its points are the prefix values that satisfy all of them (each tuple membership
    through its columns in the prefix, each membership and equality on its column, each
    range term on its column). A key column ends the prefix when nothing fixes it, or
    when its points would multiply past ``_MAX_KEY_POINTS`` and past every single
    condition's own size. On the key column after the prefix (an integer, date or
    microsecond timestamp), each point's range takes the tightest of that column's
    range terms and of the least and greatest values the conditions allow it there.
    With no prefix the plan is ``_scan_key_ranges``'s. Every equality and range stays
    in the scan's filter, so the ranges only narrow what is read.

    A tuple membership whose columns all lie in the prefix is enforced by the ranges.
    Of any other, only the columns outside the prefix are compared after the read,
    with the prefix columns beside them only where the wanted values differ between
    two points the ranges read.

    A range membership (ITL-2245) whose ranged column is the key column right after
    the prefix, and whose ``by`` columns lie in it, splits each point's range into one
    range per window of the point's prefix (``_window_ranges``). Its prefixes take part
    in the prefix as a tuple membership of the ``by`` columns, which the caller passes
    among ``tuples``.

    Args:
        tuples: The scan's tuple memberships.
        terms: The scan's other terms.
        key_columns: The table's key columns in key order.
        schema: The stored schema of the snapshot.
        ranges: The scan's range memberships.
    """
    equalities: dict[str, list[_ScanTerm]] = {}
    memberships: dict[str, list[_ScanTerm]] = {}
    compares: dict[str, list[_ScanTerm]] = {}
    for term in terms:
        if term.operator == EQUALS:
            equalities.setdefault(term.column, []).append(term)
        elif term.operator == "is_in":
            memberships.setdefault(term.column, []).append(term)
        else:
            compares.setdefault(term.column, []).append(term)
    kinds = {name: schema.field(name).type for name in schema.names}
    # Each tuple's rows in physical key values (None where not a key value).
    physical_rows = [
        [
            tuple(
                _physical_key_value(value, kinds[column])
                if _is_key_equality_type(kinds[column])
                else None
                for column, value in zip(scan_tuple.columns, row, strict=True)
            )
            for row in scan_tuple.rows
        ]
        for scan_tuple in tuples
    ]
    size = (
        sum(len(rows) for rows in physical_rows)
        + sum(len(t.values) for t in terms)
        + sum(r.window_count for r in ranges)
    )
    work = _PlanningWork(max(_MAX_PLANNING_WORK, _PLANNING_WORK_PER_VALUE * size))

    def single(column: str) -> tuple[dict[Any, Any] | None, dict[Any, Any]]:
        """The values the column's equalities and memberships allow (physical to
        literal; ``None`` when none applies), and every literal known for it."""
        kind = kinds[column]
        allowed: dict[Any, Any] | None = None
        known: dict[Any, Any] = {}
        for term in (*equalities.get(column, ()), *memberships.get(column, ())):
            typed = {
                _physical_key_value(value, kind): literal
                for value, literal in zip(term.values, term.literals, strict=True)
            }
            known.update(typed)
            allowed = (
                typed
                if allowed is None
                else {key: allowed[key] for key in allowed if key in typed}
            )
        return allowed, known

    def in_range(column: str, value: Any) -> bool:
        kind = kinds[column]
        for term in compares.get(column, ()):
            bound = _physical_key_value(term.values[0], kind)
            if not {
                "<": value < bound,
                "<=": value <= bound,
                ">": value > bound,
                ">=": value >= bound,
            }[term.operator]:
                return False
        return True

    def options(
        column: str, prefix: Sequence[str], allowed: dict[Any, Any] | None
    ) -> tuple[Callable[[tuple[Any, ...]], set[Any] | None], int, dict[Any, Any]]:
        """Return, for the key column after ``prefix``: the values a point allows
        there (``None`` when nothing fixes it), the largest single condition's size,
        and the literals the tuples give.

        Points that agree on the prefix columns the tuple memberships link to the
        column allow the same values: they are computed once per such projection, and
        the same set is returned for each of those points (callers never change it).
        Each computation starts from the smallest set involved and is charged to
        ``work``; it may raise ``_PlanningTooCostly``."""
        known: dict[Any, Any] = {}
        largest = 0 if allowed is None else len(allowed)
        indexes: list[tuple[list[int], dict[tuple[Any, ...], set[Any]]]] = []
        for scan_tuple, rows in zip(tuples, physical_rows, strict=True):
            if column not in scan_tuple.columns:
                continue
            at = scan_tuple.columns.index(column)
            if any(literals[at] is None for literals in scan_tuple.literals):
                continue
            shared = [c for c in prefix if c in scan_tuple.columns]
            positions = [scan_tuple.columns.index(c) for c in shared]
            index: dict[tuple[Any, ...], set[Any]] = {}
            for row, literals in zip(rows, scan_tuple.literals, strict=True):
                index.setdefault(tuple(row[p] for p in positions), set()).add(row[at])
                known.setdefault(row[at], literals[at])
            indexes.append(([prefix.index(c) for c in shared], index))
            largest = max(largest, len(rows))
        if allowed is None and not indexes:
            return lambda point: None, largest, known
        computed: dict[tuple[tuple[Any, ...], ...], set[Any]] = {}
        empty: set[Any] = set()

        def values(point: tuple[Any, ...]) -> set[Any] | None:
            projection = tuple(tuple(point[p] for p in places) for places, _ in indexes)
            found = computed.get(projection)
            if found is not None:
                return found
            sets: list[Any] = [
                index.get(part, empty)
                for (_, index), part in zip(indexes, projection, strict=True)
            ]
            if allowed is not None:
                sets.append(allowed)  # a dict: membership by its keys
            smallest = min(sets, key=len)
            others = [other for other in sets if other is not smallest]
            work.charge(len(smallest))
            found = {
                value
                for value in smallest
                if all(value in other for other in others) and in_range(column, value)
            }
            computed[projection] = found
            return found

        return values, largest, known

    prefix: list[str] = []
    points: list[tuple[Any, ...]] = [()]
    literal_of: list[dict[Any, Any]] = []
    for column in key_columns:
        if not _is_key_equality_type(kinds[column]):
            break
        allowed, known = single(column)
        if any(literal is None for literal in known.values()):
            break
        values, largest, from_tuples = options(column, prefix, allowed)
        # The budget is enforced while the points grow, never after: a product of
        # two large conditions must not be built only to be dropped.
        budget = max(len(points), _MAX_KEY_POINTS, largest)
        grown: list[tuple[Any, ...]] = []
        fits = True
        for point in points:
            try:
                got = values(point)
            except _PlanningTooCostly:
                fits = False
                break
            if got is None or len(grown) + len(got) > budget:
                fits = False
                break
            grown.extend((*point, value) for value in got)
        if not fits:
            break
        prefix.append(column)
        points = grown
        literal_of.append({**from_tuples, **known})

    windowed = _windowed(ranges, prefix, key_columns, kinds)
    planned: list[sp.KeyRange] | None
    if not prefix and windowed is None:
        planned, handled = _scan_key_ranges(terms, key_columns, schema)
        narrowed = planned is not None
    else:
        # The windows take no membership out of the filter when no column is fixed.
        handled = {column for column in prefix if column in memberships}
        planned, narrowed = _prefix_ranges(
            points,
            literal_of,
            prefix,
            key_columns,
            kinds,
            single,
            options,
            compares,
            work,
            windowed,
        )
    checks: list[_TupleCheck] = []
    for scan_tuple in tuples:
        check = _residual_check(scan_tuple, prefix, points, kinds)
        if check is not None:
            checks.append(check)
    return _TuplePlan(planned, handled, checks, not narrowed, windowed)


def _windowed(
    ranges: Sequence[_ScanRanges],
    prefix: Sequence[str],
    key_columns: Sequence[str],
    kinds: Mapping[str, pa.DataType],
) -> _ScanRanges | None:
    """Return the range membership whose windows the key ranges carry (ITL-2245), or
    ``None``: the first whose ranged column is the key column right after ``prefix``
    (of an integer, date or microsecond timestamp type, every end encodable) and whose
    ``by`` columns all lie in ``prefix``."""
    if len(key_columns) <= len(prefix):
        return None
    following = key_columns[len(prefix)]
    if not _is_key_range_type(kinds[following]):
        return None
    for candidate in ranges:
        if (
            candidate.column == following
            and set(candidate.by) <= set(prefix)
            and candidate.encodable
        ):
            return candidate
    return None


def _span(low: Any, high: Any) -> int:
    """Return the key span from ``low`` to ``high`` (physical values: an integer, a
    timestamp count, or a date, in days)."""
    if isinstance(low, date):
        return (high - low).days
    return high - low


def _window_ranges(
    entries: Sequence[
        tuple[
            tuple[Any, ...],
            tuple[Any, ...],
            tuple[Any, Any, bool] | None,
            tuple[Any, Any, bool] | None,
        ]
    ],
    windowed: _ScanRanges,
    prefix: Sequence[str],
    work: _PlanningWork,
) -> list[sp.KeyRange]:
    """Return the key ranges of the windows of each prefix point (ITL-2245), in key
    order.

    Each entry is a point: its literals, its physical values, and its tightest lower
    and upper bound on the windowed column (``_prefix_ranges``). Each window of the
    point's prefix becomes one range, clipped by those bounds; a window clipped to
    nothing, and a point with no window, give none. Past ``_MAX_KEY_RANGES`` the
    windows nearest each other within a point are joined, smallest key gap first, never
    two points' windows; when the points alone reach the cap, each point keeps one
    range over its windows. When planning passes ``work``'s limit, each point keeps one
    range over its windows. The exact check follows the read, so no plan changes the
    rows.
    """
    places = [prefix.index(column) for column in windowed.by]
    by_key = dict(zip(windowed.prefix_keys, windowed.windows, strict=True))
    low_inclusive, high_inclusive = windowed.low_inclusive, windowed.high_inclusive

    def clipped(
        low: tuple[Any, Any, bool],
        high: tuple[Any, Any, bool],
        lower: tuple[Any, Any, bool] | None,
        upper: tuple[Any, Any, bool] | None,
    ) -> tuple[tuple[Any, Any, bool], tuple[Any, Any, bool]] | None:
        """Return a window's ends narrowed by a point's bounds, or ``None`` when no
        key is left: the ends cross, or they are equal and either is exclusive."""
        start = _tightest([low, *([lower] if lower else [])], lower=True)
        end = _tightest([high, *([upper] if upper else [])], lower=False)
        assert start is not None and end is not None
        if start[0] > end[0] or (start[0] == end[0] and not (start[2] and end[2])):
            return None
        return start, end

    per_point: list[
        tuple[
            tuple[Any, ...], list[tuple[tuple[Any, Any, bool], tuple[Any, Any, bool]]]
        ]
    ] = []
    try:
        for literals, point, lower, upper in entries:
            windows = by_key.get(tuple(point[place] for place in places), ())
            work.charge(len(windows))
            kept = [
                window
                for low, low_literal, high, high_literal in windows
                if (
                    window := clipped(
                        (low, low_literal, low_inclusive),
                        (high, high_literal, high_inclusive),
                        lower,
                        upper,
                    )
                )
                is not None
            ]
            if kept:
                per_point.append((literals, kept))
    except _PlanningTooCostly:
        # One range per point, over its windows (the first's low, the last's high).
        per_point = []
        for literals, point, lower, upper in entries:
            windows = by_key.get(tuple(point[place] for place in places), ())
            if not windows:
                continue
            covering = clipped(
                (windows[0][0], windows[0][1], low_inclusive),
                (windows[-1][2], windows[-1][3], high_inclusive),
                lower,
                upper,
            )
            if covering is not None:
                per_point.append((literals, [covering]))
    total = sum(len(kept) for _, kept in per_point)
    if total > _MAX_KEY_RANGES:
        if len(per_point) >= _MAX_KEY_RANGES:
            per_point = [
                (literals, [(kept[0][0], kept[-1][1])]) for literals, kept in per_point
            ]
        else:
            gaps = sorted(
                (_span(kept[i][1][0], kept[i + 1][0][0]), point, i)
                for point, (_, kept) in enumerate(per_point)
                for i in range(len(kept) - 1)
            )
            joined = {(point, i) for _, point, i in gaps[: total - _MAX_KEY_RANGES]}
            merged_points: list[
                tuple[
                    tuple[Any, ...],
                    list[tuple[tuple[Any, Any, bool], tuple[Any, Any, bool]]],
                ]
            ] = []
            for point, (literals, kept) in enumerate(per_point):
                merged = [kept[0]]
                for i in range(1, len(kept)):
                    if (point, i - 1) in joined:
                        merged[-1] = (merged[-1][0], kept[i][1])
                    else:
                        merged.append(kept[i])
                merged_points.append((literals, merged))
            per_point = merged_points
    return [
        sp.KeyRange(
            sp.KeyBound((*literals, start[1]), inclusive=start[2]),
            sp.KeyBound((*literals, end[1]), inclusive=end[2]),
        )
        for literals, kept in per_point
        for start, end in kept
    ]


def _prefix_ranges(
    points: Sequence[tuple[Any, ...]],
    literal_of: Sequence[dict[Any, Any]],
    prefix: Sequence[str],
    key_columns: Sequence[str],
    kinds: Mapping[str, pa.DataType],
    single: Callable[[str], tuple[dict[Any, Any] | None, dict[Any, Any]]],
    options: Callable[..., Any],
    compares: Mapping[str, Sequence[_ScanTerm]],
    work: _PlanningWork,
    windowed: _ScanRanges | None = None,
) -> tuple[list[sp.KeyRange], bool]:
    """Return one key range per prefix point, in key order, each narrowed by the
    tightest bounds on the next key column (``_plan_tuples``), and whether any range
    is so narrowed.

    The values each point allows on the next key column are bounded once per distinct
    set (``options`` shares one set between points that allow the same values). When
    that work passes ``work``'s limit, no range is narrowed by those values: each keeps
    only the next column's range terms, and what the tuples allow there is matched
    after the read. With ``windowed`` (ITL-2245), each point's range is split into its
    windows (``_window_ranges``)."""
    following = key_columns[len(prefix)] if len(key_columns) > len(prefix) else None
    values: Callable[[tuple[Any, ...]], set[Any] | None] | None = None
    known: dict[Any, Any] = {}
    fixed: list[tuple[Any, Any, bool]] = []
    above: list[tuple[Any, Any, bool]] = []
    if following is not None and _is_key_range_type(kinds[following]):
        allowed, known = single(following)
        if all(literal is not None for literal in known.values()):
            values, _, from_tuples = options(following, prefix, allowed)
            known = {**from_tuples, **known}
        for term in compares.get(following, ()):
            bound = (
                _physical_key_value(term.values[0], kinds[following]),
                term.literals[0],
                term.operator in ("<=", ">="),
            )
            (fixed if term.operator in (">", ">=") else above).append(bound)
    ordered = sorted(points)
    # The least and greatest value of each point's set, ``None`` for no set; a set
    # shared by several points is bounded once (keyed by identity: ``options`` keeps
    # every set it returns alive).
    allows: list[tuple[Any, ...] | None] = [None] * len(ordered)
    if values is not None:
        bounds: dict[int, tuple[Any, Any]] = {}
        try:
            for i, point in enumerate(ordered):
                got = values(point)
                if got is None:
                    continue
                if not got:
                    allows[i] = ()  # no value: no row of this point can match
                    continue
                found = bounds.get(id(got))
                if found is None:
                    work.charge(len(got))
                    found = bounds[id(got)] = (min(got), max(got))
                allows[i] = found
        except _PlanningTooCostly:
            allows = [None] * len(ordered)
    ranges: list[sp.KeyRange] = []
    narrowed = False
    entries: list[
        tuple[
            tuple[Any, ...],
            tuple[Any, ...],
            tuple[Any, Any, bool] | None,
            tuple[Any, Any, bool] | None,
        ]
    ] = []
    for point, allowed in zip(ordered, allows, strict=True):
        literals = tuple(literal_of[i][value] for i, value in enumerate(point))
        lowers, uppers = list(fixed), list(above)
        if allowed is not None:
            if not allowed:
                continue
            least, most = allowed
            lowers.append((least, known[least], True))
            uppers.append((most, known[most], True))
        lower = _tightest(lowers, lower=True)
        upper = _tightest(uppers, lower=False)
        if (
            lower is not None
            and upper is not None
            and (
                lower[0] > upper[0]
                or (lower[0] == upper[0] and not (lower[2] and upper[2]))
            )
        ):
            continue  # no row of this point can match
        if windowed is not None:
            entries.append((literals, point, lower, upper))
            continue
        start = sp.KeyBound(literals)
        end = start
        if lower is not None:
            start = sp.KeyBound((*literals, lower[1]), inclusive=lower[2])
        if upper is not None:
            end = sp.KeyBound((*literals, upper[1]), inclusive=upper[2])
        narrowed = narrowed or lower is not None or upper is not None
        ranges.append(sp.KeyRange(start, end))
    if windowed is not None:
        return _window_ranges(entries, windowed, prefix, work), True
    return ranges, narrowed


def _residual_check(
    scan_tuple: _ScanTuple,
    prefix: Sequence[str],
    points: Sequence[tuple[Any, ...]],
    kinds: Mapping[str, pa.DataType],
) -> _TupleCheck | None:
    """Return what of a tuple membership is compared after the read, or ``None`` when
    the prefix's ranges enforce all of it (``_plan_tuples``)."""
    enforced = [c for c in scan_tuple.columns if c in prefix]
    rest = [c for c in scan_tuple.columns if c not in prefix]
    if not rest:
        return None
    at = {c: scan_tuple.columns.index(c) for c in scan_tuple.columns}
    read = {
        tuple(point[prefix.index(c)] for c in enforced) for point in points
    }  # the enforced values the ranges read
    groups: dict[tuple[Any, ...], set[tuple[object, ...]]] = {}
    superset: dict[str, dict[Any, Any]] = {c: {} for c in rest}
    for row, literals in zip(scan_tuple.rows, scan_tuple.literals, strict=True):
        key = tuple(_physical_key_value(row[at[c]], kinds[c]) for c in enforced)
        if key in read:
            groups.setdefault(key, set()).add(tuple(row[at[c]] for c in rest))
            for c in rest:
                physical = _physical_key_value(row[at[c]], kinds[c])
                superset[c].setdefault(physical, literals[at[c]])
    if not groups:
        rows: list[tuple[object, ...]] = [
            tuple(row[at[c]] for c in rest) for row in scan_tuple.rows
        ]
        columns = rest
    elif len({frozenset(rows) for rows in groups.values()}) == 1:
        # Every point read wants the same rest: the prefix need not be compared.
        rows = list(next(iter(groups.values())))
        columns = rest
    else:
        columns = [*enforced, *rest]
        rows = [
            tuple(row[at[c]] for c in columns)
            for row in scan_tuple.rows
            if tuple(_physical_key_value(row[at[c]], kinds[c]) for c in enforced)
            in read
        ]
    values = [
        _membership_values(tuple(row[i] for row in rows), kinds[column])
        for i, column in enumerate(columns)
    ]
    return _TupleCheck(
        columns,
        values,
        {
            column: list(found.values())
            for column, found in superset.items()
            if found and all(literal is not None for literal in found.values())
        },
    )


class _KeyRangePlan(NamedTuple):
    """The key interval fixed by a scan's equalities and bounds.

    Attributes:
        prefix: The equalities of the leading key columns, in key order.
        lower: The ``>`` or ``>=`` term of the next key column, if any.
        upper: The ``<`` or ``<=`` term of the next key column, if any.
    """

    prefix: tuple[_ScanTerm, ...]
    lower: _ScanTerm | None
    upper: _ScanTerm | None


def _is_key_range_type(arrow_type: pa.DataType) -> bool:
    """Return whether a stored type can supply ordered SDK key bounds."""
    return (
        pa.types.is_integer(arrow_type)
        or pa.types.is_date(arrow_type)
        or (isinstance(arrow_type, pa.TimestampType) and arrow_type.unit == "us")
    )


def _is_key_equality_type(arrow_type: pa.DataType) -> bool:
    """Return whether a key type has verified equality in SDK bounds."""
    return (
        pa.types.is_string(arrow_type)
        or pa.types.is_large_string(arrow_type)
        or pa.types.is_binary(arrow_type)
        or pa.types.is_large_binary(arrow_type)
        or pa.types.is_boolean(arrow_type)
        or _is_key_range_type(arrow_type)
    )


def _key_range_plan(
    terms: Sequence[_ScanTerm], key_columns: Sequence[str], schema: pa.Schema
) -> _KeyRangePlan | None:
    """Decide the key range a scan may send beside its filter, or ``None`` for none.

    A range starts with the contiguous prefix fixed by one equality per column of
    a verified type. An unconstrained key column ends the prefix, and any terms
    on later columns still apply through the scan filter or local checks.

    Bounds on the next key column can extend the range when that column holds an
    integer, date or microsecond timestamp, at most one bound applies per side,
    the interval is nonempty, and no later key column has terms. Other combinations
    of terms or unsupported types within the prefix use the filter alone.

    Args:
        terms: The scan's validated terms and encoded literals.
        key_columns: The table's key columns in key order.
        schema: The stored schema of the snapshot.

    Returns:
        The plan, or ``None`` when the scan sends the filter alone.
    """
    by_column: dict[str, list[_ScanTerm]] = {}
    for term in terms:
        by_column.setdefault(term.column, []).append(term)
    prefix: list[_ScanTerm] = []
    lower: _ScanTerm | None = None
    upper: _ScanTerm | None = None
    for index, column in enumerate(key_columns):
        on_column = by_column.get(column, [])
        if not on_column:
            break
        arrow_type = schema.field(column).type
        if len(on_column) == 1 and on_column[0].operator == EQUALS:
            equality = on_column[0]
            if not _is_key_equality_type(arrow_type) or equality.literals[0] is None:
                return None
            prefix.append(equality)
            continue
        if not _is_key_range_type(arrow_type) or any(
            term.operator not in _COMPARE or term.literals[0] is None
            for term in on_column
        ):
            return None
        lowers = [t for t in on_column if t.operator in (">", ">=")]
        uppers = [t for t in on_column if t.operator in ("<", "<=")]
        if len(lowers) > 1 or len(uppers) > 1:
            return None
        lower = lowers[0] if lowers else None
        upper = uppers[0] if uppers else None
        if lower is not None and upper is not None:
            low = _physical_key_value(lower.values[0], arrow_type)
            high = _physical_key_value(upper.values[0], arrow_type)
            if low > high or (
                low == high and (lower.operator == ">" or upper.operator == "<")
            ):
                return None
        if any(later in by_column for later in key_columns[index + 1 :]):
            return None
        break
    if not prefix and lower is None and upper is None:
        return None
    return _KeyRangePlan(tuple(prefix), lower, upper)


def _key_range(plan: _KeyRangePlan) -> sp.KeyRange:
    """Return the SDK's key range of ``plan``.

    A bound of SpiralDB compares a key by as many leading columns as the bound holds,
    so the prefix alone, inclusive, takes every key that starts with it, and a bound of
    the prefix and a range value takes or leaves every key that starts with both.

    Args:
        plan: A plan of ``_key_range_plan``.
    """

    prefix = tuple(term.literals[0] for term in plan.prefix)
    whole = sp.KeyBound(prefix, inclusive=True) if prefix else None
    start = whole
    if plan.lower is not None:
        start = sp.KeyBound(
            (*prefix, plan.lower.literals[0]), inclusive=plan.lower.operator == ">="
        )
    end = whole
    if plan.upper is not None:
        end = sp.KeyBound(
            (*prefix, plan.upper.literals[0]), inclusive=plan.upper.operator == "<="
        )
    return sp.KeyRange(start, end)


def _physical_key_value(value: object, arrow_type: pa.DataType) -> Any:
    """Return a point key in its stored order, using counts for timestamps."""
    if isinstance(arrow_type, pa.TimestampType):
        return timestamp_count(cast("datetime", value), arrow_type)
    return value


def _intersect_point_members(
    member_sets: Sequence[_ScanTerm], kind: pa.DataType
) -> dict[Any, Any] | None:
    """Intersect the previously validated membership literals in physical key order."""
    points: dict[Any, Any] | None = None
    for term in member_sets:
        if any(literal is None for literal in term.literals):
            return None
        typed = {
            _physical_key_value(value, kind): literal
            for value, literal in zip(term.values, term.literals, strict=True)
        }
        points = (
            typed
            if points is None
            else {value: literal for value, literal in points.items() if value in typed}
        )
    return points


def _key_point_ranges(
    terms: Sequence[_ScanTerm], key_columns: Sequence[str], schema: pa.Schema
) -> tuple[list[sp.KeyRange] | None, set[str]]:
    """Return disjoint point ranges and the memberships they enforce.

    A deeper membership can replace a shallower one only if earlier fields have
    fixed equalities. Those fixed fields must also satisfy any memberships on them.
    An empty range list means the restriction matches no row.
    """
    memberships: dict[str, list[_ScanTerm]] = {}
    equalities: dict[str, _ScanTerm] = {}
    for term in terms:
        if term.operator == "is_in":
            memberships.setdefault(term.column, []).append(term)
        elif term.operator == EQUALS:
            equalities[term.column] = term
    handled: set[str] = set()
    if not memberships:
        return None, handled

    ranges: list[sp.KeyRange] | None = None
    prefix: list[Any] = []
    for column in key_columns:
        kind = schema.field(column).type
        if not _is_key_equality_type(kind):
            break
        equality = equalities.get(column)
        literal = equality.literals[0] if equality is not None else None
        if member_sets := memberships.get(column):
            points = _intersect_point_members(member_sets, kind)
            if points is not None:
                values = points.keys()
                if equality is not None and literal is not None:
                    values = values & {_physical_key_value(equality.values[0], kind)}
                if ranges != []:
                    # Keep a contradiction from any earlier field, while still
                    # planning the remaining fixed key fields.
                    ranges = []
                    for value in sorted(values):
                        bound = sp.KeyBound((*prefix, points[value]))
                        ranges.append(sp.KeyRange(bound, bound))
                handled.add(column)
        if literal is None:
            break
        prefix.append(literal)
    return ranges, handled


def _scan_key_ranges(
    terms: Sequence[_ScanTerm], key_columns: Sequence[str], schema: pa.Schema
) -> tuple[list[sp.KeyRange] | None, set[str]]:
    """Plan the SDK key ranges and identify the memberships they enforce."""
    ranges, memberships = _key_point_ranges(terms, key_columns, schema)
    if ranges is not None:
        return ranges, memberships
    interval = _key_range_plan(terms, key_columns, schema)
    return (None if interval is None else [_key_range(interval)]), memberships


def _scan_estimate(splits: Sequence[Any] | None) -> int | None:
    """Return the bytes SpiralDB estimates a planned scan reads: the sum of its splits'
    ``estimated_bytes``, or ``None`` when it plans no split or any split has no
    estimate."""
    if not splits:
        # A keyed table plans no splits: no splits is no estimate, never 0 (ITL-2311).
        return None
    total = 0
    for split in splits:
        estimated = split.estimated_bytes
        if estimated is None:
            return None
        total += int(estimated)
    return total


def _key_remedy(column: str, schema: pa.Schema) -> str:
    """Return the sentence that says how to give a scan a key range on its leading key
    column."""
    if _is_key_range_type(schema.field(column).type):
        return (
            f"To read less, fix the leading key column {column!r} by an equality "
            f"(col({column!r}) == value) or a one-value membership, or bound it by a "
            f"range (col({column!r}) >= start, col({column!r}) < stop)."
        )
    if _is_key_equality_type(schema.field(column).type):
        return (
            f"To read less, fix the leading key column {column!r} by an equality "
            f"(col({column!r}) == value) or a one-value membership."
        )
    return (
        f"The leading key column {column!r} has a type that takes no key range, so "
        "SpiralDB cannot narrow a read of this table by key."
    )


class ScanBudgetExceededError(ValueError):
    """A restricted scan with no key range is estimated above its byte bound (ITL-2259).

    Also raised by a read of the first rows (``limit`` with no ``where``) when SpiralDB
    refuses for its request memory budget even a request of one row and the
    key-planned read of the rest cannot finish either (ITL-2331); the message names
    the table, the limit and the rows read before the refusal.

    Raised by ``SpiralDBTable.scan_batches``, which is internal: ``SpiralDBTableSource``
    raises ``SpiralDBScanTooLargeError`` in its place, naming itself (ITL-2267).
    """


def _require_bounded_scan(
    splits: Sequence[Any] | None, bound: int, leading: str, schema: pa.Schema
) -> None:
    """Refuse, or warn about, a restricted scan with no key range (ITL-2259).

    Raises ``ScanBudgetExceededError`` when SpiralDB's estimate of the planned scan
    (``_scan_estimate``) is above ``bound``. Refuses only what is certain: when any
    split has no estimate, issues ``SpiralDBScanEstimateWarning`` and lets the read go
    on.

    Args:
        splits: The planned scan's splits (spiral-sdk ``Scan.splits()``).
        bound: The most bytes the scan may read.
        leading: The table's leading key column, which nothing fixes or bounds.
        schema: The stored schema of the snapshot.
    """
    estimate = _scan_estimate(splits)
    remedy = _key_remedy(leading, schema)
    if estimate is None:
        warnings.warn(
            f"the restriction plans no key range on the leading key column "
            f"{leading!r}, so the read scans the whole table and filters it, and "
            f"SpiralDB gave no estimate of its size to check against "
            f"max_scan_bytes={bound:,}. {remedy}",
            SpiralDBScanEstimateWarning,
            stacklevel=2,
        )
        return
    if estimate > bound:
        raise ScanBudgetExceededError(
            f"the restriction plans no key range on the leading key column "
            f"{leading!r}, so the read would scan the whole table and filter it: "
            f"about {estimate:,} bytes (SpiralDB's estimate), more than "
            f"max_scan_bytes={bound:,}. Nothing was read. {remedy} Pass "
            "max_scan_bytes=None to scan the whole table on purpose."
        )


def _balanced_predicate(
    predicates: list[Any], combine: Callable[[Any, Any], Any]
) -> Any:
    """Combine scan predicates in a tree of logarithmic depth."""
    while len(predicates) > 1:
        combined = [
            combine(predicates[i], predicates[i + 1])
            for i in range(0, len(predicates) - 1, 2)
        ]
        if len(predicates) % 2:
            combined.append(predicates[-1])
        predicates = combined
    return predicates[0] if predicates else None


def _membership_mask(array: Any, values: pa.Array[Any]) -> Any:
    """Compare membership locally, using the same signed-zero rule as SpiralDB."""
    compute: Any = pc
    if pa.types.is_floating(array.type):
        array = array.cast(pa.float64()).view(pa.uint64())
    return compute.is_in(array, value_set=values)


def _membership_values(
    values: tuple[object, ...], arrow_type: pa.DataType
) -> pa.Array[Any]:
    """Build a local membership lookup using floating-point bits when needed."""
    if pa.types.is_floating(arrow_type):
        floats = [float(value) if isinstance(value, int) else value for value in values]
        return pa.array(floats, type=pa.float64()).view(pa.uint64())
    if isinstance(arrow_type, pa.TimestampType):
        counts = [
            timestamp_count(cast("datetime", value), arrow_type) for value in values
        ]
        return pa.array(counts, type=arrow_type)
    return pa.array(values, type=arrow_type)


def _equals(array: Any, value: Any) -> Any:
    """Return where ``array`` equals ``value``, as SpiralDB compares: floats as 64-bit
    numbers, ``0.0`` not equal to ``-0.0`` and NaN equal to NaN; a null is no match.

    Args:
        array: The column.
        value: A condition value checked against the column.
    """
    compute: Any = pc  # pyarrow's stubs take no plain Python scalar
    if not pa.types.is_floating(array.type):
        mask = compute.equal(array, pa.scalar(value, type=array.type))
        return compute.fill_null(mask, False)
    doubles = array.cast(pa.float64())
    if math.isnan(value):
        return compute.fill_null(compute.is_nan(doubles), False)
    scalar = pa.scalar(float(value) if type(value) is int else value, pa.float64())
    mask = compute.equal(doubles, scalar)
    if value == 0.0:
        negative = compute.less(compute.divide(1.0, doubles), 0.0)
        wanted = math.copysign(1.0, value) < 0
        mask = compute.and_(mask, compute.equal(negative, wanted))
    return compute.fill_null(mask, False)


class _ReadPlan(NamedTuple):
    """How one scan reads (``_plan_read``).

    Attributes:
        key_ranges: The key ranges sent beside the filter (empty when no row can
            match), or ``None`` for none.
        predicate: The filter SpiralDB applies, or ``None``.
        local: The equalities compared here, in the order given.
        local_memberships: The memberships compared here, with their value sets.
        checks: What remains of each tuple membership, and every range membership,
            compared here.
        reading: How the scanned columns are read.
        scanned: The columns scanned, in the snapshot's order; ``None`` for all.
        wanted: The columns handed out, in the snapshot's order; ``None`` for all.
        windowed: The range membership whose windows the key ranges carry, if any
            (ITL-2245).
    """

    key_ranges: list[Any] | None
    predicate: Any
    local: list[tuple[str, object]]
    local_memberships: list[tuple[str, pa.Array[Any]]]
    checks: list[_RowCheck]
    reading: _Reading
    scanned: list[str] | None
    wanted: list[str] | None
    windowed: _ScanRanges | None = None

    @property
    def has_local(self) -> bool:
        """Whether any condition is compared here, after the read."""
        return bool(self.local or self.local_memberships or self.checks)


_NARROWABLE_KEY_TYPES: tuple[Callable[[pa.DataType], bool], ...] = (
    pa.types.is_integer,
    pa.types.is_boolean,
    pa.types.is_string,
    pa.types.is_large_string,
    pa.types.is_binary,
    pa.types.is_large_binary,
    pa.types.is_date,
    pa.types.is_timestamp,
)
"""The key column types whose membership values are compared with a piece's keys by
value (``_narrowed_to_keys``); a membership of any other type is sent whole."""


class _Narrowing(NamedTuple):
    """The memberships of key columns a key-planned read narrows to each piece's keys
    (``_narrowed_to_keys``), indexed once per read (ITL-2319).

    Each index maps a value, as the key column reads it, to the positions of the
    membership's items that hold it, so a piece looks up its own keys' values only.

    Attributes:
        terms: By position in the read's terms, the index of a membership of one key
            column.
        tuples: By position in the read's tuple memberships of key columns only, the
            index of its tuples by their values.
    """

    terms: dict[int, dict[object, list[int]]]
    tuples: dict[int, dict[tuple[object, ...], list[int]]]


def _narrowable(arrow_type: pa.DataType) -> bool:
    """Return whether a key column of ``arrow_type`` is compared by value with a piece's
    keys (``_NARROWABLE_KEY_TYPES``)."""
    return any(test(arrow_type) for test in _NARROWABLE_KEY_TYPES)


def _index(values: Sequence[object]) -> dict[object, list[int]]:
    """Return the positions of each value of ``values``."""
    index: dict[object, list[int]] = {}
    for position, value in enumerate(values):
        index.setdefault(value, []).append(position)
    return index


def _narrowing(
    terms: Sequence[_ScanTerm], tuples: Sequence[_ScanTuple], keys: pa.Table
) -> _Narrowing:
    """Return the memberships of key columns that each piece narrows, indexed once for
    the whole read (ITL-2319).

    A value is indexed as the key column reads it: the membership's values are first
    made an array of the column's type (``_membership_values``), so a piece's keys,
    read from the same column, find them.

    Args:
        terms: The read's terms.
        tuples: The read's tuple memberships.
        keys: The read's matching keys, one column per key column.
    """
    names = set(keys.column_names)
    by_term: dict[int, dict[object, list[int]]] = {}
    for position, term in enumerate(terms):
        if term.operator == "is_in" and term.column in names:
            arrow_type = keys.schema.field(term.column).type
            if _narrowable(arrow_type):
                by_term[position] = _index(
                    _membership_values(term.values, arrow_type).to_pylist()
                )
    by_tuple: dict[int, dict[tuple[object, ...], list[int]]] = {}
    for position, scan_tuple in enumerate(tuples):
        if not set(scan_tuple.columns) <= names:
            continue
        types = [keys.schema.field(column).type for column in scan_tuple.columns]
        if not all(_narrowable(arrow_type) for arrow_type in types):
            continue
        columns = [
            _membership_values(
                tuple(row[index] for row in scan_tuple.rows), arrow_type
            ).to_pylist()
            for index, arrow_type in enumerate(types)
        ]
        index: dict[tuple[object, ...], list[int]] = {}
        for row_position, row in enumerate(zip(*columns, strict=True)):
            index.setdefault(row, []).append(row_position)
        by_tuple[position] = index
    return _Narrowing(by_term, by_tuple)


def _narrowed_to_keys(
    terms: Sequence[_ScanTerm],
    tuples: Sequence[_ScanTuple],
    narrowing: _Narrowing,
    keys: pa.Table,
) -> tuple[list[_ScanTerm], list[_ScanTuple]]:
    """Return a read's conditions for a key-planned piece: each membership of a key
    column, and each tuple membership of key columns only, keeps the values the piece's
    keys hold (ITL-2319).

    Every key of the piece meets every condition on key columns, and a row inside the
    piece's key range that meets them is one of its keys: so a value no key of the
    piece holds selects no row of the piece, and the piece reads the same rows. A
    smaller piece then gives SpiralDB fewer values to plan key ranges from. The piece
    looks up its own keys' values in the read's indexes (``_narrowing``): its work
    grows with its keys, not with the memberships.

    Args:
        terms: The read's terms.
        tuples: The read's tuple memberships.
        narrowing: The memberships narrowed, from ``_narrowing``.
        keys: The piece's keys, one column per key column.
    """
    narrowed_terms = list(terms)
    for position, index in narrowing.terms.items():
        term = terms[position]
        held = keys.column(term.column).unique().to_pylist()
        kept = sorted(p for value in held for p in index.get(value, ()))
        narrowed_terms[position] = term._replace(
            values=tuple(term.values[i] for i in kept),
            literals=tuple(term.literals[i] for i in kept),
        )
    narrowed_tuples = list(tuples)
    for position, index in narrowing.tuples.items():
        scan_tuple = tuples[position]
        held = set(
            zip(
                *(keys.column(column).to_pylist() for column in scan_tuple.columns),
                strict=True,
            )
        )
        kept = sorted(p for row in held for p in index.get(row, ()))
        narrowed_tuples[position] = scan_tuple._replace(
            rows=tuple(scan_tuple.rows[i] for i in kept),
            literals=tuple(scan_tuple.literals[i] for i in kept),
        )
    return narrowed_terms, narrowed_tuples


def _plan_read(
    terms: Sequence[_ScanTerm],
    tuples: Sequence[_ScanTuple],
    key_columns: Sequence[str],
    reading: _Reading,
    columns: Sequence[str] | None,
    *,
    ranges: Sequence[_ScanRanges] = (),
    ranged: bool = True,
) -> _ReadPlan:
    """Plan one scan: its key ranges, its filter and what is compared after the read.

    Args:
        terms: The scan's validated terms.
        tuples: The scan's tuple memberships.
        key_columns: The table's key columns in key order.
        reading: How the snapshot is read.
        columns: The columns to hand out; ``None`` for every column.
        ranges: The scan's range memberships (ITL-2245). Each is compared exactly
            after the read. Its prefixes plan the key ranges as a tuple membership
            of its ``by`` columns; when its ranged column is the key column after the
            prefix, the ranges carry its windows; otherwise the filter takes the
            least low end and the greatest high end of its windows, within the budget.
        ranged: Whether to plan key ranges. Without them every condition goes to the
            filter or is compared after the read, and the key columns are always
            scanned: a key-planned piece sends its own key range and goes on after
            its last row's key (ITL-2026).
    """
    planned_keys = key_columns if ranged else ()
    # With tuple or range memberships every condition plans the key ranges together
    # (ITL-2242, ITL-2245); the ranges also enforce the memberships of the prefix
    # columns. A range membership's prefixes are a tuple membership of its by columns.
    prefixes = [_ScanTuple(r.by, r.prefixes, r.prefix_literals) for r in ranges if r.by]
    tuple_checks: list[_TupleCheck] = []
    push_superset = False
    windowed: _ScanRanges | None = None
    if tuples or ranges:
        key_ranges, handled, tuple_checks, push_superset, windowed = _plan_tuples(
            [*tuples, *prefixes], terms, planned_keys, reading.found, ranges
        )
    else:
        key_ranges, handled = _scan_key_ranges(terms, planned_keys, reading.found)
    terms = [
        term for term in terms if term.operator != "is_in" or term.column not in handled
    ]
    predicates: list[Any] = []
    membership_budget = max(0, _MAX_SCAN_COMPARISONS - 2 * len(terms))
    pushed_comparisons = sum(term.operator != "is_in" for term in terms)
    fallback_bounds: dict[str, tuple[tuple[Any, Any], tuple[Any, Any]]] = {}
    # Every equality compared here, in the order given: two of one column both hold.
    local: list[tuple[str, object]] = []
    local_memberships: list[tuple[str, pa.Array[Any]]] = []
    for term in terms:
        column, values, literals = term.column, term.values, term.literals
        column_type = reading.found.field(column).type
        if term.operator == "is_in":
            if len(values) <= membership_budget:
                if all(literal is not None for literal in literals):
                    field = sp.column(column)
                    predicates.append(
                        _balanced_predicate(
                            [sp.eq(field, literal) for literal in literals], sp.or_
                        )
                    )
                    membership_budget -= len(values)
                    pushed_comparisons += len(values)
                    continue
            local_memberships.append(
                (
                    column,
                    _membership_values(values, reading.schema.field(column).type),
                )
            )
            if column in planned_keys and is_range_type(column_type):
                ordered = [
                    (_physical_key_value(member, column_type), literal)
                    for member, literal in zip(values, literals, strict=True)
                ]
                low = min(ordered, key=lambda item: item[0])
                high = max(ordered, key=lambda item: item[0])
                if column in fallback_bounds:
                    previous_low, previous_high = fallback_bounds[column]
                    low = max(low, previous_low, key=lambda item: item[0])
                    high = min(high, previous_high, key=lambda item: item[0])
                fallback_bounds[column] = low, high
            continue
        (literal,) = literals
        if term.operator in _COMPARE:
            predicates.append(
                getattr(sp, _COMPARE[term.operator])(sp.column(column), literal)
            )
        elif literal is None:
            local.append((column, values[0]))
        else:
            predicates.append(sp.eq(sp.column(column), literal))
    # The rest of a tuple membership is compared here, exactly, whatever the
    # set's size (ITL-2242). When no range after the key prefix narrows the
    # read, the scan's filter also takes, within the budget, the values each
    # such column may hold (a superset of the rows: a combination of two
    # tuples' values passes it): it saves the transfer of a whole prefix's
    # rows. With a narrowing range the ranges alone measured faster.
    if push_superset:
        for check in tuple_checks:
            for column, literals in sorted(check.superset.items()):
                if len(literals) > membership_budget:
                    continue
                field = sp.column(column)
                predicates.append(
                    _balanced_predicate(
                        [sp.eq(field, literal) for literal in literals], sp.or_
                    )
                )
                membership_budget -= len(literals)
                pushed_comparisons += len(literals)
    # The bounds only narrow the candidate scan. Skip them if the required
    # comparisons already use the budget, and still check every membership locally.
    for column, (low, high) in fallback_bounds.items():
        if pushed_comparisons + 2 > _MAX_SCAN_COMPARISONS:
            break
        field = sp.column(column)
        predicates.extend((sp.gte(field, low[1]), sp.lte(field, high[1])))
        pushed_comparisons += 2
    # A range membership the key ranges do not carry: the filter takes its covering
    # bounds, within the budget (ITL-2245). The exact check follows either way.
    for scan_ranges in ranges:
        if scan_ranges is windowed or not scan_ranges.encodable:
            continue
        if pushed_comparisons + 2 > _MAX_SCAN_COMPARISONS:
            break
        lows = [windows[0] for windows in scan_ranges.windows]
        highs = [windows[-1] for windows in scan_ranges.windows]
        low = min(lows, key=lambda window: window[0])
        high = max(highs, key=lambda window: window[2])
        field = sp.column(scan_ranges.column)
        predicates.extend((sp.gte(field, low[1]), sp.lte(field, high[3])))
        pushed_comparisons += 2
    kinds = {name: reading.found.field(name).type for name in reading.found.names}
    checks: list[_RowCheck] = [
        *tuple_checks,
        *(_RangeCheck(scan_ranges, kinds) for scan_ranges in ranges),
    ]
    wanted: list[str] | None = None
    scanned: list[str] | None = None
    if columns is not None:
        keep = set(columns)
        needed = (
            keep
            | (set() if ranged else set(key_columns))
            | {term.column for term in terms}
            | {column for check in checks for column in check.columns}
        )
        wanted = [name for name in reading.found.names if name in keep]
        scanned = [name for name in reading.found.names if name in needed]
        reading = reading.projected(scanned)
    return _ReadPlan(
        key_ranges,
        _balanced_predicate(predicates, sp.and_),
        local,
        local_memberships,
        checks,
        reading,
        scanned,
        wanted,
        windowed,
    )


def _piece_groups(
    keys: pa.Table,
    key_columns: Sequence[str],
    bounds: Sequence[pa.Array[Any]],
    windowed: _ScanRanges | None,
    found: pa.Schema,
) -> pa.Array[Any] | pa.ChunkedArray[Any]:
    """Return the values whose changes split the matching keys into pieces (ITL-2026).

    The leading key column; with ``windowed`` (ITL-2245), a number per key that
    changes where a prefix key column (every key column ahead of the windowed one)
    changes value or the keys cross into another window,
    so ``piece_bounds`` never puts the keys of two windows into one piece.

    Args:
        keys: The matching keys, in key order.
        key_columns: The key columns in key order.
        bounds: The keys as SpiralDB stores them, one array per key column.
        windowed: The range membership whose windows the key scan's ranges carry.
        found: The snapshot's schema, as SpiralDB reports it.
    """
    leading = keys.column(key_columns[0])
    if windowed is None or keys.num_rows < 2:
        return leading
    kinds = {name: found.field(name).type for name in found.names}
    batch = pa.RecordBatch.from_arrays(list(bounds), names=list(key_columns))
    window = _RangeCheck(windowed, kinds).positions(batch)
    compute: Any = pc
    changed = window[1:] != window[:-1]
    # Every key column ahead of the windowed one is the prefix: a change there is a
    # new prefix point, whose keys a piece of the previous one must not reach. Two
    # points can share one window when the prefix holds more than the by columns.
    for column in bounds[: key_columns.index(windowed.column)]:
        changed |= np.asarray(
            compute.fill_null(
                compute.not_equal(column.slice(1), column.slice(0, len(column) - 1)),
                True,
            ).to_numpy(zero_copy_only=False),
            dtype=np.bool_,
        )
    return pa.array(np.concatenate(([0], np.cumsum(changed))), type=pa.int64())


def _require_key_ranges(
    qualified: str,
    key_columns: Sequence[str],
    found: pa.Schema,
    refusal: BaseException | None,
) -> None:
    """Refuse a key-planned read of a table whose key takes no key range (ITL-2026).

    Args:
        qualified: The table, as errors name it.
        key_columns: Its key columns in key order.
        found: The snapshot's schema, as SpiralDB reports it.
        refusal: The budget refusal the read would go on from, if any.

    Raises:
        SpiralDBKeyPlannedReadError: If a key column's type takes no key range.
    """
    for column in key_columns:
        kind = found.field(column).type
        if not _is_key_equality_type(kind):
            raise SpiralDBKeyPlannedReadError(
                f"SpiralDB table {qualified!r} cannot be read in key-planned pieces: "
                f"its key column {column!r} holds {kind}, which takes no key range"
            ) from refusal


def _first_rows_refused(limit: int, delivered: int) -> ScanBudgetExceededError:
    """Return the error of a read of the first rows that cannot go on (ITL-2331).

    Args:
        limit: The rows the read asked for.
        delivered: The rows it handed out before it stopped.
    """
    fewer = (
        f"ask for fewer rows ({delivered:,} were read before the refusal)"
        if delivered
        else "even a request of one row is refused, so this read cannot continue"
    )
    return ScanBudgetExceededError(
        f"SpiralDB refused, above its request memory budget, to read the first "
        f"{limit:,} rows (limit={limit:,}) after {delivered:,} rows; {fewer}"
    )


class _ServiceFailure(Exception):
    """A key-planned piece's SDK call failed; raised from the SDK's error (ITL-2026)."""


def _last_key(
    batch: pa.RecordBatch, key_columns: Sequence[str]
) -> list[pa.Scalar[Any]]:
    """Return the key of the batch's last row, one scalar per key column."""
    row = batch.num_rows - 1
    return [batch.column(column)[row] for column in key_columns]


def _key_position(
    keys: pa.Table,
    key_columns: Sequence[str],
    key: Sequence[pa.Scalar[Any]],
    first: int,
    stop: int,
) -> int:
    """Return the position of ``key`` among the keys ``first`` to ``stop`` of ``keys``.

    Raises:
        SpiralDBKeyPlannedReadError: If ``key`` is not among them: a row was read that
            the key scan did not find, so the read cannot tell what is left.
    """
    window = keys.slice(first, stop - first)
    compute: Any = pc
    mask: Any = None
    for column, value in zip(key_columns, key, strict=True):
        equal = compute.equal(window.column(column), value)
        mask = equal if mask is None else compute.and_(mask, equal)
    hits = compute.indices_nonzero(compute.fill_null(mask, False))
    if not len(hits):
        raise SpiralDBKeyPlannedReadError(
            f"a key-planned read received the row of key "
            f"{dict(zip(key_columns, (v.as_py() for v in key), strict=True))!r}, which "
            "its key scan did not find; the read cannot go on without repeating or "
            "losing rows"
        )
    return first + int(hits[len(hits) - 1].as_py())


def _key_text(keys: pa.Table, key_columns: Sequence[str], index: int) -> str:
    """Return the key at ``index`` of ``keys`` as text, for an error."""
    return repr({column: keys.column(column)[index].as_py() for column in key_columns})


class SpiralDBTable:
    """One SpiralDB table, looked up once (``SpiralDBKeyedConnector.lookup_table``).

    Every lookup of a table by name is a round trip to SpiralDB. A caller that needs
    several items of one table (a source's id, key, schema and version when it is built,
    and each run's check) takes them from one handle instead of looking the table up for
    each (ITL-1350). The handle is a snapshot: the id, key columns and version come with
    the lookup, and the schema and rows are those of that version. Look the table up
    again to see a newer version, or a table dropped and created again since.

    spiral-sdk's keyed table handle is an exact, immutable snapshot, so what is worked
    out for one version (the SDK's handle of it, its schema and its recorded schema) is
    kept and reused by every later read of that version (ITL-1774).
    """

    def __init__(
        self, connector: SpiralDBKeyedConnector, table: Any, table_name: str
    ) -> None:
        """Wrap the keyed ``table`` that ``connector`` looked up as ``table_name``."""
        self._connector = connector
        self._table = table
        self._table_name = table_name
        self._readings: dict[str, _Reading] = {}
        # The SDK's handle of each other version opened (``_at``), by version.
        self._versions: dict[str, Any] = {}

    def with_connector(self, connector: SpiralDBKeyedConnector) -> SpiralDBTable:
        """Return this table read through ``connector``, which shares its SDK client.

        What was worked out per version is shared: a snapshot never changes.

        Args:
            connector: A connector on the same SDK client (``share_client``).
        """
        duplicate = copy(self)
        duplicate._connector = connector
        return duplicate

    def _reading(self, table: Any, *, found: pa.Schema | None = None) -> _Reading:
        """Return how a snapshot of this table is read, worked out once per version.

        Args:
            table: The SDK's handle of the snapshot.
            found: The snapshot's schema as SpiralDB reports it, if already known.
        """
        self._connector._require_open()  # pyright: ignore[reportPrivateUsage]  # owns the handle
        version = str(table.version_id)
        if version not in self._readings:
            self._readings[version] = self._connector._reading(  # pyright: ignore[reportPrivateUsage]  # owns the handle
                table, self._table_name, found=found
            )
        return self._readings[version]

    @property
    def table_id(self) -> str:
        """SpiralDB's own id of the table (no round trip)."""
        return str(self._table.resource_id)

    @property
    def key_columns(self) -> list[str]:
        """The primary-key column names in declaration order (no round trip)."""
        return list(self._table.key_columns)

    def arrow_schema(
        self, asof: int | None = None, *, reuse_snapshot_of: SpiralDBTable | None = None
    ) -> pa.Schema:
        """The schema of the batches ``scan_batches`` yields (``get_arrow_schema``).

        Args:
            asof: Of this version; ``None`` for the version of the lookup.
            reuse_snapshot_of: An earlier lookup by the same connector. Reuse the
                exact snapshot's reported schema and, for an older version, its SDK
                handle if the requested version already existed (ITL-1791). This
                lookup still validates the recorded schema.

        Raises:
            TableSchemaError: If the table's row in the schema table cannot be read, or
                disagrees with the table.
        """
        found = None
        earlier = reuse_snapshot_of
        if (
            earlier is not None
            and earlier._connector is self._connector
            and earlier.table_id == self.table_id
        ):
            own = str(self._table.version_id)
            version = own if asof is None else str(asof)
            earlier_latest = str(earlier._table.version_id)
            opened = None
            if version == earlier_latest:
                opened = earlier._table
            elif int(version) < int(earlier_latest):
                # An asof ahead of the earlier lookup can have resolved to an
                # empty snapshot that reports the requested version anyway.
                opened = earlier._versions.get(version)
            if opened is not None and str(opened.version_id) == version:
                if version != own:
                    self._versions.setdefault(version, opened)
                reading = earlier._readings.get(version)
                if reading is not None:
                    found = reading.found
        return self._reading(self._at(asof), found=found).schema

    def version(self) -> int:
        """The table's version at the lookup (``get_table_version``)."""
        self._connector._require_open()  # pyright: ignore[reportPrivateUsage]  # owns the handle
        return int(self._table.version_id)

    def version_at(self, asof: int | None) -> int:
        """The version a read with ``asof`` reads: the newest not after it (``None``:
        the version at the lookup), as SpiralDB resolves it."""
        return int(self._at(asof).version_id)  # pyright: ignore[reportAny]

    def _source_rows_for_keys(
        self, keys: Sequence[Sequence[pa.Array[Any]]]
    ) -> pa.Table:
        """Read complete rows for exact physical keys under the recorded schema."""
        reading = self._reading(self._table)
        found = scan_keys(self._table, reading.schema.names, keys)
        return pa.Table.from_batches(
            [reading.prepare(batch) for batch in found.to_batches()],
            schema=reading.schema,
        )

    def _source_date64_keys(
        self, keys: Sequence[Sequence[pa.Array[Any]]], date_index: int, batch_size: int
    ) -> Iterator[pa.RecordBatch]:
        """Stream the stored key columns for the distinct incoming date64 days."""
        reading = self._reading(self._table).projected(self.key_columns)
        ranges = _date64_key_ranges(keys, date_index)
        for start in range(0, len(ranges), batch_size):
            try:
                with self._connector._service_call(
                    "look up date64 key days in", self._table_name
                ):  # pyright: ignore[reportPrivateUsage]  # owns the handle
                    reader = self._table.scan(
                        reading.found.names,
                        key_ranges=ranges[start : start + batch_size],
                    ).to_reader()
                    try:
                        for batch in reader:
                            yield reading.prepare(batch)
                    finally:
                        reader.close()
            except (TableSchemaError, NullInNonNullableColumnError):
                raise
            except (TypeError, ValueError, sp.SpiralError) as exc:
                raise InputValidationError(
                    "cannot insert into a SpiralDB table with a date64 primary key "
                    "because the store could not scan the whole calendar day"
                ) from exc

    def _append_source_rows(self, rows: pa.Table) -> None:
        """Commit rows after the source has ruled out existing keys."""
        with self._connector._service_call("insert rows into", self._table_name):  # pyright: ignore[reportPrivateUsage]  # owns the handle
            _ = self._table.append(rows)

    def _at(self, asof: int | None) -> Any:
        """Return the SDK's handle of this same table at version ``asof``."""
        self._connector._require_open()  # pyright: ignore[reportPrivateUsage]  # owns the handle
        if asof is None or str(asof) == str(self._table.version_id):
            return self._table
        opened = self._versions.get(str(asof))
        if opened is None:
            with self._connector._service_call("open a version of", self._table_name):  # pyright: ignore[reportPrivateUsage]  # owns the handle
                opened = _open_keyed_table_by_id(
                    self._connector._client,  # pyright: ignore[reportPrivateUsage]  # owns the handle
                    self.table_id,
                    asof,
                )
            # Two reads that miss together keep the first handle stored, so every
            # read of ``asof`` uses one snapshot (ITL-1789).
            opened = self._versions.setdefault(str(asof), opened)
        return opened

    def scan_batches(
        self,
        *,
        where: Condition | None = None,
        limit: int | None = None,
        asof: int | None = None,
        columns: Sequence[str] | None = None,
        max_scan_bytes: int | None = None,
        limit_bounds_whole_read: bool = False,
    ) -> Iterator[pa.RecordBatch]:
        """Yield prepared Arrow batches from this resolved table in key order.

        The read is one scan. When SpiralDB refuses it for its request memory budget
        (``Scandal:BudgetExceeded``), during the read or while it plans the scan
        (ITL-2319), the table is marked (``key_planned``) and the
        read goes on in key-planned pieces after the last row handed out, at the same
        version (``_read_in_pieces``): no row is repeated or left out. Every later read
        of a marked table in this process takes the key-planned path at once, except a
        read of key columns only, which stays one scan. A table whose key takes no key
        range is never marked: the refused read raises.

        A read of the first rows (``limit`` with no ``where``, and not
        ``limit_bounds_whole_read``) neither reads nor sets the table's key-planned
        mark (``_first_rows``, ITL-2331): a key scan is what SpiralDB refuses on a
        large table written in many overlapping writes. It reads the rows by direct
        requests, smaller after each refusal. Only when even a request of one row is
        refused does it read the rest in key-planned pieces that stop at ``limit``
        rows; on a key that takes no key range it raises instead, and it also raises
        before going on after a row handed out on such a key.

        Args:
            where: Equalities, memberships and ranges of columns, all of which must hold
                (``SpiralDBKeyedConnector.scan_batches``).
            limit: Read at most this many matching rows.
            asof: Read this version.
            columns: The columns to read; ``None`` reads every column. Each batch
                holds them in the snapshot's order. The columns of ``where`` and the
                key columns are scanned too, and removed after any comparison made
                here (ITL-1776).
            max_scan_bytes: The most bytes a restricted read may scan when no
                condition names the leading key column, so no key range is planned
                and the whole table is scanned and filtered (ITL-2259); ``None``
                (default) for no bound. Checked against
                SpiralDB's estimate of the planned scan before any row is read
                (``_require_bounded_scan``); with no estimate (a keyed table plans no
                splits, ITL-2311), a warning and the read goes on.
            limit_bounds_whole_read: Whether ``limit`` only bounds a read of the
                whole table (one row past a cap, to find a table above it) rather than
                asks for its first rows: the read is then made as a read of the whole
                table, one scan and key-planned pieces after a refusal.

        Raises:
            ScanBudgetExceededError: If ``where`` names no leading key column and
                SpiralDB estimates the scan above ``max_scan_bytes``, or if a read of
                the first rows cannot finish: SpiralDB refuses for its budget a
                request of one row and the key-planned read of the rest, or, on a key
                that takes no key range, a refused request would have to go on after
                a row handed out.
            SpiralDBKeyPlannedReadError: If a key-planned read cannot finish: one key
                is still above SpiralDB's budget, a piece keeps failing, or a key
                column takes no key range. No partial read ends without it.
            ValueError: If ``where`` holds anything else, or a range of a column whose
                type takes none.
            TypeError: If a literal does not fit its stored type exactly, or a
                membership contains NaN or negative zero.
        """
        connector = self._connector
        table = self._at(asof)
        reading = self._reading(table)
        terms = _scan_terms(where, reading.found)
        tuples = _scan_tuples(where, reading.found)
        ranges = _scan_ranges(where, reading.found)
        key_columns = self.key_columns
        if (
            limit is not None
            and not limit_bounds_whole_read
            and (where is None or where.is_empty)
        ):
            # The first rows of the table: direct requests, never key-planned, and
            # the table's mark neither read nor set (ITL-2331).
            try:
                yield from self._first_rows(table, reading, columns, limit)
            except ScanBudgetExceededError as exc:
                raise ScanBudgetExceededError(
                    f"SpiralDB table {connector._qualified(self._table_name)!r}: {exc}"  # pyright: ignore[reportPrivateUsage]  # owns the handle
                ) from exc.__cause__
            return
        plan = _plan_read(terms, tuples, key_columns, reading, columns, ranges=ranges)
        if plan.key_ranges == []:
            return
        # Whether any condition names the leading key column: only a restriction that
        # leaves it free is bounded below (ITL-2259). A planner that declines a range
        # for another reason (a condition on a later key column after a gap) is not.
        # A range membership counts only when the plan carries key ranges (ITL-2245).
        leading_free = (
            not any(term.column == key_columns[0] for term in terms)
            and not any(key_columns[0] in scan_tuple.columns for scan_tuple in tuples)
            and not (
                plan.key_ranges is not None
                and any(
                    key_columns[0] in (*scan_ranges.by, scan_ranges.column)
                    for scan_ranges in ranges
                )
            )
        )
        # The bound check names the leading key column, which a projection may
        # leave out: it reads the snapshot's stored schema, taken before projecting.
        stored_schema = reading.found
        # A restricted read that leaves the leading key column free plans no key
        # range: SpiralDB scans the whole table and filters it. Its estimate of the
        # planned scan is checked before any row is read (ITL-2259).
        bounded = (
            max_scan_bytes is not None
            and plan.key_ranges is None
            and leading_free
            and where is not None
            and not where.is_empty
        )
        # A read of key columns only stays one scan: key scans stay far below the
        # budget, and pieces would read the same keys again.
        key_only = plan.scanned is not None and set(plan.scanned) <= set(key_columns)
        if key_planned_piece_rows(self.table_id) is not None and not key_only:
            if bounded:
                # As for one scan: a keyed table gives no estimate (ITL-2311).
                assert max_scan_bytes is not None
                _require_bounded_scan([], max_scan_bytes, key_columns[0], stored_schema)
            yield from self._read_in_pieces(
                table, reading, terms, tuples, columns, ranges=ranges, limit=limit
            )
            return
        has_local = plan.has_local
        # SpiralDB can refuse the scan for its budget while it plans it, before any
        # batch: spiral-sdk's error from ``table.scan`` itself (ITL-2319). The read
        # then goes on in key-planned pieces, as after a refusal during the read.
        refusal: BaseException | None = None
        scan: Any = None
        splits: Any = None
        try:
            with connector._service_call("read", self._table_name):  # pyright: ignore[reportPrivateUsage]  # owns the handle
                scan = table.scan(
                    plan.scanned,
                    filter=plan.predicate,
                    # The limit counts rows that match every condition.
                    limit=None if has_local else limit,
                    batch_rows=_SCAN_BATCH_ROWS,
                    **(
                        {"key_ranges": plan.key_ranges}
                        if plan.key_ranges is not None
                        else {}
                    ),
                )
                splits = scan.splits() if bounded else None
        except Exception as exc:
            if not is_request_budget_refusal(exc):
                raise
            refusal = exc
            # As for a marked table: a refused plan gives no estimate (ITL-2311).
            splits = []
        if bounded:
            assert max_scan_bytes is not None and where is not None
            try:
                _require_bounded_scan(
                    splits, max_scan_bytes, key_columns[0], stored_schema
                )
            except ScanBudgetExceededError as exc:
                raise ScanBudgetExceededError(
                    f"SpiralDB table {connector._qualified(self._table_name)!r} under "  # pyright: ignore[reportPrivateUsage]  # owns the handle
                    f"where {where.text()}: {exc}"
                ) from None
        # The rows handed out so far and the key of the last, from which a refused
        # read goes on (ITL-2026).
        delivered = 0
        last_key: list[pa.Scalar[Any]] | None = None
        with_keys = plan.scanned is None or set(key_columns) <= set(plan.scanned)
        if refusal is None:
            try:
                with connector._service_call("read", self._table_name):  # pyright: ignore[reportPrivateUsage]  # owns the handle
                    reader = scan.to_reader()
                left = limit
                try:
                    while left is None or left > 0:
                        with connector._service_call("read", self._table_name):  # pyright: ignore[reportPrivateUsage]  # owns the handle
                            batch = next(reader, None)
                        if batch is None:
                            return
                        batch = plan.reading.prepare(
                            batch,
                            memberships=plan.local_memberships,
                            equalities=plan.local,
                            tuples=plan.checks,
                            limit=left if has_local else None,
                        )
                        if has_local and left is not None:
                            left -= batch.num_rows
                        if batch.num_rows:
                            delivered += batch.num_rows
                            if with_keys:
                                last_key = _last_key(batch, key_columns)
                        if plan.wanted is not None and plan.wanted != plan.scanned:
                            batch = batch.select(plan.wanted)
                        if batch.num_rows or not has_local:
                            yield batch
                    return
                finally:
                    reader.close()
            except Exception as exc:
                if not is_request_budget_refusal(exc):
                    raise
                refusal = exc
        # A table whose key takes no key range is never marked: its other reads keep
        # the single scan, and only this refused read fails.
        _require_key_ranges(
            connector._qualified(self._table_name),  # pyright: ignore[reportPrivateUsage]  # owns the handle
            key_columns,
            stored_schema,
            refusal,
        )
        mark_key_planned(self.table_id)
        logger.warning(
            "SpiralDB refused a read of table %s above its request memory budget "
            "after %d rows; the read goes on, and every later read of this table in "
            "this process is made, in key-planned pieces",
            connector._qualified(self._table_name),  # pyright: ignore[reportPrivateUsage]  # owns the handle
            delivered,
        )
        if limit is not None and delivered >= limit:
            return
        yield from self._read_in_pieces(
            table,
            reading,
            terms,
            tuples,
            columns,
            ranges=ranges,
            limit=None if limit is None else limit - delivered,
            after=last_key,
            skip=0 if with_keys else delivered,
            refusal=refusal,
        )

    def _first_rows(
        self,
        table: Any,
        reading: _Reading,
        columns: Sequence[str] | None,
        limit: int,
    ) -> Iterator[pa.RecordBatch]:
        """Yield the first ``limit`` rows of the snapshot ``table``, in key order, by
        direct requests (ITL-2331).

        The first request asks for ``limit`` rows, in batches of at most ``limit`` rows.
        SpiralDB's work for a request grows with the rows it asks for, so on a large
        table written in many overlapping writes a request of a few rows reads where a
        larger one, or a scan of the key columns, is refused. When SpiralDB refuses a
        request for its budget, during the read or while it plans it, the next request
        asks for half as many rows and goes on after the last row handed out, by a key
        range open at its end: rows come in key order within a key range (spiral-sdk's
        ``KeyedTable.scan``), so no row is repeated or left out. Every request reads
        the one snapshot ``table``. At most about ``log2(limit)`` requests are refused.
        When even a request of one row is refused, the rest is read in key-planned
        pieces that stop at ``limit`` rows (``_first_rows_in_pieces``), where SpiralDB
        reads the scan of the key columns.

        The table's key-planned mark is neither read nor set: a refused request says
        how many rows a request may ask for, not how the whole table reads.

        Args:
            table: The SDK's handle of the snapshot read.
            reading: How the snapshot is read (not projected).
            columns: The columns to read, as for ``scan_batches``.
            limit: The most rows to read.

        Raises:
            ScanBudgetExceededError: If SpiralDB refuses a request of one row for its
                budget and the key-planned read of the rest cannot finish either (or
                the key takes no key range), or, on a table whose key takes no key
                range, a read would go on after a row handed out (only after a
                refusal). The message gives the limit and the rows read.
        """
        key_columns = self.key_columns
        found = reading.found
        plan = _plan_read((), (), key_columns, reading, columns, ranged=False)
        resumable = all(
            _is_key_equality_type(found.field(column).type) for column in key_columns
        )
        left = limit
        request = limit
        # The key of the last row handed out, one array per key column, as stored.
        after: list[pa.Array[Any]] | None = None
        # The same key as read, one scalar per key column (``_read_in_pieces``).
        last_key: list[pa.Scalar[Any]] | None = None
        # The last budget refusal, if any.
        refusal: BaseException | None = None
        while left > 0:
            if after is not None and not resumable:
                # Going on after a row needs a key bound, which this key takes none
                # of: only after a refusal, since one request asks for every row.
                raise _first_rows_refused(limit, limit - left) from refusal
            asked = min(request, left)
            got = 0
            try:
                for batch in self._first_rows_batches(table, plan, after, asked):
                    if not batch.num_rows:
                        continue
                    got += batch.num_rows
                    left -= batch.num_rows
                    last = batch.num_rows - 1
                    last_key = _last_key(batch, key_columns)
                    after = [
                        batch.column(column)
                        .slice(last, 1)
                        .cast(found.field(column).type)
                        for column in key_columns
                    ]
                    if plan.wanted is not None and plan.wanted != plan.scanned:
                        batch = batch.select(plan.wanted)
                    yield batch
            except _ServiceFailure as failure:
                cause = failure.__cause__
                assert cause is not None
                if not is_request_budget_refusal(cause):
                    raise cause from cause.__cause__
                if asked == 1:
                    if not resumable:
                        raise _first_rows_refused(limit, limit - left) from cause
                    refusal = cause
                    break
                if refusal is None:
                    logger.info(
                        "SpiralDB refused a request of %d rows of table %s above its "
                        "request memory budget; reading its first %d rows in smaller "
                        "requests",
                        asked,
                        self._connector._qualified(self._table_name),  # pyright: ignore[reportPrivateUsage]  # owns the handle
                        limit,
                    )
                refusal = cause
                request = max(1, asked // 2)
                continue
            if got < asked:
                # The table holds no more rows.
                return
        if left > 0:
            # Even one row is refused: the rows left are read in key-planned pieces,
            # where planning reads (ITL-2331). Outside the handling of the refusal, so
            # that a later failure does not carry it as its context.
            assert refusal is not None
            yield from self._first_rows_in_pieces(
                table, reading, columns, limit, left, last_key, refusal
            )

    def _first_rows_in_pieces(
        self,
        table: Any,
        reading: _Reading,
        columns: Sequence[str] | None,
        limit: int,
        left: int,
        after: Sequence[pa.Scalar[Any]] | None,
        refusal: BaseException,
    ) -> Iterator[pa.RecordBatch]:
        """Yield the rest of a read of the first rows in key-planned pieces, after
        SpiralDB refused a direct request of one row (ITL-2331).

        The scan of the key columns reads the first ``limit`` keys of the snapshot
        ``table``, and the pieces read the rows after ``after``, the last row handed
        out (from the first key when none was): a row already handed out is never
        read again. They neither read nor set the table's key-planned mark.

        Args:
            table: The SDK's handle of the snapshot read.
            reading: How the snapshot is read (not projected).
            columns: The columns to read, as for ``scan_batches``.
            limit: The rows the read asks for.
            left: The rows still to hand out.
            after: The key of the last row handed out, one scalar per key column,
                or ``None`` when none was.
            refusal: SpiralDB's refusal of the request of one row.

        Raises:
            ScanBudgetExceededError: If the key-planned read cannot finish either
                (its scan of the key columns, or a piece of one key, refused for the
                budget). Any other failure of the SDK is raised as it is, at once.
        """
        delivered = limit - left
        logger.info(
            "SpiralDB refused a request of one row of table %s above its request "
            "memory budget; reading the rest of its first %d rows in key-planned "
            "pieces",
            self._connector._qualified(self._table_name),  # pyright: ignore[reportPrivateUsage]  # owns the handle
            limit,
        )
        try:
            for batch in self._read_in_pieces(
                table,
                reading,
                (),
                (),
                columns,
                limit=left,
                after=after,
                key_limit=limit,
                refusal=refusal,
                use_mark=False,
                retries=0,
            ):
                delivered += batch.num_rows
                yield batch
        except SpiralDBKeyPlannedReadError as exc:
            if is_request_budget_refusal(exc):
                raise _first_rows_refused(limit, delivered) from exc
            # Any other failure is raised as it is, with no retry, as on the direct
            # requests.
            cause = exc.__cause__
            if cause is None:
                raise
            raise cause from cause.__cause__

    def _first_rows_batches(
        self,
        table: Any,
        plan: _ReadPlan,
        after: Sequence[pa.Array[Any]] | None,
        limit: int,
    ) -> Iterator[pa.RecordBatch]:
        """Yield the prepared rows of one request of ``_first_rows``: at most ``limit``
        rows after the key ``after`` (from the first row when ``None``), in key order.

        Every failure of the SDK is raised as ``_ServiceFailure``, from it; a failure of
        a batch's preparation is raised as it is.

        Args:
            table: The SDK's handle of the snapshot read.
            plan: The read's plan, without key ranges (``_plan_read``).
            after: The key of the last row handed out, one array per key column, as
                stored.
            limit: Read at most this many rows.
        """
        ranges = (
            {}
            if after is None
            else {
                "key_ranges": [
                    sp.KeyRange(
                        sp.KeyBound(
                            tuple(_physical_key_literal(key) for key in after), False
                        ),
                        None,
                    )
                ]
            }
        )
        try:
            with self._connector._service_call("read", self._table_name):  # pyright: ignore[reportPrivateUsage]  # owns the handle
                reader = table.scan(
                    plan.scanned,
                    filter=plan.predicate,
                    limit=limit,
                    batch_rows=min(limit, _SCAN_BATCH_ROWS),
                    **ranges,
                ).to_reader()
        except Exception as exc:
            raise _ServiceFailure from exc
        left = limit
        try:
            while left > 0:
                try:
                    with self._connector._service_call("read", self._table_name):  # pyright: ignore[reportPrivateUsage]  # owns the handle
                        batch = next(reader, None)
                except Exception as exc:
                    raise _ServiceFailure from exc
                if batch is None:
                    return
                batch = plan.reading.prepare(
                    batch,
                    memberships=plan.local_memberships,
                    equalities=plan.local,
                    tuples=plan.checks,
                    limit=left,
                )
                left -= batch.num_rows
                yield batch
        finally:
            reader.close()

    def _read_in_pieces(
        self,
        table: Any,
        reading: _Reading,
        terms: Sequence[_ScanTerm],
        tuples: Sequence[_ScanTuple],
        columns: Sequence[str] | None,
        *,
        ranges: Sequence[_ScanRanges] = (),
        limit: int | None,
        after: Sequence[pa.Scalar[Any]] | None = None,
        skip: int = 0,
        refusal: BaseException | None = None,
        use_mark: bool = True,
        key_limit: int | None = None,
        retries: int = _PIECE_RETRIES,
    ) -> Iterator[pa.RecordBatch]:
        """Yield the rows of a read in key-planned pieces (ITL-2026), in key order.

        First one scan of the key columns, with the conditions on key columns applied
        by SpiralDB (``_matching_keys``). The matching keys are then split into pieces
        (``piece_bounds``: one leading key value, at most the table's piece size, and,
        when the key scan's ranges carry a range membership's windows, one window:
        ITL-2245), and each piece's full rows read by one scan of its key range, every
        condition applied as for one scan. All the scans read the one snapshot
        ``table``.

        A piece SpiralDB refuses for its budget, during the read or while it plans the
        scan, goes on after its last row handed out, halved; the smaller size is kept in
        the table's mark. A piece's memberships of key columns hold only the values its
        keys hold (``_narrowed_to_keys``), so a smaller piece asks for fewer key values
        (ITL-2319). Any other failure of a
        piece is retried ``retries`` times, from its last row handed out.

        Args:
            table: The SDK's handle of the snapshot read.
            reading: How the snapshot is read (not projected).
            terms: The read's terms.
            tuples: The read's tuple memberships.
            columns: The columns to read, as for ``scan_batches``.
            ranges: The read's range memberships (ITL-2245).
            limit: Read at most this many matching rows.
            after: The key of the last row already handed out (of a refused scan),
                one scalar per key column; the read goes on after it.
            skip: The rows already handed out by a refused scan that did not scan
                the key columns: the first ``skip`` matching rows, in key order, are
                read again and not handed out.
            refusal: The refusal of the scan this read goes on from.
            use_mark: Whether the pieces start at the table's marked piece size and
                a refused piece's size is marked; ``False`` for a read of the first
                rows, which neither reads nor sets the mark (ITL-2331).
            key_limit: The most keys the scan of the key columns reads, in place of
                the limit it would take; given only where every condition is on key
                columns and the keys up to ``after`` are counted in it (a read of the
                first rows, ITL-2331).
            retries: How many times a piece, or the key scan, is read again after a
                failure other than a budget refusal; 0 for a read of the first rows,
                which raises such a failure at once (ITL-2331).

        Raises:
            SpiralDBKeyPlannedReadError: If a key column takes no key range, the key
                scan is refused or keeps failing, one key is refused, or a piece
                keeps failing.
        """
        key_columns = self.key_columns
        qualified = self._connector._qualified(self._table_name)  # pyright: ignore[reportPrivateUsage]  # owns the handle
        found = reading.found
        _require_key_ranges(qualified, key_columns, found, refusal)
        key_set = set(key_columns)
        key_terms = [term for term in terms if term.column in key_set]
        key_tuples = [t for t in tuples if key_set.issuperset(t.columns)]
        key_ranges = [r for r in ranges if key_set.issuperset((*r.by, r.column))]
        # When every condition is on key columns, every matching key is a row read:
        # the key scan may stop at the limit.
        on_keys_only = (
            len(key_terms) == len(terms)
            and len(key_tuples) == len(tuples)
            and len(key_ranges) == len(ranges)
        )
        keys, windowed = self._matching_keys(
            table,
            reading,
            key_terms,
            key_tuples,
            ranges=key_ranges,
            retries=retries,
            limit=(
                key_limit
                if key_limit is not None
                else (None if limit is None else limit + skip)
                if after is None and on_keys_only
                else None
            ),
        )
        start = 0
        if after is not None:
            start = _key_position(keys, key_columns, after, 0, keys.num_rows) + 1
        plan = _plan_read(
            terms, tuples, key_columns, reading, columns, ranges=ranges, ranged=False
        )
        narrowing = _narrowing(terms, tuples, keys)
        # The keys as SpiralDB stores them, for the pieces' key bounds.
        bounds = [
            keys.column(column).combine_chunks().cast(found.field(column).type)
            for column in key_columns
        ]
        size = (
            key_planned_piece_rows(self.table_id) if use_mark else None
        ) or INITIAL_PIECE_ROWS
        # Pieces split where the leading key value changes and, when the key scan's
        # ranges carry a range membership's windows, where the keys cross from one
        # window into the next: a piece's key range then never reads the keys between
        # two windows (ITL-2245). There one window's keys are contiguous in key order.
        leading = _piece_groups(keys, key_columns, bounds, windowed, found)
        pending = deque(piece_bounds(leading, start, keys.num_rows, size))
        left = limit
        while pending:
            first, stop = pending.popleft()
            if stop - first > size:
                # Planned before a refusal halved the size: split it now.
                smaller = piece_bounds(leading, first, stop, size)
                (first, stop), rest = smaller[0], smaller[1:]
                pending.extendleft(reversed(rest))
            failures = 0
            while first < stop:
                # The piece's memberships of key columns hold only the values its
                # keys hold: a smaller piece sends SpiralDB fewer values to plan key
                # ranges from (ITL-2319).
                piece_terms, piece_tuples = _narrowed_to_keys(
                    terms, tuples, narrowing, keys.slice(first, stop - first)
                )
                piece_plan = _plan_read(
                    piece_terms,
                    piece_tuples,
                    key_columns,
                    reading,
                    columns,
                    ranges=ranges,
                    ranged=False,
                )
                try:
                    for batch in self._piece_batches(
                        table,
                        piece_plan,
                        bounds,
                        first,
                        stop,
                        None if left is None else left + skip,
                    ):
                        if not batch.num_rows:
                            continue
                        last = _last_key(batch, key_columns)
                        first = _key_position(keys, key_columns, last, first, stop) + 1
                        if skip:
                            dropped = min(skip, batch.num_rows)
                            skip -= dropped
                            batch = batch.slice(dropped)
                            if not batch.num_rows:
                                continue
                        if left is not None and batch.num_rows > left:
                            batch = batch.slice(0, left)
                        if left is not None:
                            left -= batch.num_rows
                        if plan.wanted is not None and plan.wanted != plan.scanned:
                            batch = batch.select(plan.wanted)
                        yield batch
                        if left is not None and left <= 0:
                            return
                    break
                except _ServiceFailure as failure:
                    cause = failure.__cause__
                    assert cause is not None
                    if first >= stop:
                        break
                    if is_request_budget_refusal(cause):
                        if stop - first == 1:
                            raise SpiralDBKeyPlannedReadError(
                                f"SpiralDB table {qualified!r}: the read of the one key "
                                f"{_key_text(keys, key_columns, first)} needs more than "
                                "SpiralDB's request memory budget, so the table cannot "
                                "be read in smaller pieces. Rewriting the table in "
                                "fewer writes over disjoint keys lets SpiralDB read it."
                            ) from cause
                        size = max(1, min(size, (stop - first) // 2))
                        if use_mark:
                            mark_key_planned(self.table_id, size)
                        logger.info(
                            "SpiralDB refused a piece of %d keys of table %s above its "
                            "request memory budget; reading pieces of %d keys",
                            stop - first,
                            qualified,
                            size,
                        )
                        pending.extendleft(
                            reversed(piece_bounds(leading, first, stop, size))
                        )
                        break
                    failures += 1
                    if failures > retries:
                        raise SpiralDBKeyPlannedReadError(
                            f"SpiralDB table {qualified!r}: could not read the piece of "
                            f"keys {_key_text(keys, key_columns, first)} to "
                            f"{_key_text(keys, key_columns, stop - 1)} after "
                            f"{failures} attempts; the read is incomplete"
                        ) from cause
                    time.sleep(_PIECE_RETRY_DELAY_S * failures)

    def _matching_keys(
        self,
        table: Any,
        reading: _Reading,
        terms: Sequence[_ScanTerm],
        tuples: Sequence[_ScanTuple],
        *,
        ranges: Sequence[_ScanRanges] = (),
        limit: int | None,
        retries: int = _PIECE_RETRIES,
    ) -> tuple[pa.Table, _ScanRanges | None]:
        """Return the key columns of the rows that the conditions on key columns admit,
        in key order: one scan of the key columns alone (ITL-2026); and the range
        membership whose windows its key ranges carry, if any (ITL-2245).

        A scan SpiralDB refuses for its budget, while it plans it or during the read, is
        split by its key ranges: the first half of its ranges, then the second, each
        one request, in key order (ITL-2319). A failure other than a budget refusal is
        retried ``retries`` times.

        Args:
            table: The SDK's handle of the snapshot read.
            reading: How the snapshot is read (not projected).
            terms: The terms on key columns.
            tuples: The tuple memberships of key columns only.
            ranges: The range memberships of key columns only, checked exactly.
            limit: Return at most this many keys.
            retries: How many times a scan is read again after a failure other than
                a budget refusal.

        Raises:
            SpiralDBKeyPlannedReadError: If SpiralDB refuses for its budget a scan of
                one key range (or of no key range), or a scan keeps failing.
        """
        key_columns = self.key_columns
        plan = _plan_read(
            terms, tuples, key_columns, reading, key_columns, ranges=ranges
        )
        if plan.key_ranges == []:
            return plan.reading.schema.empty_table(), plan.windowed
        qualified = self._connector._qualified(self._table_name)  # pyright: ignore[reportPrivateUsage]  # owns the handle
        # Each request's key ranges, in key order: the plan's ranges are disjoint and
        # in key order, so their halves are too.
        groups: deque[list[Any] | None] = deque([plan.key_ranges])
        kept: list[pa.RecordBatch] = []
        count = 0
        while groups and (limit is None or count < limit):
            group = groups.popleft()
            failures = 0
            while True:
                batches, failure = self._key_scan(
                    table, plan, group, None if limit is None else limit - count
                )
                if failure is None:
                    kept.extend(batches)
                    count += sum(batch.num_rows for batch in batches)
                    break
                if is_request_budget_refusal(failure):
                    if group is None or len(group) == 1:
                        raise SpiralDBKeyPlannedReadError(
                            f"SpiralDB table {qualified!r}: even the scan of its key "
                            "columns needs more than SpiralDB's request memory budget"
                            + ("" if group is None else ", for a single key range")
                        ) from failure
                    middle = len(group) // 2
                    logger.info(
                        "SpiralDB refused a scan of %d key ranges of the key columns "
                        "of table %s above its request memory budget; reading %d and "
                        "%d key ranges",
                        len(group),
                        qualified,
                        middle,
                        len(group) - middle,
                    )
                    groups.extendleft([group[middle:], group[:middle]])
                    break
                failures += 1
                if failures > retries:
                    raise SpiralDBKeyPlannedReadError(
                        f"SpiralDB table {qualified!r}: could not read its key columns "
                        f"after {failures} attempts"
                    ) from failure
                time.sleep(_PIECE_RETRY_DELAY_S * failures)
        return (
            pa.Table.from_batches(kept, schema=plan.reading.schema),
            plan.windowed,
        )

    def _key_scan(
        self,
        table: Any,
        plan: _ReadPlan,
        key_ranges: list[Any] | None,
        limit: int | None,
    ) -> tuple[list[pa.RecordBatch], Exception | None]:
        """Scan the key columns once over ``key_ranges`` (ITL-2026, ITL-2319).

        A batch is prepared as it arrives, outside the handling of SDK failures, and the
        scan stops at the limit.

        Args:
            table: The SDK's handle of the snapshot read.
            plan: The key scan's plan (``_plan_read`` of the key columns).
            key_ranges: The request's key ranges, or ``None`` for none.
            limit: Return at most this many keys.

        Returns:
            The prepared batches and ``None``, or the SDK's failure (the batches then
            are to be read again).
        """
        kept: list[pa.RecordBatch] = []
        count = 0
        try:
            with self._connector._service_call("read the keys of", self._table_name):  # pyright: ignore[reportPrivateUsage]  # owns the handle
                reader = table.scan(
                    plan.scanned,
                    filter=plan.predicate,
                    limit=None if plan.has_local else limit,
                    batch_rows=_SCAN_BATCH_ROWS,
                    **({"key_ranges": key_ranges} if key_ranges is not None else {}),
                ).to_reader()
        except Exception as exc:
            return [], exc
        try:
            while limit is None or count < limit:
                try:
                    with self._connector._service_call(
                        "read the keys of", self._table_name
                    ):  # pyright: ignore[reportPrivateUsage]  # owns the handle
                        batch = next(reader, None)
                except Exception as exc:
                    return [], exc
                if batch is None:
                    break
                batch = plan.reading.prepare(
                    batch,
                    memberships=plan.local_memberships,
                    equalities=plan.local,
                    tuples=plan.checks,
                    limit=None if limit is None else limit - count,
                )
                kept.append(batch)
                count += batch.num_rows
        finally:
            reader.close()
        return kept, None

    def _piece_batches(
        self,
        table: Any,
        plan: _ReadPlan,
        bounds: Sequence[pa.Array[Any]],
        first: int,
        stop: int,
        limit: int | None,
    ) -> Iterator[pa.RecordBatch]:
        """Yield the prepared rows of one piece: the keys ``first`` to ``stop`` of
        ``bounds`` (ITL-2026).

        Every failure of the SDK is raised as ``_ServiceFailure``, from it; a failure of
        a batch's preparation is raised as it is.

        Args:
            table: The SDK's handle of the snapshot read.
            plan: The read's plan, without key ranges (``_plan_read``).
            bounds: The matching keys, one array per key column, as stored.
            first: The piece's first key.
            stop: One past its last key.
            limit: Read at most this many matching rows.
        """
        start = sp.KeyBound(
            tuple(_physical_key_literal(column.slice(first, 1)) for column in bounds),
            True,
        )
        end = sp.KeyBound(
            tuple(
                _physical_key_literal(column.slice(stop - 1, 1)) for column in bounds
            ),
            True,
        )
        try:
            with self._connector._service_call("read a piece of", self._table_name):  # pyright: ignore[reportPrivateUsage]  # owns the handle
                reader = table.scan(
                    plan.scanned,
                    filter=plan.predicate,
                    limit=None if plan.has_local else limit,
                    batch_rows=_SCAN_BATCH_ROWS,
                    key_ranges=[sp.KeyRange(start, end)],
                ).to_reader()
        except Exception as exc:
            raise _ServiceFailure from exc
        # The rows still wanted: a row past them is never validated, so a null in it
        # cannot fail the read (as on one scan).
        left = limit
        try:
            while left is None or left > 0:
                try:
                    with self._connector._service_call(
                        "read a piece of", self._table_name
                    ):  # pyright: ignore[reportPrivateUsage]  # owns the handle
                        batch = next(reader, None)
                except Exception as exc:
                    raise _ServiceFailure from exc
                if batch is None:
                    return
                batch = plan.reading.prepare(
                    batch,
                    memberships=plan.local_memberships,
                    equalities=plan.local,
                    tuples=plan.checks,
                    limit=left,
                )
                if left is not None:
                    left -= batch.num_rows
                yield batch
        finally:
            reader.close()

    def count_rows(
        self,
        *,
        asof: int | None = None,
        at_most: int | None = None,
    ) -> int:
        """Count rows using a projection of one key column.

        The count is remembered by version.

        Args:
            asof: Count this version; ``None`` for the version of the lookup.
            at_most: Stop at this many rows; ``None`` counts them all.

        Returns:
            The number of rows, or ``at_most`` when there are at least that many.
        """
        table = self._at(asof)
        self._reading(table)
        connector = self._connector
        counts = connector._counts  # pyright: ignore[reportPrivateUsage]  # owns the handle
        known = (self.table_id, str(table.version_id))
        counted, exact = counts.get(known, (0, False))
        if not exact and (at_most is None or counted < at_most):
            counted = self._count_key_rows(table, at_most)
            exact = at_most is None or counted < at_most
            counts[known] = (counted, exact)
        return counted if at_most is None else min(counted, at_most)

    def _count_key_rows(self, table: Any, at_most: int | None) -> int:
        """Count rows with a bounded scan of one key column."""
        with self._connector._service_call("count the rows of", self._table_name):  # pyright: ignore[reportPrivateUsage]  # owns the handle
            reader = table.scan(
                self.key_columns[:1],
                limit=at_most,
                batch_rows=_SCAN_BATCH_ROWS,
            ).to_reader()
            try:
                return sum(batch.num_rows for batch in reader)
            finally:
                reader.close()

    def row_count_estimate(self, asof: int | None = None) -> int:
        """Return the table's row count, exact, by reading every key (``count_rows``)."""
        return self.count_rows(asof=asof)


class _Reading:
    """How one snapshot is read: its schema, and each batch's preparation.

    Attributes:
        found: The snapshot's schema, as SpiralDB reports it.
        schema: The schema it is read with.
    """

    def __init__(
        self, found: pa.Schema, recorded: pa.Schema | None, table: str
    ) -> None:
        """Prepare reading a snapshot.

        Args:
            found: The snapshot's schema, as SpiralDB reports it.
            recorded: The schema its row records, or ``None``: as SpiralDB reports it.
            table: The table, as ``"<project>/<dataset>/<table>"``.
        """
        self.found = found
        if recorded is None:
            self.schema = pa.schema(
                [
                    f.with_type(
                        arrow_utils.normalize_to_large_types(f.type, keep_null=True)
                    )
                    for f in found
                ],
                metadata=cast("dict[bytes | str, bytes | str] | None", found.metadata),
            )
            self._paths = frozenset[tuple[str, ...]]()
        else:
            self.schema = recorded
            self._paths = schema_paths(recorded)
        self._table = table
        # The batch schema last found to have the snapshot's columns.
        self._accepted = found

    def projected(self, names: Sequence[str]) -> _Reading:
        """Return this reading restricted to the columns ``names`` (ITL-1776).

        The schemas keep the snapshot's column order and metadata; the non-null
        checks keep only the paths under a kept column.
        """
        duplicate = copy(self)
        kept = set(names)
        duplicate.found = pa.schema(
            [f for f in self.found if f.name in kept],
            metadata=cast("dict[bytes | str, bytes | str] | None", self.found.metadata),
        )
        duplicate.schema = pa.schema(
            [f for f in self.schema if f.name in kept],
            metadata=cast(
                "dict[bytes | str, bytes | str] | None", self.schema.metadata
            ),
        )
        duplicate._paths = frozenset(p for p in self._paths if p[0] in kept)
        duplicate._accepted = duplicate.found
        return duplicate

    def prepare(
        self,
        batch: pa.RecordBatch,
        *,
        memberships: Sequence[tuple[str, pa.Array[Any]]] = (),
        equalities: Sequence[tuple[str, object]] = (),
        tuples: Sequence[_RowCheck] = (),
        limit: int | None = None,
    ) -> pa.RecordBatch:
        """Check layout, filter and limit the batch, then validate the returned rows.

        Args:
            batch: A batch as returned by the SDK.
            memberships: Local membership conditions and their Arrow value sets.
            equalities: Local equality conditions and their literals.
            tuples: What remains of the tuple memberships (ITL-2242), and the range
                memberships (ITL-2245).
            limit: The remaining number of matching rows to return.

        Raises:
            TableSchemaError: If the batch's columns are not the snapshot's.
            NullInNonNullableColumnError: If a non-nullable column holds a null.
        """
        if not batch.schema.equals(self._accepted, check_metadata=True):
            # By name, and only a batch with exactly the snapshot's columns.
            if sorted(batch.schema.names) == sorted(self.found.names):
                batch = batch.select(self.found.names)
            if compared_columns(batch.schema) != compared_columns(self.found):
                raise TableSchemaError(
                    "a batch's columns are not those of the version it was read from: "
                    f"{describe_difference(batch.schema, self.found)}",
                    table=self._table,
                )
            self._accepted = batch.schema
        for column, values in memberships:
            batch = batch.filter(_membership_mask(batch.column(column), values))
        for column, value in equalities:
            batch = batch.filter(_equals(batch.column(column), value))
        for check in tuples:
            batch = batch.filter(check.mask(batch))
        if limit is not None:
            batch = batch.slice(0, limit)
        with _about_table(self._table):
            check_no_nulls(batch, self._paths)
        if batch.schema.equals(self.schema, check_metadata=True):
            return batch
        return cast_changed_columns(batch, self.schema)


class SpiralDBKeyedConnector:
    """DBConnectorProtocol implementation backed by SpiralDB (spiral-sdk).

    Scoped to a single dataset within a SpiralDB project, and to its keyed tables. Auth
    is spiral-sdk's: ``SPIRAL_*`` environment variables, or a saved ``spiral login``.

    Status and logging observers reject databases backed by this connector at setup (ITL-1540).

    Args:
        project_id: SpiralDB project identifier (e.g. ``"my-project-123456"``).
        dataset: Dataset within the project. Defaults to ``"default"``.
        overrides: Optional: ``{"server.url": "https://api.spiraldb.dev"}``, the address
            of the service. Any other key is refused.
        writable: Open the dataset as a writable SpiralDB database, a job's database
            (ITL-1844), for ``ConnectorArrowDatabase``: tables named from their paths,
            rows through the database codec. Its tables are read and written only
            through ``ConnectorArrowDatabase``. One writer process per dataset at a time
            is assumed, not checked (ITL-1899): concurrent writers are not supported,
            and with two a run can store results twice, deliver side effects twice and
            overwrite a cached source instead of refusing (``spiraldb_keyed.write_scope``).
            Provisional in 0.4.0: the table format may change in a later version,
            which may not read tables written now.
        write_lock: Optional, for a writable connector: the ``WriteLock`` acquired
            before a scope's first write to the dataset and released when the scope
            ends (``write_lock``). ``None``: ``NoWriteLock``, which takes no lock.
    """

    def __init__(
        self,
        project_id: str,
        dataset: str = "default",
        overrides: dict[str, str] | None = None,
        *,
        writable: bool = False,
        write_lock: WriteLock | None = None,
    ) -> None:
        if not isinstance(writable, bool):  # pyright: ignore[reportUnnecessaryIsInstance]  # a saved or user value
            raise TypeError(f"writable must be True or False, got {writable!r}")
        if write_lock is not None and not writable:
            raise ValueError("write_lock is for a writable SpiralDB connector only")
        if write_lock is not None and not callable(
            getattr(write_lock, "acquire", None)
        ):
            raise TypeError(f"write_lock must have acquire(), got {write_lock!r}")
        self._write_lock: WriteLock = (
            NoWriteLock() if write_lock is None else write_lock
        )
        self._project_id = project_id
        self._dataset = dataset
        # A copy: a later change to the caller's mapping must not change the service
        # this connector reads, saves or writes.
        overrides = None if overrides is None else dict(overrides)
        self._overrides = overrides
        self._closed = False
        # One client per service address and sign-in in the process (ITL-1457).
        shared = _client_for(overrides)
        self._shared = shared
        self._client = client = shared.sdk
        # References read through this connector may sign in to its service.
        trust_service(service_address(client))
        # Kept after close(): a read may end after it.
        self._health = health = shared.health
        self._pid = os.getpid()
        # Shared by every connector on this client.
        self._counts = shared.counts
        self._schemas = SchemaTable(
            project_id,
            dataset,
            lambda: _open_keyed_table(
                client, project_id, dataset, SCHEMA_TABLE, health
            ),
            lambda doing: _service_call(f"{doing} of {project_id}/{dataset}", health),
            _kept_rows_for(_api_url(overrides), project_id, dataset),
        )
        # Kept after ``close`` releases the tables, so a closed writable connector never
        # acts as a plain one.
        self._writable = writable
        self._tables: SpiralDBTables | None = None
        if writable:
            # A run opens write scopes only while a writable connector exists.
            register_writable_connector(self)
            self._tables = self._new_tables()

    def _new_tables(self) -> SpiralDBTables:
        """The database tables of this connector's dataset, over its SDK client.

        Each writable connector has its own, so a run's write scope attached to one
        connector's tables is not another connector's (``share_client`` too).
        """
        from orcapod.databases.spiraldb_keyed.write_scope import one_call_scope

        client, health = self._client, self._health
        project_id, dataset = self._project_id, self._dataset
        connector = proxy(self)  # the tables must not own their connector
        return SpiralDBTables(
            sp,
            project_id,
            dataset,
            lambda name: _open_keyed_table(client, project_id, dataset, name, health),
            lambda table_id: _open_keyed_table_by_id(client, table_id),
            lambda name, key: _create_keyed_table(
                client, project_id, dataset, name, key, exist_ok=False
            ),
            lambda: _list_dataset(client, project_id, dataset),
            lambda doing: _service_call(f"{doing} of {project_id}/{dataset}", health),
            lambda invocation: one_call_scope(connector, invocation=invocation),
        )

    @property
    def write_lock(self) -> WriteLock:
        """The ``WriteLock`` a write scope of this connector's dataset acquires before
        its first write (``NoWriteLock`` unless one was given)."""
        return self._write_lock

    def _require_open(self) -> None:
        """Raise RuntimeError if this connector has been closed."""
        if self._closed:
            raise RuntimeError("SpiralDBKeyedConnector is closed")
        require_same_process(self._pid)

    @property
    def project_id(self) -> str:
        """The SpiralDB project this connector reads (and, when writable, writes).

        Configuration, not a connection: readable after ``close()`` (ITL-2267).
        """
        return self._project_id

    def service_address(self) -> str:
        """Return the address (API URL) of the SpiralDB service this connector reads.

        The address is normalized (``normalize_service_address``: scheme and host
        lower-cased, a default port and a trailing ``/`` dropped), so two spellings of
        one address compare equal (ITL-2267).

        Raises:
            RuntimeError: If this connector has been closed.
        """
        self._require_open()
        return normalize_service_address(service_address(self._client))

    def _writable_tables(self) -> SpiralDBTables | None:
        """The database tables, or ``None`` on a plain connector.

        For ``ConnectorArrowDatabase``, the only reader and writer of these tables.

        Raises:
            RuntimeError: If this is a writable connector and it has been closed.
        """
        if not self._writable:
            return None
        self._require_open()
        return self._tables

    def get_publisher_identity(self) -> str | None:
        """Return the type and stable ID of the SDK's authenticated caller."""
        self._require_open()
        authorization = getattr(self._client, "authorization", None)
        if authorization is None:
            return None
        with _service_call("read the authenticated caller", self._health):
            principal = authorization.read_caller().principal
            kind = principal.type
            if kind not in (
                "user",
                "workload",
                "application",
                "installation",
                "service",
            ):
                return None
            identity = getattr(getattr(principal, kind), f"{kind}_id")
            return f"{kind}:{identity}"

    def _write_scope_key(self) -> tuple[str, str, str]:
        """The dataset a write scope is opened for: service address, project, dataset.

        The address is the one the client resolved, so connectors that reach one
        service share one scope however their address was given (none, or the
        default's).

        Raises:
            RuntimeError: If this connector is closed or its client does not expose
                its resolved address.
        """
        self._require_open()
        return (_service_address(self._client), self._project_id, self._dataset)

    def _refuse_if_writable(self) -> None:
        """Refuse an operation on raw tables of a writable connector."""
        if self._writable:
            raise ValueError(
                "a writable SpiralDB connector reads and writes its tables through "
                "ConnectorArrowDatabase only, never as raw tables"
            )

    def share_client(self) -> SpiralDBKeyedConnector:
        """Return an independently closable connector in the same SDK client scope.

        A writable connector's copy is writable too, registered as one, with the same
        ``WriteLock``. It has its own tables: a run's write scope attached through one
        of the two is not the other's.
        """
        self._require_open()
        shared = copy(self)
        if self._writable:
            shared._tables = shared._new_tables()  # pyright: ignore[reportPrivateUsage]  # a copy of this class
            register_writable_connector(shared)
        return shared

    def _qualified(self, table_name: str) -> str:
        """Return ``"<project>/<dataset>/<table>"``, the table as errors name it."""
        return f"{self._project_id}/{self._dataset}/{table_name}"

    def _service_call(self, doing: str, table_name: str) -> Any:
        """Return a context that notes on a failing SDK call what it was doing."""
        return _service_call(f"{doing} {self._qualified(table_name)}", self._health)

    def _require_user_table(self, table_name: str) -> None:
        """Refuse names reserved for the dataset's internal tables."""
        if table_name == SCHEMA_TABLE:
            raise ValueError(
                f"{SCHEMA_TABLE!r} is reserved: it is where Orcapod keeps the schemas of "
                f"the tables of dataset {self._dataset!r}"
            )

    def _require_lookup_name(self, table_name: str) -> None:
        """Validate the names accepted by the keyed table reader."""
        self._require_user_table(table_name)
        if (
            not self._dataset
            or not table_name
            or "." in self._dataset
            or "." in table_name
        ):
            raise SpiralDBTableNotFoundError(
                f"Table not found: {self._project_id}.{self._dataset}.{table_name}"
            )

    def _source_write_lock(self) -> Lock:
        """Serialize source writes in this dataset across client handles in the process."""
        self._require_open()
        scope = (self.service_address(), self._project_id, self._dataset)
        with _registry_lock:
            return _source_write_locks.setdefault(scope, Lock())

    def _create_source_table(
        self, table_name: str, key: Sequence[str], rows: pa.Table
    ) -> str:
        """Create and seed a source table under the dataset's source write lock."""
        self._require_open()
        self._require_lookup_name(table_name)
        project, dataset = self._project_id, self._dataset
        registry = _open_keyed_table(
            self._client, project, dataset, SCHEMA_TABLE, self._health
        )
        records: dict[str, schema_table.SchemaRow] = {}
        scope = schema_table.Scope(
            project, dataset, hashlib.sha256(b"orcapod sources").hexdigest()
        )
        if registry is not None:
            with self._service_call("read", SCHEMA_TABLE):
                records, marker = schema_table.read_complete_snapshot(
                    registry, project, dataset
                )
            scope = schema_table.Scope(project, dataset, str(marker["plan_digest"]))

        key_schema = pa.schema([rows.schema.field(name) for name in key])
        service_errors = (OSError, sp.SpiralError)
        try:
            with _service_call(
                f"create {self._qualified(table_name)}",
                self._health,
                error_types=service_errors,
            ):
                table = _create_keyed_table(
                    self._client,
                    project,
                    dataset,
                    table_name,
                    key_schema,
                    exist_ok=False,
                )
        except BaseException as exc:
            recovery_note = (
                f"SpiralDB may have created {self._qualified(table_name)}, but the "
                "table ID is unknown. Before retrying, ask an administrator to list "
                "the dataset's keyed tables in SpiralDB and check that address. If "
                "they verify that this request created the table, they can drop it "
                "by its verified table ID."
            )
            # The pinned SDK reports explicit client refusals as HTTP status text.
            if isinstance(exc, service_errors):
                try:
                    status = re.search(r"\(status (4\d\d)\)$", str(exc).strip())
                except Exception:
                    # Formatting the error must not replace it.
                    status = None
                except BaseException as interrupted:
                    _add_note_best_effort(interrupted, recovery_note)
                    raise
                if status is not None and status[1] != "408":
                    raise
            elif isinstance(exc, Exception):
                raise
            _add_note_best_effort(exc, recovery_note)
            raise
        table_id = str(table.resource_id)
        address = self._qualified(table_name)
        try:
            with self._service_call("write the first rows of", table_name):
                written = table.append(rows)
                physical: pa.Schema = written.schema()
            recorded = schema_table.schema_in_storage_order(rows.schema, physical)
        except BaseException as exc:
            try:
                self._rollback_source_create(table_name, table_id)
            except BaseException as rollback:
                if isinstance(exc, Exception) and not isinstance(rollback, Exception):
                    note_source_create_recovery(rollback, address, table_id)
                    raise
                note_source_create_recovery(exc, address, table_id)
                try:
                    note = "Rollback failed: <exception text unavailable>"
                    try:
                        note = f"Rollback failed: {rollback}"
                    except Exception:
                        pass
                    except BaseException:
                        if isinstance(exc, Exception):
                            raise
                    _add_note_best_effort(exc, note)
                except BaseException as interrupted:
                    note_source_create_recovery(interrupted, address, table_id)
                    raise
            else:
                _add_note_best_effort(
                    exc,
                    f"Rolled back creation of {address} "
                    f"with table ID {table_id} before publishing its schema.",
                )
            raise
        try:
            record = schema_table.SchemaRow(
                table_id,
                table_name,
                tuple(key),
                recorded.serialize().to_pybytes(),
                schema_table.FROM_RECORD,
                int(written.version_id),
            )
            records[table_id] = record
            values = [
                record.stored(),
                schema_table.marker_values(scope, records.values()),
            ]
            with self._service_call("record the schema of", table_name):
                if registry is None:
                    registry = _create_keyed_table(
                        self._client,
                        project,
                        dataset,
                        SCHEMA_TABLE,
                        schema_table.KEY_SCHEMA,
                        exist_ok=False,
                    )
                _ = registry.append(
                    pa.Table.from_pylist(values, schema=schema_table.ROW_SCHEMA)
                )
        except BaseException as exc:
            note_source_create_recovery(exc, address, table_id)
            raise
        return table_id

    def _rollback_source_create(self, table_name: str, table_id: str) -> None:
        """Drop the verified table ID via the legacy API, before schema publication."""
        current = _open_keyed_table(
            self._client, self._project_id, self._dataset, table_name, self._health
        )
        if current is None or str(current.resource_id) != table_id:
            raise RuntimeError("the table name no longer identifies the created table")
        url = f"{_service_address(self._client)}/v1/tables/{urllib.parse.quote(table_id, safe='')}"
        with self._service_call("roll back creation of", table_name):
            _http_drop_keyed_table(url, self._client._native.access_token())

    def record_table_schema(self, table_name: str) -> list[str]:
        """Record a table's current columns after an intended change (ITL-2325).

        A table whose columns differ from its row in the dataset's schema table is
        refused when it is opened. When columns were added to it on purpose outside
        Orcapod (written with the SpiralDB SDK directly), this records them: the table's
        row gets its current columns, and the completion marker is written again over
        every row, after the new row (in the same append). Every other row is left as
        it is. Opening a table never records its schema: only this does.

        Only added columns are accepted. Every recorded column keeps its name, type,
        recorded nullability and Vortex encoding metadata, in the same relative order;
        an added column is recorded as SpiralDB reports it (nullable, at the top level
        and in every struct field). The row's ``nullability`` and the marker's plan
        digest are kept, and ``captured_version`` becomes the table's current version.

        Every version is read with the one recorded schema, so a version written before
        the change (``asof``) is refused after it, as before.

        Keep one writer of the dataset's schema table at a time (this call,
        ``SpiralDBTableSource.create``, the migration script): writers in one process
        are serialized, writers in several processes are not. After its write, the
        call reads the schema table again and raises when it is no longer complete or
        does not hold the row just written, as when another writer wrote it at the same
        time; every read of the dataset is then refused, and no supported step repairs
        it yet (ITL-2326).

        Args:
            table_name: Plain table name (no dataset prefix).

        Returns:
            The added columns, in the table's order; empty, and nothing written, when
            the table has exactly its recorded columns.

        Raises:
            SpiralDBTableNotFoundError: If there is no such table.
            TableSchemaError: If the dataset's schema table is missing, cannot be read
                or is not complete; if the table has no row in it; if the row is of
                another table name (the table was renamed) or of other key columns; or
                if a recorded column was removed, retyped, re-encoded or reordered;
                or if, after the write, the schema table is not complete or holds
                another row for the table (another writer at the same time).
            ValueError: If the name is the reserved schema table, or this connector is
                writable.
            RuntimeError: If this connector is closed.
        """
        self._require_open()
        self._refuse_if_writable()
        self._require_lookup_name(table_name)
        project, dataset = self._project_id, self._dataset
        qualified = self._qualified(table_name)
        with self._source_write_lock():
            table = _open_keyed_table(
                self._client, project, dataset, table_name, self._health
            )
            if table is None:
                raise SpiralDBTableNotFoundError(
                    f"Table not found: {project}.{dataset}.{table_name}"
                )
            table_id = str(table.resource_id)
            with self._service_call("read the schema of", table_name):
                found: pa.Schema = table.schema()
            registry = _open_keyed_table(
                self._client, project, dataset, SCHEMA_TABLE, self._health
            )
            unrecorded = (
                f"it has no row in {SCHEMA_TABLE}, so it is read as SpiralDB reports it "
                "(UnrecordedTableSchemaWarning). A table gets its row when "
                "SpiralDBTableSource.create makes it, or when "
                "scripts/migrate_spiral_schemas.py migrates its dataset; this records "
                "a change to a table that has one"
            )
            with _about_table(qualified):
                if registry is None:
                    raise TableSchemaError(unrecorded)
                with self._service_call("read", SCHEMA_TABLE):
                    records, marker = schema_table.read_complete_snapshot(
                        registry, project, dataset
                    )
                row = records.get(table_id)
                if row is None:
                    raise TableSchemaError(unrecorded)
                if row.table_name != table_name:
                    raise TableSchemaError(
                        f"its row in {SCHEMA_TABLE} is of table {row.table_name!r}, "
                        "which has this id: the table was renamed since it was "
                        "recorded, and a rename is not recorded"
                    )
                if row.key_columns != tuple(table.key_columns):
                    raise TableSchemaError(
                        f"its row in {SCHEMA_TABLE} has key columns "
                        f"{list(row.key_columns)}, but the table has "
                        f"{list(table.key_columns)}: a key change is not recorded"
                    )
                schema, added = schema_table.schema_with_added_columns(
                    row.schema, found
                )
            if not added:
                return []
            record = schema_table.SchemaRow(
                table_id,
                table_name,
                row.key_columns,
                schema.serialize().to_pybytes(),
                row.nullability,
                int(table.version_id),
            )
            records[table_id] = record
            scope = schema_table.Scope(project, dataset, str(marker["plan_digest"]))
            values = [
                record.stored(),
                schema_table.marker_values(scope, records.values()),
            ]
            with self._service_call("record the schema of", table_name):
                _ = registry.append(
                    pa.Table.from_pylist(values, schema=schema_table.ROW_SCHEMA)
                )
            with _about_table(qualified):
                self._require_recorded(record)
        return added

    def _require_recorded(self, record: schema_table.SchemaRow) -> None:
        """Read the schema table again and require it complete, with ``record`` in it.

        Raises:
            TableSchemaError: If it is not complete or holds another row for the table:
                another writer wrote it at the same time.
        """
        project, dataset = self._project_id, self._dataset
        registry = _open_keyed_table(
            self._client, project, dataset, SCHEMA_TABLE, self._health
        )
        concurrent = (
            f"after this write, {SCHEMA_TABLE} %s: another writer wrote it at the "
            "same time. Every read of the dataset is refused until its rows and "
            "completion marker fit again; no supported step repairs this yet "
            "(ITL-2326). Keep one writer of a dataset's schema table at a time"
        )
        if registry is None:
            raise TableSchemaError(concurrent % "is gone")
        try:
            with self._service_call("read", SCHEMA_TABLE):
                records, _ = schema_table.read_complete_snapshot(
                    registry, project, dataset
                )
        except TableSchemaError as exc:
            raise TableSchemaError(
                concurrent % f"is not complete ({exc.reason})"
            ) from exc
        if records.get(record.table_id) != record:
            raise TableSchemaError(concurrent % "holds another row for this table")

    def get_table_names(self) -> list[str]:
        """Return all table names in this connector's dataset, sorted alphabetically.

        SpiralDB's own listing of the dataset's tables (its catalog), reading no table:
        the dataset's schema table is not read, and its name is left out of the
        listing. ``check_schema_table`` checks the schema table against this listing.

        Raises:
            RuntimeError: If this connector has been closed.
            ValueError: If this connector is writable: list a writable database's
                tables with ``ConnectorArrowDatabase.list_table_paths``.

        Returns:
            Sorted list of plain table name strings (no ``dataset.`` prefix).
        """
        self._require_open()
        self._refuse_if_writable()
        listed = self._listed_tables()
        return sorted(name for name in listed.values() if name != SCHEMA_TABLE)

    def check_schema_table(self) -> None:
        """Check the dataset's schema table against SpiralDB's listing (ITL-2267).

        Reads SpiralDB's listing of the dataset's tables and, when the dataset holds a
        schema table, the schema table itself. A table the schema table records that
        the dataset no longer holds is warned about (``UnrecordedTableSchemaWarning``,
        once per dataset and set of tables in the process). Orcapod does not call this
        method itself: reading a table's recorded schema (opening a table) already
        refuses an incomplete schema table, and a listing (``get_table_names``) reads
        no schema table.

        Raises:
            RuntimeError: If this connector has been closed.
            ValueError: If this connector is writable: its schema table is kept by
                ``ConnectorArrowDatabase``.
            TableSchemaError: If the dataset's schema table cannot be read in full or
                is not complete.
        """
        self._require_open()
        self._refuse_if_writable()
        listed = self._listed_tables()
        with _about_table(f"{self._project_id}/{self._dataset}"):
            recorded = (
                (self._schemas.rows() or {}) if SCHEMA_TABLE in listed.values() else {}
            )
        gone = sorted(row.table_name for i, row in recorded.items() if i not in listed)
        if gone:
            _warn_once(
                (f"{self._project_id}/{self._dataset}", str(gone)),
                f"the {SCHEMA_TABLE} of SpiralDB dataset {self._project_id}/"
                f"{self._dataset} records tables that the dataset no longer holds: {gone}",
            )

    def _listed_tables(self) -> dict[str, str]:
        """SpiralDB's listing of the dataset's tables: name by table id."""
        with self._service_call("list the tables of", "*"):
            return _list_dataset(self._client, self._project_id, self._dataset)

    def lookup_table(self, table_name: str) -> SpiralDBTable:
        """Look the table up once, for several items of its metadata (ITL-1350).

        Args:
            table_name: Plain table name (no dataset prefix).

        Returns:
            The table: its id and key columns, and its schema and version when asked.

        Raises:
            SpiralDBTableNotFoundError: If there is no such table.
            ValueError: If the table is the internal schema table, or this
                connector is writable.
        """
        self._require_open()
        self._refuse_if_writable()
        self._require_lookup_name(table_name)
        missing = f"Table not found: {self._project_id}.{self._dataset}.{table_name}"
        table = _open_keyed_table(
            self._client, self._project_id, self._dataset, table_name, self._health
        )
        if table is None:
            raise SpiralDBTableNotFoundError(missing)
        return SpiralDBTable(self, table, table_name)

    def _recorded_schema(
        self, table: Any, table_name: str, found: pa.Schema
    ) -> pa.Schema | None:
        """Return the schema recorded for an opened table; ``None``: as SpiralDB reports.

        Args:
            table: The SDK's handle.
            table_name: Plain table name.
            found: The handle's schema, as SpiralDB reports it.

        Raises:
            TableSchemaError: If the dataset's schema table cannot be read or is not
                complete, or the table's row disagrees with the table.
        """
        row = self._schemas.row(str(table.resource_id))
        if row is None:
            _warn_unrecorded(self._qualified(table_name), str(table.resource_id))
            return None
        if row.table_name != table_name:
            raise TableSchemaError(
                f"its row in {SCHEMA_TABLE} is of table {row.table_name!r}, which has "
                "this id: the table was renamed since it was recorded"
            )
        if row.key_columns != tuple(table.key_columns):
            raise TableSchemaError(
                f"its row in {SCHEMA_TABLE} has key columns {list(row.key_columns)}, "
                f"but the table has {list(table.key_columns)}"
            )
        if compared_columns(row.schema) != compared_columns(found):
            raise TableSchemaError(
                f"the columns of version {table.version_id} are not those of the table's "
                f"row in {SCHEMA_TABLE}: "
                f"{describe_difference(found, row.schema)}"
            )
        for reported_field, recorded_field in zip(found, row.schema, strict=True):
            if tuple(vortex_encodings(reported_field)) != tuple(
                vortex_encodings(recorded_field)
            ):
                raise TableSchemaError(
                    f"Vortex encoding metadata for column {reported_field.name!r} "
                    f"in version {table.version_id} differs from its row in {SCHEMA_TABLE}"
                )
        return row.schema

    def _reading(
        self, table: Any, table_name: str, found: pa.Schema | None = None
    ) -> _Reading:
        """Return how an opened snapshot of ``table_name`` is read.

        Args:
            table: The SDK's handle of the snapshot.
            table_name: Plain table name.
            found: The snapshot's schema as SpiralDB reports it, when known already;
                ``None`` reads it (a round trip).

        Raises:
            TableSchemaError: If the table's row cannot be read or disagrees with it.
        """
        self._require_open()
        qualified = self._qualified(table_name)
        if found is None:
            with self._service_call("read the schema of", table_name):
                reported: pa.Schema = table.schema()
            found = reported
        with _about_table(qualified):
            recorded = self._recorded_schema(table, table_name, found)
        return _Reading(found, recorded, qualified)

    def get_pk_columns(self, table_name: str) -> list[str]:
        """Return primary-key column names in declaration order.

        Args:
            table_name: Plain table name (no dataset prefix).

        Returns:
            List of PK column names.
        """
        return self.lookup_table(table_name).key_columns

    def get_column_info(self, table_name: str) -> list[ColumnInfo]:
        """Return column metadata with Arrow types.

        SpiralDB is Arrow-native; types are the table's own, normalized to their large
        variants at every nesting level (``arrow_utils.normalize_to_large_types``), the
        same types ``iter_batches`` gives. Only layouts change: widths and nested field
        names are kept, and hashes are unaffected.

        SpiralDB reports every top-level column and every struct field nullable. The
        columns and nested fields that the table's row in the dataset's schema table
        records as non-nullable (written by ``scripts/migrate_spiral_schemas.py``)
        are reported so; without a row, nullability is SpiralDB's, with a warning
        (``UnrecordedTableSchemaWarning``).

        Args:
            table_name: Plain table name (no dataset prefix).

        Returns:
            List of ColumnInfo objects.

        Raises:
            SpiralDBTableNotFoundError: If the table does not exist.
            TableSchemaError: If the table's row cannot be read or disagrees with it.
        """
        return [
            ColumnInfo(name=f.name, arrow_type=f.type, nullable=f.nullable)
            for f in self.lookup_table(table_name).arrow_schema()
        ]

    def iter_batches(
        self,
        query: str,
        params: Any = None,
        batch_size: int = 1000,
    ) -> Iterator[pa.RecordBatch]:
        """Execute a full-table scan and yield results as Arrow RecordBatches.

        The table name is parsed from the query's FROM clause (double-quoted or
        unquoted). Only ``SELECT * FROM "table"`` patterns are supported; WHERE clauses
        and projections are silently ignored. The query must use a plain
        (non-qualified) table name — not ``"dataset.table"``.

        Args:
            query: SQL-style query. Must contain ``FROM "table_name"``.
            params: Accepted for protocol compliance. If not ``None``, a warning is
                logged and params are not used.
            batch_size: Accepted for protocol compliance: SpiralDB determines batch
                sizes. A warning is logged if a non-default value is passed.

        Yields:
            Arrow RecordBatch objects. Each batch has the schema
            ``get_arrow_schema`` gives: types in their large variants, and the metadata
            and nullability the table's row in the schema table records. Yields nothing
            for an empty table.

        Raises:
            TableSchemaError: If the table's row cannot be read or disagrees with it.
            NullInNonNullableColumnError: If a batch holds a null in a recorded
                non-nullable column (naming the table and the column).
        """
        self._require_open()
        self._refuse_if_writable()
        if params is not None:
            logger.warning(
                "SpiralDBKeyedConnector does not support query parameters; "
                "ignoring params=%r",
                params,
            )
        if batch_size != 1000:
            logger.warning(
                "SpiralDBKeyedConnector does not support batch_size; "
                "batch sizing is controlled by the Spiral execution engine. "
                "Ignoring batch_size=%r",
                batch_size,
            )
        yield from self.scan_batches(_parse_table_name(query))

    def scan_batches(
        self,
        table_name: str,
        *,
        where: Condition | None = None,
        limit: int | None = None,
        asof: int | None = None,
    ) -> Iterator[pa.RecordBatch]:
        """Scan a table, optionally restricted, and yield prepared Arrow batches.

        The restrictions are applied by SpiralDB, before any row reaches this
        process, except memberships too large for one expression and conditions
        on columns its literals do not cover (``float16``):
        those are applied here before ``limit``, so a scan may transfer additional rows.
        For large memberships on integer, timestamp or date key columns, SpiralDB can
        also apply a range spanning the membership values. Batches arrive in key order
        with the types, metadata and nullability ``iter_batches`` documents.

        Args:
            table_name: Plain table name (no dataset prefix).
            where: PROVISIONAL. Takes a ``Condition`` accepted by ``check_restriction``.
                A row is read only if all equalities, memberships and ranges hold. SpiralDB applies
                ranges of integer, timestamp or date columns.
            limit: Read at most this many rows, the first in key order.
            asof: Read the table as of this version (a ``get_table_version`` value).

        Yields:
            Arrow RecordBatch objects. Nothing for a table with no matching row.

        Raises:
            TableSchemaError: If the table's row cannot be read or disagrees with it.
            NullInNonNullableColumnError: If a batch holds a null in a recorded
                non-nullable column (naming the table and the column).
        """
        yield from self.lookup_table(table_name).scan_batches(
            where=where, limit=limit, asof=asof
        )

    def get_arrow_schema(self, table_name: str) -> pa.Schema:
        """Return the schema of the batches ``scan_batches`` yields, without scanning.

        Args:
            table_name: Plain table name (no dataset prefix).

        Returns:
            The prepared Arrow schema: large-normalized types, and the metadata and
            nullability the table's row in the schema table records.

        Raises:
            TableSchemaError: If the table's row cannot be read or disagrees with it.
        """
        return self.lookup_table(table_name).arrow_schema()

    def get_spiral_table_id(self, table_name: str) -> str:
        """Return SpiralDB's own id of the table (for example ``table_example12345``).

        The id stays the same when the table is renamed. A table dropped and created
        again under the same name gets a new one.

        Args:
            table_name: Plain table name (no dataset prefix).

        Returns:
            The table id.
        """
        return self.lookup_table(table_name).table_id

    def get_table_version(self, table_name: str) -> int:
        """Return the table's current version, usable as ``asof`` in ``scan_batches``.

        Args:
            table_name: Plain table name (no dataset prefix).

        Returns:
            The time of the table's last change, in microseconds; ``0`` for a table
            that was never written.
        """
        return self.lookup_table(table_name).version()

    def get_row_count_estimate(self, table_name: str, asof: int | None = None) -> int:
        """Return the table's row count, exact, by reading every key.

        SpiralDB offers no recorded count of a keyed table. The cost grows with the
        table; ``SpiralDBTable.count_rows`` takes a bound.

        Args:
            table_name: Plain table name (no dataset prefix).
            asof: Count the table as of this version (a ``get_table_version`` value,
                as ``scan_batches`` takes). If ``None`` (default), the current version.

        Returns:
            The number of rows.
        """
        return self.lookup_table(table_name).row_count_estimate(asof=asof)

    def delete_table(self, table_name: str) -> None:
        """Refuse to drop a table: this connector writes nothing directly.

        Raises:
            SpiralDBWriteNotSupportedError: Always (ITL-1186).
        """
        self._require_open()
        raise SpiralDBWriteNotSupportedError(_NO_WRITES)

    def create_table_if_not_exists(
        self,
        table_name: str,
        columns: list[ColumnInfo],
        pk_column: str,
    ) -> None:
        """Refuse to create a table: this connector writes nothing directly.

        Raises:
            ValueError: If the name is reserved for an internal table.
            SpiralDBWriteNotSupportedError: For user tables (ITL-1186).
        """
        self._require_open()
        self._require_user_table(table_name)
        raise SpiralDBWriteNotSupportedError(_NO_WRITES)

    def existing_record_ids(
        self, table_name: str, id_column: str, ids: set[bytes]
    ) -> set[bytes]:
        """Refuse a duplicate check for writes, which SpiralDB does not support."""
        self._require_open()
        raise SpiralDBWriteNotSupportedError(_NO_WRITES)

    def upsert_records(
        self,
        table_name: str,
        records: pa.Table,
        id_column: str,
        skip_existing: bool = False,
    ) -> None:
        """Refuse to write rows: this connector writes nothing directly.

        Raises:
            SpiralDBWriteNotSupportedError: Always (ITL-1186).
        """
        self._require_open()
        raise SpiralDBWriteNotSupportedError(_NO_WRITES)

    @property
    def keeps_field_metadata(self) -> bool:
        """Whether this connector keeps Arrow field metadata: it does, in the
        dataset's schema table (ITL-1186); schema evolution is refused by
        ``ConnectorArrowDatabase``."""
        return True

    def unstorable_column_reason(
        self, name: str, arrow_type: pa.DataType, *, primary_key: bool
    ) -> str | None:
        """Refuse every column: a plain connector writes nothing. A job whose database is
        on a plain connector is refused when the database is attached, before it runs (a
        writable SpiralDB database checks its columns itself).

        Args:
            name: The column's name.
            arrow_type: The column's Arrow type.
            primary_key: Whether the column is the table's primary key.

        Raises:
            SpiralDBWriteNotSupportedError: Always (ITL-1186).
        """
        raise SpiralDBWriteNotSupportedError(_NO_WRITES)

    def unstorable_table_name_reason(self, table_name: str) -> str | None:
        """Say why SpiralDB cannot hold a table of this name: it holds every name.

        The database's table names are letters, digits and ``_``.

        Args:
            table_name: The table name.

        Returns:
            Always ``None``.
        """
        return None

    def validate_records(self, records: pa.Table) -> None:
        """Refuse the rows: a plain connector writes nothing. Called before a database on
        a plain connector buffers them.

        Args:
            records: The rows.

        Raises:
            SpiralDBWriteNotSupportedError: Always (ITL-1186).
        """
        raise SpiralDBWriteNotSupportedError(_NO_WRITES)

    def close(self) -> None:
        """Close this connector and release its SDK client. Idempotent."""
        if not self._closed:
            self._closed = True
            # spiral-sdk's client has no close method. Drop the owning references: the
            # client goes with the last connector that uses it.
            del self._client
            del self._shared
            del self._schemas
            # The database tables hold the client too; a connector from
            # ``share_client`` has its own.
            self._tables = None

    def __enter__(self) -> SpiralDBKeyedConnector:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    def to_config(self) -> dict[str, Any]:
        """Serialize connection configuration to a JSON-compatible dict.

        No credential is saved: spiral-sdk signs in from its environment or saved
        login.

        Returns:
            Dict with ``connector_type``, ``project_id``, ``dataset``, and
            ``overrides`` keys, and ``writable: True`` for a writable connector.

        Raises:
            RuntimeError: If this connector has been closed.
        """
        self._require_open()
        config: dict[str, Any] = {
            "connector_type": "spiraldb_keyed",
            "project_id": self._project_id,
            "dataset": self._dataset,
            "overrides": None if self._overrides is None else dict(self._overrides),
        }
        if self._writable:
            config["writable"] = True
        return config

    @classmethod
    def from_config(cls, config: dict[str, Any]) -> SpiralDBKeyedConnector:
        """Reconstruct a SpiralDBKeyedConnector from a config dict.

        Args:
            config: Dict with ``connector_type``, ``project_id``, and optionally
                ``dataset``, ``overrides`` and ``writable`` keys.

        Returns:
            A new, open SpiralDBKeyedConnector instance.

        Raises:
            ValueError: If ``connector_type`` is not ``"spiraldb_keyed"``, or the config holds
                a ``store`` key (not an option: ``writable``).
        """
        if config.get("connector_type") != "spiraldb_keyed":
            raise ValueError(
                f"Expected connector_type 'spiraldb_keyed', "
                f"got {config.get('connector_type')!r}"
            )
        if "store" in config:
            raise ValueError(STORE_KEY_REFUSAL)
        return cls(
            project_id=config["project_id"],
            dataset=config.get("dataset", "default"),
            overrides=config.get("overrides"),
            writable=config.get("writable", False),
        )
