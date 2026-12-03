"""SpiralDBConnector — DBConnectorProtocol implementation backed by SpiralDB (spiral-sdk).

Requires the ``spiraldb`` optional extra: ``pip install orcapod[spiraldb]``.
Authentication is spiral-sdk's: ``SPIRAL_*`` environment variables, or the credentials
``spiral login`` saved.

The connector is dataset-scoped: all tables are read from and written to
a single ``(project_id, dataset)`` pair. They are SpiralDB's keyed tables. The schema each
is read with is in the dataset's schema table (``spiraldb_schema_table``).

Example::

    connector = SpiralDBConnector(project_id="my-project-123456", dataset="default")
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
import warnings
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from copy import copy
from threading import Lock, local
from typing import TYPE_CHECKING, Any, cast
from weakref import WeakValueDictionary

import pyarrow as pa
import pyarrow.compute as pc
from typing_extensions import override

from orcapod.databases.spiraldb_nullability import (
    cast_changed_columns,
    check_no_nulls,
    schema_paths,
)
from orcapod.databases.spiraldb_schema_table import (
    SCHEMA_TABLE,
    KeptRows,
    SchemaTable,
    compared_columns,
    describe_difference,
    vortex_encodings,
)
from orcapod.databases.spiraldb_sign_in import require_sign_in, saved_login_path
from orcapod.databases.spiraldb_writable_registry import register_writable_connector
from orcapod.databases.spiraldb_tables import SpiralDBTables
from orcapod.databases.store_table_names import is_spiral_lease_table_name
from orcapod.errors import (
    NullInNonNullableColumnError,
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
    Term,
    is_range_type,
    timestamp_count,
)
from orcapod.utils import arrow_utils
from orcapod.utils.warning_utils import outside_orcapod_stacklevel

if TYPE_CHECKING:
    import spiral as sp
else:
    from orcapod.utils.lazy_module import LazyModule

    sp = LazyModule("spiral")

logger = logging.getLogger(__name__)

# The largest batch a scan hands out. SpiralDB's default is 1,024 rows.
_SCAN_BATCH_ROWS = 8_192
_LIST_TIMEOUT_S = 60
_NO_WRITES = (
    "a plain SpiralDBConnector only reads SpiralDB tables; nothing was written. A job "
    "keeps its tables in SpiralDB through a writable SpiralDB database: "
    "ConnectorArrowDatabase(SpiralDBConnector(..., writable=True))"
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
# SpiralDBConnector
# ---------------------------------------------------------------------------


class SpiralDBTableNotFoundError(ValueError):
    """An exact table lookup found no matching table."""


@contextmanager
def _service_call(doing: str, health: _Health | None = None) -> Iterator[None]:
    """Note on a failing SDK call what Orcapod was doing: SpiralDB's errors often hold a
    status only.

    Args:
        doing: What the call does, and to what.
        health: That of the client the call is made through: a failing call keeps the
            client from new connectors (``_client_for``).
    """
    try:
        yield
    except Exception as exc:
        # The SDK's own error class is not named here: it may not be installed.
        if not isinstance(exc, (TableSchemaError, NullInNonNullableColumnError)):
            exc.add_note(f"SpiralDB: could not {doing}")
            if health is not None:
                health.failed = True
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
_registry_lock = Lock()  # held for the registries' own operations only


def _forget_in_child() -> None:
    """In a forked child: leave the parent's clients, kept rows and locks.

    The clients held for references' services are left too, with their lock; the
    trusted service addresses are kept (the child runs what its parent built), under a
    new lock (ITL-1789).
    """
    global _clients, _kept_rows, _registry_lock
    global _trusted_services_lock, _service_clients_lock
    _clients = WeakValueDictionary()
    _kept_rows = {}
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
    any host. Only an address this process reached through a ``SpiralDBConnector`` or a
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


def _key_range(key: Sequence[pa.Array[Any]]) -> Any:  # pyright: ignore[reportExplicitAny]  # an SDK object, untyped
    """Return the key range of the one full key ``key``: both bounds that key, inclusive."""
    literals: list[Any] = []
    for array in key:
        arrow_type = array.type
        if pa.types.is_large_string(arrow_type):
            literals.append(sp.literal(array[0].as_py(), pa.string()))
        elif pa.types.is_large_binary(arrow_type):
            literals.append(sp.literal(array[0].as_py(), pa.binary()))
        elif pa.types.is_timestamp(arrow_type):
            # As a count of the unit: the SDK takes no datetime between two of them.
            literals.append(sp.literal(array.cast(pa.int64())[0].as_py(), arrow_type))
        else:
            literals.append(sp.literal(array[0].as_py(), arrow_type))
    bound = sp.KeyBound(tuple(literals), True)
    return sp.KeyRange(bound, bound)  # pyright: ignore[reportAny]


def scan_one_key(table: Any, column: str, key: Sequence[pa.Array[Any]]) -> Any:  # pyright: ignore[reportExplicitAny]  # SDK objects, untyped
    """Return spiral-sdk's scan of ``column`` over the key range of the one key ``key``.

    Args:
        table: A keyed table (``open_table_version``).
        column: The column read.
        key: One single-element array per primary-key column, in key order, each of
            its column's type as SpiralDB stores it.
    """
    return table.scan([column], key_ranges=[_key_range(key)])  # pyright: ignore[reportAny]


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
            list(columns), key_ranges=[_key_range(key) for key in keys]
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


STORE_KEY_REFUSAL = (
    "a SpiralDB connector configuration with a 'store' key is not read: the writable "
    "SpiralDB database is SpiralDBConnector(..., writable=True), saved as "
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


def _list_keyed_tables(client: Any, project_id: str, dataset: str) -> dict[str, str]:
    """Return keyed table names by ID, omitting writer lease generations.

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
            name = entry["table"]
            if entry["dataset"] != dataset or is_spiral_lease_table_name(name):
                continue
            names[entry["id"]] = name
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
    if pa.types.is_float64(arrow_type):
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
    if pa.types.is_float32(arrow_type):
        scalar_value = float(value) if type(value) is int else value
        if math.isnan(value) or pa.scalar(scalar_value, arrow_type).as_py() == value:
            return sp.literal(value, arrow_type)
    return None


_COMPARE = {"<": "lt", "<=": "lte", ">": "gt", ">=": "gte"}
"""The SDK function of each order comparison."""


def _range_predicate(
    column: str, operator: str, value: object, arrow_type: pa.DataType
) -> Any:  # pyright: ignore[reportExplicitAny]  # an SDK expression, untyped
    """Return the scan predicate ``column operator value``, applied by SpiralDB.

    Only a column whose values SpiralDB orders as Orcapod does (``is_range_type``:
    integers, timestamps, dates); a range is never read and compared here, since it
    exists to bound the read.

    Args:
        column: The column's name.
        operator: ``<``, ``<=``, ``>`` or ``>=``.
        value: A bound checked against the column (``check_restriction``).
        arrow_type: The column's type as SpiralDB stores it.

    Raises:
        ValueError: If the column's type takes no range.
    """
    literal = _literal(value, arrow_type) if is_range_type(arrow_type) else None
    if literal is None:
        raise ValueError(
            f"column {column!r} holds {arrow_type}, which takes no range in a scan"
        )
    return getattr(sp, _COMPARE[operator])(sp.column(column), literal)


def _scan_terms(where: Condition | None) -> list[Term]:
    """Return the requirements of a scan's condition, refusing what a scan cannot apply.

    Raises:
        ValueError: If a requirement is not a plain column equal to, or ordered against,
            a value (``check_restriction`` refuses these before a source reads).
    """
    terms: list[Term] = []
    for node in () if where is None else where.root.children:
        if not (
            isinstance(node, Term)
            and not node.path.fields
            and not isinstance(node.value, ColumnOperand)
            and (node.operator == EQUALS or node.operator in _COMPARE)
        ):
            raise ValueError(
                f"a scan applies equalities and ranges of a column only; got {where}"
            )
        terms.append(node)
    return terms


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


class SpiralDBTable:
    """One SpiralDB table, looked up once (``SpiralDBConnector.lookup_table``).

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
        self, connector: SpiralDBConnector, table: Any, table_name: str
    ) -> None:
        """Wrap the keyed ``table`` that ``connector`` looked up as ``table_name``."""
        self._connector = connector
        self._table = table
        self._table_name = table_name
        self._readings: dict[str, _Reading] = {}
        # The SDK's handle of each other version opened (``_at``), by version.
        self._versions: dict[str, Any] = {}

    def with_connector(self, connector: SpiralDBConnector) -> SpiralDBTable:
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
    ) -> Iterator[pa.RecordBatch]:
        """Yield prepared Arrow batches from this resolved table in key order.

        Args:
            where: Equalities and ranges of columns, all of which must hold
                (``SpiralDBConnector.scan_batches``).
            limit: Read at most this many matching rows.
            asof: Read this version.
            columns: The columns to read; ``None`` reads every column. Each batch
                holds them in the snapshot's order. The columns of ``where`` are
                scanned too, and removed after any comparison made here (ITL-1776).

        Raises:
            ValueError: If ``where`` holds anything else, or a range of a column whose
                type takes none.
        """
        connector = self._connector
        table = self._at(asof)
        reading = self._reading(table)
        wanted: list[str] | None = None
        scanned: list[str] | None = None
        if columns is not None:
            needed = set(columns) | {t.path.column for t in _scan_terms(where)}
            wanted = [n for n in reading.found.names if n in set(columns)]
            scanned = [n for n in reading.found.names if n in needed]
            reading = reading.projected(scanned)
        predicate = None
        # Every equality compared here, in the order given: two of one column both hold.
        local: list[tuple[str, object]] = []
        for term in _scan_terms(where):
            column, value = term.path.column, term.value
            column_type = reading.found.field(column).type
            if term.operator != EQUALS:
                bound = _range_predicate(column, term.operator, value, column_type)
                predicate = bound if predicate is None else sp.and_(predicate, bound)
                continue
            literal = _literal(value, column_type)
            if literal is None and pa.types.is_float32(column_type):
                # No float32 is exactly this value. The SDK would round it, so 0.1 would
                # match the float32 nearest to it; a comparison of the values does not.
                return
            if literal is None:
                local.append((column, value))
                continue
            equals = sp.eq(sp.column(column), literal)
            predicate = equals if predicate is None else sp.and_(predicate, equals)
        with connector._service_call("read", self._table_name):  # pyright: ignore[reportPrivateUsage]  # owns the handle
            reader = table.scan(
                scanned,
                filter=predicate,
                # The limit counts rows that match every condition.
                limit=None if local else limit,
                batch_rows=_SCAN_BATCH_ROWS,
            ).to_reader()
        left = limit
        try:
            while left is None or left > 0:
                with connector._service_call("read", self._table_name):  # pyright: ignore[reportPrivateUsage]  # owns the handle
                    batch = next(reader, None)
                if batch is None:
                    return
                batch = reading.prepare(batch)
                for column, value in local:
                    batch = batch.filter(_equals(batch.column(column), value))
                if local and left is not None:
                    batch = batch.slice(0, left)
                    left -= batch.num_rows
                if wanted is not None and wanted != scanned:
                    batch = batch.select(wanted)
                if batch.num_rows or not local:
                    yield batch
        finally:
            reader.close()

    def count_rows(self, *, asof: int | None = None, at_most: int | None = None) -> int:
        """Count the table's rows by reading one key column.

        SpiralDB offers no count of a keyed table, so this reads every key, or the first
        ``at_most``. A version never changes, so what was counted is remembered by the
        connector and those that share its client.

        Args:
            asof: Count this version; ``None`` for the version of the lookup.
            at_most: Stop at this many rows; ``None`` counts them all.

        Returns:
            The number of rows, or ``at_most`` when there are at least that many.
        """
        connector = self._connector
        table = self._at(asof)
        # Refuses what a read would: a schema table that is not complete.
        _ = self._reading(table)
        counts = connector._counts  # pyright: ignore[reportPrivateUsage]  # owns the handle
        known = (self.table_id, str(table.version_id))
        counted, exact = counts.get(known, (0, False))
        if not exact and (at_most is None or counted < at_most):
            with connector._service_call("count the rows of", self._table_name):  # pyright: ignore[reportPrivateUsage]  # owns the handle
                reader = table.scan(
                    [self.key_columns[0]], limit=at_most, batch_rows=_SCAN_BATCH_ROWS
                ).to_reader()
                try:
                    counted = sum(batch.num_rows for batch in reader)
                finally:
                    reader.close()
            exact = at_most is None or counted < at_most
            counts[known] = (counted, exact)
        return counted if at_most is None else min(counted, at_most)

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

    def prepare(self, batch: pa.RecordBatch) -> pa.RecordBatch:
        """Return a scanned batch under ``schema``, its non-null columns checked.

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
        with _about_table(self._table):
            check_no_nulls(batch, self._paths)
        if batch.schema.equals(self.schema, check_metadata=True):
            return batch
        return cast_changed_columns(batch, self.schema)


class SpiralDBConnector:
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
            rows through the database codec, one writer at a time (a job run takes the
            dataset's writer lease, and a second writer is refused). Its tables are read
            and written only through ``ConnectorArrowDatabase``, and only a job run
            writes them. Provisional in 0.4.0: the table format and the lease may change
            in a later version, which may not read tables written now.
    """

    def __init__(
        self,
        project_id: str,
        dataset: str = "default",
        overrides: dict[str, str] | None = None,
        *,
        writable: bool = False,
    ) -> None:
        if not isinstance(writable, bool):  # pyright: ignore[reportUnnecessaryIsInstance]  # a saved or user value
            raise TypeError(f"writable must be True or False, got {writable!r}")
        self._project_id = project_id
        self._dataset = dataset
        # A copy: a later change to the caller's mapping must not change the service
        # this connector reads, saves or leases.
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
            # A run looks for writer leases only while a writable connector exists.
            register_writable_connector(self)
            self._tables = self._new_tables()

    def _new_tables(self) -> SpiralDBTables:
        """The database tables of this connector's dataset, over its SDK client.

        Each writable connector has its own, so the writer lease a run attaches to one
        connector's tables never lets another connector write (``share_client`` too).
        """
        client, health = self._client, self._health
        project_id, dataset = self._project_id, self._dataset
        return SpiralDBTables(
            sp,
            project_id,
            dataset,
            lambda name: _open_keyed_table(client, project_id, dataset, name, health),
            lambda table_id: _open_keyed_table_by_id(client, table_id),
            lambda name, key: _create_keyed_table(
                client, project_id, dataset, name, key, exist_ok=False
            ),
            lambda: _list_keyed_tables(client, project_id, dataset),
            lambda doing: _service_call(f"{doing} of {project_id}/{dataset}", health),
        )

    def _require_open(self) -> None:
        """Raise RuntimeError if this connector has been closed."""
        if self._closed:
            raise RuntimeError("SpiralDBConnector is closed")
        require_same_process(self._pid)

    def service_address(self) -> str:
        """Return the address (API URL) of the SpiralDB service this connector reads."""
        self._require_open()
        return service_address(self._client)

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

    def _writer_lease_key(self) -> tuple[str, str, str]:
        """The dataset a writer lease is taken for: service address, project, dataset.

        The address is the one the client resolved, so connectors that reach one
        service share one lease however their address was given (none, or the
        default's).

        Raises:
            RuntimeError: If the client does not expose its resolved address.
        """
        return (_service_address(self._client), self._project_id, self._dataset)

    def _writer_lease_target(self) -> tuple[Any, str, str]:
        """What ``spiraldb_write_scope`` takes the writer lease with: the SDK client,
        project and dataset.

        Raises:
            RuntimeError: If this connector has been closed.
        """
        self._require_open()
        return (self._client, self._project_id, self._dataset)

    def _refuse_if_writable(self) -> None:
        """Refuse an operation on raw tables of a writable connector."""
        if self._writable:
            raise ValueError(
                "a writable SpiralDB connector reads and writes its tables through "
                "ConnectorArrowDatabase only, never as raw tables"
            )

    def share_client(self) -> SpiralDBConnector:
        """Return an independently closable connector in the same SDK client scope.

        A writable connector's copy is writable too, registered as one, so a run on it
        takes the dataset's writer lease also after the original is gone. It has its own
        tables: a run's lease held through one of the two never lets
        the other write.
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
        if is_spiral_lease_table_name(table_name):
            raise ValueError(f"{table_name!r} is reserved for SpiralDB writer leases")

    def get_table_names(self) -> list[str]:
        """Return all table names in this connector's dataset, sorted alphabetically.

        The listing excludes internal schema and lease tables. A table recorded in
        the schema table that the dataset no longer holds is warned about.

        Raises:
            TableSchemaError: If the dataset's schema table is not complete.

        Returns:
            Sorted list of plain table name strings (no ``dataset.`` prefix).
        """
        self._require_open()
        self._refuse_if_writable()
        with self._service_call("list the tables of", "*"):
            listed = _list_keyed_tables(self._client, self._project_id, self._dataset)
        with _about_table(f"{self._project_id}/{self._dataset}"):
            recorded = (
                (self._schemas.rows() or {}) if SCHEMA_TABLE in listed.values() else {}
            )
        gone = sorted(
            row.table_name
            for i, row in recorded.items()
            if i not in listed and not is_spiral_lease_table_name(row.table_name)
        )
        if gone:
            _warn_once(
                (f"{self._project_id}/{self._dataset}", str(gone)),
                f"the {SCHEMA_TABLE} of SpiralDB dataset {self._project_id}/"
                f"{self._dataset} records tables that the dataset no longer holds: {gone}",
            )
        return sorted(name for name in listed.values() if name != SCHEMA_TABLE)

    def lookup_table(self, table_name: str) -> SpiralDBTable:
        """Look the table up once, for several items of its metadata (ITL-1350).

        Args:
            table_name: Plain table name (no dataset prefix).

        Returns:
            The table: its id and key columns, and its schema and version when asked.

        Raises:
            SpiralDBTableNotFoundError: If there is no such table.
            ValueError: If the table is an internal schema or lease table, or this
                connector is writable.
        """
        self._require_open()
        self._refuse_if_writable()
        self._require_user_table(table_name)
        missing = f"Table not found: {self._project_id}.{self._dataset}.{table_name}"
        if (
            not self._dataset
            or not table_name
            or "." in self._dataset
            or "." in table_name
        ):
            raise SpiralDBTableNotFoundError(missing)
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
                "SpiralDBConnector does not support query parameters; "
                "ignoring params=%r",
                params,
            )
        if batch_size != 1000:
            logger.warning(
                "SpiralDBConnector does not support batch_size; "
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
        process, except a condition on a column its literals do not cover (``float16``):
        that one is applied here, to the rows the other conditions select, and ``limit``
        after it, so rows are transferred that are not returned. Batches arrive in key order; their sizes are SpiralDB's. Each batch has
        the types, metadata and nullability ``iter_batches`` documents.

        Args:
            table_name: Plain table name (no dataset prefix).
            where: PROVISIONAL. Takes a ``Condition`` accepted by ``check_restriction``.
                A row is read only if all equalities and ranges hold. SpiralDB applies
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

    def __enter__(self) -> SpiralDBConnector:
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
            "connector_type": "spiraldb",
            "project_id": self._project_id,
            "dataset": self._dataset,
            "overrides": None if self._overrides is None else dict(self._overrides),
        }
        if self._writable:
            config["writable"] = True
        return config

    @classmethod
    def from_config(cls, config: dict[str, Any]) -> SpiralDBConnector:
        """Reconstruct a SpiralDBConnector from a config dict.

        Args:
            config: Dict with ``connector_type``, ``project_id``, and optionally
                ``dataset``, ``overrides`` and ``writable`` keys.

        Returns:
            A new, open SpiralDBConnector instance.

        Raises:
            ValueError: If ``connector_type`` is not ``"spiraldb"``, or the config holds
                a ``store`` key (not an option: ``writable``).
        """
        if config.get("connector_type") != "spiraldb":
            raise ValueError(
                f"Expected connector_type 'spiraldb', "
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
