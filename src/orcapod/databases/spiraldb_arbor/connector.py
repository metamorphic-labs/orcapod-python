"""``SpiralDBArborConnector``: SpiralDB arbor tables, read only for now (ITL-1904).

Arbor tables are spiral-sdk's table format: a project holds one flat namespace of tables
(no datasets), each table name is one segment of 1 to 255 UTF-8 bytes, and a ``Table`` is an
exact, immutable version. Every read is of the head of branch ``main`` (decision ARBOR-Q9).

The connector signs in as the keyed backend does (``spiraldb_keyed.sign_in``, never a device
sign-in) and shares that backend's client of one service address and sign-in in a process
(``spiraldb_keyed.connector.client_for``, ITL-1457).

Provisional, outside the 0.4.0 freeze. Writing (a writable database with a catalog,
``prefix`` naming its scope) is stage 2 of ``docs/dev/plans/itl-1904-arbor.md``.
"""

from __future__ import annotations

import copy
import os
import re
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from types import TracebackType
from typing import TYPE_CHECKING, Any

from orcapod.databases.spiraldb_arbor.table import SpiralDBArborTable
from orcapod.databases.spiraldb_keyed.connector import (
    client_for,
    require_same_process,
    service_address,
    service_call,
)
from orcapod.errors import SpiralDBArborTableNotFoundError

if TYPE_CHECKING:
    import spiral as sp  # pyright: ignore[reportMissingImports]  # spiral is an optional extra
else:
    from orcapod.utils.lazy_module import LazyModule

    sp = LazyModule("spiral")

CONNECTOR_TYPE = "spiraldb_arbor"
"""The saved ``connector_type`` of an arbor connector (decision ARBOR-NAMES)."""

BRANCH = "main"
"""The one branch an arbor connector reads (decision ARBOR-Q9)."""

_PREFIX = re.compile(r"[A-Za-z0-9_-]{1,64}")


class SpiralDBArborConnector:
    """Reads SpiralDB arbor tables of one project, at the head of ``main``.

    Auth is spiral-sdk's: ``SPIRAL_*`` environment variables, or a saved ``spiral login``.

    Args:
        project_id: SpiralDB project identifier (e.g. ``"my-project-123456"``).
        prefix: Optional. The name prefix that scopes an Orcapod database in the project
            (1 to 64 characters from ``A-Z``, ``a-z``, ``0-9``, ``_`` and ``-``). Reading a
            table by its name does not use it.
        overrides: Optional: ``{"server.url": "https://api.spiraldb.dev"}``, the address of
            the service. Any other key is refused.

    Raises:
        ValueError: For an empty ``project_id``, a ``prefix`` outside the rule above, or an
            override other than ``server.url``.
        SpiralDBSignInError: If spiral-sdk would have to ask a person to sign in.
    """

    def __init__(
        self,
        project_id: str,
        *,
        prefix: str | None = None,
        overrides: Mapping[str, str] | None = None,
    ) -> None:
        if not isinstance(project_id, str) or not project_id:  # pyright: ignore[reportUnnecessaryIsInstance]  # a saved or user value
            raise ValueError(
                f"project_id must be a non-empty string, got {project_id!r}"
            )
        if prefix is not None and (
            not isinstance(prefix, str)  # pyright: ignore[reportUnnecessaryIsInstance]  # a saved or user value
            or _PREFIX.fullmatch(prefix) is None
        ):
            raise ValueError(
                "prefix must be 1 to 64 characters from A-Z, a-z, 0-9, '_' and '-', "
                f"got {prefix!r}"
            )
        self._project_id = project_id
        self._prefix = prefix
        # A copy: a later change to the caller's mapping must not change the service read.
        self._overrides = None if overrides is None else dict(overrides)
        shared = client_for(self._overrides)
        self._shared = shared
        self._client = shared.sdk
        self._health = shared.health
        self._pid = os.getpid()
        self._closed = False

    @property
    def project_id(self) -> str:
        """The SpiralDB project."""
        return self._project_id

    @property
    def prefix(self) -> str | None:
        """The name prefix of an Orcapod database in the project, if one was given."""
        return self._prefix

    def describe(self, table_name: str) -> str:
        """Return a table of this project as errors name it: ``<project>/<table>``.

        Args:
            table_name: The table's name.
        """
        return f"{self._project_id}/{table_name}"

    def service_address(self) -> str:
        """Return the address of the service this connector reads."""
        self._require_open()
        return service_address(self._client)

    @contextmanager
    def service_call(self, doing: str, table_name: str) -> Iterator[None]:
        """Note on a failing SDK call what was being done, and to which table.

        Args:
            doing: What the call does (``"read"``, ``"count the rows of"``).
            table_name: The table it does it to.

        Raises:
            RuntimeError: If the connector is closed, or this is another process than the
                one that made it (an SDK client inherited by a fork hangs): checked before
                every call, also one a table handle makes after its lookup.
        """
        self._require_open()
        with service_call(f"{doing} {self.describe(table_name)}", self._health):
            yield

    def _require_open(self) -> None:
        """Refuse a closed connector, or one made in another process."""
        if self._closed:
            raise RuntimeError("this SpiralDBArborConnector is closed")
        require_same_process(self._pid)

    def lookup_table(self, table_name: str) -> SpiralDBArborTable:
        """Return the version of ``table_name`` bound at the head of ``main``.

        Args:
            table_name: The table's name at the project root.

        Raises:
            SpiralDBArborTableNotFoundError: If no table of that name is bound there.
            SpiralDBArborSchemaError: If a column's stored type has no presented form.
        """
        self._require_open()
        with self.service_call("open", table_name):
            try:
                table = (
                    self._client.project(self._project_id)
                    .branch(BRANCH)
                    .table(table_name)
                )
            except sp.SpiralError as exc:
                # SpiralDB has no error class for a missing table: only this message.
                if str(exc).strip() != f"resource not found: {table_name}":
                    raise
                raise SpiralDBArborTableNotFoundError(
                    f"no arbor table {table_name!r} at the head of {BRANCH!r} in "
                    f"SpiralDB project {self._project_id!r}"
                ) from None
        return SpiralDBArborTable(self, table, table_name)

    def share_client(self) -> SpiralDBArborConnector:
        """Return an independently closable connector of the same project and client.

        A copy of this connector: the same SDK client and health record, with no sign-in
        or client lookup again (a changed environment cannot give it another client).
        """
        self._require_open()
        return copy.copy(self)

    def to_config(self) -> dict[str, Any]:  # pyright: ignore[reportExplicitAny]  # a JSON object
        """Return what rebuilds this connector: no credential, the service address only
        if one was given."""
        config: dict[str, Any] = {  # pyright: ignore[reportExplicitAny]  # a JSON object
            "connector_type": CONNECTOR_TYPE,
            "project_id": self._project_id,
            "prefix": self._prefix,
        }
        if self._overrides is not None:
            config["overrides"] = dict(self._overrides)
        return config

    @classmethod
    def from_config(cls, config: Mapping[str, Any]) -> SpiralDBArborConnector:  # pyright: ignore[reportExplicitAny]  # a JSON object
        """Rebuild a connector from ``to_config``'s output.

        Raises:
            ValueError: If ``connector_type`` is not ``spiraldb_arbor``, or a key is
                unknown or missing.
        """
        if config.get("connector_type") != CONNECTOR_TYPE:
            raise ValueError(
                f"expected connector_type {CONNECTOR_TYPE!r}, got "
                f"{config.get('connector_type')!r}"
            )
        if unknown := sorted(
            set(config) - {"connector_type", "project_id", "prefix", "overrides"}
        ):
            raise ValueError(f"unknown keys in a saved arbor connector: {unknown}")
        if "project_id" not in config:
            raise ValueError("a saved arbor connector names no project_id")
        return cls(
            config["project_id"],
            prefix=config.get("prefix"),
            overrides=config.get("overrides"),
        )

    def close(self) -> None:
        """Release this connector's SDK client; other connectors keep it. Idempotent."""
        if not self._closed:
            self._closed = True
            # spiral-sdk's client has no close method. Drop the owning references: the
            # client goes with the last connector that uses it.
            del self._client
            del self._shared

    def __enter__(self) -> SpiralDBArborConnector:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()
