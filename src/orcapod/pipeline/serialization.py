"""Pipeline serialization registries, helpers, and constants."""

from __future__ import annotations

import ast
import hashlib
import importlib
import json as _json
import logging
import re
import types
import typing
from collections import Counter
from collections.abc import Callable, Collection, Iterable, Mapping
from enum import Enum
from functools import partial
from operator import attrgetter
from typing import TYPE_CHECKING, Any, TypeAlias, cast

from orcapod.hashing.schema_cleaner import (
    extension_metadata_for_hashing,
    includes_metadata_in_hash,
)
from orcapod.logical_types.canonical_form import (
    EXTENSION_METADATA_KEY,
    EXTENSION_NAME_KEY,
    declaration_form_field,
    declaration_form_schema,
    storage_form_field,
    storage_form_schema,
)
from orcapod.logical_types.identifier import (
    LogicalTypeIdentifier,
    LogicalTypeIdentifierError,
    arrow_type_identifier,
    require_readable,
)
from orcapod.protocols.core_protocols.sources import SourceProtocol
from orcapod.semantic_types._schema_conversion import arrow_schema_for_types
from orcapod.types import Schema
from orcapod.types.argument_groups import SymmetricGroup
from orcapod.utils.canonical_type_names import canonical_module_name
from orcapod.utils.schema_utils import ReservedColumnNameError, require_names_not_system

if TYPE_CHECKING:
    import pyarrow as pa

    from orcapod.contexts import DataContext
    from orcapod.core.sources.base import RootSource
    from orcapod.logical_types.protocols import (
        LogicalTypeProtocol,
        TypeConverterProtocol,
    )
    from orcapod.pipeline.composite_observer import CompositeObserver
    from orcapod.pipeline.logging_observer import LoggingObserver
    from orcapod.pipeline.status_observer import StatusObserver
    from orcapod.protocols.core_protocols import FunctionPodProtocol
    from orcapod.protocols.database_protocols import (
        ArrowDatabaseProtocol,
        DatabaseRegistryProtocol,
    )

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Format version
# ---------------------------------------------------------------------------

# The version a pipeline file is written at, and the only one a load reads.
#   0.4.0: a nested field name in saved type text that is not plain is JSON-quoted
#          (ITL-640, ``_nested_field_name_text``); a map's key and item are written as
#          whole fields. Every source config that takes the option writes
#          ``tag_only_columns`` and every function node writes ``fall_through_tags``;
#          a load refuses a file without them (ITL-1159, ITL-1019).
#          Each operator node lists its inputs in argument order under ``inputs``
#          (ITL-1417, added within 0.4.0: a file without it still loads, except an
#          operator over two or more inputs not known to be commutative, refused).
# A file of an earlier format (0.1.0 to 0.3.0) is refused at load, never read in its
# old grammar: load and save had not been used in production (developer, 2026-11-21).
# Taking such files to the current format is the migration tool's work (ITL-1048).
PIPELINE_FORMAT_VERSION = "0.4.0"

#: The key of an operator node's inputs in a saved file, their keys in argument order
#: (ITL-1417). Written for every operator node within format 0.4.0: a file saved
#: before it has none, and its edges list the inputs in the order the steps were
#: recorded, not in argument order.
OPERATOR_INPUTS_KEY = "inputs"


def require_positively_commutative(
    operator: Any,
    input_streams: tuple[Any, ...],
    input_keys: list[str],
    label: str | None,
) -> None:
    """Accept an operator of a legacy file only when it is known to be commutative.

    A file saved before ``OPERATOR_INPUTS_KEY`` was written lists an operator's
    inputs only through its edges, in the order the steps were recorded (ITL-1417).
    Its argument order cannot be known, so an operator node with two or more
    different inputs is accepted only when it is positively known to be fully
    commutative: the operator is available, and ``argument_symmetry``, called as its
    contract requires (on the rebuilt input streams), returns a flat ``SymmetricGroup``
    of exactly those inputs, each as many times as it is an input (ITL-1590), or a
    flat ``frozenset`` of exactly those inputs (a set collapses repeats). A binary operator with other than two edges (one stream
    given twice) cannot have its inputs restored and is refused too. Anything else (the call raises, a tuple, a nested group, an
    operator that is not available, an input not restored) is refused: when in doubt,
    refuse.

    Args:
        operator: The rebuilt operator, or ``None`` when it is not available.
        input_streams: The rebuilt input nodes.
        input_keys: The keys of its inputs, in edge order.
        label: The node's label, for the message.

    Raises:
        ValueError: If the operator is not positively known to be commutative.
    """
    from orcapod.core.operators.base import BinaryOperator

    # A binary operator given one stream twice has one edge in a legacy file (an edge
    # list cannot repeat an edge), so its two inputs cannot be restored (CodeRabbit on
    # PR 513): refused like an unknown order, never rebuilt with one input.
    one_input_of_two = isinstance(operator, BinaryOperator) and len(input_keys) != 2
    if len(set(input_keys)) < 2 and not one_input_of_two:
        return
    refusal = ValueError(
        f"The saved job's node {label!r} has several inputs, and the file does not say "
        "in which order: it was saved before Orcapod wrote each operator's inputs in "
        "argument order (ITL-1417), and the operator is not known to be commutative, "
        "so loading it could swap them. Build the job from its code and save it again."
    )
    if one_input_of_two:
        raise ValueError(
            f"The saved job's node {label!r} takes two inputs, and the file does not "
            "say in which order nor restore both: it was saved before Orcapod wrote "
            "each operator's inputs in argument order (ITL-1417), and it holds one edge "
            "for one stream given twice. Build the job from its code and save it again."
        )
    if operator is None or len(input_streams) != len(input_keys):
        raise refusal
    try:
        symmetry = operator.argument_symmetry(input_streams)
    except Exception as exc:
        raise refusal from exc
    inputs = Counter(id(stream) for stream in input_streams)
    if isinstance(symmetry, SymmetricGroup):
        # A SymmetricGroup counts every occurrence (ITL-1590): the same inputs with
        # another multiplicity are not these inputs.
        if Counter(id(member) for member in symmetry.members) != inputs:
            raise refusal
    elif isinstance(symmetry, frozenset):
        # A set collapses repeats: it can only name which inputs commute.
        members = cast("frozenset[Any]", symmetry)
        if {id(member) for member in members} != set(inputs):
            raise refusal
    else:
        raise refusal


def require_current_format(version: str, current: str) -> None:
    """Refuse a saved file whose format version is not the one this Orcapod writes.

    Args:
        version: The format version the file records.
        current: The format version this Orcapod writes and reads.

    Raises:
        ValueError: If ``version`` is not ``current``.
    """
    if version != current:
        raise ValueError(
            f"Unsupported format version {version!r}: the file was saved with format "
            f"{version!r}; this Orcapod reads only format {current}. Save the "
            "pipeline again with this version of Orcapod."
        )


# ---------------------------------------------------------------------------
# LoadStatus
# ---------------------------------------------------------------------------


class LoadStatus(Enum):
    """Status of a node after loading from a serialized pipeline."""

    FULL = "full"
    READ_ONLY = "read_only"
    CACHE_ONLY = "cache_only"
    UNAVAILABLE = "unavailable"


# ---------------------------------------------------------------------------
# DatabaseRegistry
# ---------------------------------------------------------------------------


class DatabaseRegistry:
    """Deduplicates database configs into a keyed registry at save time.

    Keys are deterministic: same config → same key, cross-session stable.
    Format: ``db_{sha256[:8]}`` with ``_2``, ``_3``... suffixes on collision.
    """

    def __init__(self) -> None:
        self._entries: dict[str, dict] = {}
        # Reverse map: canonical JSON string → assigned key, for O(1) re-registration
        self._reverse: dict[str, str] = {}

    def register(self, config: dict) -> str:
        """Register a database config and return its registry key.

        If the config is already registered (under any key), returns the existing key.
        On hash collision (different configs with same 8-char prefix), appends
        ``_2``, ``_3``... to the key.
        """
        canonical = _json.dumps(config, sort_keys=True, separators=(",", ":"))

        # O(1) lookup via reverse map
        if canonical in self._reverse:
            return self._reverse[canonical]

        # Not registered yet — find the right key
        base_key = self._make_key(config)
        if base_key not in self._entries:
            key = base_key
        else:
            i = 2
            while f"{base_key}_{i}" in self._entries:
                i += 1
            key = f"{base_key}_{i}"

        self._entries[key] = config
        self._reverse[canonical] = key
        return key

    def resolve(self, key: str) -> dict:
        """Return the config dict for a registry key."""
        return self._entries[key]

    def to_dict(self) -> dict[str, dict]:
        """Return the full registry for JSON serialization."""
        return dict(self._entries)

    @classmethod
    def from_dict(cls, data: dict[str, dict]) -> DatabaseRegistry:
        """Reconstruct a registry from the saved ``databases`` block."""
        registry = cls()
        registry._entries = dict(data)
        registry._reverse = {
            _json.dumps(cfg, sort_keys=True, separators=(",", ":")): key
            for key, cfg in data.items()
        }
        return registry

    @staticmethod
    def _make_key(config: dict) -> str:
        canonical = _json.dumps(config, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(canonical.encode()).hexdigest()[:8]
        return f"db_{digest}"


# ---------------------------------------------------------------------------
# Registries
# ---------------------------------------------------------------------------


def _build_database_registry() -> dict[str, type]:
    """Build the database type registry mapping type keys to classes.

    Returns:
        Dict mapping type key strings to database classes.
    """
    from orcapod.databases.delta_lake_databases import DeltaTableDatabase
    from orcapod.databases.in_memory_databases import InMemoryArrowDatabase
    from orcapod.databases.noop_database import NoOpArrowDatabase

    return {
        "delta_table": DeltaTableDatabase,
        "in_memory": InMemoryArrowDatabase,
        "noop": NoOpArrowDatabase,
    }


def _build_source_registry() -> dict[str, type]:
    """Build the source type registry mapping type keys to classes.

    Returns:
        Dict mapping type key strings to source classes.
    """
    from orcapod.core.sources.arrow_table_source import ArrowTableSource
    from orcapod.core.sources.cached_source import CachedSource
    from orcapod.core.sources.constant_source import Constant
    from orcapod.core.sources.csv_source import CSVSource
    from orcapod.core.sources.data_frame_source import DataFrameSource
    from orcapod.core.sources.delta_table_source import DeltaTableSource
    from orcapod.core.sources.derived_source import DerivedSource
    from orcapod.core.sources.dict_source import DictSource
    from orcapod.core.sources.list_source import ListSource
    from orcapod.core.sources.postgresql_table_source import PostgreSQLTableSource
    from orcapod.core.sources.spiraldb_table_source import SpiralDBTableSource
    from orcapod.core.sources.sqlite_table_source import SQLiteTableSource

    return {
        CSVSource.SOURCE_KIND: CSVSource,
        DeltaTableSource.SOURCE_KIND: DeltaTableSource,
        DictSource.SOURCE_KIND: DictSource,
        ListSource.SOURCE_KIND: ListSource,
        DataFrameSource.SOURCE_KIND: DataFrameSource,
        ArrowTableSource.SOURCE_KIND: ArrowTableSource,
        CachedSource.SOURCE_KIND: CachedSource,
        Constant.SOURCE_KIND: Constant,
        DerivedSource.SOURCE_KIND: DerivedSource,
        SpiralDBTableSource.SOURCE_KIND: SpiralDBTableSource,
        SQLiteTableSource.SOURCE_KIND: SQLiteTableSource,
        PostgreSQLTableSource.SOURCE_KIND: PostgreSQLTableSource,
    }


def _build_operator_registry() -> dict[str, type]:
    """Build the operator type registry mapping class names to classes.

    Returns:
        Dict mapping class name strings to operator classes.
    """
    from orcapod.core.operators import (
        AddTags,
        Batch,
        DropColumns,
        DropDataColumns,
        DropNulls,
        DropTagColumns,
        Explode,
        Filter,
        GroupBy,
        Join,
        MapColumns,
        MapData,
        MapTags,
        MergeJoin,
        PolarsFilter,
        Rejoin,
        SelectColumns,
        SelectDataColumns,
        SelectTagColumns,
        SemiJoin,
        TagBy,
    )

    return {
        "Join": Join,
        "Rejoin": Rejoin,
        "MergeJoin": MergeJoin,
        "SemiJoin": SemiJoin,
        "Batch": Batch,
        Explode.__name__: Explode,
        "GroupBy": GroupBy,
        "SelectTagColumns": SelectTagColumns,
        "DropTagColumns": DropTagColumns,
        "SelectDataColumns": SelectDataColumns,
        "DropDataColumns": DropDataColumns,
        "SelectColumns": SelectColumns,
        "DropColumns": DropColumns,
        "MapTags": MapTags,
        "MapData": MapData,
        "MapColumns": MapColumns,
        "PolarsFilter": PolarsFilter,
        "Filter": Filter,
        "DropNulls": DropNulls,
        "TagBy": TagBy,
        "AddTags": AddTags,
    }


def _build_data_function_registry() -> dict[str, type]:
    """Build the data function type registry mapping type IDs to classes.

    Returns:
        Dict mapping type ID strings to data function classes.
    """
    from orcapod.core.data_function import PYTHON_FUNCTION, PythonDataFunction

    return {
        PYTHON_FUNCTION.type_id: PythonDataFunction,
    }


# Registries populated at module load time.
# Each registry maps a type key (or class name) to the corresponding class.
DATABASE_REGISTRY: dict[str, type] = _build_database_registry()
SOURCE_REGISTRY: dict[str, type] = _build_source_registry()
OPERATOR_REGISTRY: dict[str, type] = _build_operator_registry()
DATA_FUNCTION_REGISTRY: dict[str, type] = _build_data_function_registry()


_Observer: TypeAlias = "StatusObserver | LoggingObserver | CompositeObserver"
_observer_registry: dict[str, type[_Observer]] | None = None


def _get_observer_registry() -> dict[str, type[_Observer]]:
    global _observer_registry
    if _observer_registry is None:
        from orcapod.pipeline.composite_observer import CompositeObserver
        from orcapod.pipeline.logging_observer import LoggingObserver
        from orcapod.pipeline.status_observer import StatusObserver

        _observer_registry = {
            "status": StatusObserver,
            "logging": LoggingObserver,
            "composite": CompositeObserver,
        }
    return _observer_registry


def resolve_observer_from_config(config: dict, db_registry: dict | None = None) -> Any:
    """Reconstruct an observer from its config dict.

    Args:
        config: Observer config dict with ``"type"`` key.
        db_registry: Optional plain dict mapping database registry keys to
            configs (the output of ``DatabaseRegistry.to_dict()``).

    Returns:
        Reconstructed observer instance.

    Raises:
        ValueError: If observer type is unknown.
    """
    return _prepare_observer_from_config(
        cast("dict[str, object]", config),
        cast("dict[str, object] | None", db_registry),
    )()


def _prepare_observer_from_config(
    config: dict[str, object], db_registry: dict[str, object] | None
) -> Callable[[], _Observer]:
    """Resolve and check a config before constructing any observers."""
    from orcapod.pipeline._observer_database import require_observer_database
    from orcapod.pipeline.composite_observer import CompositeObserver

    registry = _get_observer_registry()
    obs_type = cast(str, config.get("type"))
    if obs_type not in registry:
        raise ValueError(
            f"Unknown observer type: {obs_type!r}. "
            f"Known types: {sorted(registry.keys())}"
        )
    observer_class = registry[obs_type]
    if issubclass(observer_class, CompositeObserver):
        children = prepare_composite_observers(config, db_registry)
        return lambda: observer_class(*(build() for build in children))

    db_config = cast("dict[str, object]", config["database"])
    database = cast(
        "ArrowDatabaseProtocol",
        resolve_database_from_config(db_config, db_registry=db_registry),
    )
    require_observer_database(database)
    return partial(observer_class, database)


def prepare_composite_observers(
    config: dict[str, object], db_registry: dict[str, object] | None
) -> list[Callable[[], _Observer]]:
    """Resolve every child before any logging observer installs capture."""
    children = cast("list[dict[str, object]]", config["observers"])
    return [_prepare_observer_from_config(child, db_registry) for child in children]


def _ensure_registries() -> None:
    """Ensure registries are populated.

    The registries are built at module import time, so this is a no-op in
    normal use.  It exists as a hook for tests or code that calls
    ``register_*`` helpers before the first resolver call.
    """
    # Registries are already populated at module load; nothing to do.


# ---------------------------------------------------------------------------
# Resolver helpers
# ---------------------------------------------------------------------------


def resolve_database_from_config(
    config: dict[str, Any],
    db_registry: dict[str, Any] | None = None,
    *,
    create_base_path: bool = True,
) -> Any:
    """Reconstruct a database instance from a config dict.

    Args:
        config: Dict with at least a ``"type"`` key matching a registered
            database type, or ``"type": "scoped"`` for a scoped database
            reference.
        db_registry: Optional plain dict mapping ``"db_<key>"`` → config dict
            (the output of ``DatabaseRegistry.to_dict()``).  Required when
            ``config["type"] == "scoped"``; ignored otherwise.
        create_base_path: Create a missing local Delta storage root.

    Returns:
        A new database instance constructed from the config.

    Raises:
        ValueError: If the ``"type"`` key is missing or unknown, or if
            ``config["type"] == "scoped"`` and no db_registry is provided.
    """
    _ensure_registries()
    db_type = config.get("type")
    if db_type == "scoped":
        if db_registry is None:
            raise ValueError("db_registry required to resolve scoped database config")
        ref = config["ref"]
        if ref not in db_registry:
            raise ValueError(
                f"Registry key {ref!r} not found; available keys: {sorted(db_registry.keys())}"
            )
        root_config = db_registry[ref]
        root_db = resolve_database_from_config(
            root_config, create_base_path=create_base_path
        )
        return root_db.at(*config["path"])
    if db_type not in DATABASE_REGISTRY:
        raise ValueError(
            f"Unknown database type. Known types: {sorted(DATABASE_REGISTRY.keys())}"
        )
    if db_type == "in_memory":
        logger.warning(
            "Loading pipeline with in-memory database. Cached data from the "
            "original run is not available — nodes will have UNAVAILABLE status."
        )
    cls = DATABASE_REGISTRY[db_type]
    if db_type == "delta_table" and not create_base_path:
        return cls.from_config(config, create_base_path=False)
    return cls.from_config(config)


#: The kinds of connector a message may name.
_CONNECTOR_KINDS = ("sqlite", "postgresql", "spiraldb_keyed")


def saved_database_kind(config: Any) -> str:
    """The kind of a saved database configuration, for a message: never the saved text.

    Args:
        config: A saved database configuration.

    Returns:
        A key of ``DATABASE_REGISTRY``, or ``"unknown database kind"``.
    """
    if isinstance(config, dict):
        kind = cast("dict[str, Any]", config).get("type")
        for known in DATABASE_REGISTRY:
            if kind == known:
                return known
    return "unknown database kind"


def saved_source_kind(config: Any) -> str:
    """The kind of a saved source configuration, for a message: never the saved text.

    Args:
        config: A saved source configuration.

    Returns:
        The ``SOURCE_KIND`` of one of Orcapod's sources, or ``"unknown source kind"``.
    """
    from orcapod.core.sources.db_table_source import DBTableSource
    from orcapod.core.sources.polling_source import PollingSource

    if isinstance(config, dict):
        kind = cast("dict[str, Any]", config).get("source_type")
        for known in (
            *SOURCE_REGISTRY,
            # Written by a save, rebuilt by no load.
            DBTableSource.SOURCE_KIND,
            PollingSource.SOURCE_KIND,
        ):
            if kind == known:
                return known
    return "unknown source kind"


class SavedCredentialError(ValueError):
    """A saved source configuration embeds a connection credential.

    A reader view never connects with a credential the publisher saved; the reader
    supplies credentials from their own environment or provider.
    """


SAVED_CREDENTIAL_REASON = (
    "the saved source configuration embeds a connection credential, which a reader "
    "view never uses; supply credentials from your own environment or provider "
    "(for PostgreSQL, PGPASSWORD, a password file or a service file; for Delta "
    "storage, your environment's storage credentials)"
)


# Saved source config keys whose mapping is keyed by column names: their entries
# are names and values, never a connection config.
_COLUMN_NAME_MAPPINGS = frozenset({"tags_as_data", "where"})


def refuse_saved_credentials(config: Any) -> None:
    """Refuse a saved source config that carries a connection credential.

    At any depth, the `dsn` of a PostgreSQL connection config (a PostgreSQL
    table source's own, or a PostgreSQL connector's) is checked with
    ``dsn_may_hold_secret``, and the `storage_options` of a Delta database
    config (a cached source's cache database) for a credential option the Delta
    save policy omits, before anything connects. Only those configs are read:
    a key of the same name elsewhere (a column named `dsn` in a saved schema) is
    data, and so is every entry of a mapping keyed by column names (a derived
    source's ``tags_as_data``, a restriction's ``where``). Credential-free storage
    options, such as a region, are kept.

    Args:
        config: A saved source config, or any value nested in one.

    Raises:
        SavedCredentialError: If a connection string holds, or may hold, a secret.
    """
    from orcapod.core.sources.postgresql_table_source import PostgreSQLTableSource
    from orcapod.databases.delta_lake_databases import storage_options_hold_secret
    from orcapod.databases.postgresql_connector import dsn_may_hold_secret

    if isinstance(config, dict):
        entries = cast("dict[str, Any]", config)
        postgresql = (
            entries.get("source_type") == PostgreSQLTableSource.SOURCE_KIND
            or entries.get("connector_type") == "postgresql"
        )
        dsn = entries.get("dsn")
        if postgresql and isinstance(dsn, str) and dsn_may_hold_secret(dsn):
            raise SavedCredentialError(SAVED_CREDENTIAL_REASON)
        if entries.get("type") == "delta_table" and storage_options_hold_secret(
            entries.get("storage_options")
        ):
            raise SavedCredentialError(SAVED_CREDENTIAL_REASON)
        for key, value in entries.items():
            if key not in _COLUMN_NAME_MAPPINGS:
                refuse_saved_credentials(value)
    elif isinstance(config, list):
        for value in cast("list[Any]", config):
            refuse_saved_credentials(value)


def source_rebuild_failure_reason(
    config: dict[str, Any], failure: Exception | None
) -> str:
    """Explain a failed source rebuild without exposing paths or exception text."""
    from orcapod.core.sources.derived_source import DerivedSource
    from orcapod.errors import SpiralDBSignInError

    if isinstance(failure, SavedCredentialError):
        return SAVED_CREDENTIAL_REASON
    if isinstance(failure, FileNotFoundError):
        return "the source file is missing"
    if isinstance(failure, SpiralDBSignInError):
        return "the reader must sign in to SpiralDB"
    if isinstance(failure, PermissionError):
        return "the reader lacks access to the source"
    if isinstance(failure, ReservedColumnNameError):
        return "the source has a reserved column name"
    while config.get("source_type") == DerivedSource.SOURCE_KIND:
        origin = config.get("origin")
        if origin is None and isinstance(failure, NotImplementedError):
            return "a derived source over a job node cannot be rebuilt from its saved configuration"
        if not isinstance(origin, dict):
            break
        config = origin
    kind = saved_source_kind(config)
    if kind in {"dict", "list", "arrow_table", "data_frame"}:
        return "in-memory source rows are omitted from the saved job"
    if isinstance(failure, ImportError) or kind == "unknown source kind":
        return "the source implementation or a required dependency is unavailable"
    return "the source could not be rebuilt from its saved configuration"


_SAVED_SOURCE_DISPLAY_NAMES = {
    "cached": "CachedSource",
    "constant": "Constant",
    "csv": "CSVSource",
    "delta_table": "DeltaTableSource",
    "derived": "DerivedSource",
    "postgresql_table": "PostgreSQLTableSource",
    "spiraldb_table": "SpiralDBTableSource",
    "sqlite_table": "SQLiteTableSource",
}


def saved_source_display_class(config: dict[str, Any]) -> str:
    """Name a reconstructible source from its saved kind, without inspecting its class."""
    kind = config.get("source_type")
    if not isinstance(kind, str) or kind in {
        "dict",
        "list",
        "arrow_table",
        "data_frame",
    }:
        return ""
    if kind == "derived" and not isinstance(config.get("stored_node"), dict):
        origin = config.get("origin")
        if not isinstance(origin, dict) or not saved_source_display_class(origin):
            return ""
    return (
        _SAVED_SOURCE_DISPLAY_NAMES.get(kind, kind) if kind in SOURCE_REGISTRY else ""
    )


def saved_connector_kind(config: Any) -> str | None:
    """The kind of connector a saved database configuration is over, or ``None``.

    A connector is not rebuilt from a saved file: the user supplies it at load
    (developer, 2026-11-22, ITL-1391). Never the saved text.

    Args:
        config: A saved database configuration, or ``None``.

    Returns:
        ``"sqlite"``, ``"postgresql"`` or ``"spiraldb_keyed"`` for a known connector,
        ``"unknown connector kind"`` for any other connector, or ``None`` for a database
        that is not over a connector.
    """
    from orcapod.databases.connector_arrow_database import CONNECTOR_DATABASE_TYPE

    if not isinstance(config, dict):
        return None
    saved = cast("dict[str, Any]", config)
    if saved.get("type") != CONNECTOR_DATABASE_TYPE:
        return None
    connector = saved.get("connector")
    if isinstance(connector, dict):
        kind = cast("dict[str, Any]", connector).get("connector_type")
        for known in _CONNECTOR_KINDS:
            if kind == known:
                return known
    return "unknown connector kind"


def reuse_repository_database(
    config: Any, repository: ArrowDatabaseProtocol
) -> ArrowDatabaseProtocol | None:
    """Return the repository database if the saved keyed SpiralDB scope matches."""
    from orcapod.databases.connector_arrow_database import ConnectorArrowDatabase
    from orcapod.databases.extension_aware_database import unwrap_database_views
    from orcapod.databases.spiraldb_keyed.connector import SpiralDBKeyedConnector

    if saved_connector_kind(config) != "spiraldb_keyed":
        return None
    database = unwrap_database_views(repository)
    if not isinstance(database, ConnectorArrowDatabase):
        return None
    connector = database._connector  # pyright: ignore[reportPrivateUsage]  # inspect the live connector without a read
    if type(connector) is not SpiralDBKeyedConnector:
        return None

    saved = cast("dict[str, Any]", config["connector"])
    saved_overrides: object = saved.get("overrides")
    if saved_overrides is not None and not isinstance(saved_overrides, dict):
        return None
    saved_endpoint = (
        None if saved_overrides is None else saved_overrides.get("server.url")
    )

    live_config = database.to_config()
    live = cast("dict[str, Any]", live_config["connector"])
    live_endpoint = (live["overrides"] or {}).get("server.url")
    if (
        saved.get("project_id") == live["project_id"]
        and saved.get("dataset") == live["dataset"]
        and config.get("base_path") == live_config["base_path"]
        and saved.get("writable", False) is live.get("writable", False)
        and saved_endpoint == live_endpoint
    ):
        return repository
    return None


def spiraldb_saved_config_refusal(config: Any) -> str | None:
    """Why a saved SpiralDB connector configuration is not read, or ``None``.

    ``PipelineJob.load`` checks this before asking for a missing connector. It
    refuses the retired ``spiraldb`` type, configurations with a ``store`` key,
    and a ``writable`` value that is not a boolean.

    Args:
        config: The saved database configuration.

    Returns:
        The reason, or ``None`` when the configuration is not a SpiralDB connector's or
        is one this version reads.
    """
    from orcapod.databases.connector_arrow_database import CONNECTOR_DATABASE_TYPE
    from orcapod.databases.spiraldb_keyed.connector import STORE_KEY_REFUSAL

    if not isinstance(config, dict):
        return None
    database = cast("dict[str, Any]", config)
    connector = database.get("connector")
    if database.get("type") != CONNECTOR_DATABASE_TYPE or not isinstance(
        connector, dict
    ):
        return None
    saved = cast("dict[str, Any]", connector)
    kind = saved.get("connector_type")
    if kind == "spiraldb":
        return (
            "saved connector_type 'spiraldb' is unsupported; use 'spiraldb_keyed' "
            "with SpiralDBKeyedConnector"
        )
    if kind != "spiraldb_keyed":
        return None
    if "store" in saved:
        return STORE_KEY_REFUSAL
    writable = saved.get("writable", False)
    if not isinstance(writable, bool):
        return (
            f"the saved SpiralDB connector's 'writable' is {writable!r}; it must be "
            "true or false (writable=True makes a writable SpiralDB database: "
            "SpiralDBKeyedConnector(..., writable=True), saved as 'writable': true)"
        )
    return None


def spiraldb_writable_mismatch(config: Any, given: Any) -> str | None:
    """Why a database given at load cannot stand for a saved SpiralDB one, or ``None``.

    A job saved on a writable SpiralDB database (``SpiralDBKeyedConnector(...,
    writable=True)``, ITL-1844) is loaded with a writable connector, and one saved on a
    plain SpiralDB connector with a plain one: the two read different tables. The
    project and dataset are not compared (a job may be pointed at a copy). A saved
    configuration this version does not read (``spiraldb_saved_config_refusal``) is
    refused whatever is given.

    Args:
        config: The saved database configuration.
        given: The database given to ``PipelineJob.load``, wrapped in library views
            (``ExtensionAwareDatabase``) or not.

    Returns:
        The reason, or ``None`` when they agree or either is not a SpiralDB database.
    """
    from orcapod.databases.connector_arrow_database import ConnectorArrowDatabase
    from orcapod.databases.extension_aware_database import unwrap_database_views
    from orcapod.databases.spiraldb_keyed.connector import SpiralDBKeyedConnector

    if (refusal := spiraldb_saved_config_refusal(config)) is not None:
        return refusal
    if saved_connector_kind(config) != "spiraldb_keyed":
        return None
    saved = cast("dict[str, Any]", cast("dict[str, Any]", config)["connector"])
    given = unwrap_database_views(given)  # a library view over the connector database
    if not isinstance(given, ConnectorArrowDatabase):
        return None
    connector = given._connector  # pyright: ignore[reportPrivateUsage]  # which connector the given database is over
    if not isinstance(connector, SpiralDBKeyedConnector):
        return None
    saved_writable = saved.get("writable", False) is True
    given_writable = connector._writable  # pyright: ignore[reportPrivateUsage]  # whether it opens the dataset as a writable database
    if saved_writable == given_writable:
        return None
    if saved_writable:
        return (
            "the job was saved on a writable SpiralDB database: pass a writable "
            "connector, SpiralDBKeyedConnector(..., writable=True)"
        )
    return (
        "the job was saved on a plain SpiralDB connector: pass one without "
        "writable=True"
    )


def _warn_unknown_resave_block(block: str) -> None:
    """Name the retained block without logging its type or values."""
    logger.warning("Saving unknown %s block unchanged. It may hold credentials.", block)


def _owned_config_for_resave(
    config: dict[str, Any], owner: type | None, block: str
) -> dict[str, Any]:
    """Apply the owning class's policy or warn when no owner is available."""
    if owner is None:
        _warn_unknown_resave_block(block)
        return config
    redact = getattr(owner, "config_for_resave", None)
    return config if redact is None else redact(config)


def connector_owner_config_for_resave(config: dict[str, Any]) -> dict[str, Any]:
    """Apply the connector's save policy to the block embedded by a wrapper."""
    from orcapod.databases.postgresql_connector import PostgreSQLConnector

    connector = config.get("connector")
    if not isinstance(connector, dict):
        return config
    connector = cast("dict[str, Any]", connector)
    kind = connector.get("connector_type")
    if kind == "postgresql":
        return {**config, "connector": PostgreSQLConnector.config_for_resave(connector)}
    if kind not in _CONNECTOR_KINDS:
        _warn_unknown_resave_block("connector")
    return config


def database_config_for_resave(config: dict[str, Any], *, block: str) -> dict[str, Any]:
    """Apply the database's save policy to a retained legacy config."""
    from orcapod.databases.connector_arrow_database import (
        CONNECTOR_DATABASE_TYPE,
        ConnectorArrowDatabase,
    )

    kind = config.get("type")
    if kind == "scoped":
        return config  # A registry reference and path, with no storage settings.
    owner = DATABASE_REGISTRY.get(kind) if isinstance(kind, str) else None
    if owner is None and kind == CONNECTOR_DATABASE_TYPE:
        # The connector is supplied by the caller rather than reconstructed.
        owner = ConnectorArrowDatabase
    return _owned_config_for_resave(config, owner, block)


def source_config_for_resave(config: dict[str, Any], *, block: str) -> dict[str, Any]:
    """Apply the source's save policy to a retained legacy config."""
    from orcapod.core.sources.db_table_source import DBTableSource
    from orcapod.core.sources.polling_source import PollingSource

    kind = config.get("source_type")
    owner = SOURCE_REGISTRY.get(kind) if isinstance(kind, str) else None
    if owner is None:
        # These built-in source classes can save but cannot be rebuilt.
        if kind == DBTableSource.SOURCE_KIND:
            owner = DBTableSource
        elif kind == PollingSource.SOURCE_KIND:
            owner = PollingSource
    return _owned_config_for_resave(config, owner, block)


def resolve_operator_from_config(config: dict[str, Any]) -> Any:
    """Reconstruct an operator instance from a config dict.

    Args:
        config: Dict with at least a ``"class_name"`` key matching a registered
            operator class.

    Returns:
        A new operator instance constructed from the config.

    Raises:
        ValueError: If the ``"class_name"`` key is missing or unknown.
    """
    _ensure_registries()
    class_name = config.get("class_name")
    if class_name not in OPERATOR_REGISTRY:
        raise ValueError(
            f"Unknown operator: {class_name!r}. "
            f"Known operators: {sorted(OPERATOR_REGISTRY.keys())}"
        )
    cls = OPERATOR_REGISTRY[class_name]
    return cls.from_config(config)


def saved_function_name(descriptor: dict[str, Any]) -> str:
    """Return the qualified callable name recorded for a function node."""
    config = descriptor.get("function_config", {}).get("data_function", {})
    details = config.get("config", config)
    if "function_name" in details and (module := details.get("module_path")):
        if callable_name := details.get("callable_name"):
            return f"{module}.{callable_name}"
    uri = descriptor.get("node_uri") or ("<unknown>",)
    return uri[0]


def resolve_saved_function_pod(descriptor: dict[str, Any]) -> FunctionPodProtocol:
    """Rebuild the function pod using its saved configuration and imported callable."""
    from orcapod.contexts import resolve_saved_context
    from orcapod.core.function_pod import FallThroughPod, FunctionPod

    if not (config := descriptor.get("function_config")):
        raise ValueError("no function configuration was saved")
    data_context = resolve_saved_context(descriptor.get("data_context_key"))
    if FALL_THROUGH_TAGS_KEY in config:
        return FallThroughPod.from_config(config, data_context=data_context)
    return FunctionPod.from_config(config, data_context=data_context)


def serialize_function_annotation(annotation: object) -> dict[str, Any]:
    """Save a Python schema override without widening it to its Arrow storage type."""
    if annotation is type(None):
        return {"kind": "none_type"}
    if annotation is Ellipsis:
        return {"kind": "ellipsis"}
    if isinstance(annotation, type):
        return {
            "kind": "type",
            "module": canonical_module_name(annotation),
            "qualname": annotation.__qualname__,
        }

    origin = typing.get_origin(annotation)
    args = typing.get_args(annotation)
    if origin is typing.Literal:
        return {"kind": "literal", "values": repr(args)}
    if origin is types.UnionType or origin is typing.Union:
        return {
            "kind": "union",
            "args": [serialize_function_annotation(arg) for arg in args],
        }
    if isinstance(origin, type):
        return {
            "kind": "generic",
            "origin": serialize_function_annotation(origin),
            "alias": getattr(annotation, "_name", None),
            "args": [serialize_function_annotation(arg) for arg in args],
        }
    return {"kind": "unavailable", "annotation": str(annotation)}


def restore_function_annotation(config: dict[str, Any]) -> Any:
    """Restore a declared type from its saved Python schema override."""
    kind = config["kind"]
    if kind == "none_type":
        return type(None)
    if kind == "ellipsis":
        return Ellipsis
    if kind == "type":
        resolved = attrgetter(config["qualname"])(
            importlib.import_module(config["module"])
        )
        if isinstance(resolved, type):
            return resolved
        raise TypeError(f"The saved schema type {config['qualname']!r} is not a type.")
    if kind == "literal":
        return typing.Literal[ast.literal_eval(config["values"])]
    if kind == "union":
        return typing.Union[
            tuple(restore_function_annotation(arg) for arg in config["args"])
        ]
    if kind == "generic":
        origin = restore_function_annotation(config["origin"])
        args = tuple(restore_function_annotation(arg) for arg in config["args"])
        if name := config.get("alias"):
            alias = getattr(typing, name)
            if typing.get_origin(alias) is origin:
                return alias[args]
        return types.GenericAlias(origin, args)
    raise ValueError(f"Cannot restore saved schema type {config.get('annotation')!r}.")


def resolve_data_function_from_config(
    config: dict[str, Any],
    *,
    fallback_to_proxy: bool = False,
    data_context: DataContext | None = None,
) -> Any:
    """Reconstruct a data function from a config dict.

    Args:
        config: Dict with at least a ``"data_function_type_id"`` key matching
            a registered data function type.
        fallback_to_proxy: If ``True`` and reconstruction fails (unknown type,
            ``ImportError``, ``AttributeError``, etc.), return a
            ``DataFunctionProxy`` instead of raising.
        data_context: The saved context for a Python data function.

    Returns:
        A new data function instance constructed from the config, or a
        ``DataFunctionProxy`` if reconstruction fails and
        *fallback_to_proxy* is ``True``.

    Raises:
        ValueError: If the type ID is missing or unknown and
            *fallback_to_proxy* is ``False``.
    """
    from orcapod.core.data_function import PythonDataFunction

    _ensure_registries()
    type_id = config.get("data_function_type_id")
    if type_id not in DATA_FUNCTION_REGISTRY:
        if fallback_to_proxy:
            from orcapod.core.data_function_proxy import DataFunctionProxy

            return DataFunctionProxy.from_config(config)
        raise ValueError(
            f"Unknown data function type: {type_id!r}. "
            f"Known types: {sorted(DATA_FUNCTION_REGISTRY.keys())}"
        )
    cls = DATA_FUNCTION_REGISTRY[type_id]
    try:
        if cls is PythonDataFunction:
            return cls.from_config(config, data_context=data_context)
        return cls.from_config(config)
    except (ImportError, ModuleNotFoundError, AttributeError) as exc:
        if fallback_to_proxy:
            logger.warning(
                "Could not reconstruct data function from config (%s); "
                "returning DataFunctionProxy.",
                exc,
            )
            from orcapod.core.data_function_proxy import DataFunctionProxy

            return DataFunctionProxy.from_config(config)
        raise


def resolve_source_from_config(
    config: dict[str, Any],
    *,
    fallback_to_proxy: bool = False,
    db_registry: DatabaseRegistryProtocol | None = None,
    node_descriptor: dict[str, Any] | None = None,
) -> Any:
    """Reconstruct a source instance from a config dict.

    Args:
        config: Dict with at least a ``"source_type"`` key matching a registered
            source type.
        fallback_to_proxy: If ``True`` and reconstruction fails, return a
            ``SourceProxy`` preserving identity hashes and schemas.
            Identity fields (``content_hash``, ``pipeline_hash``, and
            ``output_schema``) are taken from *node_descriptor* when provided,
            or from *config* when available (e.g. inner sources embedded inside
            a ``CachedSource`` always include identity via ``_identity_config()``).
        db_registry: Optional registry forwarded to ``from_config`` for all
            source types.  Sources that do not embed database references ignore
            it; ``CachedSource`` uses it to resolve its cache database key.
        node_descriptor: Optional node descriptor dict (new save format) containing
            identity fields used when creating a ``SourceProxy`` fallback.
            If omitted, identity is inferred from *config* where possible.

    Returns:
        A new source instance constructed from the config, or a ``SourceProxy``
        if reconstruction fails and *fallback_to_proxy* is ``True``.

    Raises:
        ValueError: If the source type is missing or unknown.
        Exception: Re-raised from ``from_config`` when *fallback_to_proxy* is
            ``False`` and reconstruction fails.
    """
    _ensure_registries()
    source_type = config.get("source_type")
    if source_type not in SOURCE_REGISTRY:
        if fallback_to_proxy:
            return _source_proxy_from_config(config, node_descriptor=node_descriptor)
        raise ValueError(
            f"Unknown source type: {source_type!r}. "
            f"Known types: {sorted(SOURCE_REGISTRY.keys())}"
        )
    cls = SOURCE_REGISTRY[source_type]
    try:
        # All sources accept db_registry — always forward it.
        # Sources that don't embed database references simply ignore it.
        return cls.from_config(config, db_registry=db_registry)
    except (ReservedColumnNameError, Warning):
        # A warning turned into an error (a ProvisionalHashWarning under an error
        # filter) propagates; it is not a source that could not be rebuilt (ITL-1331).
        raise
    except Exception:
        if fallback_to_proxy:
            logger.warning(
                "Could not reconstruct %s source; returning SourceProxy.",
                source_type,
            )
            return _source_proxy_from_config(config, node_descriptor=node_descriptor)
        raise


def saved_source_id(config: dict[str, Any]) -> str:
    """Rebuild the source id a saved source config names (ITL-1425).

    A config holds the kind (``source_type``), the implementation version
    (``source_version``) and the name (``source_name``) apart; the id is rebuilt from
    them by ``source_ids.build_source_id``, never parsed out of one string. A config
    that does not name its source (a plain derived source, whose default name is
    recomputed from its origin) gives the full id saved among its identity fields
    (``full_source_id``, written by ``RootSource._identity_config``), checked by the
    one parser; one without that either gives ``"unknown"``.

    Args:
        config: A saved source config.

    Returns:
        The source id, or ``"unknown"``.
    """
    from orcapod.core.sources.source_ids import build_source_id, parse_source_id

    kind = config.get("source_type")
    version = config.get("source_version")
    name = config.get("source_name")
    if kind is not None and version is not None and name is not None:
        return build_source_id(kind, version, name)
    full_id = config.get("full_source_id")
    if isinstance(full_id, str):
        _ = parse_source_id(full_id)
        return full_id
    return "unknown"


def _saved_source_identity_config(config: dict[str, Any]) -> dict[str, Any]:
    """Unwrap caches to the saved recipe that owns the source identity."""
    inner = config.get("inner_source")
    while config.get("source_type") == "cached" and isinstance(inner, dict):
        config = cast("dict[str, Any]", inner)
        inner = config.get("inner_source")
    return config


def saved_source_identifiers(config: dict[str, Any]) -> set[tuple[str, str]]:
    """Read the source ID and content hash available without rebuilding a source."""
    config = _saved_source_identity_config(config)
    identifiers: set[tuple[str, str]] = set()
    source_id = saved_source_id(config)
    if source_id != "unknown":
        identifiers.add(("source_id", source_id))
    content_hash = config.get("content_hash")
    if isinstance(content_hash, str):
        identifiers.add(("content_hash", content_hash))
    return identifiers


def saved_source_key_columns(config: dict[str, Any]) -> tuple[str, ...] | None:
    """Return the keys known from a saved recipe, without opening its storage."""
    from orcapod.core.sources.stream_builder import normalize_record_id_columns

    config = _saved_source_identity_config(config)
    if "record_id_columns" not in config:
        return None
    keys = normalize_record_id_columns(config["record_id_columns"])
    if keys is None and config.get("source_type") in {
        "arrow_table",
        "csv",
        "delta_table",
        "derived",
    }:
        return ()
    return keys


def _source_proxy_from_config(
    config: dict[str, Any],
    node_descriptor: dict[str, Any] | None = None,
) -> Any:
    """Create a SourceProxy from identity fields.

    Identity fields are read from ``node_descriptor`` when provided (new
    format for top-level pipeline nodes).  When ``node_descriptor`` is
    ``None``, identity is read directly from ``config`` — this supports
    inner sources (e.g. the wrapped source inside a ``CachedSource``) which
    always embed identity via ``_identity_config()``.

    Args:
        config: Source config dict.  Always consulted for ``source_type``
            and ``source_id``; also used for identity fields when
            ``node_descriptor`` is ``None``.
        node_descriptor: Node descriptor dict (new format) containing
            ``content_hash``, ``pipeline_hash``, and ``output_schema``.
            When provided, identity fields are taken from here rather than
            from ``config``.

    Returns:
        A ``SourceProxy`` preserving the original source's identity.

    Raises:
        ValueError: If required identity fields are not available from
            either ``node_descriptor`` or ``config``.
    """
    from orcapod.core.sources.source_proxy import SourceProxy
    from orcapod.types import Schema

    inner_config = config.get("inner_source")
    if (
        node_descriptor is None
        and not config.get("content_hash")
        and config.get("source_type") == "cached"
        and isinstance(inner_config, dict)
    ):
        # A cache has its wrapped source's identity (id, hashes, schemas), and its own
        # config holds none: the proxy stands in with the wrapped source's, so a cache
        # nested in another cache that cannot be rebuilt keeps its source id and the
        # outer cache still reads its rows (ITL-1425).
        return _source_proxy_from_config(cast("dict[str, Any]", inner_config))

    if node_descriptor is not None:
        # New format: top-level node descriptor carries identity
        content_hash = node_descriptor.get("content_hash")
        pipeline_hash_val = node_descriptor.get("pipeline_hash")
        output_schema = node_descriptor.get("output_schema", {})
        tag_schema_dict = output_schema.get("tag", {})
        data_schema_dict = output_schema.get("data", {})
        saved_nullable = output_schema.get("nullable")
    else:
        # Inner sources (e.g. inside CachedSource) embed identity via _identity_config()
        content_hash = config.get("content_hash")
        pipeline_hash_val = config.get("pipeline_hash")
        tag_schema_dict = config.get("tag_schema", {})
        data_schema_dict = config.get("data_schema", {})
        saved_nullable = config.get("nullable")

    require_names_not_system((*tag_schema_dict, *data_schema_dict))

    if not content_hash or not pipeline_hash_val:
        raise ValueError(
            "Cannot create SourceProxy: missing identity fields. "
            "For top-level pipeline nodes, pass node_descriptor with "
            "content_hash, pipeline_hash, and output_schema. "
            "For inner sources, ensure the source config includes "
            "_identity_config() fields."
        )

    source_type = config.get("source_type")
    expected_class_name: str | None = None
    if source_type and source_type in SOURCE_REGISTRY:
        expected_class_name = SOURCE_REGISTRY[source_type].__name__

    # A config without the nullability record (written before ITL-1043) is lossy.
    tag_schema = Schema(
        deserialize_schema(
            tag_schema_dict,
            nullable=None if saved_nullable is None else saved_nullable["tag"],
        )
    )
    data_schema = Schema(
        deserialize_schema(
            data_schema_dict,
            nullable=None if saved_nullable is None else saved_nullable["data"],
        )
    )

    return SourceProxy(
        source_id=saved_source_id(config),
        content_hash_str=content_hash,
        pipeline_hash_str=pipeline_hash_val,
        tag_schema=tag_schema,
        data_schema=data_schema,
        expected_class_name=expected_class_name,
        source_config=config,
    )


# ---------------------------------------------------------------------------
# Registration helpers (extensibility)
# ---------------------------------------------------------------------------


def register_database(type_key: str, cls: type) -> None:
    """Register a custom database implementation for deserialization.

    Args:
        type_key: The string key to use in serialized configs.
        cls: The database class to register.
    """
    _ensure_registries()
    DATABASE_REGISTRY[type_key] = cls


def register_source(type_key: str, cls: type) -> None:
    """Register a custom source implementation for deserialization.

    Args:
        type_key: The string key to use in serialized configs.
        cls: The source class to register.
    """
    _ensure_registries()
    SOURCE_REGISTRY[type_key] = cls


def register_operator(class_name: str, cls: type) -> None:
    """Register a custom operator implementation for deserialization.

    Args:
        class_name: The class name string to use in serialized configs.
        cls: The operator class to register.
    """
    _ensure_registries()
    OPERATOR_REGISTRY[class_name] = cls


def register_data_function(type_id: str, cls: type) -> None:
    """Register a custom data function implementation for deserialization.

    Args:
        type_id: The type ID string to use in serialized configs.
        cls: The data function class to register.
    """
    _ensure_registries()
    DATA_FUNCTION_REGISTRY[type_id] = cls


# ---------------------------------------------------------------------------
# Schema serialization helpers
# ---------------------------------------------------------------------------


class SavedSchemaVersionError(ValueError):
    """A saved schema uses an obsolete logical type identifier format."""


def _serialize_field_type(field: Any) -> str:
    """Render a field's type, with its logical identifier in either representation.

    A logical type is carried as a live extension type, or as its storage type with
    the ``ARROW:extension:name`` and ``ARROW:extension:metadata`` field metadata (the
    IPC form of a table read from a store). Both are written as the identifier,
    ``extension<name;hex-metadata>``, so the saved text never drops it (ITL-640).
    """
    import pyarrow as pa

    metadata = field.metadata or {}
    name = metadata.get(EXTENSION_NAME_KEY)
    if name is not None and not isinstance(field.type, pa.ExtensionType):
        identifier = LogicalTypeIdentifier(
            name.decode("utf-8"), metadata.get(EXTENSION_METADATA_KEY, b"")
        )
        return f"extension<{identifier.text}>"
    return _serialize_arrow_type(field.type)


_PLAIN_FIELD_NAME = re.compile(r"[A-Za-z0-9_.\-]+")
"""A nested field name written as it is: ASCII letters, digits, ``_``, ``.`` and ``-``."""


def _nested_field_name_text(name: str) -> str:
    """The text of a nested field's name: as it is when plain, otherwise JSON-quoted.

    One rule (CodeRabbit on PR 454): a name made only of characters that cannot
    confuse the reader (``_PLAIN_FIELD_NAME``: ``item``, ``key``, ``value``,
    ``element``, ``x_1``, ``a.b``) keeps the text it always had; every other name (a
    character of the type grammar, whitespace anywhere, a newline, a quote, a
    backslash, a non-ASCII character, the empty name) is written as a JSON string,
    ``"a:b"``, ``"a\\nb"``, ``""``, which the reader takes back exactly. This is
    the grammar of format 0.4.0, the only one a load reads
    (``require_current_format``).
    """
    return name if _PLAIN_FIELD_NAME.fullmatch(name) else _json.dumps(name)


def _serialize_nested_field(field: Any) -> str:
    """Render a nested field exactly: ``<name>: <type>``, then `` not null`` if it is.

    The one text of a list, large list or fixed-size list item, a struct child and a
    map's key and item field, so each keeps its name, nullability and logical
    identifier through a save and load. The name is quoted when it must be
    (``_nested_field_name_text``).
    """
    nullable = "" if field.nullable else " not null"
    name = _nested_field_name_text(field.name)
    return f"{name}: {_serialize_field_type(field)}{nullable}"


def _serialize_arrow_type(arrow_type: Any) -> str:
    """Render a schema type, preserving complete logical identifiers at every depth."""
    import pyarrow as pa

    if isinstance(arrow_type, pa.ExtensionType):
        return f"extension<{arrow_type_identifier(arrow_type).text}>"
    if pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type):
        outer = "large_list" if pa.types.is_large_list(arrow_type) else "list"
        return f"{outer}<{_serialize_nested_field(arrow_type.value_field)}>"
    if pa.types.is_fixed_size_list(arrow_type):
        return (
            f"fixed_size_list<{_serialize_nested_field(arrow_type.value_field)}>"
            f"[{arrow_type.list_size}]"
        )
    if pa.types.is_struct(arrow_type):
        fields = [_serialize_nested_field(field) for field in arrow_type]
        return "struct<" + ", ".join(fields) + ">"
    if pa.types.is_dictionary(arrow_type):
        # Dictionary encoding is a layout, not part of a schema's identity (ITL-640):
        # the saved type is the value type.
        return _serialize_arrow_type(arrow_type.value_type)
    if pa.types.is_map(arrow_type):
        # The key and the item as whole fields (ITL-640, Codex review 3 of PR 454): a
        # bare ``map<K, V>`` would lose the item's name and its nullability, which are
        # part of the schema's identity.
        ordered = ", keys_sorted" if arrow_type.keys_sorted else ""
        return (
            f"map<{_serialize_nested_field(arrow_type.key_field)}, "
            f"{_serialize_nested_field(arrow_type.item_field)}{ordered}>"
        )
    return str(arrow_type)


def serialize_schema(schema: Any, type_converter: Any | None = None) -> dict[str, str]:
    """Convert a Schema mapping to JSON-serializable Arrow type strings.

    The result contains human-readable Arrow type strings for each field
    (e.g. ``"int64"``, ``"large_string"``, ``"list<item: int64>"``).
    Primitive/container strings follow Arrow's format. Logical types use
    ``extension<name;hex-metadata>`` with the canonical full identifier, including
    nested positions; the reader validates it against the registered type.

    Args:
        schema: A Schema-like mapping from field name to data type.
        type_converter: Optional type converter for Python→Arrow conversion.
            When provided, Python types (e.g. ``int``, ``str``) are converted
            to Arrow type strings (e.g. ``"int64"``, ``"large_string"``).
            When ``None``, values are stringified directly.

    Returns:
        A dict mapping field names to Arrow type string representations.
    """
    if type_converter is not None:
        result = {}
        for k, v in schema.items():
            try:
                arrow_type = type_converter.python_type_to_arrow_type(v)
                result[k] = _serialize_arrow_type(arrow_type)
            except Exception:
                result[k] = str(v)
        return result
    import pyarrow as pa

    return {
        k: _serialize_arrow_type(v) if isinstance(v, pa.DataType) else str(v)
        for k, v in schema.items()
    }


def nullable_column_names(schema: Any, type_converter: Any) -> list[str]:
    """Return the names of the columns of ``schema`` whose values may be null.

    A column may be null when its type is ``T | None``, by the rule
    ``type_converter.python_schema_to_arrow_schema`` uses to set a field's
    nullability. ``serialize_schema`` writes an Arrow type, which carries no field
    nullability, so a saved schema records these names beside its type strings
    (ITL-1043). A column whose type has no Arrow type is left out: its saved type text
    cannot be restored either.

    Args:
        schema: A Schema-like mapping from column name to Python type.
        type_converter: The type converter that writes the schema's type strings.

    Returns:
        The names, in the schema's column order.
    """
    names: list[str] = []
    for name, python_type in schema.items():
        try:
            arrow_schema = arrow_schema_for_types(type_converter, {name: python_type})
        except Exception:
            continue
        if arrow_schema.field(name).nullable:
            names.append(name)
    return names


def serialize_nullability(
    tag_schema: Any, data_schema: Any, type_converter: Any
) -> dict[str, list[str]]:
    """Return the saved record of which tag and data columns may be null.

    Written next to the type strings of a saved ``(tag, data)`` schema pair, as
    ``{"tag": [...], "data": [...]}``. An empty list records that no column of that
    group may be null; a schema saved without the record has unknown nullability.

    Args:
        tag_schema: The tag schema, a mapping from column name to Python type.
        data_schema: The data schema, a mapping from column name to Python type.
        type_converter: The type converter that writes the schemas' type strings.

    Returns:
        The nullable tag and data column names.
    """
    return {
        "tag": nullable_column_names(tag_schema, type_converter),
        "data": nullable_column_names(data_schema, type_converter),
    }


def _python_type_of_saved_column(
    name: str, arrow_type: Any, nullable: bool, type_converter: Any
) -> Any:
    """Return the Python type of a saved column: its Arrow type, ``T | None`` if nullable.

    The field is first brought to the declaration form (``declaration_form_field``:
    a nested logical type in the storage form, never a nested live extension type),
    then goes through ``arrow_schema_to_python_schema``, the converter's own rule for
    a field's nullability, so a restored type hashes as the running node's does.
    """
    import pyarrow as pa

    field = declaration_form_field(
        pa.field(name, arrow_type, nullable=nullable), type_converter
    )
    return type_converter.arrow_schema_to_python_schema(pa.schema([field]))[name]


def _check_nullable_names(columns: Any, nullable: Any) -> None:
    """Raise ``ValueError`` if a saved nullable column name is not a saved column."""
    unknown = sorted(set(nullable) - set(columns))
    if unknown:
        raise ValueError(
            f"The saved nullable columns {unknown} are not among the saved columns "
            f"{list(columns)}."
        )


def deserialize_schema(
    schema_dict: dict[str, str],
    type_converter: Any | None = None,
    nullable: Collection[str] | None = None,
) -> dict[str, Any]:
    """Reconstruct a Python-type schema from Arrow type string values.

    Parses Arrow type strings (e.g. ``"int64"``, ``"list<item: int64>"``)
    back into ``pa.DataType`` objects, then converts them to Python types
    via the type converter.  Falls back to raw strings for fields that
    cannot be parsed.

    Args:
        schema_dict: Dict mapping field names to Arrow type strings, as
            produced by `serialize_schema`.
        type_converter: Optional type converter for Arrow→Python conversion.
            When ``None``, the default data context's converter is used.
        nullable: The columns saved as nullable (one group of
            ``serialize_nullability``); each becomes ``T | None``. ``None`` when the
            file records no nullability: every column is then restored as ``T``.

    Returns:
        A dict mapping field names to Python types (or raw strings if
        parsing fails).

    Raises:
        ValueError: If ``nullable`` names a column that is not in ``schema_dict``.
    """
    if type_converter is None:
        from orcapod.contexts import resolve_context

        type_converter = resolve_context(None).type_converter
    if nullable is not None:
        _check_nullable_names(schema_dict, nullable)

    result: dict[str, Any] = {}
    for name, type_str in schema_dict.items():
        try:
            arrow_type = parse_arrow_type_string(
                type_str, type_converter, rebuild_structural=True
            )
            result[name] = _python_type_of_saved_column(
                name,
                arrow_type,
                nullable is not None and name in nullable,
                type_converter,
            )
        except LogicalTypeIdentifierError as exc:
            raise exc.for_column(name) from exc
        except SavedSchemaVersionError as exc:
            raise SavedSchemaVersionError(f"Column {name!r}: {exc}") from exc
        except Warning:
            # A warning turned into an error (a provisional library value type under an
            # error filter) propagates (ITL-1331).
            raise
        except Exception:
            result[name] = type_str
    return result


def arrow_type_texts(
    schema: "pa.Schema", type_converter: Any | None = None
) -> dict[str, str]:
    """Return the saved type strings of an Arrow schema, its own types (ITL-640).

    The text of each field's own Arrow type (``_serialize_field_type``: nested
    nullability, units, zones, widths and logical type identifiers), never a type
    re-derived from a Python type. The schema is first brought to the storage form
    (``storage_form_schema``, the walker ``hash_schema`` applies), so a logical type
    is written as its identifier, ``extension<name;hex-metadata>``, whether it came
    live, in metadata form or nested in a list, struct or map. Top-level nullability
    is saved apart (``arrow_nullable_names``).

    Args:
        schema: The Arrow schema.
        type_converter: The converter of the data context the text is read back
            with (it resolves logical type identifiers); ``None`` for the default
            data context's.

    Returns:
        A dict mapping field names to Arrow type strings, in the schema's order.

    Raises:
        ValueError: If schema-level extension metadata would be lost or a field's
            text would not read back as its type (``_require_text_reads_back``).
    """
    schema = storage_form_schema(schema)
    include_metadata = includes_metadata_in_hash(schema)
    if include_metadata and extension_metadata_for_hashing(schema.metadata):
        raise ValueError(
            "schema metadata: its Arrow extension annotations would be lost on load; "
            "it is not saved"
        )
    texts: dict[str, str] = {}
    for field in schema:
        text = _serialize_field_type(field)
        _require_text_reads_back(field, text, type_converter, include_metadata)
        texts[field.name] = text
    return texts


def _same_saved_storage_field(
    left: "pa.Field[Any]", right: "pa.Field[Any]", include_metadata: bool
) -> bool:
    """Compare normalized storage fields paired by their parent's layout."""
    return (
        left.nullable == right.nullable
        and (
            not include_metadata
            or extension_metadata_for_hashing(left.metadata)
            == extension_metadata_for_hashing(right.metadata)
        )
        and _same_saved_storage_type(left.type, right.type, include_metadata)
    )


def _same_saved_storage_type(
    left: "pa.DataType", right: "pa.DataType", include_metadata: bool
) -> bool:
    """Compare normalized storage types, pairing struct children by name."""
    import pyarrow as pa

    if left.id != right.id or left.num_fields != right.num_fields:
        return False
    if isinstance(left, pa.StructType) and isinstance(right, pa.StructType):
        # Struct order and list item names are ignored by the schema hash.
        by_name = attrgetter("name")
        return all(
            a.name == b.name and _same_saved_storage_field(a, b, include_metadata)
            for a, b in zip(sorted(left, key=by_name), sorted(right, key=by_name))
        )
    if isinstance(left, pa.FixedSizeListType) and isinstance(
        right, pa.FixedSizeListType
    ):
        if left.list_size != right.list_size:
            return False
    elif isinstance(left, pa.MapType) and isinstance(right, pa.MapType):
        return (
            left.keys_sorted == right.keys_sorted
            and _same_saved_storage_field(
                left.key_field, right.key_field, include_metadata
            )
            and _same_saved_storage_field(
                left.item_field, right.item_field, include_metadata
            )
        )
    elif isinstance(left, pa.DictionaryType) and isinstance(right, pa.DictionaryType):
        # Arrow exposes the dictionary's value type separately from child fields.
        return left == right and _same_saved_storage_type(
            left.value_type, right.value_type, include_metadata
        )
    elif not isinstance(left, (pa.ListType, pa.LargeListType)) and left != right:
        return False
    return all(
        _same_saved_storage_field(left.field(i), right.field(i), include_metadata)
        for i in range(left.num_fields)
    )


def _require_text_reads_back(
    field: "pa.Field[Any]",
    text: str,
    type_converter: Any | None,
    include_metadata: bool,
) -> None:
    """Refuse a saved type text that does not read back as the type it was written for.

    The one check of the writer of saved Arrow types (``arrow_type_texts``; CodeRabbit
    on PR 454): the text is read (``parse_arrow_type_string``) and written again, and
    must come back the same. Structural identifiers must already be registered
    in the writer's context. Logical identifiers omit the physical storage type,
    so compare the storage and its extension annotations at every depth. Checked
    before anything is written: ``Pipeline.save`` and ``PipelineJob.save`` raise,
    and the caller names the node.

    Args:
        field: The original column in storage form.
        text: Its saved type text.
        type_converter: The converter the text is read back with (``None``: the
            default data context's).
        include_metadata: Whether the original schema includes metadata in its hash.

    Raises:
        ValueError: If the text cannot be read, or reads back as another type.
    """
    from orcapod.utils.arrow_utils import normalize_to_large_types

    try:
        parsed = parse_arrow_type_string(text, type_converter)
        back = _serialize_arrow_type(parsed)
    except Warning:
        # A warning turned into an error (a provisional library value type under an
        # error filter) is not the text's fault (ITL-1331).
        raise
    except Exception as exc:
        raise ValueError(
            f"column {field.name!r}: its saved type text {text!r} cannot be read back "
            f"({exc}), so a file holding it could not be loaded; it is not saved"
        ) from exc
    if back != text:
        raise ValueError(
            f"column {field.name!r}: its saved type text {text!r} reads back as {back!r}, "
            "another type; it is not saved"
        )
    restored = storage_form_field(field.remove_metadata().with_type(parsed))
    original_type = normalize_to_large_types(field.type, keep_null=True)
    restored_type = normalize_to_large_types(restored.type, keep_null=True)
    if not _same_saved_storage_field(
        field.with_type(original_type),
        restored.with_type(restored_type),
        include_metadata,
    ):
        raise ValueError(
            f"column {field.name!r}: its Arrow storage type or extension annotations "
            f"would change on load ({field.type} to {restored.type}); it is not saved"
        )


def arrow_nullable_names(schema: "pa.Schema") -> list[str]:
    """Return the names of the nullable top-level fields of ``schema``, in order."""
    return [field.name for field in schema if field.nullable]


def serialize_arrow_schemas(
    tag_schema: "pa.Schema", data_schema: "pa.Schema", type_converter: Any | None = None
) -> dict[str, Any]:
    """Return the saved entry of a tag and data Arrow schema pair (ITL-640).

    The one writer of a saved schema pair, for a slot's ``source_config`` and for
    every node's ``output_schema``: ``{"tag": {...}, "data": {...}, "nullable":
    {"tag": [...], "data": [...]}}``, the type text of each field's own Arrow type
    (``arrow_type_texts``: exact widths, units, zones, precision, nested
    nullability, logical type identifiers) and the nullable top-level fields. The
    text is read back by the readers of the Python form (``deserialize_output_schema``)
    and of the Arrow form (``arrow_schema_from_texts``) alike.

    Args:
        tag_schema: The Arrow schema of the tag columns.
        data_schema: The Arrow schema of the data columns (data-tags included).
        type_converter: The converter of the node's data context, which the texts
            are read back with (``arrow_type_texts``); ``None`` for the default's.

    Returns:
        The entry, ready for JSON.

    Raises:
        ValueError: If schema-level extension metadata would be lost or a field's
            type text would not read back as its type (the caller names the node).
    """
    return {
        "tag": arrow_type_texts(tag_schema, type_converter),
        "data": arrow_type_texts(data_schema, type_converter),
        "nullable": {
            "tag": arrow_nullable_names(tag_schema),
            "data": arrow_nullable_names(data_schema),
        },
    }


def arrow_schema_from_texts(
    schema_dict: dict[str, str],
    type_converter: Any,
    nullable: Collection[str] | None,
) -> "pa.Schema":
    """Rebuild the Arrow schema saved by ``arrow_type_texts`` (ITL-640).

    The rebuilt schema is in the declaration form (``declaration_form_schema``): a
    logical type at the top of a column is the live type, one inside a list, struct
    or map is its storage type with its identifier as field metadata, as a schema
    declared in Arrow is.

    Args:
        schema_dict: The saved type strings.
        type_converter: The saved node's converter, for logical type identifiers.
        nullable: The saved nullable column names; ``None`` when the file records no
            nullability, and every column is then non-nullable.

    Returns:
        The Arrow schema.

    Raises:
        ValueError: If a type string cannot be parsed (a class this process has not
            registered yet), or ``nullable`` names a column not in ``schema_dict``.
    """
    import pyarrow as pa

    if nullable is not None:
        _check_nullable_names(schema_dict, nullable)
    fields = []
    for name, type_str in schema_dict.items():
        try:
            arrow_type = parse_arrow_type_string(
                type_str, type_converter, rebuild_structural=True
            )
        except LogicalTypeIdentifierError as exc:
            raise exc.for_column(name) from exc
        except SavedSchemaVersionError as exc:
            raise SavedSchemaVersionError(f"Column {name!r}: {exc}") from exc
        fields.append(
            pa.field(
                name, arrow_type, nullable=nullable is not None and name in nullable
            )
        )
    return declaration_form_schema(pa.schema(fields), type_converter)


def serialize_output_schema(
    tag_schema: Any, data_schema: Any, type_converter: Any
) -> dict[str, Any]:
    """Return a node's saved ``output_schema`` entry.

    ``{"tag": {...}, "data": {...}, "nullable": {"tag": [...], "data": [...]}}``: the
    type strings of `serialize_schema` and the record of `serialize_nullability`.

    Args:
        tag_schema: The node's tag schema.
        data_schema: The node's data schema.
        type_converter: The node's type converter.

    Returns:
        The entry, ready for JSON.
    """
    return {
        "tag": serialize_schema(tag_schema, type_converter),
        "data": serialize_schema(data_schema, type_converter),
        "nullable": serialize_nullability(tag_schema, data_schema, type_converter),
    }


def deserialize_output_schema(
    output_schema: dict[str, Any],
    type_converter: Any,
) -> tuple[Schema, Schema]:
    """Reconstruct a node's ``(tag, data)`` output schema from its saved descriptor.

    Args:
        output_schema: The descriptor's ``output_schema`` entry, as written by
            `serialize_output_schema`. An entry without ``"nullable"`` (a file written
            before it was recorded) restores every column as ``T``: lossy.
        type_converter: The node's type converter, used to turn each Arrow type back
            into the Python type that ``output_schema()`` reports.

    Returns:
        The tag schema and the data schema, with Python types.

    Raises:
        ValueError: If a column's saved type cannot be restored to a Python type,
            such as an unregistered logical type, or a saved nullable column name is
            not a saved column. The message names the column and its saved type string.
    """
    tag_columns = output_schema.get("tag", {})
    data_columns = output_schema.get("data", {})
    require_names_not_system((*tag_columns, *data_columns))
    saved_nullable: dict[str, list[str]] | None = output_schema.get("nullable")

    def restore(columns: dict[str, str], nullable: list[str] | None) -> Schema:
        if nullable is not None:
            _check_nullable_names(columns, nullable)
        restored: dict[str, Any] = {}
        for name, type_str in columns.items():
            try:
                arrow_type = parse_arrow_type_string(
                    type_str, type_converter, rebuild_structural=True
                )
                restored[name] = _python_type_of_saved_column(
                    name,
                    arrow_type,
                    nullable is not None and name in nullable,
                    type_converter,
                )
            except LogicalTypeIdentifierError as exc:
                raise exc.for_column(name) from exc
            except SavedSchemaVersionError as exc:
                raise SavedSchemaVersionError(f"Column {name!r}: {exc}") from exc
            except Warning:
                # A warning turned into an error propagates as itself (ITL-1331).
                raise
            except Exception as exc:
                raise ValueError(
                    f"Column {name!r} has the saved type {type_str!r}, which cannot "
                    f"be restored to a Python type. {exc}"
                ) from exc
        return Schema(restored)

    return (
        restore(
            tag_columns,
            None if saved_nullable is None else saved_nullable["tag"],
        ),
        restore(
            data_columns,
            None if saved_nullable is None else saved_nullable["data"],
        ),
    )


def serialize_arrow_schema(
    schema: pa.Schema, type_converter: Any | None = None
) -> dict[str, Any]:
    """Return the saved form of an Arrow schema, exactly as given.

    ``{"columns": {...}, "nullable": [...]}``: each field's Arrow type text, in field
    order (the text of `serialize_schema`, which carries nested field names and their
    nullability), and the names of the nullable top-level fields, which the type text
    cannot say (the record of `serialize_nullability`). The types are kept as given,
    not normalized to their large variants. `deserialize_arrow_schema` reads it back.

    Args:
        schema: The Arrow schema to save.
        type_converter: The converter that restores a logical type, used to check the
            saved form. If omitted, the default data context's converter.

    Returns:
        The entry, ready for JSON.

    Raises:
        ValueError: If the saved form would not restore ``schema`` exactly (equal
            with its metadata compared): a repeated field name, field or schema
            metadata, or a type the type text cannot restore. The message names the
            field.
    """
    names = [field.name for field in schema]
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        raise ValueError(
            f"The schema repeats the field names {repeated}; it cannot be saved."
        )
    entry: dict[str, Any] = {
        "columns": {field.name: _serialize_arrow_type(field.type) for field in schema},
        "nullable": [field.name for field in schema if field.nullable],
    }
    try:
        restored = _restore_arrow_schema(
            entry, type_converter, rebuild_structural=False
        )
    except ValueError as exc:
        raise ValueError(f"The schema cannot be saved: {exc}") from exc
    for field, restored_field in zip(schema, restored):
        if not restored_field.equals(field, check_metadata=True):
            raise ValueError(
                f"Field {field.name!r} ({field.type}, nullable={field.nullable}"
                f"{', with metadata' if field.metadata else ''}) cannot be saved "
                f"exactly: it reads back as {restored_field.type}, "
                f"nullable={restored_field.nullable}. Field metadata and types the "
                "saved Arrow type text cannot restore are not saved."
            )
    if not restored.equals(schema, check_metadata=True):
        raise ValueError(
            "The schema's own metadata cannot be saved: build the schema without it."
        )
    return entry


_SAVED_ARROW_SCHEMA_KEYS = ("columns", "nullable")


def _saved_arrow_schema_parts(entry: object) -> tuple[dict[str, str], list[str]]:
    """Return the columns and nullable names of a saved schema entry, checked.

    Only the shape `serialize_arrow_schema` writes is read; anything else is refused,
    never interpreted (a ``null`` entry, a string where a list belongs).

    Raises:
        ValueError: Naming what is wrong with the entry.
    """
    if not isinstance(entry, dict):
        raise ValueError(
            "the saved schema must be an object with 'columns' and 'nullable', "
            f"not {type(entry).__name__} {entry!r}"
        )
    fields = cast("dict[str, object]", entry)
    missing = [key for key in _SAVED_ARROW_SCHEMA_KEYS if key not in fields]
    unknown = sorted(str(key) for key in fields if key not in _SAVED_ARROW_SCHEMA_KEYS)
    if missing or unknown:
        raise ValueError(
            "the saved schema holds exactly 'columns' and 'nullable'"
            + (f"; missing {missing}" if missing else "")
            + (f"; unknown keys {unknown}" if unknown else "")
        )
    columns = fields["columns"]
    if not isinstance(columns, dict) or not columns:
        raise ValueError(
            "the saved schema's 'columns' must be a non-empty object of column names "
            f"to type text, not {columns!r}"
        )
    for name, type_text in cast("dict[object, object]", columns).items():
        if not isinstance(name, str) or not isinstance(type_text, str):
            raise ValueError(
                f"the saved schema's column {name!r} must name its type as text, not "
                f"{type_text!r}"
            )
    nullable = fields["nullable"]
    if not isinstance(nullable, list) or not all(
        isinstance(name, str) for name in cast("list[object]", nullable)
    ):
        raise ValueError(
            "the saved schema's 'nullable' must be a list of column names, not "
            f"{nullable!r}"
        )
    names = cast("list[str]", nullable)
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        raise ValueError(f"the saved schema's 'nullable' repeats {repeated}")
    _check_nullable_names(columns, names)
    return cast("dict[str, str]", columns), names


def deserialize_arrow_schema(
    entry: object, type_converter: Any | None = None
) -> pa.Schema:
    """Restore an Arrow schema saved by `serialize_arrow_schema`.

    Args:
        entry: The saved ``{"columns": {...}, "nullable": [...]}`` entry.
        type_converter: The converter that restores a logical type. If omitted, the
            default data context's converter.

    Returns:
        The schema, with its fields in the saved order.

    Raises:
        ValueError: If the entry is not of the saved shape (an object with exactly
            ``columns``, a non-empty object of column names to type text, and
            ``nullable``, a list of distinct column names), or a saved type cannot
            be parsed. The message says what is wrong, naming the column.
    """
    return _restore_arrow_schema(entry, type_converter, rebuild_structural=True)


def _restore_arrow_schema(
    entry: object, type_converter: Any | None, *, rebuild_structural: bool
) -> pa.Schema:
    """Read a standalone schema, with structural reconstruction enabled for loads."""
    import pyarrow as pa

    columns, nullable = _saved_arrow_schema_parts(entry)
    fields = []
    for name, type_str in columns.items():
        try:
            arrow_type = parse_arrow_type_string(
                type_str, type_converter, rebuild_structural=rebuild_structural
            )
        except LogicalTypeIdentifierError as exc:
            raise exc.for_column(name) from exc
        except SavedSchemaVersionError as exc:
            raise SavedSchemaVersionError(f"Column {name!r}: {exc}") from exc
        except ValueError as exc:
            raise ValueError(
                f"Column {name!r} has the saved type {type_str!r}, which cannot be "
                "restored."
            ) from exc
        fields.append(pa.field(name, arrow_type, nullable=name in nullable))
    return pa.schema(fields)


def parse_arrow_type_string(
    type_str: str,
    type_converter: Any | None = None,
    *,
    rebuild_structural: bool = False,
) -> Any:
    """Parse an Arrow type string into a ``pa.DataType``.

    Handles both primitive types (``"int64"``, ``"large_string"``) and
    nested types (``"list<item: int64>"``, ``"struct<a: int64, b: string>"``,
    ``"map<string, int64>"``).

    The grammar follows Arrow's canonical ``str(pa.DataType)`` output.

    Args:
        type_str: Arrow type string to parse.
        type_converter: The saved node's converter for resolving logical identifiers.
            If omitted, logical types use the default context's converter.
        rebuild_structural: Restore unregistered structural classes from saved
            identifiers when loading a schema.

    Returns:
        The corresponding ``pa.DataType``.

    Raises:
        ValueError: If the type string cannot be parsed.
    """
    import pyarrow as pa

    type_str = type_str.strip()

    if type_str.startswith("fixed_size_list<"):
        import re

        match = re.fullmatch(r"fixed_size_list<(.*)>\[(\d+)\]", type_str)
        if match is None:
            raise ValueError(f"Malformed fixed-size list: {type_str!r}")
        return pa.list_(
            _parse_arrow_field(
                match.group(1), type_converter, rebuild_structural=rebuild_structural
            ),
            int(match.group(2)),
        )

    if type_str.startswith("extension<"):
        if not type_str.endswith(">"):
            raise LogicalTypeIdentifierError(LogicalTypeIdentifier(type_str, b""), ())
        identifier = type_str[len("extension<") : -1]
        name, separator, metadata_text = identifier.partition(";")
        if not name:
            raise LogicalTypeIdentifierError(
                LogicalTypeIdentifier(name, metadata_text.encode()), ()
            )
        if not separator:
            raise SavedSchemaVersionError(
                "This file was saved by an earlier version without a full logical "
                "type identifier; read it with that version and save it again with "
                "the original pipeline under the current version."
            )
        try:
            metadata = bytes.fromhex(metadata_text)
        except ValueError as exc:
            error = LogicalTypeIdentifierError(
                LogicalTypeIdentifier(name, metadata_text.encode()), ()
            )
            error.add_note("Saved logical type metadata is not hexadecimal.")
            raise error from exc
        if type_converter is None:
            from orcapod.contexts import resolve_context

            type_converter = resolve_context(None).type_converter
        logical_type = _resolve_saved_logical_type(
            name, metadata, type_converter, rebuild_structural=rebuild_structural
        )
        if logical_type is None:
            raise ValueError(f"Unregistered extension type: {name!r}")
        require_readable(logical_type, metadata)
        return logical_type.get_arrow_extension_type()

    # Primitive types — try direct lookup via pa.<name>()
    if "<" not in type_str:
        factory = _get_arrow_primitive_types().get(type_str)
        if factory is not None:
            return factory()
        parameterized = _parse_parameterized_type(type_str)
        if parameterized is not None:
            return parameterized
        raise ValueError(f"Unknown Arrow type: {type_str!r}")

    # Nested types — parse the outer type and recurse
    _require_balanced_delimiters(type_str)
    bracket_pos = type_str.index("<")
    outer = type_str[:bracket_pos].strip()
    inner = type_str[bracket_pos + 1 : -1].strip()  # strip < and >

    if outer in ("list", "large_list"):
        # "list<item: int64>" or "list<item: struct<...>>"
        child_type = _parse_arrow_field(
            inner, type_converter, rebuild_structural=rebuild_structural
        )
        return (
            pa.large_list(child_type) if outer == "large_list" else pa.list_(child_type)
        )

    if outer == "struct":
        # "struct<a: int64, b: string>" — split on top-level commas. "struct<>" is the
        # struct with no fields (CodeRabbit on PR 454), never one field of no text.
        if not inner.strip():
            return pa.struct([])
        fields = _split_struct_fields(inner)
        pa_fields = [
            _parse_arrow_field(
                field_str, type_converter, rebuild_structural=rebuild_structural
            )
            for field_str in fields
        ]
        return pa.struct(pa_fields)

    if outer == "map":
        # "map<key: large_string not null, value: int64 not null, keys_sorted>": the
        # key and item fields whole, as Orcapod writes a map. Arrow's own text of a
        # map, the bare "map<large_string, int64>" (``str(type)``), reads as Arrow's
        # default fields (a non-null "key", a nullable "value").
        parts = _split_top_level(inner, ",")
        keys_sorted = len(parts) == 3 and parts[-1].strip() == "keys_sorted"
        if keys_sorted:
            parts = parts[:-1]
        if len(parts) != 2:
            raise ValueError(f"Cannot parse map type: {type_str!r}")
        key_text, item_text = (part.strip() for part in parts)
        named = [_names_a_field(text) for text in (key_text, item_text)]
        if named == [True, True]:
            key = _parse_arrow_field(
                key_text, type_converter, rebuild_structural=rebuild_structural
            )
            item = _parse_arrow_field(
                item_text, type_converter, rebuild_structural=rebuild_structural
            )
            return pa.map_(key, item, keys_sorted)  # pyright: ignore[reportCallIssue, reportArgumentType]  # pyarrow takes fields for both; the stubs only types
        if named != [False, False]:
            raise ValueError(f"Cannot parse map type: {type_str!r}")
        key_type = parse_arrow_type_string(
            key_text, type_converter, rebuild_structural=rebuild_structural
        )
        value_type = parse_arrow_type_string(
            item_text, type_converter, rebuild_structural=rebuild_structural
        )
        if keys_sorted:
            return pa.map_(key_type, value_type, True)
        return pa.map_(key_type, value_type, False)

    raise ValueError(f"Unknown nested Arrow type: {type_str!r}")


def _require_balanced_delimiters(type_str: str) -> None:
    """Raise unless a nested type's ``<`` and ``>`` balance and its first ``<`` closes last.

    ``list<item: int64X`` or ``list<item: int64>x`` is not a type: the parser must not
    drop or ignore a character to read one.

    Raises:
        ValueError: If the delimiters do not balance, or text follows the closing ``>``.
    """
    depth = 0
    for position, char in _unquoted(type_str):
        if char == "<":
            depth += 1
        elif char == ">":
            depth -= 1
            if depth < 0 or (depth == 0 and position != len(type_str) - 1):
                break
    else:
        if depth == 0 and type_str.endswith(">"):
            return
    raise ValueError(f"Unbalanced '<' and '>' in the Arrow type text {type_str!r}")


def _resolve_saved_logical_type(
    name: str,
    metadata: bytes,
    type_converter: TypeConverterProtocol,
    *,
    rebuild_structural: bool,
) -> LogicalTypeProtocol | None:
    """Resolve the logical type named by a saved extension identifier.

    Native containers can be registered using their identifiers. Resolve a
    container's logical element recursively to obtain its storage for the
    container factory. Loading can also register structural classes.

    Args:
        name: The extension name.
        metadata: The extension metadata.
        type_converter: The converter that resolves and registers logical types.
        rebuild_structural: Whether this is a load that can register structural classes.

    Returns:
        The logical type, or ``None`` if it cannot be resolved from the identifier.

    Raises:
        SavedSchemaVersionError: If a user-class identifier predates value_hash.
        ValueError: If an exact class is unregistered or the identifier is invalid.
    """
    logical_type = type_converter.get_logical_type_by_arrow_extension_name(name)
    if logical_type is not None:
        return logical_type

    import pyarrow as pa

    from orcapod.logical_types.dataclass_logical_type_factory import DATACLASS_CATEGORY
    from orcapod.logical_types.list_logical_type_factory import (
        ARROW_ELEMENT_KIND,
        ELEMENT_KIND_KEY,
        LIST_CATEGORY,
        SET_CATEGORY,
    )
    from orcapod.logical_types.pydantic_logical_type_factory import PYDANTIC_CATEGORY
    from orcapod.logical_types.structural_logical_type_factory import (
        STRUCTURAL_CATEGORY,
        StructuralLogicalTypeFactory,
    )

    try:
        description: object = _json.loads(metadata.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None
    if not isinstance(description, dict):
        return None
    fields = cast("dict[str, object]", description)
    category = fields.get("category")
    record = fields.get("identity")
    if (
        category in (DATACLASS_CATEGORY, PYDANTIC_CATEGORY, STRUCTURAL_CATEGORY)
        and "identity" in fields
        and "value_hash" not in fields
    ):
        # A user class with a logical field can have a different extension name
        # now, so lookup by name alone cannot distinguish it from an unknown class.
        raise SavedSchemaVersionError(
            f"Saved logical type {name!r} predates the value_hash declaration. "
            "Open the original file with the Orcapod version that wrote it. "
            "To migrate, rebuild the job or schema from the original pipeline "
            "under the current version and save it again."
        )
    if rebuild_structural and category == STRUCTURAL_CATEGORY:
        return StructuralLogicalTypeFactory().resolve_from_record(
            name, fields, type_converter
        )
    if (
        rebuild_structural
        and category in (DATACLASS_CATEGORY, PYDANTIC_CATEGORY)
        and isinstance(record, dict)
    ):
        class_name = record.get("name")
        if isinstance(class_name, str):
            raise ValueError(
                f"The exact class {class_name!r} must be available from its defining "
                "module and registered in the reading data context."
            )
    if category not in (LIST_CATEGORY, SET_CATEGORY):
        return None
    if fields.get(ELEMENT_KIND_KEY) == ARROW_ELEMENT_KIND:
        prefix = f"{SET_CATEGORY}["
        if not (name.startswith(prefix) and name.endswith("]")):
            return None
        element_text = name[len(prefix) : -1]
        element_storage = parse_arrow_type_string(
            element_text, type_converter, rebuild_structural=rebuild_structural
        )
    else:
        element_name = fields.get("element_ext_name")
        if not isinstance(element_name, str):
            return None
        element_metadata_text = fields.get("element_ext_metadata")
        element_metadata = (
            element_metadata_text.encode("utf-8")
            if isinstance(element_metadata_text, str)
            else b""
        )
        element = _resolve_saved_logical_type(
            element_name,
            element_metadata,
            type_converter,
            rebuild_structural=rebuild_structural,
        )
        if element is None:
            return None
        element_storage = element.get_arrow_extension_type().storage_type
    type_converter.register_logical_type_from_arrow_metadata(
        name, metadata, pa.large_list(element_storage)
    )
    return type_converter.get_logical_type_by_arrow_extension_name(name)


def _parse_arrow_field(
    text: str, type_converter: Any | None, *, rebuild_structural: bool
) -> Any:
    """Restore a nested field's type and nullability from schema text."""
    import pyarrow as pa

    text = text.strip()
    if text.startswith('"'):
        # A quoted name (``_nested_field_name_text``): exactly the JSON string.
        name, end = _json.JSONDecoder().raw_decode(text)
        rest = text[end:].lstrip()
        if not isinstance(name, str) or not rest.startswith(":"):
            raise ValueError(f"Malformed nested field: {text!r}")
        type_text = rest[1:]
    else:
        name, separator, type_text = text.partition(":")
        if not separator:
            name, type_text = "item", text
        name = name.strip()
    type_text = type_text.strip()
    nullable = not type_text.endswith(" not null")
    if not nullable:
        type_text = type_text[: -len(" not null")]
    return pa.field(
        name,
        parse_arrow_type_string(
            type_text, type_converter, rebuild_structural=rebuild_structural
        ),
        nullable=nullable,
    )


def _names_a_field(text: str) -> bool:
    """Return True if ``text`` is ``<name>: <type>``, not a bare type.

    A bare type holds a ``:`` only inside its brackets (``list<item: int64>``), so
    the text names a field exactly when a ``:`` comes before any bracket.
    """
    if text.lstrip().startswith('"'):
        return True
    colon = text.find(":")
    if colon == -1:
        return False
    brackets = [position for position in map(text.find, "<[(") if position != -1]
    return not brackets or colon < min(brackets)


def _parse_parameterized_type(type_str: str) -> Any | None:
    """Parse a parameterized non-nested Arrow type string, or return ``None``.

    Handles the canonical ``str()`` forms of ``timestamp[us]``,
    ``timestamp[us, tz=UTC]``, ``duration[us]``, ``time32[ms]``,
    ``time64[us]``, ``date64[ms]``, ``decimal32(5, 2)``, ``decimal64(12, 3)``,
    ``decimal128(10, 2)``, ``decimal256(40, 2)`` and ``fixed_size_binary[3]``.

    Args:
        type_str: Arrow type string, stripped of surrounding whitespace.

    Returns:
        The corresponding ``pa.DataType``, or ``None`` if *type_str* is not one
        of these forms.
    """
    import re
    from typing import Literal, cast

    import pyarrow as pa

    # Each regex admits only the units Arrow accepts, so the casts below hold.
    if match := re.fullmatch(r"timestamp\[(s|ms|us|ns)(?:, tz=(.+))?\]", type_str):
        unit = cast(Literal["s", "ms", "us", "ns"], match.group(1))
        return pa.timestamp(unit, tz=match.group(2))
    if match := re.fullmatch(r"duration\[(s|ms|us|ns)\]", type_str):
        return pa.duration(cast(Literal["s", "ms", "us", "ns"], match.group(1)))
    if match := re.fullmatch(r"time32\[(s|ms)\]", type_str):
        return pa.time32(cast(Literal["s", "ms"], match.group(1)))
    if match := re.fullmatch(r"time64\[(us|ns)\]", type_str):
        return pa.time64(cast(Literal["us", "ns"], match.group(1)))
    if type_str == "date64[ms]":
        return pa.date64()
    if match := re.fullmatch(r"decimal(32|64|128|256)\((\d+), (-?\d+)\)", type_str):
        # Every width Arrow has (``decimal32`` and ``decimal64`` since pyarrow 18;
        # Orcapod requires 22): a saved decimal reads back at its own width.
        factory = {
            "32": pa.decimal32,
            "64": pa.decimal64,
            "128": pa.decimal128,
            "256": pa.decimal256,
        }[match.group(1)]
        return factory(int(match.group(2)), int(match.group(3)))
    if match := re.fullmatch(r"fixed_size_binary\[(\d+)\]", type_str):
        return pa.binary(int(match.group(1)))
    return None


def _strip_field_name(s: str) -> str:
    """Strip the ``"item: "`` or ``"field_name: "`` prefix from a child type string."""
    if ":" in s:
        # Only strip if there's no nested '<' before the ':'
        colon_pos = s.index(":")
        bracket_pos = s.find("<")
        if bracket_pos == -1 or colon_pos < bracket_pos:
            return s[colon_pos + 1 :].strip()
    return s


def _quoted_positions(text: str) -> "list[tuple[int, str]]":
    """The positions and characters of ``text`` inside a JSON-quoted field name."""
    inside: list[tuple[int, str]] = []
    position = 0
    while position < len(text):
        if text[position] == '"':
            try:
                _, end = _json.JSONDecoder().raw_decode(text, position)
            except ValueError:
                end = len(text)
            inside.extend((p, text[p]) for p in range(position, end))
            position = end
        else:
            position += 1
    return inside


def _unquoted(text: str) -> "list[tuple[int, str]]":
    """The positions and characters of ``text`` outside JSON-quoted field names."""
    quoted = {position for position, _ in _quoted_positions(text)}
    return [(p, c) for p, c in enumerate(text) if p not in quoted]


def _split_top_level(s: str, sep: str, max_splits: int = -1) -> list[str]:
    """Split *s* on *sep*, but only at the top level (not inside ``<>``, ``[]`` or ``()``).

    Brackets and parentheses count because parameterized types carry commas,
    e.g. ``timestamp[us, tz=UTC]`` and ``decimal128(10, 2)``.

    Args:
        s: String to split.
        sep: Separator character.
        max_splits: Maximum number of splits (-1 for unlimited).

    Returns:
        List of substrings.
    """
    parts: list[str] = []
    depth = 0
    current: list[str] = []
    quoted = {position for position, _ in _quoted_positions(s)}
    for position, ch in enumerate(s):
        if position in quoted:
            current.append(ch)
            continue
        if ch in "<[(":
            depth += 1
        elif ch in ">])":
            depth -= 1
        if ch == sep and depth == 0 and (max_splits == -1 or len(parts) < max_splits):
            parts.append("".join(current))
            current = []
            continue
        current.append(ch)
    parts.append("".join(current))
    return parts


def _split_struct_fields(inner: str) -> list[str]:
    """Split struct fields on top-level commas."""
    return _split_top_level(inner, ",")


def _build_arrow_primitive_types() -> dict[str, Any]:
    """Build a mapping of Arrow type string names to factory callables."""
    import pyarrow as pa

    types = {}
    for name in [
        "null",
        "bool_",
        "int8",
        "int16",
        "int32",
        "int64",
        "uint8",
        "uint16",
        "uint32",
        "uint64",
        "float16",
        "float32",
        "float64",
        "string",
        "utf8",
        "large_string",
        "large_utf8",
        "binary",
        "large_binary",
        "date32",
        "date64",
        "time32",
        "time64",
        "duration",
        "timestamp",
    ]:
        factory = getattr(pa, name, None)
        if factory is not None:
            types[name] = factory
            # Also map the str() output if it differs from the factory name
            try:
                canonical = str(factory())
                if canonical != name:
                    types[canonical] = factory
            except Exception:
                pass
    # Common aliases
    types["double"] = pa.float64
    types["float"] = pa.float32
    types["bool"] = pa.bool_
    return types


# Initialized to None and built on first use by _get_arrow_primitive_types() so
# that importing this module does not trigger an eager pyarrow import.  pyarrow
# is only needed when actually deserializing an Arrow type string, not at module
# load time.
_ARROW_PRIMITIVE_TYPES: dict[str, Any] | None = None


def _get_arrow_primitive_types() -> dict[str, Any]:
    """Return the Arrow primitive types map, building it on first call."""
    global _ARROW_PRIMITIVE_TYPES
    if _ARROW_PRIMITIVE_TYPES is None:
        _ARROW_PRIMITIVE_TYPES = _build_arrow_primitive_types()
    return _ARROW_PRIMITIVE_TYPES


# ---------------------------------------------------------------------------
# Builtin Python type map for schema deserialization from to_config() format
# ---------------------------------------------------------------------------

_BUILTIN_TYPE_MAP: dict[str, type] = {
    "<class 'int'>": int,
    "<class 'float'>": float,
    "<class 'str'>": str,
    "<class 'bool'>": bool,
    "<class 'bytes'>": bytes,
}

# ---------------------------------------------------------------------------
# PipelineJob format version
# ---------------------------------------------------------------------------

# Same scheme as ``PIPELINE_FORMAT_VERSION``: the written version, the only one a
# load reads (``PipelineJob.load``, ``require_current_format``).
PIPELINE_JOB_FORMAT_VERSION = "0.4.0"


# ---------------------------------------------------------------------------
# Data-tags in saved files (ITL-1019)
# ---------------------------------------------------------------------------

FALL_THROUGH_TAGS_KEY = "fall_through_tags"
"""The function node descriptor key naming the data-tags its pod lets fall
through (a list; empty for a plain pod)."""


def require_nullability_records(descriptor: dict[str, Any]) -> None:
    """Refuse a saved node descriptor that does not record which columns may be null.

    A saved file records it for every node, in its ``output_schema`` and, for a source
    slot, in its ``source_config`` (ITL-1043): the Arrow type text cannot say it. A
    descriptor without the record is malformed and is refused, never loaded with every
    column read as non-null (developer, 2026-11-21: no backward compatibility for
    saved files).

    Args:
        descriptor: A node descriptor of a saved pipeline.

    Raises:
        ValueError: If a record is missing, naming it.
    """
    missing = []
    if "nullable" not in (descriptor.get("output_schema") or {}):
        missing.append("output_schema.nullable")
    if "source_config" in descriptor and "nullable" not in descriptor["source_config"]:
        missing.append("source_config.nullable")
    if missing:
        raise ValueError(
            f"the file has no {' or '.join(missing)} record; a saved file records "
            "which columns may be null for every node. Save the pipeline again with "
            "this version of Orcapod."
        )


def saved_fall_through_tags(descriptor: dict[str, Any]) -> tuple[str, ...]:
    """Return the data-tags a saved function node lets fall through.

    Every function node of a saved file names them (ITL-1019). The saved output schema
    is checked against it: its tag and data halves share exactly these names. When the
    descriptor holds the pod's config, the config's list must agree too.

    Args:
        descriptor: A function node descriptor of a saved pipeline.

    Returns:
        The data-tags, in the saved order.

    Raises:
        ValueError: If the key is missing or not a list of names, or disagrees with
            the saved output schema or the saved pod config.
    """
    from orcapod.core.data_tags import data_tag_names

    output_schema = descriptor.get("output_schema") or {}
    shared = data_tag_names(output_schema.get("tag", {}), output_schema.get("data", {}))
    if FALL_THROUGH_TAGS_KEY not in descriptor:
        raise ValueError(
            "a saved file names the fall-through tags of every function node, but "
            f"this one has no {FALL_THROUGH_TAGS_KEY}"
        )
    saved = descriptor[FALL_THROUGH_TAGS_KEY]
    if not isinstance(saved, list) or not all(isinstance(n, str) for n in saved):
        raise ValueError(
            f"{FALL_THROUGH_TAGS_KEY} must be a list of names, got {saved!r}"
        )
    data_tags = tuple(saved)
    if set(shared) != set(data_tags):
        raise ValueError(
            f"the saved output schema has the data-tags {sorted(shared)}, but "
            f"{FALL_THROUGH_TAGS_KEY} is {sorted(data_tags)}"
        )
    function_config = descriptor.get("function_config")
    if function_config is not None:
        configured = function_config.get(FALL_THROUGH_TAGS_KEY, [])
        if set(configured) != set(data_tags):
            raise ValueError(
                f"the saved pod lets {sorted(configured)} fall through, but "
                f"{FALL_THROUGH_TAGS_KEY} is {sorted(data_tags)}"
            )
    return data_tags


# The fields of a source config that hold a nested source config: a cached source's
# inner source and a derived source's origin.
NESTED_SOURCE_CONFIG_KEYS = ("inner_source", "origin")


def uncached_source_config(config: dict[str, Any]) -> dict[str, Any]:
    """Keep the saved source settings while removing storage cache wrappers."""
    from orcapod.core.sources.cached_source import CachedSource

    if config.get("source_type") == CachedSource.SOURCE_KIND:
        inner_source = config.get("inner_source")
        if not isinstance(inner_source, dict):
            raise ValueError("a saved cached source requires an inner_source object")
        return uncached_source_config(inner_source)
    return {
        key: uncached_source_config(value)
        if key in NESTED_SOURCE_CONFIG_KEYS and isinstance(value, dict)
        else value
        for key, value in config.items()
    }


def config_without_run_restrictions(config: dict[str, Any]) -> dict[str, Any]:
    """Return a saved source config with its run restrictions taken out (ITL-2255).

    A run restriction (``where``, ``limit``) chooses which rows a run reads and is
    part of no identity, so a publication leaves it out by default: the config of
    a restricted source becomes that of the unrestricted source. A restriction that
    defines the source (its ``DEFINING_RESTRICTION_KEY`` entry,
    ``SpiralDBTableSource(restriction_defines_source=True)``) is kept: ``where``
    and ``limit`` become the defining ones. Nested source configs (a cache's inner
    source, a derived source's origin) are treated the same way. The input is
    never changed.
    """
    from orcapod.core.sources.base import DEFINING_RESTRICTION_KEY
    from orcapod.core.sources.polling_source import PollingSource
    from orcapod.types import Condition

    stripped = {
        key: config_without_run_restrictions(value)
        if key in NESTED_SOURCE_CONFIG_KEYS and isinstance(value, dict)
        else value
        for key, value in config.items()
    }
    defining = config.get(DEFINING_RESTRICTION_KEY)
    if isinstance(defining, Mapping):
        where = defining.get("where") or Condition().to_config()
        limit = defining.get("limit")
    else:
        where, limit = Condition().to_config(), None
    if config.get("source_type") == PollingSource.SOURCE_KIND:
        # An unrestricted PollingSource omits where; its loader refuses an empty one.
        _ = stripped.pop("where", None)
    elif "where" in stripped:
        stripped["where"] = where
    if "limit" in stripped:
        stripped["limit"] = limit
    return stripped


def _matches_saved_source_kinds(
    source: SourceProtocol, config: Mapping[str, object]
) -> bool:
    """Compare the source kinds at every level of the saved cache wrappers."""
    from orcapod.core.sources.cached_source import CachedSource

    source_type = config.get("source_type")
    if not isinstance(source_type, str) or source_type != getattr(
        source, "SOURCE_KIND", None
    ):
        return False
    if not isinstance(source, CachedSource):
        return source_type != CachedSource.SOURCE_KIND
    inner = config.get("inner_source")
    return isinstance(inner, dict) and _matches_saved_source_kinds(
        source.cached_source, cast("Mapping[str, object]", inner)
    )


def matches_saved_source_binding(source: RootSource, config: dict[str, Any]) -> bool:
    """Check the saved source kinds, identity, and row selection before restoration."""
    if not isinstance(source, SourceProtocol) or not _matches_saved_source_kinds(
        source, config
    ):
        return False
    identities = dict(saved_source_identifiers(config))
    if source.source_id != identities.get(
        "source_id"
    ) or source.content_hash().to_string() != identities.get("content_hash"):
        return False
    try:
        live_config = source.to_config()
    except (ValueError, NotImplementedError):
        return False
    return _saved_row_selection(config) == _saved_row_selection(live_config)


def _saved_row_selection(config: dict[str, Any]) -> dict[str, Any]:
    """Extract saved settings that affect the rows returned under one identity.

    A defining restriction (ITL-2255) counts too: equal current rows under another
    definition, or none, publish another dataset, so they restore no saved binding.
    """
    from orcapod.core.sources.base import DEFINING_RESTRICTION_KEY

    selection = {
        field: config[field]
        for field in ("where", "limit", "asof", "max_rows", DEFINING_RESTRICTION_KEY)
        if field in config
    }
    for key in NESTED_SOURCE_CONFIG_KEYS:
        nested = config.get(key)
        if isinstance(nested, dict) and (fields := _saved_row_selection(nested)):
            selection[key] = fields
    return selection


def warn_saved_tags_as_data(config: dict[str, Any]) -> None:
    """Warn from saved source configs, including any source that cannot be rebuilt."""
    from orcapod.core.sources.derived_source import DerivedSource
    from orcapod.core.sources.provisional import warn_provisional_tags_as_data
    from orcapod.core.sources.spiraldb_table_source import SpiralDBTableSource

    if config.get("tags_as_data"):
        kind = config.get("source_type")
        if kind == DerivedSource.SOURCE_KIND:
            # A node-backed config has no embedded origin and does not distinguish
            # as_source() from an explicit DerivedSource over the same node.
            warn_provisional_tags_as_data(
                "node.as_source()" if config.get("origin") is None else "DerivedSource"
            )
        elif kind == SpiralDBTableSource.SOURCE_KIND:
            warn_provisional_tags_as_data("SpiralDBTableSource")
    for key in NESTED_SOURCE_CONFIG_KEYS:
        nested = config.get(key)
        if isinstance(nested, dict):
            warn_saved_tags_as_data(cast("dict[str, Any]", nested))


def check_saved_source_config(config: dict[str, Any]) -> None:
    """Refuse a saved source config whose own entries are malformed.

    Each source class that reads entries of its own from a saved config may declare
    ``check_saved_config(config)``, which raises ``ValueError`` on an entry it would
    have to interpret (a ``CSVSource``'s ``schema``, ITL-1315), and every source
    config saved before source ids named their kind (a ``source_id`` without a
    ``source_name``, ITL-1425) is refused. It is called here for
    the config and for every source config nested in it, so ``PipelineJob.load``
    refuses such a file instead of loading it with the source unbound.

    Args:
        config: A saved source config.

    Raises:
        ValueError: If the config or a config nested in it is malformed.
    """
    _ensure_registries()
    for key in NESTED_SOURCE_CONFIG_KEYS:
        nested = config.get(key)
        if isinstance(nested, dict):
            check_saved_source_config(cast("dict[str, Any]", nested))
    cls = SOURCE_REGISTRY.get(config.get("source_type"))  # pyright: ignore[reportArgumentType]  # any saved value
    from orcapod.core.sources.base import RootSource

    if isinstance(cls, type) and issubclass(cls, RootSource):
        cls.require_saved_name_fields(config)
    check = getattr(cls, "check_saved_config", None)
    if check is not None:
        check(config)


def _saved_source_class_for_tag_validation(kind: object) -> type | None:
    """Look up a saved kind for tag validation, including manually rebound sources."""
    from orcapod.core.sources.polling_source import PollingSource

    if kind == PollingSource.SOURCE_KIND:
        return PollingSource
    return SOURCE_REGISTRY.get(kind) if isinstance(kind, str) else None


def require_tag_only_columns(config: dict[str, Any]) -> None:
    """Require saved sources to state their plain tags and polling sources all tags.

    Every source of a saved file that takes ``tag_only_columns`` writes it (ITL-1019,
    ITL-1159), nested sources (the inner source of a cached source, a derived source's
    origin) included; a missing key is never read as a default.

    Args:
        config: A saved source config.

    Raises:
        ValueError: If a config lacks the required option or a polling source's
            tag declarations are missing or malformed.
    """
    from orcapod.core.sources.polling_source import PollingSource

    _ensure_registries()
    # Only the nested source fields hold source configs; any other mapping (a filter
    # such as ``where``) is the source's own data, whatever its keys.
    for key in NESTED_SOURCE_CONFIG_KEYS:
        nested = config.get(key)
        if isinstance(nested, dict):
            require_tag_only_columns(cast("dict[str, Any]", nested))
    cls = _saved_source_class_for_tag_validation(config.get("source_type"))
    if cls is None or not getattr(cls, "TAKES_TAG_ONLY_COLUMNS", False):
        return
    if "tag_only_columns" not in config:
        raise ValueError(
            "a saved file states the plain tags of every source, but source config "
            f"{config.get('source_type')!r} has no tag_only_columns"
        )
    if cls is PollingSource:
        if "tag_columns" not in config:
            raise ValueError("a saved polling source has no tag_columns")
        tag_columns = config["tag_columns"]
        if not isinstance(tag_columns, str) and not (
            isinstance(tag_columns, list)
            and all(isinstance(name, str) for name in tag_columns)
        ):
            raise ValueError(
                "polling tag_columns must be a column name or list of names"
            )
        tag_only = config["tag_only_columns"]
        if not isinstance(tag_only, (str, bool)) and not (
            isinstance(tag_only, list)
            and all(isinstance(name, str) for name in tag_only)
        ):
            raise ValueError(
                "polling tag_only_columns must be a boolean, column name, or list of names"
            )


def check_source_config_binding(
    config: dict[str, Any], tag_names: Iterable[str], data_names: Iterable[str]
) -> None:
    """Refuse a saved source config whose tag bindings contradict its slot.

    The source config (``tag_columns`` and ``tag_only_columns``) and the slot's saved
    schema (a name in both halves is a data-tag) each state the source's
    bindings, independently; a file in which they disagree is refused before the
    source is rebuilt (ITL-1019). Polling sources always state their user tags, so
    those names must also match the slot, including when a cache wraps them. A
    database source may leave ``tag_columns`` unset to infer tags from table keys.

    Args:
        config: A saved source config (``require_tag_only_columns`` checked).
        tag_names: The slot's saved tag column names.
        data_names: The slot's saved data column names.

    Raises:
        ValueError: If the config and the slot name different data-tags or a
            polling config and its slot name different user tags.
    """
    from orcapod.core.data_tags import source_data_tags
    from orcapod.core.sources.cached_source import CachedSource
    from orcapod.core.sources.polling_source import PollingSource

    _ensure_registries()
    if config.get("source_type") == CachedSource.SOURCE_KIND:
        # A cache exposes its source's column roles. Other wrappers can change them.
        while config.get("source_type") == CachedSource.SOURCE_KIND:
            inner = config.get("inner_source")
            if not isinstance(inner, dict):
                return
            config = cast("dict[str, Any]", inner)
        if config.get("source_type") != PollingSource.SOURCE_KIND:
            return
    cls = _saved_source_class_for_tag_validation(config.get("source_type"))
    if cls is None or not getattr(cls, "TAKES_TAG_ONLY_COLUMNS", False):
        return
    tag_columns = config.get("tag_columns")
    # ``None``: a database source takes its tags from the table's keys when read.
    if tag_columns is None or "tag_only_columns" not in config:
        return
    # A source takes one tag name as a bare string: that name, never its characters.
    if isinstance(tag_columns, str):
        tag_columns = [tag_columns]
    configured = source_data_tags(tag_columns, config["tag_only_columns"])
    slot_tags = set(tag_names)
    if cls is PollingSource and (configured_tags := set(tag_columns)) != slot_tags:
        raise ValueError(
            f"its polling tag_columns are {sorted(configured_tags)}, but its slot's "
            f"saved schema declares tags {sorted(slot_tags)}"
        )
    declared = slot_tags.intersection(data_names)
    if set(configured) != declared:
        raise ValueError(
            f"its config makes {sorted(configured)} data-tags, but its slot's saved "
            f"schema declares {sorted(declared)}"
        )
