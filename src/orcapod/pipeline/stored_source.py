"""Save and reopen the database location of a job node used as a source."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass
from os.path import join
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlsplit

from orcapod.contexts import resolve_saved_context
from orcapod.core.nodes.function_node import FunctionJobNode, StoredFunctionTables
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.streams.base import typed_arrow_schemas
from orcapod.databases.delta_lake_databases import DeltaTableDatabase
from orcapod.pipeline.serialization import (
    FALL_THROUGH_TAGS_KEY,
    arrow_schema_from_texts,
    resolve_database_from_config,
    serialize_arrow_schemas,
)

if TYPE_CHECKING:
    from orcapod.pipeline.job import PipelineJob
    from orcapod.protocols.database_protocols import ArrowDatabaseProtocol

StoredNode = FunctionJobNode | OperatorJobNode
_prospective_database_views: ContextVar[dict[int, ArrowDatabaseProtocol]] = ContextVar(
    "_prospective_stored_source_database_views", default={}
)


@dataclass(frozen=True)
class StoredBindingDependency:
    """A producer job reached through named slots, with an optional slot it reads."""

    scope: str
    label: str
    via: tuple[str, ...]
    slot: str | None = None

    def to_config(self) -> dict[str, Any]:
        """Keep this recorded dependency independent of the producer's graph."""
        return {
            "scope": self.scope,
            "node": self.label,
            "via": list(self.via),
            "slot": self.slot,
        }


class StoredSourceUnavailableError(RuntimeError):
    """A saved node's storage is unavailable, with a reason safe to log."""


def resolve_stored_job_scope(scope: str) -> str:
    """Compare separately opened views, resolving storage aliases in memory."""
    return scope.rstrip("/") if "://" in scope else str(Path(scope).resolve())


def _safe_location(value: object) -> bool:
    """Whether a location can be shared without embedded credentials."""
    if not isinstance(value, str) or not value:
        return False
    if "://" not in value:
        return True
    try:
        url = urlsplit(value)
    except ValueError:
        return False
    return not (
        url.username is not None
        or url.password is not None
        or url.query
        or url.fragment
    )


def _binding_dependencies(
    config: dict[str, Any],
) -> tuple[StoredBindingDependency, ...]:
    """Read safe records and discard fields outside the saved dependency format."""
    dependencies: list[StoredBindingDependency] = []
    for entry in config.get("binding_dependencies", ()):
        scope, node, via, slot = (
            entry[key] for key in ("scope", "node", "via", "slot")
        )
        if not _safe_location(scope):
            continue
        if (
            not isinstance(node, str)
            or not isinstance(via, list)
            or not all(isinstance(name, str) for name in via)
            or (slot is not None and not isinstance(slot, str))
        ):
            raise ValueError("Invalid saved stored-result binding dependency")
        dependencies.append(StoredBindingDependency(scope, node, tuple(via), slot))
    return tuple(dependencies)


def _pipeline_path(node: StoredNode) -> tuple[str, ...]:
    """Return the versioned pipeline table path actually used by the node."""
    if isinstance(node, FunctionJobNode):
        return node._versioned_pipeline_path  # pyright: ignore[reportPrivateUsage]  # physical table
    return node._stored_table_path  # pyright: ignore[reportPrivateUsage]  # physical table


@contextmanager
def prospective_stored_source_database_views(
    job: PipelineJob,
    database: ArrowDatabaseProtocol,
    *,
    attach_functions: bool,
) -> Iterator[None]:
    """Check stored binding ancestry against the views a bind would install."""
    views = {
        id(node): database
        for node in job._persistent_node_map.values()  # pyright: ignore[reportPrivateUsage]  # nodes affected by database redistribution
        if isinstance(node, OperatorJobNode)
        or (attach_functions and isinstance(node, FunctionJobNode))
    }
    token = _prospective_database_views.set(_prospective_database_views.get() | views)
    try:
        yield
    finally:
        _prospective_database_views.reset(token)


def stored_job_scopes(job: PipelineJob) -> set[str]:
    """Return the physical scopes of the receiving job's actual or prospective views."""
    views = _prospective_database_views.get()
    configured = {
        scope
        for node in job._persistent_node_map.values()  # pyright: ignore[reportPrivateUsage]  # job-owned nodes
        if isinstance(node, (FunctionJobNode, OperatorJobNode))
        and (scope := stored_node_job_scope(node, views.get(id(node)))) is not None
    }
    return {resolve_stored_job_scope(scope) for scope in configured}


def stored_node_job_scope(
    node: StoredNode, database: ArrowDatabaseProtocol | None = None
) -> str | None:
    """Return the configured job location addressed by a reader or producer."""
    if database is None:
        database = node._pipeline_database  # pyright: ignore[reportPrivateUsage]  # actual node table scope
    if not isinstance(database, DeltaTableDatabase) or not _safe_location(
        database.storage_location
    ):
        return None
    scope = (
        node.job_name or ()
        if isinstance(node, FunctionJobNode) and node._discovered_storage is not None  # pyright: ignore[reportPrivateUsage]  # discovered paths include the job namespace
        else ()
    )
    root = database.storage_location
    if "://" in root:
        return database._get_table_uri(scope)  # pyright: ignore[reportPrivateUsage]  # use the same URI rules as the reader
    return join(
        root,
        *(
            database._sanitize_path_component(part)  # pyright: ignore[reportPrivateUsage]  # use the same path components as the reader
            for part in database.base_path + scope
        ),
    )


def stored_node_config(
    node: StoredNode, dependencies: tuple[StoredBindingDependency, ...] | None
) -> dict[str, Any] | None:
    """Save the table location and upstream bindings used for feedback checks."""
    from orcapod.pipeline.source_consistency import stored_binding_dependencies

    database = node._pipeline_database  # pyright: ignore[reportPrivateUsage]  # actual node table scope
    if not isinstance(database, DeltaTableDatabase):
        return None
    descriptor: dict[str, Any] = {
        "label": node.label,
        "node_type": node.node_type,
        "node_uri": list(node.node_uri),
        "content_hash": node.content_hash().to_string(),
        "pipeline_hash": node.pipeline_hash().to_string(),
        "data_context_key": node.data_context_key,
        "table_scope": node._table_scope,  # pyright: ignore[reportPrivateUsage]  # descriptor field
        "output_schema": serialize_arrow_schemas(
            *typed_arrow_schemas(node), node.data_context.type_converter
        ),
    }
    saved: dict[str, Any] = {
        "job_name": list(node.job_name or ()),
        "database": database.to_config(),
        "node": descriptor,
    }
    if isinstance(node, FunctionJobNode):
        result_reader = node._cached_function_pod  # pyright: ignore[reportPrivateUsage]  # owns the result table location
        if result_reader is None or not isinstance(
            result_reader.result_database, DeltaTableDatabase
        ):
            return None
        result_config = result_reader.result_database.to_config()
        if result_config != database.at("_result").to_config():
            saved["result_database"] = result_config
        # Descriptors name the unversioned result path. The reader appends the layout
        # and the data-function record revision, just as it does for a saved job.
        descriptor["result_record_path"] = list(result_reader.record_path[:-2])
        if (tables := node._discovered_storage) is not None:  # pyright: ignore[reportPrivateUsage]  # discovered paths need not follow the default scope
            descriptor["stored_tables"] = {
                "pipeline_path": list(tables.pipeline_path),
                "result_path": list(tables.result_path),
            }
        descriptor[FALL_THROUGH_TAGS_KEY] = list(node.declared_data_tags())
    else:
        descriptor["cache_mode"] = node.cache_mode.value
    if dependencies is None:
        dependencies = stored_binding_dependencies(node)
    if dependencies:
        saved["binding_dependencies"] = [
            dependency.to_config() for dependency in dependencies
        ]
    return stored_node_config_for_resave(saved)


def stored_node_config_for_resave(config: dict[str, Any]) -> dict[str, Any] | None:
    """Save only Delta locations so each reader uses its own connection options."""
    saved: dict[str, Any] = {}
    for key in ("database", "result_database"):
        if key not in config:
            continue
        entry = config[key]
        if not isinstance(entry, dict) or entry.get("type") != "delta_table":
            return None
        database = cast("dict[str, Any]", entry)
        # A URI with an embedded login or possible signed query cannot be shared.
        root = database.get("root_uri")
        if not _safe_location(root):
            return None
        prefix = database.get("base_path")
        saved[key] = {
            "type": "delta_table",
            "root_uri": root,
            "base_path": list(prefix) if isinstance(prefix, list) else [],
        }
    descriptor = config["node"]
    node = {
        key: deepcopy(descriptor[key])
        for key in (
            "label",
            "node_type",
            "node_uri",
            "content_hash",
            "pipeline_hash",
            "data_context_key",
            "table_scope",
            "cache_mode",
            "result_record_path",
            FALL_THROUGH_TAGS_KEY,
        )
        if key in descriptor
    }
    if (schema := descriptor.get("output_schema")) is not None:
        node["output_schema"] = {
            "tag": deepcopy(schema["tag"]),
            "data": deepcopy(schema["data"]),
            "nullable": {
                role: list(schema["nullable"][role]) for role in ("tag", "data")
            },
        }
    if (tables := descriptor.get("stored_tables")) is not None:
        node["stored_tables"] = {
            key: list(tables[key]) for key in ("pipeline_path", "result_path")
        }
    saved["node"] = node
    saved["job_name"] = list(config["job_name"])
    if "binding_dependencies" in config:
        saved["binding_dependencies"] = [
            dependency.to_config() for dependency in _binding_dependencies(config)
        ]
    return saved


def _open_database(
    config: dict[str, Any], db_registry: dict[str, Any] | None
) -> DeltaTableDatabase:
    """Open existing storage without creating a missing root."""
    if config.get("type") != "delta_table":
        raise StoredSourceUnavailableError(
            "the upstream database requires a manual rebind"
        )
    try:
        database = resolve_database_from_config(
            config, db_registry=db_registry, create_base_path=False
        )
        assert isinstance(database, DeltaTableDatabase)
        return database
    except Warning:
        raise
    except Exception as exc:
        raise StoredSourceUnavailableError(
            f"could not open the upstream database ({type(exc).__name__})"
        ) from None


def _require_stored_table(
    database: DeltaTableDatabase, path: tuple[str, ...], kind: str
) -> None:
    """Report failed metadata checks without exposing the table's storage path."""
    try:
        readable = database.has_readable_stored_table(path)
    except Warning:
        raise
    except Exception:
        raise StoredSourceUnavailableError(
            f"the upstream {kind} table could not be read"
        ) from None
    if not readable:
        raise StoredSourceUnavailableError(
            f"the upstream {kind} table is missing or references missing data files"
        )


def _discovered_tables(descriptor: dict[str, Any]) -> StoredFunctionTables | None:
    """Restore the paths and declaration of a node opened through discovery."""
    if (tables := descriptor.get("stored_tables")) is None:
        return None
    context = resolve_saved_context(descriptor["data_context_key"])
    schema = descriptor["output_schema"]
    converter = context.type_converter
    nullable = schema["nullable"]
    return StoredFunctionTables(
        tuple(tables["pipeline_path"]),
        tuple(tables["result_path"]),
        (
            arrow_schema_from_texts(schema["tag"], converter, nullable["tag"]),
            arrow_schema_from_texts(schema["data"], converter, nullable["data"]),
        ),
    )


def resolve_stored_node(
    config: dict[str, Any], db_registry: dict[str, Any] | None = None
) -> tuple[StoredNode, tuple[StoredBindingDependency, ...]]:
    """Open the saved node using the descriptor readers used by source-only loads."""
    clean = stored_node_config_for_resave(config)
    if clean is None:
        raise StoredSourceUnavailableError(
            "the upstream database requires a manual rebind"
        )
    config = clean
    descriptor = config["node"]
    name = tuple(config["job_name"])
    database = _open_database(config["database"], db_registry)
    databases = {"pipeline": database}
    content_hash = descriptor["content_hash"]
    node: FunctionJobNode | OperatorJobNode
    if descriptor["node_type"] in ("function", "side_effect_function"):
        if "result_database" in config:
            databases["result"] = _open_database(config["result_database"], db_registry)
        node = FunctionJobNode.from_descriptor(
            descriptor,
            databases=databases,
            job_content_hash=content_hash,
            stored_tables=_discovered_tables(descriptor),
        )
        result_reader = node._cached_function_pod  # pyright: ignore[reportPrivateUsage]  # descriptor-backed result table
        assert result_reader is not None
        result_database = result_reader.result_database
        assert isinstance(result_database, DeltaTableDatabase)
        _require_stored_table(
            result_database, result_reader.record_path, "function result"
        )
    elif descriptor["node_type"] == "operator":
        node = OperatorJobNode.from_descriptor(
            descriptor,
            operator=None,
            input_streams=(),
            databases=databases,
            job_content_hash=content_hash,
            restore_cache_path=True,
        )
    else:
        raise ValueError("Unknown stored source node type")
    node.job_name = name or None
    _require_stored_table(database, _pipeline_path(node), "pipeline")
    return node, _binding_dependencies(config)
