"""Save and reopen the database location of a job node used as a source."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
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

StoredNode = FunctionJobNode | OperatorJobNode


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


def _location(database: DeltaTableDatabase, path: tuple[str, ...]) -> str:
    """Identify a physical Delta location across separately opened database views."""
    uri = database._get_table_uri(path)  # pyright: ignore[reportPrivateUsage]  # same location used by the reader
    return uri.rstrip("/") if "://" in uri else str(Path(uri).resolve())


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


def stored_job_scope(job: PipelineJob) -> str | None:
    """Identify a job by its pipeline storage location, including its prefix."""
    database = job.database
    if isinstance(database, DeltaTableDatabase) and _safe_location(
        database.storage_location
    ):
        return _location(database, job.name)
    return None


def stored_node_job_scope(node: StoredNode) -> str | None:
    """Identify the job addressed by a stored-result reader or producer."""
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
    return _location(database, scope)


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
    saved = deepcopy(config)
    for key in ("database", "result_database"):
        if key not in saved:
            continue
        entry = saved[key]
        if not isinstance(entry, dict) or entry.get("type") != "delta_table":
            return None
        database = cast("dict[str, Any]", entry)
        # A URI with an embedded login or possible signed query cannot be shared.
        root = database.get("root_uri", database.get("base_path"))
        if not _safe_location(root):
            return None
        saved[key] = {
            field: database[field]
            for field in ("type", "root_uri", "base_path")
            if field in database
        }
    if "binding_dependencies" in saved:
        saved["binding_dependencies"] = [
            dependency.to_config() for dependency in _binding_dependencies(saved)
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
