"""Save and reopen the database location of a job node used as a source."""

from __future__ import annotations

from copy import deepcopy
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlsplit

from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.streams.base import typed_arrow_schemas
from orcapod.pipeline.serialization import (
    FALL_THROUGH_TAGS_KEY,
    database_config_for_resave,
    resolve_database_from_config,
    serialize_arrow_schemas,
)

if TYPE_CHECKING:
    from orcapod.protocols.database_protocols import ArrowDatabaseProtocol


class StoredSourceUnavailableError(RuntimeError):
    """A saved node's storage is unavailable, with a reason safe to log."""


def stored_node_config(
    node: FunctionJobNode | OperatorJobNode,
) -> dict[str, Any] | None:
    """Describe a node's actual table scope without serializing its graph or pod."""
    database = node._pipeline_database  # pyright: ignore[reportPrivateUsage]  # actual node table scope
    if database is None or not database.stores_records:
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
        if result_reader is None or not result_reader.result_database.stores_records:
            return None
        result_config = result_reader.result_database.to_config()
        if result_config != database.at("_result").to_config():
            saved["result_database"] = result_config
        # Descriptors name the unversioned result path. The reader appends the layout
        # and the data-function record revision, just as it does for a saved job.
        descriptor["result_record_path"] = list(result_reader.record_path[:-2])
        descriptor[FALL_THROUGH_TAGS_KEY] = list(node.declared_data_tags())
    else:
        descriptor["cache_mode"] = node.cache_mode.value
    return stored_node_config_for_resave(saved)


def stored_node_config_for_resave(config: dict[str, Any]) -> dict[str, Any] | None:
    """Apply each database's save policy before emitting a stored-node locator."""
    saved = deepcopy(config)
    for key in ("database", "result_database"):
        if key not in saved:
            continue
        entry = saved[key]
        if not isinstance(entry, dict):
            return None
        database = database_config_for_resave(
            cast("dict[str, Any]", entry), block=f"stored_node.{key}"
        )
        # A URI with an embedded login or possible signed query cannot be shared.
        root = database.get("root_uri", database.get("base_path"))
        if (
            database.get("type") == "delta_table"
            and isinstance(root, str)
            and "://" in root
        ):
            try:
                url = urlsplit(root)
            except ValueError:
                return None
            if url.username is not None or url.query or url.fragment:
                return None
        saved[key] = database
    return saved


def _open_database(
    config: dict[str, Any], db_registry: dict[str, Any] | None
) -> ArrowDatabaseProtocol:
    """Open existing storage without creating a missing root."""
    if config.get("type") == "in_memory":
        raise StoredSourceUnavailableError("the upstream database was in memory")
    try:
        return cast(
            "ArrowDatabaseProtocol",
            resolve_database_from_config(
                config, db_registry=db_registry, create_base_path=False
            ),
        )
    except Warning:
        raise
    except Exception as exc:
        raise StoredSourceUnavailableError(
            f"could not open the upstream database ({type(exc).__name__})"
        ) from exc


def resolve_stored_node(
    config: dict[str, Any], db_registry: dict[str, Any] | None = None
) -> FunctionJobNode | OperatorJobNode:
    """Open the saved node using the descriptor readers used by source-only loads."""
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
            descriptor, databases=databases, job_content_hash=content_hash
        )
        result_reader = node._cached_function_pod  # pyright: ignore[reportPrivateUsage]  # descriptor-backed result table
        assert result_reader is not None
        result_schema = result_reader.result_database.get_table_schema(
            result_reader.record_path
        )
        if result_schema is None:
            raise StoredSourceUnavailableError(
                "the upstream function result table is missing"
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
    if node._stored_source_schema() is None:  # pyright: ignore[reportPrivateUsage]  # verify table access without fetching rows
        raise StoredSourceUnavailableError("the upstream pipeline table is missing")
    node.job_name = name or None
    return node
