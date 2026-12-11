"""Save and reopen the database location of a job node used as a source."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass
import os
from os.path import join
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlsplit
from weakref import finalize

from orcapod.contexts import resolve_saved_context
from orcapod.core.nodes.function_node import (
    EPHEMERAL_KEY,
    FunctionJobNode,
    StoredFunctionTables,
)
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.streams.base import typed_arrow_schemas
from orcapod.databases.delta_lake_databases import DeltaTableDatabase
from orcapod.databases.storage_utils import is_cloud_uri
from orcapod.errors import UnboundSourceError
from orcapod.pipeline.serialization import (
    FALL_THROUGH_TAGS_KEY,
    arrow_schema_from_texts,
    resolve_database_from_config,
    serialize_arrow_schemas,
)
from orcapod.types import ContentHash

if TYPE_CHECKING:
    from orcapod.core.nodes import JobNode
    from orcapod.pipeline.job import PipelineJob
    from orcapod.protocols.database_protocols import ArrowDatabaseProtocol

StoredNode = FunctionJobNode | OperatorJobNode


@dataclass(frozen=True)
class _PendingDatabaseView:
    """The pipeline view a binding or compilation would give selected nodes."""

    database: ArrowDatabaseProtocol
    nodes: tuple[StoredNode, ...]
    compiling: bool
    # Nodes a compile keeps with the views they already have (ITL-2122), by id.
    kept: frozenset[int] = frozenset()


_prospective_database_views: ContextVar[dict[int, _PendingDatabaseView]] = ContextVar(
    "_prospective_stored_source_database_views", default={}
)
# The locations a reopened stored node was saved with, as saved, by the node's id
# (a node compares by content): a relative root is anchored for reading
# (``_with_local_root``) but saved again as given. Dropped with the node.
_saved_locations: dict[int, dict[str, dict[str, Any]]] = {}
_active_ownership_checks: ContextVar[frozenset[tuple[int, int]]] = ContextVar(
    "_active_stored_source_ownership_checks", default=frozenset()
)


@dataclass(frozen=True)
class JobScope:
    """Where a job's stored tables live: a location and the S3 endpoint serving it.

    The two are separate fields, never joined into one text, so no location or
    endpoint can be read as the other. ``endpoint`` is ``None`` for a local
    location and for a cloud location on the default endpoint.
    """

    location: str
    endpoint: str | None = None

    def resolved(self) -> JobScope:
        """Compare separately opened views, resolving storage aliases in memory.

        A URI drops its trailing ``/`` and reads ``s3a://`` as ``s3://``, as the
        store does; a local path is resolved, links followed.
        """
        location = self.location
        if "://" in location:
            location = location.rstrip("/")
            if location.startswith("s3a://"):
                location = "s3://" + location.removeprefix("s3a://")
        else:
            try:
                location = str(Path(location).resolve())
            except (OSError, RuntimeError):
                pass
        return JobScope(location, self.endpoint)

    def may_be(self, other: JobScope) -> bool:
        """Whether this scope can name the same store as ``other``.

        Conservative, for the feedback, ownership and ancestry checks: the
        locations are compared and the endpoints are not, since two endpoint
        names can serve one bucket, so endpoint names alone never prove two
        stores apart. Opening a store still requires its saved endpoint.
        """
        return self.resolved().location == other.resolved().location

    def shareable(self) -> bool:
        """Whether neither part carries a login, a query or a fragment."""
        return _safe_location(self.location) and (
            self.endpoint is None
            or (_safe_location(self.endpoint) and "://" in self.endpoint)
        )


@dataclass(frozen=True)
class StoredBindingDependency:
    """A producer job reached through named slots, with an optional slot it reads."""

    scope: JobScope
    label: str
    via: tuple[str, ...]
    slot: str | None = None

    def to_config(self) -> dict[str, Any]:
        """Keep this recorded dependency independent of the producer's graph."""
        return {
            "scope": self.scope.location,
            "endpoint": self.scope.endpoint,
            "node": self.label,
            "via": list(self.via),
            "slot": self.slot,
        }


class StoredSourceUnavailableError(RuntimeError):
    """A saved node's storage is unavailable, with a reason safe to log."""


class InvalidStoredNodeError(ValueError):
    """A stored node locator is malformed, with a reason safe to report."""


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
    """Read the saved records, refusing one that cannot be shared.

    A record is ancestry the feedback check needs, so it is never dropped: a
    location or endpoint with a login or a query is refused, and so is the load
    or save that holds it. The error never repeats either.

    Raises:
        InvalidStoredNodeError: If a scope cannot be shared.
        ValueError: If a record is outside the saved dependency format.
    """
    dependencies: list[StoredBindingDependency] = []
    for entry in config.get("binding_dependencies", ()):
        location, endpoint, node, via, slot = (
            entry[key] for key in ("scope", "endpoint", "node", "via", "slot")
        )
        if (
            not isinstance(location, str)
            or not location
            or (endpoint is not None and not isinstance(endpoint, str))
        ):
            raise ValueError("Invalid saved stored-result binding dependency")
        scope = JobScope(location, endpoint)
        if not scope.shareable():
            raise InvalidStoredNodeError(
                "a stored-result dependency names a location or an S3 endpoint "
                "with a login or a query, which cannot be saved; give the "
                "store's credentials through the environment instead"
            )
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


def _stored_view_pipeline_hash(node: StoredNode) -> str:
    """Return the pipeline hash used by the selected stored run."""
    if isinstance(node, FunctionJobNode):
        return node._stored_source_pipeline_hash()  # pyright: ignore[reportPrivateUsage]  # the saved run can precede a rebind
    return node.pipeline_hash().to_string()


@contextmanager
def prospective_stored_source_database_views(
    job: PipelineJob,
    database: ArrowDatabaseProtocol,
    *,
    attach_functions: bool,
    new_nodes: Iterable[JobNode] | None = None,
    kept: frozenset[int] = frozenset(),
) -> Iterator[None]:
    """Check stored binding ancestry against the views a bind would install.

    Args:
        job: The job whose views are proposed.
        database: The pipeline view the bind or compile would install.
        attach_functions: Whether function nodes receive that view.
        new_nodes: The nodes a compile would publish; every job node when ``None``.
        kept: The ids of the nodes a compile keeps with their own views.
    """
    nodes = tuple(
        node
        for node in (
            job._persistent_node_map.values() if new_nodes is None else new_nodes  # pyright: ignore[reportPrivateUsage]  # nodes affected by database redistribution
        )
        if isinstance(node, OperatorJobNode)
        or (attach_functions and isinstance(node, FunctionJobNode))
    )
    views = {
        id(job): _PendingDatabaseView(database, nodes, new_nodes is not None, kept)
    }
    token = _prospective_database_views.set(_prospective_database_views.get() | views)
    try:
        yield
    finally:
        _prospective_database_views.reset(token)


def stored_job_scopes(job: PipelineJob) -> set[JobScope]:
    """Return the physical scopes of the receiving job's actual or prospective views."""
    return {scope for _, scope in _stored_job_nodes(job)}


def _stored_job_nodes(job: PipelineJob) -> Iterator[tuple[StoredNode, JobScope]]:
    """Pair receiving nodes with their actual or proposed pipeline locations."""
    pending = _prospective_database_views.get().get(id(job))
    prospective_ids: set[int] = set()
    if pending is not None:
        prospective_ids = {id(node) for node in pending.nodes}
        for node in pending.nodes:
            # A kept node stays on its own view; a new one gets the proposed view.
            view = None if id(node) in pending.kept else pending.database
            if (scope := stored_node_job_scope(node, view)) is not None:
                yield node, scope.resolved()
        if pending.compiling:
            return
    yield from (
        (node, scope.resolved())
        for node in job._persistent_node_map.values()  # pyright: ignore[reportPrivateUsage]  # job-owned nodes
        if isinstance(node, (FunctionJobNode, OperatorJobNode))
        and id(node) not in prospective_ids
        and (scope := stored_node_job_scope(node)) is not None
    )


def job_owns_stored_node(job: PipelineJob, restored: StoredNode) -> bool:
    """Match a stored result against the job's computations in the same view."""
    check = id(job), id(restored)
    active = _active_ownership_checks.get()
    if check in active:
        return False
    scope = stored_node_job_scope(restored)
    if scope is None:
        return False
    scope = scope.resolved()
    restored_run = restored.content_hash()
    restored_pipeline = restored.pipeline_hash()
    pending = _prospective_database_views.get().get(id(job))
    for node, node_scope in _stored_job_nodes(job):
        if not node_scope.may_be(scope) or node.node_uri != restored.node_uri:
            continue
        same_named_node = restored.job_name == job.name and node.label == restored.label
        # A slot captured directly over the restored source can change the pipeline
        # hash. Preserve the construction-time check for the named computation.
        if pending is not None and pending.compiling and same_named_node:
            return True
        if (
            node._stored_run_content_hash == restored_run  # pyright: ignore[reportPrivateUsage]  # match the selected stored run
            and _stored_view_pipeline_hash(node) == restored_pipeline.to_string()
        ):
            return True
        if node.pipeline_hash() != restored_pipeline:
            continue

        # Hashing a bound node can validate the very source we are identifying.
        # Skip that nested comparison while retaining the rest of the graph checks.
        token = _active_ownership_checks.set(active | {check})
        try:
            if node.content_hash() == restored_run:
                return True
        except UnboundSourceError:
            # A blueprint can be checked before it has a bound content identity.
            if same_named_node:
                return True
        finally:
            _active_ownership_checks.reset(token)
    return False


def stored_node_job_scope(
    node: StoredNode, database: ArrowDatabaseProtocol | None = None
) -> JobScope | None:
    """Return the configured job location addressed by a reader or producer."""
    if database is None:
        database = node._pipeline_database  # pyright: ignore[reportPrivateUsage]  # actual node table scope
    if not isinstance(database, DeltaTableDatabase):
        return None
    scope = (
        node.job_name or ()
        if isinstance(node, FunctionJobNode) and node._discovered_storage is not None  # pyright: ignore[reportPrivateUsage]  # discovered paths include the job namespace
        else ()
    )
    return _database_job_scope(database, scope)


def _database_job_scope(
    database: DeltaTableDatabase, scope: tuple[str, ...]
) -> JobScope:
    """Join a job namespace to the database location with the reader's path rules.

    A cloud location keeps the S3 endpoint that serves it, when not the default
    one, so the store is opened only there; the feedback checks compare the
    location alone (``JobScope.may_be``).
    """
    root = database.storage_location
    if "://" in root:
        return JobScope(
            database._get_table_uri(scope),  # pyright: ignore[reportPrivateUsage]  # use the same URI rules as the reader
            database.s3_endpoint,
        )
    return JobScope(_local_job_scope(root, database.base_path + scope))


def _local_job_scope(root: str, parts: tuple[str, ...]) -> str:
    """Join path components to a local root as the reader does.

    A relative root is anchored first (``anchored_local_path``), so the scope
    names one place from any working directory; an alias keeps its name.
    """
    from orcapod.core.sources.base import anchored_local_path

    return join(
        anchored_local_path(root),
        *(
            DeltaTableDatabase._sanitize_path_component(part)  # pyright: ignore[reportPrivateUsage]  # use the same path components as the reader
            for part in parts
        ),
    )


def _saved_job_scope(
    database: dict[str, Any], scope: tuple[str, ...]
) -> JobScope | None:
    """Derive a job location from a saved Delta location without opening it.

    The same text ``_database_job_scope`` gives for the opened database: a cloud URI
    joined as the reader joins it, with the saved S3 endpoint, a local path with
    the reader's components. A
    ``file://`` URI needs the opened reader's local root and gives ``None``.
    """
    root = database["root_uri"]
    prefix = tuple(database.get("base_path") or ())
    if is_cloud_uri(root):
        endpoint = database.get("endpoint")
        return JobScope(
            root.rstrip("/") + "/" + "/".join(prefix + scope),
            endpoint if isinstance(endpoint, str) else None,
        )
    if "://" in root:
        return None
    return JobScope(_local_job_scope(root, prefix + scope))


def _located(database: DeltaTableDatabase) -> dict[str, Any]:
    """The database's saved config with the S3 endpoint it reads, if any.

    The endpoint is the store's identity, not a credential: a reader whose settings
    select another endpoint is refused rather than reading the same bucket and path
    on another store.
    """
    config = database.to_config()
    if (endpoint := database.s3_endpoint) is not None:
        config["endpoint"] = endpoint
    return config


def stored_node_config(
    node: StoredNode, dependencies: tuple[StoredBindingDependency, ...] | None
) -> dict[str, Any] | None:
    """Save the table location and upstream bindings used for feedback checks."""
    from orcapod.pipeline.source_consistency import stored_binding_dependencies

    database = node._pipeline_database  # pyright: ignore[reportPrivateUsage]  # actual node table scope
    if not isinstance(database, DeltaTableDatabase):
        return None
    run_hash = node._stored_run_content_hash  # pyright: ignore[reportPrivateUsage]  # selected by the stored view
    descriptor: dict[str, Any] = {
        "label": node.label,
        "node_type": node.node_type,
        "node_uri": list(node.node_uri),
        "content_hash": (run_hash or node.content_hash()).to_string(),
        # The rows of the stored view also hold the writer's node hash (ITL-2237):
        # a reopened node has no upstreams to compute it from.
        "node_hash": None
        if (node_hash := node._stored_view_node_hash()) is None
        else node_hash.to_string(),  # pyright: ignore[reportPrivateUsage]  # selected by the stored view
        "pipeline_hash": _stored_view_pipeline_hash(node),
        "data_context_key": node.data_context_key,
        "table_scope": node._table_scope,  # pyright: ignore[reportPrivateUsage]  # descriptor field
        "output_schema": serialize_arrow_schemas(
            *typed_arrow_schemas(node), node.data_context.type_converter
        ),
    }
    saved: dict[str, Any] = {
        "job_name": list(node.job_name or ()),
        "database": _located(database),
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
            saved["result_database"] = _located(result_reader.result_database)
        # Descriptors name the unversioned result path. The reader appends the layout
        # and the data-function record revision, just as it does for a saved job.
        result_path = node._saved_view_result_path(  # pyright: ignore[reportPrivateUsage]  # same path as the stored reader
            result_reader.result_database,
            node._saved_view_hash,  # pyright: ignore[reportPrivateUsage]  # selected by the stored view
        )
        descriptor["result_record_path"] = list(result_path[:-2])
        if (tables := node._discovered_storage) is not None:  # pyright: ignore[reportPrivateUsage]  # discovered paths need not follow the default scope
            descriptor["stored_tables"] = {
                "pipeline_path": list(tables.pipeline_path),
                "result_path": list(tables.result_path),
            }
        descriptor[FALL_THROUGH_TAGS_KEY] = list(node.declared_data_tags())
        descriptor[EPHEMERAL_KEY] = node.ephemeral
    else:
        descriptor["cache_mode"] = node.cache_mode.value
    # A reopened node saves the locations it was loaded from, as given.
    saved.update(deepcopy(_saved_locations.get(id(node), {})))
    if dependencies is None:
        dependencies = stored_binding_dependencies(node)
    if dependencies:
        saved["binding_dependencies"] = [
            dependency.to_config() for dependency in dependencies
        ]
    return stored_node_config_for_resave(saved)


_REQUIRED_TEXT_FIELDS = (
    "label",
    "node_type",
    "content_hash",
    "pipeline_hash",
    "data_context_key",
    "table_scope",
)


def _require_descriptor_fields(descriptor: object) -> None:
    """Refuse a locator missing a field the reader needs to open its tables."""
    if not isinstance(descriptor, dict):
        raise InvalidStoredNodeError("invalid stored node descriptor")
    fields = cast("dict[str, Any]", descriptor)
    if not all(
        isinstance(fields.get(key), str) and fields[key]
        for key in _REQUIRED_TEXT_FIELDS
    ):
        raise InvalidStoredNodeError("invalid stored node descriptor")
    # The writer's node hash: text, or null for a writer without one (ITL-2237).
    if "node_hash" not in fields or not (
        fields["node_hash"] is None or isinstance(fields["node_hash"], str)
    ):
        raise InvalidStoredNodeError("invalid stored node descriptor")
    for key in ("content_hash", "pipeline_hash", "node_hash"):
        if fields[key] is None:
            continue
        try:
            _ = ContentHash.from_string(fields[key])
        except ValueError:
            raise InvalidStoredNodeError("invalid stored node descriptor") from None
    if fields["table_scope"] not in ("pipeline_hash", "content_hash") or fields[
        "node_type"
    ] not in ("function", "side_effect_function", "operator"):
        raise InvalidStoredNodeError("invalid stored node descriptor")
    if not isinstance(fields.get("node_uri"), list) or not isinstance(
        fields.get("output_schema"), dict
    ):
        raise InvalidStoredNodeError("invalid stored node descriptor")
    if fields["node_type"] != "operator" and not (
        isinstance(fields.get("result_record_path"), list)
        and isinstance(fields.get(EPHEMERAL_KEY), bool)
    ):
        raise InvalidStoredNodeError("invalid stored node descriptor")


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
        prefix = database.get("base_path")
        if isinstance(prefix, list):
            try:
                DeltaTableDatabase._validate_scope_components(tuple(prefix))  # pyright: ignore[reportPrivateUsage]  # same rules as at()
            except (TypeError, ValueError):
                raise InvalidStoredNodeError(
                    "invalid stored node database prefix"
                ) from None
        elif prefix is not None and not isinstance(prefix, str):
            raise InvalidStoredNodeError("invalid stored node database prefix")
        # A URI with an embedded login or possible signed query cannot be shared.
        root = database.get("root_uri")
        if not _safe_location(root):
            return None
        saved[key] = {
            "type": "delta_table",
            "root_uri": root,
            "base_path": list(prefix) if isinstance(prefix, list) else [],
        }
        endpoint = database.get("endpoint")
        if endpoint is not None:
            # An endpoint with an embedded login cannot be shared, as a root cannot.
            if not _safe_location(endpoint) or "://" not in endpoint:
                return None
            saved[key]["endpoint"] = endpoint
    descriptor = config["node"]
    _require_descriptor_fields(descriptor)
    node = {
        key: deepcopy(descriptor[key])
        for key in (
            "label",
            "node_type",
            "node_uri",
            "content_hash",
            "node_hash",
            "pipeline_hash",
            "data_context_key",
            "table_scope",
            "cache_mode",
            "result_record_path",
            FALL_THROUGH_TAGS_KEY,
            EPHEMERAL_KEY,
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
            key: _stored_table_path(tables[key])
            for key in ("pipeline_path", "result_path")
        }
    saved["node"] = node
    saved["job_name"] = list(config["job_name"])
    if "binding_dependencies" in config:
        saved["binding_dependencies"] = [
            dependency.to_config() for dependency in _binding_dependencies(config)
        ]
    return saved


def _stored_table_path(value: object) -> list[str]:
    """A discovered table path: a nonempty list of nonempty strings."""
    if (
        not isinstance(value, list)
        or not value
        or not all(
            isinstance(part, str) and part for part in cast("list[object]", value)
        )
    ):
        raise InvalidStoredNodeError("invalid stored node table path")
    return list(cast("list[str]", value))


def check_saved_stored_node(config: object) -> None:
    """Refuse malformed locators before a source is opened or retained."""
    if not isinstance(config, dict) or not isinstance(config.get("database"), dict):
        raise InvalidStoredNodeError("invalid stored node locator")
    try:
        stored_node_config_for_resave(cast("dict[str, Any]", config))
    except InvalidStoredNodeError:
        raise
    except (AttributeError, KeyError, TypeError, ValueError):
        raise InvalidStoredNodeError("invalid stored node descriptor") from None


def _with_local_root(config: dict[str, Any]) -> dict[str, Any]:
    """The config with a relative local root anchored where it is read from.

    A relative root is resolved once, from the directory ``local_path_base`` gives
    (a read-only view's load directory), else from the working directory, so a
    later change of directory never moves it. A URI or an absolute path is kept.
    The saved text is kept apart (``_saved_locations``) and saved again as given.
    """
    from orcapod.core.sources.base import is_uri, resolved_local_path

    key = "root_uri" if "root_uri" in config else "base_path"
    root = config.get(key)
    if not isinstance(root, str) or is_uri(root) or os.path.isabs(root):
        return config
    return {**config, key: resolved_local_path(root)}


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
            _with_local_root(config), db_registry=db_registry, create_base_path=False
        )
        assert isinstance(database, DeltaTableDatabase)
    except Warning:
        raise
    except Exception as exc:
        raise StoredSourceUnavailableError(
            f"could not open the upstream database ({type(exc).__name__})"
        ) from None
    if database.s3_endpoint != config.get("endpoint"):
        # The same bucket and path on another store: never read it as the saved one.
        raise StoredSourceUnavailableError(
            "the reader's settings select another S3 endpoint than the upstream "
            "store's; rebind the slot manually"
        )
    return database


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


def require_stored_tables(node: StoredNode) -> None:
    """Refuse a reopened node whose pipeline or result table is no longer readable.

    Raises:
        StoredSourceUnavailableError: If a table is missing or unreadable.
    """
    database = node._pipeline_database  # pyright: ignore[reportPrivateUsage]  # actual node table scope
    if isinstance(database, DeltaTableDatabase):
        _require_stored_table(database, _pipeline_path(node), "pipeline")
    if isinstance(node, FunctionJobNode):
        reader = node._cached_function_pod  # pyright: ignore[reportPrivateUsage]  # descriptor-backed result table
        if reader is not None and isinstance(
            reader.result_database, DeltaTableDatabase
        ):
            _require_stored_table(
                reader.result_database, reader.record_path, "function result"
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


def saved_stored_node_dependencies(
    config: dict[str, Any],
) -> tuple[StoredBindingDependency, ...]:
    """Return the dependencies a reconnected saved binding would report.

    Read from the saved locator alone: the producer node and the dependencies
    recorded with it, relative to the slot the binding fills. Nothing is read
    from the producer's tables. A locator that cannot be read records nothing.
    """
    clean = stored_node_config_for_resave(config)
    if clean is None:
        return ()
    descriptor = clean["node"]
    discovered = descriptor["node_type"] in (
        "function",
        "side_effect_function",
    ) and isinstance(descriptor.get("stored_tables"), dict)
    job_scope = tuple(clean["job_name"]) if discovered else ()
    try:
        database = _open_database(clean["database"], None)
    except StoredSourceUnavailableError:
        # An offline producer: its location is read from the locator alone.
        scope = _saved_job_scope(clean["database"], job_scope)
    else:
        scope = _database_job_scope(database, job_scope)
    if scope is None:
        return _binding_dependencies(clean)
    producer = StoredBindingDependency(scope, descriptor["label"], ())
    return (producer, *_binding_dependencies(clean))


def saved_source_dependencies(
    config: dict[str, Any],
) -> tuple[StoredBindingDependency, ...]:
    """Return what every saved locator in a source config records.

    A cache wrapper or a derived source keeps the stored-result source it reads
    under a nested config (``serialization.NESTED_SOURCE_CONFIG_KEYS``); its locator
    is read there too, from the config alone: no wrapper is rebuilt.
    """
    from orcapod.pipeline.serialization import NESTED_SOURCE_CONFIG_KEYS

    dependencies: dict[StoredBindingDependency, None] = {}
    pending = [config]
    while pending:
        current = pending.pop()
        if isinstance(stored_node := current.get("stored_node"), dict):
            dependencies.update(
                dict.fromkeys(
                    saved_stored_node_dependencies(cast("dict[str, Any]", stored_node))
                )
            )
        pending.extend(
            cast("dict[str, Any]", nested)
            for key in reversed(NESTED_SOURCE_CONFIG_KEYS)
            if isinstance(nested := current.get(key), dict)
        )
    return tuple(dependencies)


PUBLISHED_OPERATOR_ROWS_REASON = (
    "the source reads a job's stored operator rows, which a read-only view of a "
    "publication does not expose"
)


def reads_stored_operator_rows(config: dict[str, Any]) -> bool:
    """Whether a saved source config, or a source nested in it, reads operator rows.

    A stored-result locator whose node is an operator, at any depth of the
    nested source configs (``serialization.NESTED_SOURCE_CONFIG_KEYS``).
    """
    from orcapod.pipeline.serialization import NESTED_SOURCE_CONFIG_KEYS

    pending = [config]
    while pending:
        current = pending.pop()
        stored = current.get("stored_node")
        if isinstance(stored, dict):
            node = cast("dict[str, Any]", stored).get("node")
            if isinstance(node, dict) and node.get("node_type") == "operator":
                return True
        pending.extend(
            cast("dict[str, Any]", nested)
            for key in NESTED_SOURCE_CONFIG_KEYS
            if isinstance(nested := current.get(key), dict)
        )
    return False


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
            job_node_hash=descriptor["node_hash"],
            node_hash_saved=True,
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
            job_node_hash=descriptor["node_hash"],
            node_hash_saved=True,
        )
    else:
        raise ValueError("Unknown stored source node type")
    node.job_name = name or None
    _saved_locations[id(node)] = {
        key: deepcopy(config[key])
        for key in ("database", "result_database")
        if key in config
    }
    _ = finalize(node, _saved_locations.pop, id(node), None)
    _require_stored_table(database, _pipeline_path(node), "pipeline")
    return node, _binding_dependencies(config)
