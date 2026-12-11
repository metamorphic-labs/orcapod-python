"""Read-only discovery of function outputs from their stored tables."""

from __future__ import annotations

import logging
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, cast

import pyarrow as pa

from orcapod import contexts
from orcapod.contexts.stored import (
    CURRENT_LAYOUTS,
    keep_rows_of_data_context,
    report_rows_of_other_data_contexts,
    report_tables_under_name,
)
from orcapod.core.data_function import declaration_for, function_output_schema_hash
from orcapod.core.data_tags import stored_data_tags, without_tag_kind_marks
from orcapod.core.nodes.function_node import (
    EPHEMERAL_KEY,
    FunctionJobNode,
    StoredFunctionTables,
    require_discoverable_pipeline_records,
)
from orcapod.core.result_cache import (
    read_stored_result_table,
    stored_result_output_columns,
)
from orcapod.core.sources.source_ids import derived_source_name
from orcapod.core.sources.stream_builder import require_supported_nullable_types
from orcapod.databases.extension_aware_database import unwrap_database_views
from orcapod.errors import InputValidationError
from orcapod.logical_types.canonical_form import declaration_form_schema
from orcapod.logical_types.database_hooks import register_discovered_logical_types
from orcapod.logical_types.protocols import (
    TypeConverterProtocol as LogicalTypeConverterProtocol,
)
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.system_constants import (
    PIPELINE_DB_SCHEMA_VERSION,
    RESULT_DB_SCHEMA_VERSION,
    constants,
)
from orcapod.types import ContentHash

if TYPE_CHECKING:
    from orcapod.core.sources.derived_source import DerivedSource

logger = logging.getLogger(__name__)

_Path = tuple[str, ...]
_HEX = re.compile(r"[0-9a-f]+")
_CONTEXT_FUNCTION_FOLDER = "side_effect_function"


@dataclass(frozen=True, slots=True)
class StoredFunctionResult:
    """A stored node's results, identified by its function, folder, node content
    hash and node hash (ITL-2237)."""

    pipeline_name: tuple[str, ...] | None
    pipeline_path: tuple[str, ...]
    result_path: tuple[str, ...]
    function_name: str
    function_major: int
    function_type: str
    node_content_hash: ContentHash
    # ``None`` for rows written by a node without a node hash (a step after a
    # custom operator).
    node_hash: ContentHash | None
    arrow_schemas: tuple[pa.Schema, pa.Schema]
    pipeline_record_count: int
    _node: FunctionJobNode = field(repr=False, compare=False)

    def as_source(
        self, *, pipeline_name: str | tuple[str, ...] | None = None
    ) -> DerivedSource:
        """Open the provisional derived source over these committed results.

        Args:
            pipeline_name: Optional surrogate name for this source. Required when
                the listed pipeline table has no enclosing folder.

        Raises:
            ValueError: If an unnamed pipeline is opened without a surrogate name.
        """
        if pipeline_name is None:
            if self.pipeline_name is None:
                raise ValueError(
                    f"Stored pipeline table {self.pipeline_path!r} is unnamed. "
                    "Pass pipeline_name= to as_source()."
                )
            return self._node.as_source()
        name = (pipeline_name,) if isinstance(pipeline_name, str) else pipeline_name
        return self._node.as_source(
            source_id=derived_source_name(name, self.node_content_hash)
        )


# A stored node: its content hash and its node hash (ITL-2237).
_StoredNodeKey = tuple[ContentHash, ContentHash | None]


@dataclass(frozen=True, slots=True)
class _FunctionPath:
    """The URI components shared by the two tables of a function."""

    namespace: _Path
    uri: tuple[str, str, str, str]
    context_function: bool


@dataclass(frozen=True, slots=True)
class _PipelinePath:
    """A listed pipeline table and the identity encoded in its name."""

    path: _Path
    function: _FunctionPath
    pipeline_digest: str
    instance_digest: str | None


def _pipeline_path(path: _Path) -> _PipelinePath | None:
    """Parse a pipeline path by its structural components, independent of scope."""
    first_suffix = -2
    instance_digest = None
    if len(path) >= 3 and path[-2].startswith("instance:"):
        first_suffix -= 1
        instance_digest = path[-2].removeprefix("instance:")
        if not _HEX.fullmatch(instance_digest):
            return None
    if len(path) < 4 - first_suffix:
        return None
    schema_component = path[first_suffix]
    digest = schema_component.removeprefix("schema:")
    if digest == schema_component or len(digest) % 2 or not _HEX.fullmatch(digest):
        return None
    function = _function_path(path[:first_suffix], result=False)
    if function is None:
        return None
    return _PipelinePath(path, function, digest, instance_digest)


def _function_path(path: _Path, *, result: bool) -> _FunctionPath | None:
    """Parse the URI at the end of a pipeline stem or result table prefix."""
    if len(path) < 4:
        return None
    context_function = (
        result and path[-4] == _CONTEXT_FUNCTION_FOLDER and ":ctx:" in path[-2]
    )
    if context_function:
        name, combined, type_id = path[-3], path[-2], path[-1]
        # The context-taking result omits one URI component to keep its path shallow.
        schema, separator, suffix = combined.partition(":")
        major, ctx_separator, parameter = suffix.partition(":ctx:")
        if not separator or not ctx_separator or not parameter:
            return None
        namespace = path[:-4]
    else:
        name, schema, major, type_id = path[-4:]
        namespace = path[:-4]
    if not _HEX.fullmatch(schema) or not re.fullmatch(r"v[0-9]+", major):
        return None
    return _FunctionPath(namespace, (name, schema, major, type_id), context_function)


def _current_rows(
    table: pa.Table, path: _Path, context: contexts.DataContext
) -> pa.Table:
    """Filter rows to the current context and report the rows left out."""
    if len(set(table.column_names)) != table.num_columns:
        raise InputValidationError(
            f"Stored table {'/'.join(path)!r} has duplicate columns."
        )
    if constants.DATA_CONTEXT_COL not in table.column_names:
        raise InputValidationError(
            f"Stored table {'/'.join(path)!r} has no {constants.DATA_CONTEXT_COL!r}."
        )
    context_type = table.schema.field(constants.DATA_CONTEXT_COL).type
    if not (pa.types.is_string(context_type) or pa.types.is_large_string(context_type)):
        raise InputValidationError(
            f"Stored table {'/'.join(path)!r} has a non-text {constants.DATA_CONTEXT_COL!r}."
        )
    current = keep_rows_of_data_context(table, context.context_key)
    if current.num_rows < table.num_rows:
        report_rows_of_other_data_contexts(path, table.num_rows - current.num_rows)
    return current


def _stored_schemas(
    pipeline: pa.Table, outputs: pa.Schema, context: contexts.DataContext
) -> tuple[pa.Schema, pa.Schema]:
    """Reconstruct the tag and data schemas after verifying the stored outputs."""
    pipeline_schema = without_tag_kind_marks(pipeline).schema
    tags = pa.schema(
        field
        for field in pipeline_schema
        if not field.name.startswith(constants.DATAGRAM_PREFIX)
    )
    data_tags = set(stored_data_tags(pipeline.schema))
    converter = context.type_converter
    if isinstance(converter, LogicalTypeConverterProtocol):
        register_discovered_logical_types(converter, pa.schema([*tags, *outputs]))
    tags = declaration_form_schema(tags, converter)
    outputs = declaration_form_schema(outputs, converter)
    collisions = sorted(set(tags.names) & set(outputs.names))
    if collisions:
        raise InputValidationError(f"Stored output names overlap tags {collisions}.")
    data = pa.schema([*(field for field in tags if field.name in data_tags), *outputs])
    require_supported_nullable_types(tags)
    require_supported_nullable_types(data)
    converter.arrow_schema_to_python_schema(tags)
    converter.arrow_schema_to_python_schema(data)
    return tags, data


def _entry(
    database: ArrowDatabaseProtocol,
    result_database: ArrowDatabaseProtocol,
    context: contexts.DataContext,
    pipeline: _PipelinePath,
    result_path: _Path,
    schemas: tuple[pa.Schema, pa.Schema],
    node: _StoredNodeKey,
    pipeline_name: _Path | None,
    context_function: bool,
    count: int,
) -> StoredFunctionResult:
    """Set up the same read-only function node used by the saved-job loader."""
    from orcapod.pipeline.serialization import FALL_THROUGH_TAGS_KEY

    name, _, major, type_id = pipeline.function.uri
    tags, data = schemas
    node_content_hash, node_hash = node
    reader = FunctionJobNode.from_descriptor(
        {
            "label": name,
            "node_type": "side_effect_function" if context_function else "function",
            "node_uri": pipeline.function.uri,
            "data_context_key": context.context_key,
            "table_scope": "pipeline_hash",
            "pipeline_hash": ContentHash(
                context.semantic_hasher.hasher_id,
                bytes.fromhex(pipeline.pipeline_digest),
            ).to_string(),
            FALL_THROUGH_TAGS_KEY: tuple(
                key for key in tags.names if key in data.names
            ),
            # A discovered node only reads stored results and never computes, so
            # it holds no session's results.
            EPHEMERAL_KEY: False,
        },
        databases={"pipeline": database, "result": result_database},
        job_content_hash=node_content_hash.to_string(),
        stored_tables=StoredFunctionTables(pipeline.path, result_path, schemas),
        job_node_hash=None if node_hash is None else node_hash.to_string(),
        node_hash_saved=True,
    )
    reader.job_name = pipeline_name
    return StoredFunctionResult(
        pipeline_name,
        pipeline.path,
        result_path,
        name,
        int(major[1:]),
        type_id,
        node_content_hash,
        node_hash,
        schemas,
        count,
        reader,
    )


def _list_function_paths(
    database: ArrowDatabaseProtocol,
    *,
    include_pipelines: bool = True,
    include_results: bool = True,
) -> tuple[list[_PipelinePath], dict[tuple[bool, _Path], list[_Path]]]:
    """Classify requested function paths, reporting layouts the reader cannot open."""
    pipelines = []
    results: dict[tuple[bool, _Path], list[_Path]] = defaultdict(list)
    old_layouts = []
    for path in sorted(database.list_exact_table_paths()):
        if not path:
            continue
        layout = path[-1]
        if include_pipelines and layout == PIPELINE_DB_SCHEMA_VERSION:
            pipeline = _pipeline_path(path)
            if pipeline is None:
                raise InputValidationError(
                    f"Malformed function pipeline path {path!r}."
                )
            pipelines.append(pipeline)
        elif include_results and layout == RESULT_DB_SCHEMA_VERSION:
            function = _function_path(path[:-2], result=True)
            if function is None:
                raise InputValidationError(f"Malformed function result path {path!r}.")
            if path[-2] == declaration_for(function.uri[-1]).revision_component:
                results[function.context_function, function.uri].append(path)
            else:
                old_layouts.append(database.base_path + path)
        elif layout not in CURRENT_LAYOUTS and (
            (
                include_pipelines
                and (layout.startswith("pdb_") or _pipeline_path(path) is not None)
            )
            or (
                include_results
                and (
                    layout.startswith("rdb_")
                    or (
                        len(path) >= 2
                        and re.fullmatch(r"rev[0-9]+", path[-2])
                        and _function_path(path[:-2], result=True) is not None
                    )
                )
            )
        ):
            old_layouts.append(database.base_path + path)
    if old_layouts:
        report_tables_under_name(database.base_path, old_layouts)

    return pipelines, results


def _stored_hash(raw: object) -> ContentHash:
    """Read a labelled hash stored as a value, refusing anything else."""
    if not isinstance(raw, bytes):
        raise InputValidationError("Expected a binary node hash.")
    value = ContentHash.from_prefixed_digest(raw)
    if not value.method or not value.digest:
        raise InputValidationError("Invalid node hash.")
    return value


def _pipeline_records_by_node(
    table: pa.Table,
    instance_digest: str | None,
) -> tuple[dict[_StoredNodeKey, set[bytes]], Counter[_StoredNodeKey]]:
    """Group each persistent node's pipeline rows by the result IDs they name.

    A node is its content hash and its node hash (ITL-2237): one table holds the
    rows of nodes bound to the same sources under other slot names.
    """
    by_node: dict[_StoredNodeKey, set[bytes]] = defaultdict(set)
    counts: Counter[_StoredNodeKey] = Counter()
    for raw_content_hash, raw_node_hash, result_id, ephemeral in zip(
        table[constants.NODE_CONTENT_HASH_COL].to_pylist(),
        table[constants.NODE_HASH_COL].to_pylist(),
        table[constants.DATA_RECORD_ID].to_pylist(),
        table[constants.IS_EPHEMERAL_COL].to_pylist(),
        strict=True,
    ):
        if ephemeral:
            continue
        content_hash = _stored_hash(raw_content_hash)
        node_hash = None if raw_node_hash is None else _stored_hash(raw_node_hash)
        if not isinstance(result_id, bytes) or len(result_id) != 16:
            raise InputValidationError("Invalid result ID.")
        if instance_digest is not None and content_hash.to_hex() != instance_digest:
            raise InputValidationError(
                "Row node hash disagrees with the path's instance."
            )
        key = (content_hash, node_hash)
        by_node[key].add(result_id)
        counts[key] += 1

    return by_node, counts


def _result_index(
    database: ArrowDatabaseProtocol, path: _Path, context: contexts.DataContext
) -> tuple[pa.Schema, set[bytes]] | None:
    """Read the stored result schema and index only the current result IDs."""
    database.refresh_table(path)
    table = read_stored_result_table(
        database, path, record_id_column=constants.DATA_RECORD_ID, committed_only=True
    )
    if table is None:
        return None
    location = database.base_path + path
    table = _current_rows(table, location, context)
    if constants.DATA_RECORD_ID not in table.column_names:
        raise InputValidationError(
            f"Stored result table {location!r} has no result ID column."
        )
    ids: set[bytes] = set()
    for result_id in table[constants.DATA_RECORD_ID].to_pylist():
        if not isinstance(result_id, bytes) or len(result_id) != 16 or result_id in ids:
            raise InputValidationError(
                f"Invalid or duplicate result ID in stored result table {location!r}."
            )
        ids.add(result_id)
    return table.schema, ids


def discover_function_results(
    database: ArrowDatabaseProtocol,
    *,
    result_database: ArrowDatabaseProtocol | None = None,
) -> tuple[StoredFunctionResult, ...]:
    """List readable function results in a database view in the current data context.

    A discovered source shows the rows committed when it is first read. Call
    ``discover_function_results`` again and open a new source to see rows the
    original job commits later.

    Args:
        database: Database view containing the pipeline tables.
        result_database: Separate result database view, as in ``PipelineJob``.
            When supplied as a separate view, each view is scanned for its own
            table role. Defaults to looking for both roles within ``database``.

    Returns:
        The stored function results. The pipeline and result paths are relative
        to their respective database views. Each entry opens as a read-only
        derived source.

    Raises:
        TableListingNotSupportedError: If the database cannot enumerate tables.
        InputValidationError: If a function table's column roles or types cannot be
            recovered from its stored schema.
    """
    context = contexts.get_default_context()
    if result_database is None or result_database is database:
        pipelines, results = _list_function_paths(database)
        result_database = database
    else:
        pipelines, _ = _list_function_paths(database, include_results=False)
        _, results = _list_function_paths(result_database, include_pipelines=False)
    # Digest validation must see storage schemas before a database view registers
    # their logical types. The backend of a scoped extension-aware view is scoped too.
    pipeline_reader = cast(ArrowDatabaseProtocol, unwrap_database_views(database))
    result_reader = cast(ArrowDatabaseProtocol, unwrap_database_views(result_database))
    entries: list[StoredFunctionResult] = []
    result_tables: dict[_Path, tuple[pa.Schema, set[bytes]] | None] = {}
    for pipeline in pipelines:
        namespace = pipeline.function.namespace
        full_namespace = database.base_path + namespace
        uri = pipeline.function.uri
        available = [(path, False) for path in results[False, uri]]
        if full_namespace[-1:] == (_CONTEXT_FUNCTION_FOLDER,):
            available.extend((path, True) for path in results[True, uri])
        pipeline_reader.refresh_table(pipeline.path)
        table = pipeline_reader.get_committed_records(pipeline.path)
        if table is None:
            continue
        pipeline_location = database.base_path + pipeline.path
        table = _current_rows(table, pipeline_location, context)
        if not table.num_rows:
            continue
        try:
            require_discoverable_pipeline_records(table)
            by_node, counts = _pipeline_records_by_node(table, pipeline.instance_digest)
        except (InputValidationError, ValueError) as exc:
            raise InputValidationError(
                f"Cannot read stored pipeline table {'/'.join(pipeline_location)!r}: {exc}"
            ) from exc
        indexed_after_pipeline_read: set[_Path] = set()
        for node, result_ids in by_node.items():
            matches = []
            for path, context_function in available:
                current = result_tables.get(path)
                if path not in indexed_after_pipeline_read and (
                    current is None or not result_ids <= current[1]
                ):
                    # A result may have committed since the index was read.
                    current = _result_index(result_reader, path, context)
                    result_tables[path] = current
                    indexed_after_pipeline_read.add(path)
                if current is not None and result_ids <= current[1]:
                    matches.append((path, context_function, current))
            if len(matches) != 1:
                logger.warning(
                    "Found %d result tables containing every result ID for node %s (node hash %s) in %r. Expected one.",
                    len(matches),
                    node[0],
                    node[1],
                    "/".join(pipeline_location),
                )
                continue
            path, context_function, (result_schema, _) = matches[0]
            folder = namespace[:-1] if context_function else namespace
            try:
                output_names = stored_result_output_columns(
                    result_schema, constants.DATA_RECORD_ID
                )
                outputs = pa.schema(result_schema.field(name) for name in output_names)
                if (
                    function_output_schema_hash(outputs, context)
                    != pipeline.function.uri[1]
                ):
                    raise InputValidationError(
                        "The stored output schema differs from the declaration in the function path."
                    )
                tags, data = _stored_schemas(table, outputs, context)
            except (
                TypeError,
                ValueError,
                ImportError,
                InputValidationError,
            ) as exc:
                raise InputValidationError(
                    f"Cannot discover stored results from {'/'.join(pipeline_location)!r} "
                    f"and {'/'.join(result_database.base_path + path)!r}: {exc}"
                ) from exc
            entry = _entry(
                database,
                result_database,
                context,
                pipeline,
                path,
                (tags, data),
                node,
                folder or None,
                context_function,
                counts[node],
            )
            entries.append(entry)
    return tuple(
        sorted(
            entries,
            key=lambda entry: (
                entry.pipeline_name or (),
                entry.function_name,
                entry.function_major,
                entry.function_type,
                entry.node_content_hash.to_string(),
                "" if entry.node_hash is None else entry.node_hash.to_string(),
            ),
        )
    )
