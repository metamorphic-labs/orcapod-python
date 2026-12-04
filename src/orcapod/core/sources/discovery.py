"""Read-only discovery of function outputs from their stored tables."""

from __future__ import annotations

import logging
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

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
    FunctionJobNode,
    StoredFunctionTables,
    require_discoverable_pipeline_records,
)
from orcapod.core.result_cache import (
    read_stored_result_table,
    stored_result_output_columns,
)
from orcapod.core.sources.source_ids import derived_source_job_path
from orcapod.core.sources.stream_builder import require_supported_nullable_types
from orcapod.errors import InputValidationError
from orcapod.logical_types.canonical_form import declaration_form_schema
from orcapod.logical_types.database_hooks import register_discovered_logical_types
from orcapod.logical_types.protocols import (
    TypeConverterProtocol as LogicalTypeConverterProtocol,
)
from orcapod.protocols.database_protocols import (
    ArrowDatabaseProtocol,
    read_committed_records,
)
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
    """A stored node's results, identified by its function, folder and node hash."""

    pipeline_name: tuple[str, ...]
    function_name: str
    function_major: int
    function_type: str
    node_content_hash: ContentHash
    arrow_schemas: tuple[pa.Schema, pa.Schema]
    pipeline_record_count: int
    _node: FunctionJobNode = field(repr=False, compare=False)

    def as_source(self) -> DerivedSource:
        """Return the provisional derived source over these committed results."""
        return self._node.as_source()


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
    if digest == schema_component or not _HEX.fullmatch(digest):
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
    pipeline: pa.Table, results: pa.Schema, context: contexts.DataContext
) -> tuple[pa.Schema, pa.Schema, pa.Schema]:
    """Return the tag schema, full data schema and function-only output schema."""
    pipeline_schema = without_tag_kind_marks(pipeline).schema
    tags = pa.schema(
        field
        for field in pipeline_schema
        if not field.name.startswith(constants.DATAGRAM_PREFIX)
    )
    data_tags = set(stored_data_tags(pipeline.schema))
    output_names = stored_result_output_columns(results, constants.DATA_RECORD_ID)
    outputs = pa.schema(results.field(name) for name in output_names)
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
    return tags, data, outputs


def _entry(
    database: ArrowDatabaseProtocol,
    result_database: ArrowDatabaseProtocol,
    context: contexts.DataContext,
    pipeline: _PipelinePath,
    result_path: _Path,
    schemas: tuple[pa.Schema, pa.Schema],
    node_hash: ContentHash,
    pipeline_name: _Path,
    context_function: bool,
    count: int,
) -> StoredFunctionResult:
    """Set up the same read-only function node used by the saved-job loader."""
    from orcapod.pipeline.serialization import FALL_THROUGH_TAGS_KEY

    name, _, major, type_id = pipeline.function.uri
    tags, data = schemas
    node = FunctionJobNode.from_descriptor(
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
        },
        databases={"pipeline": database, "result": result_database},
        job_content_hash=node_hash.to_string(),
        stored_tables=StoredFunctionTables(pipeline.path, result_path, schemas),
    )
    node.job_name = pipeline_name
    return StoredFunctionResult(
        pipeline_name, name, int(major[1:]), type_id, node_hash, schemas, count, node
    )


def _list_function_paths(
    database: ArrowDatabaseProtocol,
) -> tuple[list[_PipelinePath], dict[tuple[bool, _Path], list[_Path]]]:
    """Classify listed function paths, reporting layouts the reader cannot open."""
    pipelines = []
    results: dict[tuple[bool, _Path], list[_Path]] = defaultdict(list)
    old_layouts = []
    for path in sorted(database.list_table_paths()):
        if not path:
            continue
        layout = path[-1]
        if layout == PIPELINE_DB_SCHEMA_VERSION:
            pipeline = _pipeline_path(path)
            if pipeline is None:
                raise InputValidationError(
                    f"Malformed function pipeline path {path!r}."
                )
            pipelines.append(pipeline)
        elif layout == RESULT_DB_SCHEMA_VERSION:
            function = _function_path(path[:-2], result=True)
            if function is None:
                raise InputValidationError(f"Malformed function result path {path!r}.")
            if path[-2] == declaration_for(function.uri[-1]).revision_component:
                results[function.context_function, function.uri].append(path)
            else:
                old_layouts.append(database.base_path + path)
        elif layout not in CURRENT_LAYOUTS and (
            layout.startswith(("pdb_", "rdb_"))
            or _pipeline_path(path) is not None
            or (
                len(path) >= 2
                and re.fullmatch(r"rev[0-9]+", path[-2])
                and _function_path(path[:-2], result=True) is not None
            )
        ):
            old_layouts.append(database.base_path + path)
    if old_layouts:
        report_tables_under_name(database.base_path, old_layouts)

    return pipelines, results


def _pipeline_records_by_node(
    table: pa.Table,
    instance_digest: str | None,
) -> tuple[dict[ContentHash, set[bytes]], Counter[ContentHash]]:
    """Group each persistent node's pipeline rows by the result IDs they name."""
    by_node: dict[ContentHash, set[bytes]] = defaultdict(set)
    counts: Counter[ContentHash] = Counter()
    for raw_hash, result_id, ephemeral in zip(
        table[constants.NODE_CONTENT_HASH_COL].to_pylist(),
        table[constants.DATA_RECORD_ID].to_pylist(),
        table[constants.IS_EPHEMERAL_COL].to_pylist(),
        strict=True,
    ):
        if ephemeral:
            continue
        if not isinstance(raw_hash, bytes) or not isinstance(result_id, bytes):
            raise InputValidationError("Expected binary node hash and result ID.")
        node_hash = ContentHash.from_prefixed_digest(raw_hash)
        if not node_hash.method or not node_hash.digest or len(result_id) != 16:
            raise InputValidationError("Invalid node hash or result ID.")
        if instance_digest is not None and node_hash.to_hex() != instance_digest:
            raise InputValidationError(
                "Row node hash disagrees with the path's instance."
            )
        by_node[node_hash].add(result_id)
        counts[node_hash] += 1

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
    name: str | tuple[str, ...] | None = None,
    result_database: ArrowDatabaseProtocol | None = None,
) -> tuple[StoredFunctionResult, ...]:
    """List readable function results in a database view in the current data context.

    Args:
        database: Database view containing the pipeline tables.
        name: Pipeline name in the supplied view. Use the stored folder when
            omitted. If the supplied name matches neither a store-root folder nor
            one relative to this view, use it as the surrogate name of a single
            stored pipeline. Scope the view if it contains several pipelines.
        result_database: Separate result database view, as in ``PipelineJob``.
            Defaults to looking for matching results within ``database``.

    Returns:
        The stored function results. Each entry opens as a read-only derived source.

    Raises:
        TableListingNotSupportedError: If the database cannot enumerate tables.
        InputValidationError: If a function table's column roles or types cannot be
            recovered from its stored schema.
        ValueError: If the name cannot identify a source or would rename several
            stored pipelines.
    """
    context = contexts.get_default_context()
    pipelines, results = _list_function_paths(database)
    if result_database is None:
        result_database = database
    elif result_database is not database:
        _, results = _list_function_paths(result_database)
    requested = (name,) if isinstance(name, str) else name
    selected_folders: set[_Path] = set()
    if requested is not None:
        derived_source_job_path(requested)
        candidates = {requested, database.base_path + requested}
        selected_pipelines = []
        for pipeline in pipelines:
            namespace = database.base_path + pipeline.function.namespace
            folders = {namespace}
            if namespace[-1:] == (_CONTEXT_FUNCTION_FOLDER,):
                folders.add(namespace[:-1])
            if matched := candidates & folders:
                selected_folders.update(matched)
                selected_pipelines.append(pipeline)
        if selected_pipelines:
            pipelines = selected_pipelines

    entries: list[tuple[_Path, StoredFunctionResult]] = []
    result_tables: dict[_Path, tuple[pa.Schema, set[bytes]] | None] = {}
    for pipeline in pipelines:
        namespace = database.base_path + pipeline.function.namespace
        uri = pipeline.function.uri
        available = [(path, False) for path in results[False, uri]]
        if namespace[-1:] == (_CONTEXT_FUNCTION_FOLDER,):
            available.extend((path, True) for path in results[True, uri])
        database.refresh_table(pipeline.path)
        table = read_committed_records(database, pipeline.path)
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
        if not by_node:
            continue
        for path, _ in available:
            if path not in result_tables:
                result_tables[path] = _result_index(result_database, path, context)

        for node_hash, result_ids in by_node.items():
            matches = [
                (path, context_function, current)
                for path, context_function in available
                if (current := result_tables[path]) is not None
                and result_ids <= current[1]
            ]
            if len(matches) != 1:
                logger.warning(
                    "Found %d result tables containing every result ID for node %s in %r. Expected one.",
                    len(matches),
                    node_hash,
                    "/".join(pipeline_location),
                )
                continue
            path, context_function, (result_schema, _) = matches[0]
            folder = namespace[:-1] if context_function else namespace
            if selected_folders and folder not in selected_folders:
                continue
            try:
                tags, data, outputs = _stored_schemas(table, result_schema, context)
                if (
                    function_output_schema_hash(outputs, context)
                    != pipeline.function.uri[1]
                ):
                    raise InputValidationError(
                        "The stored output schema differs from the declaration in the function path."
                    )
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
            pipeline_name = folder if requested is None else requested
            try:
                derived_source_job_path(pipeline_name)
            except ValueError:
                logger.warning(
                    "Stored pipeline table %r has no usable pipeline folder name %r.",
                    "/".join(pipeline_location),
                    folder,
                )
                continue
            entry = _entry(
                database,
                result_database,
                context,
                pipeline,
                path,
                (tags, data),
                node_hash,
                pipeline_name,
                context_function,
                counts[node_hash],
            )
            entries.append((folder, entry))
    if requested is not None and len({folder for folder, _ in entries}) > 1:
        raise ValueError(
            f"Pipeline name {requested!r} is ambiguous across several stored pipelines. "
            "Scope the database to one pipeline folder."
        )
    return tuple(
        sorted(
            (entry for _, entry in entries),
            key=lambda entry: (
                entry.pipeline_name,
                entry.function_name,
                entry.function_major,
                entry.function_type,
                entry.node_content_hash.to_string(),
            ),
        )
    )
