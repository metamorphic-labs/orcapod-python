"""Expand parallel list columns into element rows."""

from __future__ import annotations

import warnings
from collections.abc import Iterable, Iterator, Sequence
from typing import Any, ClassVar, cast, get_origin

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from typing_extensions import override

from orcapod.channels import ReadableChannel, WritableChannel
from orcapod.core.data_tags import data_tag_names, stream_data_tags
from orcapod.core.datagrams import Tag
from orcapod.core.operators.arrow_keys import is_list_kind, part_without_rule, values_of
from orcapod.core.operators.base import UnaryOperator
from orcapod.core.operators.match_keys import frozen_scalar
from orcapod.core.operators.provisional import EXPLODE_NAME
from orcapod.core.operators.static_output_pod import DynamicPodStream
from orcapod.core.streams.arrow_table_stream import ArrowTableStream
from orcapod.core.streams.base import typed_zero_row_table
from orcapod.errors import ExplodeRepeatedTagWarning, InputValidationError
from orcapod.logical_types.list_logical_type_factory import ListLogicalType
from orcapod.protocols.core_protocols import DataProtocol, StreamProtocol, TagProtocol
from orcapod.protocols.semantic_types_protocols import TypeConverterProtocol
from orcapod.system_constants import constants
from orcapod.types import ColumnConfig, ContentHash, Schema
from orcapod.utils import arrow_utils, schema_utils
from orcapod.utils.warning_utils import outside_orcapod_stacklevel


def _element_field(
    field: pa.Field[Any], converter: TypeConverterProtocol
) -> pa.Field[Any]:
    """Project the Arrow child field and recover a logical element's extension."""
    kind = field.type
    logical = None
    if isinstance(kind, pa.BaseExtensionType):
        annotation = converter.arrow_type_to_python_type(kind)
        if get_origin(annotation) is list:
            resolved = converter.get_logical_type_by_arrow_extension_name(
                kind.extension_name
            )
            if isinstance(resolved, ListLogicalType):
                logical = resolved
                kind = kind.storage_type
    if not isinstance(kind, (pa.ListType, pa.LargeListType, pa.FixedSizeListType)) or (
        get_origin(converter.arrow_type_to_python_type(kind)) is dict
    ):
        raise InputValidationError(
            f"{EXPLODE_NAME}: column {field.name!r} must be a list column, got {field.type}"
        )
    child = kind.value_field
    if logical is not None:
        element = logical.element_logical_type
        if (
            element is None
            or (element_type := element.get_arrow_extension_type()).storage_type
            != child.type
        ):
            raise InputValidationError(
                f"{EXPLODE_NAME}: cannot resolve the logical list element of column {field.name!r}"
            )
        child = child.with_type(element_type)
    return child.with_name(field.name)


def _lengths(column: pa.Array[Any]) -> list[int | None]:
    """Read the number of items per list, preserving outer nulls."""
    return pc.list_value_length(column).to_pylist()


def _flatten(column: pa.Array[Any]) -> pa.Array[Any]:
    """Take one list layer from an Arrow array, respecting sliced offsets."""
    return cast("pa.Array[Any]", pc.list_flatten(column))


def _projected_source_field(name: str, kind: pa.DataType) -> pa.Field[Any]:
    """Declare the token field after projecting one element from its parent."""
    if isinstance(kind, (pa.ListType, pa.LargeListType, pa.FixedSizeListType)):
        kind = kind.value_type
    return arrow_utils.source_info_field(name, kind)


class Explode(UnaryOperator):
    """Expand list columns in parallel, with one row for each element position.

    This API is provisional and likely to change. Each selected column keeps its
    role. Expand a list-valued tag or give ``index_tag`` or ``tag_from``. Empty
    lists emit zero rows. Null lists, unequal lengths and null elements raise
    ``InputValidationError``. Provenance tracing does not yet pass through
    ``Explode``, including for unchanged columns.

    Args:
        *columns: List columns to expand. ``tag_from`` also selects its column.
        index_tag: New plain tag holding the zero-based position.
        tag_from: List column to expand and use as the tag. An input data column
            also keeps its data role. Repeated values within a parent warn.
        **kwargs: Options forwarded to the operator base class.
    """

    PROVISIONAL: ClassVar[bool] = True
    ROW_BY_ROW: ClassVar[bool] = True
    DATA_TAGS_ISSUE: ClassVar[str | None] = None

    def __init__(
        self,
        *columns: str,
        index_tag: str | None = None,
        tag_from: str | None = None,
        **kwargs: Any,
    ) -> None:
        if (not columns and tag_from is None) or "" in columns:
            raise ValueError(f"{EXPLODE_NAME}: expected nonempty column names")
        names = schema_utils.column_names(columns)
        if index_tag is not None and tag_from is not None:
            raise ValueError(
                f"{EXPLODE_NAME}: index_tag and tag_from are mutually exclusive"
            )
        tag = index_tag if index_tag is not None else tag_from
        if tag is not None:
            if not isinstance(tag, str):
                raise TypeError(f"{EXPLODE_NAME}: the tag column name must be a string")
            if not tag:
                raise ValueError(
                    f"{EXPLODE_NAME}: the tag column name must not be empty"
                )
        all_names = names if tag is None else (*names, tag)
        schema_utils.require_names_not_system(all_names)
        schema_utils.require_names_without_separator(all_names)
        self.columns: tuple[str, ...] = tuple(sorted(set(names) - {tag_from}))
        self.index_tag: str | None = index_tag
        self.tag_from: str | None = tag_from
        self._warned_tags: set[str] = set()
        super().__init__(**kwargs)

    @override
    def process(
        self, *streams: StreamProtocol, label: str | None = None
    ) -> DynamicPodStream:
        """Bind with a canonical operator when ``tag_from`` already has a tag role."""
        if (
            len(streams) == 1
            and self.tag_from is not None
            and self.tag_from in streams[0].keys()[0]
        ):
            bound = type(self)(
                *self.columns,
                self.tag_from,
                tracker_manager=self.tracker_manager,
                label=self.label,
                data_context=self.data_context,
                config=self.orcapod_config,
            )
            bound._warned_tags = self._warned_tags
            return bound.process(*streams, label=label)
        return super().process(*streams, label=label)

    @override
    def identity_structure(self) -> tuple[str, tuple[str, ...], str | None, str | None]:
        """Include the canonical list of columns and the chosen tag mode."""
        self._note_provisional_identity_use()
        return (type(self).__name__, self.columns, self.index_tag, self.tag_from)

    @override
    def to_config(self) -> dict[str, Any]:
        """Serialize the sorted names and the single selected tag mode."""
        config = super().to_config()
        arguments: dict[str, Any] = {"columns": list(self.columns)}
        if self.index_tag is not None:
            arguments["index_tag"] = self.index_tag
        if self.tag_from is not None:
            arguments["tag_from"] = self.tag_from
        config["config"] = arguments
        return config

    @classmethod
    @override
    def from_config(cls, config: dict[str, Any]) -> Explode:
        """Load positional column names and tag options from a saved config."""
        arguments = dict(config["config"])
        return cls(*arguments.pop("columns"), **arguments)

    def _projection(
        self,
        schema: pa.Schema,
        converter: TypeConverterProtocol,
        tag_names: Sequence[str],
    ) -> dict[str, pa.Field[Any]]:
        """Resolve the Arrow element fields for the columns to expand."""
        expanded = self.columns
        if self.tag_from is not None:
            expanded = tuple(sorted((*expanded, self.tag_from)))
        if self.index_tag is not None and self.index_tag in schema.names:
            raise InputValidationError(
                f"{EXPLODE_NAME}: index tag {self.index_tag!r} already exists as an input column"
            )
        if missing := [name for name in expanded if name not in schema.names]:
            raise InputValidationError(
                f"{EXPLODE_NAME}: input has no columns {missing}"
            )
        result = {}
        for name in expanded:
            element = _element_field(schema.field(name), converter)
            result[name] = element.with_nullable(pa.types.is_null(element.type))
        expanded_tags = self._expanded_tags(tag_names, result)
        if self.index_tag is None and not expanded_tags:
            raise InputValidationError(
                f"{EXPLODE_NAME}: expand a list-valued tag or supply index_tag or tag_from"
            )
        for name in expanded_tags:
            if (
                unsupported := part_without_rule(result[name].type, structs=False)
            ) is not None:
                raise InputValidationError(
                    f"{EXPLODE_NAME}: tag column {name!r} has unsupported element type {unsupported}"
                )
        return result

    def _expanded_tags(
        self, tags: Sequence[str], expansion: Iterable[str]
    ) -> tuple[str, ...]:
        """Identify the selected columns whose elements serve as tags."""
        return tuple(
            name for name in expansion if name in tags or name == self.tag_from
        )

    def _output_tags(self, tags: Sequence[str]) -> tuple[str, ...]:
        """Keep existing roles and append a new index or promoted data-tag."""
        if self.index_tag is not None:
            return (*tags, self.index_tag)
        if self.tag_from is not None and self.tag_from not in tags:
            return (*tags, self.tag_from)
        return tuple(tags)

    @staticmethod
    def _input_schema(
        stream: StreamProtocol, converter: TypeConverterProtocol
    ) -> pa.Schema:
        """Read the input's exact types when they are available without rows."""
        empty = typed_zero_row_table(stream)
        if empty is not None:
            return empty.schema
        tags, data = stream.output_schema()
        return schema_utils.declared_arrow_schema({**tags, **data}, converter)

    @override
    def validate_unary_input(self, stream: StreamProtocol) -> None:
        """Validate the names and types available without reading input rows."""
        converter = self._upstream_context(stream).type_converter
        _ = self._projection(
            self._input_schema(stream, converter), converter, stream.keys()[0]
        )

    @staticmethod
    def _system_tag_suffix(pipeline_hash: ContentHash) -> str:
        """Return the name suffix that identifies the parent pipeline."""
        return pipeline_hash.to_hex()

    def _extend_system_tags(
        self, table: pa.Table, positions: list[int], pipeline_hash: ContentHash
    ) -> pa.Table:
        """Extend system-tag names and distinguish each parent's record ids."""
        for index, field in enumerate(table.schema):
            if field.name.startswith(constants.SYSTEM_TAG_RECORD_ID_PREFIX):
                record_ids = cast("list[str | None]", table.column(index).to_pylist())
                values = [
                    arrow_utils.indexed_provenance_value(value, position)
                    for value, position in zip(record_ids, positions, strict=True)
                ]
                table = table.set_column(
                    index, field, pa.array(values, type=field.type)
                )
        return arrow_utils.append_to_system_tags(
            table, self._system_tag_suffix(pipeline_hash)
        )

    @override
    def unary_output_schema(
        self,
        stream: StreamProtocol,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        """Return the expanded schemas and optional system tags without reading rows."""
        converter = self._upstream_context(stream).type_converter
        schema = self._input_schema(stream, converter)
        projection = self._projection(schema, converter, stream.keys()[0])
        projected = converter.arrow_schema_to_python_schema(
            pa.schema(projection.get(field.name, field) for field in schema)
        )
        tags, data = stream.output_schema(columns=columns, all_info=all_info)
        user_tags = {
            name: projected.get(name, kind)
            for name, kind in tags.items()
            if not name.startswith(constants.SYSTEM_TAG_PREFIX)
        }
        if self.index_tag is not None:
            user_tags[self.index_tag] = int
        if self.tag_from is not None:
            user_tags[self.tag_from] = projected[self.tag_from]
        system_tags = {
            name: kind
            for name, kind in tags.items()
            if name.startswith(constants.SYSTEM_TAG_PREFIX)
        }
        if system_tags:
            suffix = self._system_tag_suffix(stream.pipeline_hash())
            user_tags.update(
                {
                    f"{name}{constants.BLOCK_SEPARATOR}{suffix}": kind
                    for name, kind in system_tags.items()
                }
            )
        output_data = {name: projected.get(name, kind) for name, kind in data.items()}
        if ColumnConfig.handle_config(columns, all_info=all_info).source:
            prefix = constants.SOURCE_PREFIX
            source_fields = {
                field.name: field for field in schema if field.name.startswith(prefix)
            }
            # Streams without a typed zero-row table can still declare token types.
            declared_sources = {
                name: kind
                for name, kind in data.items()
                if name.startswith(prefix) and name not in source_fields
            }
            if declared_sources:
                source_fields.update(
                    (field.name, field)
                    for field in schema_utils.declared_arrow_schema(
                        declared_sources, converter
                    )
                )
            output_data.update(
                converter.arrow_schema_to_python_schema(
                    pa.schema(
                        _projected_source_field(name, field.type)
                        if name.removeprefix(prefix) in projection
                        else field
                        for name, field in source_fields.items()
                    )
                )
            )
        return Schema(user_tags), Schema(output_data)

    def _parent_lengths(
        self,
        selected: dict[str, pa.Array[Any]],
        expanded: dict[str, pa.Array[Any]],
        source_tokens: dict[str, pa.Array[Any]],
        table: pa.Table,
        tags: Sequence[str],
    ) -> list[int]:
        """Validate each parent before scanning it for repeats."""
        names = tuple(selected)
        nullable = {
            name: values for name, values in expanded.items() if values.null_count
        }
        expanded_tags = {
            name: expanded[name] for name in self._expanded_tags(tags, expanded)
        }
        # The input stream enforces token types and the shape of nested lists.
        # Explode also requires the outer token list to align with this parent.
        token_lengths = {
            name: _lengths(token)
            for name, token in source_tokens.items()
            if is_list_kind(token.type)
        }
        lengths: list[int] = []
        offset = 0
        for row, sizes in enumerate(
            zip(*map(_lengths, selected.values()), strict=True)
        ):
            try:
                if None in sizes:
                    missing = [
                        name
                        for name, size in zip(names, sizes, strict=True)
                        if size is None
                    ]
                    raise InputValidationError(f"columns {missing} have a null list")
                size = sizes[0]
                assert size is not None
                if any(other != size for other in sizes[1:]):
                    detail = ", ".join(
                        f"{name!r}={count}"
                        for name, count in zip(names, sizes, strict=True)
                    )
                    raise InputValidationError(f"list lengths differ ({detail})")
                for name, values in nullable.items():
                    elements = values.slice(offset, size)
                    if elements.null_count:
                        position = next(
                            i
                            for i, element in enumerate(elements)
                            if not element.is_valid
                        )
                        raise InputValidationError(
                            f"column {name!r} has a null element at position {position}"
                        )
                for name, counts in token_lengths.items():
                    if (token_size := counts[row]) != size:
                        raise InputValidationError(
                            f"source-info length for column {name!r} is {token_size}, "
                            f"expected {size}"
                        )
            except InputValidationError as error:
                # The parent tags give the same context for every channel cut.
                row_tags = {name: table.column(name)[row].as_py() for name in tags}
                raise InputValidationError(
                    f"{EXPLODE_NAME}: {error}, input row tags {row_tags!r}"
                ) from None
            self._check_tag_elements(expanded_tags, offset, size)
            lengths.append(size)
            offset += size
        return lengths

    def _check_tag_elements(
        self, tags: dict[str, pa.Array[Any]], offset: int, length: int
    ) -> None:
        """Warn for the first repeated key in a validated parent."""
        if self._warned_tags:
            return
        for name, values in tags.items():
            positions: dict[object, int] = {}
            for position, scalar in enumerate(values.slice(offset, length)):
                key = frozen_scalar(scalar)
                previous = positions.setdefault(key, position)
                if previous != position:
                    warnings.warn(
                        f"{EXPLODE_NAME}: tag column {name!r} repeats a value within one "
                        f"parent at positions {previous} and {position}; both elements are emitted",
                        ExplodeRepeatedTagWarning,
                        stacklevel=outside_orcapod_stacklevel(),
                    )
                    self._warned_tags.add(name)
                    return

    @staticmethod
    def _source_tokens(
        tokens: dict[str, pa.Array[Any]],
        parents: pa.Array[Any],
        positions: list[int],
    ) -> Iterator[tuple[pa.Field[Any], pa.Array[Any]]]:
        """Project validated source info to the element positions."""
        for name, token in tokens.items():
            if is_list_kind(token.type):
                expanded = _flatten(token)
            else:
                values = cast("list[str | None]", token.take(parents).to_pylist())
                expanded = pa.array(
                    [
                        arrow_utils.indexed_provenance_value(value or None, pos)
                        for value, pos in zip(values, positions, strict=True)
                    ],
                    type=token.type,
                )
            field = _projected_source_field(constants.SOURCE_PREFIX + name, token.type)
            yield field, expanded

    @override
    def unary_static_process(self, stream: StreamProtocol) -> StreamProtocol:
        """Flatten selected values and take the rest from each element's parent."""
        table = stream.as_table(
            columns={"source": True, "system_tags": True, "context": True}
        )
        context = self._upstream_context(stream)
        tags, _ = stream.keys()
        projection = self._projection(table.schema, context.type_converter, tags)
        selected = {
            name: values_of(table.column(name).combine_chunks()) for name in projection
        }
        source_tokens = {
            name: table.column(index).combine_chunks()
            for name in projection
            if (index := table.schema.get_field_index(constants.SOURCE_PREFIX + name))
            >= 0
        }
        # Each validated parent occupies the same slice in every flattened column.
        expanded = {name: _flatten(array) for name, array in selected.items()}
        lengths = self._parent_lengths(selected, expanded, source_tokens, table, tags)
        indices = np.repeat(np.arange(table.num_rows, dtype=np.int64), lengths)
        parents = pa.array(indices, type=pa.int64())
        positions = [position for size in lengths for position in range(size)]
        projected_columns = {
            field.name: (field, tokens)
            for field, tokens in self._source_tokens(source_tokens, parents, positions)
        }
        for name, field in projection.items():
            values = expanded[name]
            if (
                isinstance(field.type, pa.BaseExtensionType)
                and values.type != field.type
            ):
                values = field.type.wrap_array(values)
            projected_columns[name] = (field, values)
        columns = []
        for field in table.schema:
            if field.name in projected_columns:
                columns.append(projected_columns[field.name])
            else:
                columns.append((field, table.column(field.name).take(parents)))
        if self.index_tag is not None:
            field = pa.field(self.index_tag, pa.int64(), nullable=False)
            columns.append((field, pa.array(positions, type=field.type)))
        fields, arrays = zip(*columns, strict=True)
        output = pa.Table.from_arrays(arrays, schema=pa.schema(fields))
        output = self._extend_system_tags(output, positions, stream.pipeline_hash())
        data_tags = stream_data_tags(stream)
        if self.tag_from is not None and self.tag_from not in tags:
            data_tags = (*data_tags, self.tag_from)
        return ArrowTableStream._from_derived_table(
            output,
            tag_columns=self._output_tags(tags),
            data_tags=data_tags,
            data_context=context,
        )

    @override
    async def async_execute(
        self,
        inputs: Sequence[ReadableChannel[tuple[TagProtocol, DataProtocol]]],
        output: WritableChannel[tuple[TagProtocol, DataProtocol]],
        *,
        input_pipeline_hashes: Sequence[ContentHash],
    ) -> None:
        """Use the Arrow expansion on each parent as it arrives on a row channel."""
        try:
            (reader,) = inputs
            (pipeline_hash,) = input_pipeline_hashes
            async for tag, data in reader:
                if shared := data_tag_names(tag.keys(), data.keys()):
                    # The shared materializer represents each data-tag in its tag
                    # columns. Put the authoritative data arrays there first.
                    tag_table = tag.as_table(columns={"system_tags": True})
                    data_table = data.as_table()
                    for name in shared:
                        tag_table = tag_table.set_column(
                            tag_table.schema.get_field_index(name),
                            data_table.schema.field(name),
                            data_table.column(name),
                        )
                    tag = next(
                        Tag.rows_of(tag_table, data_context=data.data_context_key)
                    )
                source = self._materialize_input_stream(
                    [(tag, data)], pipeline_hash, reader
                )
                for expanded in self.static_process(source).iter_data():
                    await output.send(expanded)
        finally:
            await output.close()
