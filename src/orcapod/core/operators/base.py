from __future__ import annotations

import asyncio
from abc import abstractmethod
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from itertools import combinations
from typing import TYPE_CHECKING, Any, get_args

import pyarrow as pa


from orcapod.core.operators.meta_columns import (
    without_input_meta,
    without_meta_fields,
)
from orcapod.core.identity_chains import commutative_arguments
from orcapod.channels import ReadableChannel, WritableChannel
from orcapod.core.data_tags import data_tags_first
from orcapod.core.operators.arrow_keys import part_without_rule
from orcapod.core.operators.static_output_pod import StaticOutputOperatorPod
from orcapod.errors import InputValidationError
from orcapod.protocols.core_protocols import (
    ArgumentGroup,
    DataProtocol,
    StreamProtocol,
    TagProtocol,
)
from orcapod.types import ColumnConfig, ContentHash, DataType, Schema
from orcapod.utils import arrow_utils

if TYPE_CHECKING:
    from orcapod.protocols.semantic_types_protocols import TypeConverterProtocol


@dataclass(frozen=True, slots=True)
class ProjectionType:
    """The output type and deferred Arrow fallback for one projection input."""

    python_type: DataType | None = None
    arrow_fallback: pa.DataType | None = None
    fallback_error: str = ""
    known_key: bool = False

    @property
    def nullable(self) -> bool:
        """Whether the predicted output type admits ``None``."""
        return type(None) in get_args(self.python_type)

    @classmethod
    def resolve(
        cls,
        python_type: DataType,
        converter: TypeConverterProtocol,
        *,
        known_key: bool = False,
    ) -> ProjectionType:
        """Resolve the fallback with the input's converter and defer any failure."""
        try:
            arrow_fallback = converter.python_type_to_arrow_type(python_type)
        except (ValueError, TypeError, NotImplementedError) as exc:
            return cls(python_type, fallback_error=str(exc), known_key=known_key)
        return cls(python_type, arrow_fallback, known_key=known_key)


def require_shared_arrow_type(
    operator: str, name: str, left_type: pa.DataType, right_type: pa.DataType
) -> pa.DataType:
    """Return the Arrow type a column's two input types share, or raise.

    The rule is ``arrow_utils.shared_arrow_type``; this adds the error an
    operator raises when there is no shared type. Operators call it as soon as
    they have the input tables (or datagrams), before the join, because the
    disagreement cannot be seen at graph-build time: ``output_schema()``
    returns Python types, under which ``int8`` and ``int64``, or ``string`` and
    ``large_string``, are the same.

    Args:
        operator: The operator's name, for the error message.
        name: The column's name, for the error message.
        left_type: The column's Arrow type in one input.
        right_type: The column's Arrow type in the other input.

    Returns:
        The large-normalized type both inputs share.

    Raises:
        InputValidationError: If the types still differ after normalization to
            their large variants. The message names the operator, the column and
            both input types as given.
    """
    shared = arrow_utils.shared_arrow_type(left_type, right_type)
    if shared is None:
        _require_matching_nested_flags(operator, name, left_type, right_type)
        left_description = arrow_utils.describe_arrow_type(left_type)
        right_description = arrow_utils.describe_arrow_type(right_type)
        raise InputValidationError(
            f"{operator} inputs disagree on the Arrow type of column {name!r}: "
            + f"{left_description} in one input and {right_description} in the other. {operator} "
            + "never widens or promotes a type; cast one input explicitly so both "
            + "have the same Arrow type."
        )
    return shared


def _require_matching_nested_flags(
    operator: str, column: str, left_type: pa.DataType, right_type: pa.DataType
) -> None:
    """Name a join's conflicting nested fields and how to make the flags agree."""
    paths = arrow_utils.nested_nullability_differences(left_type, right_type)
    if paths:
        fields = ", ".join(repr(f"{column}.{path}") for path in paths)
        left_description = _describe_with_storage(left_type)
        right_description = _describe_with_storage(right_type)
        raise InputValidationError(
            f"{operator} inputs disagree on the Arrow type of column {column!r}: "
            f"{left_description} in one input and {right_description} in the other. "
            f"The types differ in the nullability of nested field {fields}. Declare the same "
            "nested flags on both inputs or drop the explicit non-null declaration."
        )


def _describe_with_storage(arrow_type: pa.DataType) -> str:
    """Describe a type so that its nested flags can be read.

    An extension type's text does not show its storage, where its nested flags
    are, so the storage type is added.
    """
    description = arrow_utils.describe_arrow_type(arrow_type)
    if isinstance(arrow_type, pa.BaseExtensionType):
        return f"{description} stored as {arrow_type.storage_type}"
    return description


def explain_nested_join_conflict(
    operator: str,
    *streams: StreamProtocol,
    include_data: bool = False,
    column: str | None = None,
) -> None:
    """Diagnose nested flags when Python schema validation already failed.

    Synthesized struct classes can differ even when their Python annotations
    look alike. Only examine typed Arrow schemas on the error path.
    When validation has identified the conflicting column, examine only it.
    """
    from orcapod.core.streams.base import typed_arrow_schemas

    try:
        schemas = [typed_arrow_schemas(stream) for stream in streams]
    except (TypeError, ValueError, InputValidationError):
        return  # Keep the original validation error if the Arrow schema is unavailable.
    roles = 2 if include_data else 1
    for a, b in combinations(schemas, 2):
        for left, right in zip(a[:roles], b[:roles], strict=True):
            shared = set(left.names) & set(right.names)
            if column is not None:
                shared &= {column}
            for name in sorted(shared):
                _require_matching_nested_flags(
                    operator, name, left.field(name).type, right.field(name).type
                )


def require_matchable_key(operator: str, name: str, arrow_type: pa.DataType) -> None:
    """Raise if a join key's type has no rule for matching rows in Polars.

    The rule is ``arrow_keys.part_without_rule`` (structs allowed: a struct
    matches field by field); this adds the error an operator raises for a key
    column it cannot match. Called with the input tables (the sync path, also
    on zero-row tables) or the first rows (an async path) before rows are
    matched, so no such column reaches Polars. Not at validation: that would
    derive every input's zero-row table each time a graph is built
    (``tests/test_pipeline/test_graph_walk_cost.py``).

    Args:
        operator: The operator's name, for the error message.
        name: The key column's name, for the error message.
        arrow_type: The key column's Arrow type.

    Raises:
        InputValidationError: If a part of the type (at the top level, or inside
            a list or a struct) has no rule, such as a map, an interval or a
            union. The message names the operator, the column and the type.
    """
    part = part_without_rule(arrow_type, structs=True)
    if part is not None:
        raise InputValidationError(
            f"{operator} cannot match rows on the tag {name!r}: its type "
            + f"{arrow_type} holds {part}, which has no rule for comparing values "
            + "(a map, an interval, a union, a list view or a dictionary has none). Match on "
            + "other tags: drop this one from one input "
            + f"(stream.drop_tag_columns([{name!r}]))."
        )


def require_tag_data_roles_agree(
    first_tags: Collection[str],
    first_data: Collection[str],
    second_tags: Collection[str],
    second_data: Collection[str],
) -> None:
    """Raise if a name is a tag in one input and a data column in the other.

    A name belongs to one of a stream's two column groups, so an operator whose
    output would hold the name as both a tag and a data column cannot be built.
    The check reads names only, so it runs at graph-build time (from the
    schemas) and on the first row of each side of an async join (from the
    datagrams), with the same result.

    Args:
        first_tags: The tag column names of one input.
        first_data: The data column names of that input.
        second_tags: The tag column names of the other input.
        second_data: The data column names of that input.

    Raises:
        InputValidationError: If a name is a tag of one input and a data column
            of the other. The message names the column, says which input has it
            in which role (``first`` or ``second`` of the two given) and
            suggests the remedy.
    """
    # A name that is a tag and a data column of one input is a data-tag
    # (ITL-1023): it may meet a tag of that name in the other input (a join then
    # equates the two), so only a data-only column counts here.
    for name in sorted(set(first_tags) & (set(second_data) - set(second_tags))):
        raise _tag_data_error(name, "first", "second")
    for name in sorted(set(second_tags) & (set(first_data) - set(first_tags))):
        raise _tag_data_error(name, "second", "first")


def _tag_data_error(name: str, tag_side: str, data_side: str) -> InputValidationError:
    return InputValidationError(
        f"column {name!r} is a tag in the {tag_side} input and a data column in the "
        + f"{data_side}, and a name cannot be both. Rename it in one input with "
        + "map_tags or map_data, or make it a tag of the input that has it as a data column (declare it "
        + "a tag at its source, or mark it with tag_by)."
    )


class UnaryOperator(StaticOutputOperatorPod):
    """Base class for all unary operators."""

    @abstractmethod
    def validate_unary_input(self, stream: StreamProtocol) -> None:
        """Validate the single input stream.

        Raises:
            ValueError: If the input stream is not valid for this operator.
        """
        ...

    @abstractmethod
    def unary_static_process(self, stream: StreamProtocol) -> StreamProtocol:
        """Process a single input stream and return a new output stream."""
        ...

    @abstractmethod
    def unary_output_schema(
        self,
        stream: StreamProtocol,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        """Return the (tag, data) output schemas for the given input stream."""
        ...

    def validate_inputs(self, *streams: StreamProtocol) -> None:
        if len(streams) != 1:
            raise ValueError("UnaryOperator requires exactly one input stream.")
        stream = streams[0]
        return self.validate_unary_input(stream)

    def static_process(self, *streams: StreamProtocol) -> StreamProtocol:
        """Forward to ``unary_static_process`` with the single input stream."""
        self._note_provisional_identity_use()
        stream = streams[0]
        # No operator carries its input's Data meta columns (ITL-1080).
        return without_input_meta(self.unary_static_process(stream), streams)

    def output_schema(
        self,
        *streams: StreamProtocol,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        stream = streams[0]
        tag_schema, data_schema = self.unary_output_schema(
            stream, columns=columns, all_info=all_info
        )
        # The prediction of ``without_input_meta`` in ``static_process``, with
        # data-tags first among the data columns (ITL-1205).
        return tag_schema, data_tags_first(tag_schema, without_meta_fields(data_schema))

    def argument_symmetry(self, streams: Collection[StreamProtocol]) -> ArgumentGroup:
        # return single stream as a tuple
        return (tuple(streams)[0],)

    async def async_execute(
        self,
        inputs: Sequence[ReadableChannel[tuple[TagProtocol, DataProtocol]]],
        output: WritableChannel[tuple[TagProtocol, DataProtocol]],
        *,
        input_pipeline_hashes: Sequence[ContentHash],
    ) -> None:
        """Barrier-mode: collect single input, run unary_static_process, emit.

        An input with no rows emits no rows (ITL-865).

        Args:
            inputs: The one readable input channel.
            output: Writable channel for downstream consumption.
            input_pipeline_hashes: The input stream's pipeline hash, as a
                one-element sequence. The rebuilt input reports it, so
                system-tag names equal the sync path's (ITL-906).

        Raises:
            ValueError: If ``input_pipeline_hashes`` does not have one hash per input.
        """
        try:
            if len(input_pipeline_hashes) != len(inputs):
                raise ValueError(
                    f"input_pipeline_hashes length ({len(input_pipeline_hashes)}) "
                    f"must match inputs length ({len(inputs)})"
                )
            rows = await inputs[0].collect()
            if not rows:
                # No rows in, no rows out: an operator never synthesizes a row.
                # The typed empty stream the sync path returns needs a schema the
                # channel does not carry (ITL-858), so nothing is emitted (ITL-865).
                return
            stream = self._materialize_input_stream(
                rows, input_pipeline_hashes[0], inputs[0]
            )
            result = self.static_process(stream)
            for tag, data in result.iter_data():
                await output.send((tag, data))
        finally:
            await output.close()


class BinaryOperator(StaticOutputOperatorPod):
    """Base class for all binary operators."""

    @abstractmethod
    def validate_binary_inputs(
        self, left_stream: StreamProtocol, right_stream: StreamProtocol
    ) -> None:
        """Validate the two input streams.

        Raises:
            ValueError: If the inputs are not valid for this operator.
        """
        ...

    @abstractmethod
    def binary_static_process(
        self, left_stream: StreamProtocol, right_stream: StreamProtocol
    ) -> StreamProtocol:
        """Process two input streams and return a new output stream."""
        ...

    @abstractmethod
    def binary_output_schema(
        self,
        left_stream: StreamProtocol,
        right_stream: StreamProtocol,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]: ...

    @abstractmethod
    def is_commutative(self) -> bool:
        """Return True if the operator is commutative (order of inputs does not matter)."""
        ...

    def static_process(self, *streams: StreamProtocol) -> StreamProtocol:
        """Forward to ``binary_static_process`` with two input streams."""
        self._note_provisional_identity_use()
        left_stream, right_stream = streams
        # No operator carries its inputs' Data meta columns (ITL-1080).
        return without_input_meta(
            self.binary_static_process(left_stream, right_stream), streams
        )

    def output_schema(
        self,
        *streams: StreamProtocol,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        left_stream, right_stream = streams
        tag_schema, data_schema = self.binary_output_schema(
            left_stream, right_stream, columns=columns, all_info=all_info
        )
        # The prediction of ``without_input_meta`` in ``static_process``, with
        # data-tags first among the data columns (ITL-1205).
        return tag_schema, data_tags_first(tag_schema, without_meta_fields(data_schema))

    def validate_inputs(self, *streams: StreamProtocol) -> None:
        if len(streams) != 2:
            raise ValueError("BinaryOperator requires exactly two input streams.")
        left_stream, right_stream = streams
        self.validate_binary_inputs(left_stream, right_stream)

    def argument_symmetry(self, streams: Collection[StreamProtocol]) -> ArgumentGroup:
        if self.is_commutative():
            # return as symmetric group
            return commutative_arguments(streams)
        else:
            # return as ordered group
            return tuple(streams)

    async def async_execute(
        self,
        inputs: Sequence[ReadableChannel[tuple[TagProtocol, DataProtocol]]],
        output: WritableChannel[tuple[TagProtocol, DataProtocol]],
        *,
        input_pipeline_hashes: Sequence[ContentHash],
    ) -> None:
        """Barrier-mode: collect both inputs concurrently, run binary_static_process, emit.

        An input with no rows emits no rows, as an inner join does (ITL-865).

        Args:
            inputs: The left and right readable input channels.
            output: Writable channel for downstream consumption.
            input_pipeline_hashes: The left and right input streams' pipeline
                hashes. Each rebuilt input reports its own, so system-tag names
                and canonical input order equal the sync path's (ITL-906).

        Raises:
            ValueError: If ``input_pipeline_hashes`` does not have one hash per input.
        """
        try:
            if len(input_pipeline_hashes) != len(inputs):
                raise ValueError(
                    f"input_pipeline_hashes length ({len(input_pipeline_hashes)}) "
                    f"must match inputs length ({len(inputs)})"
                )
            left_hash, right_hash = input_pipeline_hashes
            left_rows, right_rows = await asyncio.gather(
                inputs[0].collect(), inputs[1].collect()
            )
            if not left_rows or not right_rows:
                # The one barrier binary operator, MergeJoin, is an inner join: an
                # input with no rows gives no rows, as on the sync path. The typed
                # empty stream needs a schema the channels do not carry (ITL-858),
                # so nothing is emitted (ITL-865).
                return
            left_stream = self._materialize_input_stream(
                left_rows, left_hash, inputs[0]
            )
            right_stream = self._materialize_input_stream(
                right_rows, right_hash, inputs[1]
            )
            result = self.static_process(left_stream, right_stream)
            for tag, data in result.iter_data():
                await output.send((tag, data))
        finally:
            await output.close()


class NonZeroInputOperator(StaticOutputOperatorPod):
    """Base class for operators that require at least one input stream.

    Useful for operators that accept a variable number of input streams,
    such as joins and unions.
    """

    @abstractmethod
    def validate_nonzero_inputs(
        self,
        *streams: StreamProtocol,
    ) -> None:
        """Validate the input streams.

        Raises:
            ValueError: If the inputs are not valid for this operator.
        """
        ...

    def validate_inputs(self, *streams: StreamProtocol) -> None:
        if len(streams) == 0:
            raise ValueError(
                f"Operator {self.__class__.__name__} requires at least one input stream."
            )
        self.validate_nonzero_inputs(*streams)
